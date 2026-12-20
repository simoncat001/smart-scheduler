"""Run-scoped evidence shared by dispatch, packet producers and the diagnosis assistant."""
import json
import math
from datetime import UTC
from itertools import chain

from sqlalchemy import func, select

from app.assistant_runtime.memory import safe_text
from app.models import DataPackage, Execution, ExecutionInstrumentState, utcnow
from app.services.exceptions import NotFoundError
from app.workflows.definitions import canonical_json
from app.workflows.list_deletion import is_deleted
from app.workflows.models import NodeAttempt, NodeDataPackageLink, NodeRun, WorkflowRun, WorkflowRunContext, WorkflowVersion

PACKAGE_WINDOW = 32


def _packet_rows(session, run_id):
    owned_links = (select(NodeDataPackageLink.data_package_id.label("package_id"), NodeRun.node_id, NodeAttempt.attempt)
                   .join(NodeAttempt, NodeAttempt.id == NodeDataPackageLink.node_attempt_id)
                   .join(NodeRun, NodeRun.id == NodeAttempt.node_run_id)
                   .where(NodeRun.run_id == run_id).subquery())
    query = (select(DataPackage.id, DataPackage.instrument_code, DataPackage.validation_status, DataPackage.created_at,
                    owned_links.c.node_id, owned_links.c.attempt)
             .outerjoin(owned_links, owned_links.c.package_id == DataPackage.id)
             .where(DataPackage.execution_id == run_id).order_by(DataPackage.created_at.desc(), DataPackage.id.desc()))
    count = session.scalar(select(func.count()).select_from(DataPackage).where(DataPackage.execution_id == run_id))
    packets = [(row.created_at, {"source": "data_package", "id": row.id, "instrument_code": _identifier(row.instrument_code),
                                "validation_status": _identifier(row.validation_status), "node_id": row.node_id, "attempt": row.attempt})
               for row in session.execute(query.limit(PACKAGE_WINDOW))]
    return count, packets


def _identifier(value):
    # Only a bounded identifier crosses the wire, never an artifact URL or its content.
    if isinstance(value, (int, str)) and not isinstance(value, bool):
        text = str(value)
        if 0 < len(text) <= 128 and all(c.isalnum() or c in "-_." for c in text) and safe_text(text) == text:
            return text
    return None


def _artifact_id(value):
    if not isinstance(value, dict):
        return None
    ref = value.get("artifact_ref") or value.get("standard_data_ref") or {}
    if isinstance(ref, dict):
        artifact = _identifier(ref.get("artifact_id") or ref.get("record_id"))
        if artifact:
            return artifact
    return _identifier(value.get("manage_db_record_id"))


def _output_packets(session, run, specs):
    eligible = {s["id"] for s in specs if s["type"] in {"data_collect", "data_upload", "data_parse"}
                or s.get("completion_policy") == "collection"}
    if not eligible:
        return []
    linked = (select(NodeDataPackageLink.id).join(NodeAttempt, NodeAttempt.id == NodeDataPackageLink.node_attempt_id)
              .where(NodeAttempt.node_run_id == NodeRun.id, NodeAttempt.attempt == NodeRun.attempt)
              .correlate(NodeRun).exists())
    completed = (select(NodeRun, NodeAttempt.inputs_json).join(NodeAttempt,
                 (NodeAttempt.node_run_id == NodeRun.id) & (NodeAttempt.attempt == NodeRun.attempt))
                 .where(NodeRun.run_id == run.execution_id, NodeRun.status == "completed",
                        NodeRun.node_id.in_(eligible), ~linked))
    packets = []
    for node, inputs_json in session.execute(completed):
        inputs = json.loads(inputs_json)
        source_input = _artifact_id(next(iter(inputs.values()))) if len(inputs) == 1 else None
        for port, value in json.loads(node.outputs_json).items():
            if not isinstance(value, dict):
                continue
            identity = _artifact_id(value) or f"{node.id}:{node.attempt}:{port}"
            packet = {"source": "node_output", "id": identity, "node_id": node.node_id, "attempt": node.attempt,
                      "port": port, "instrument_code": _identifier(value.get("instrument_code")), "validation_status": "validated"}
            source = source_input or _identifier(value.get("source_artifact_id"))
            if source:
                packet["source_artifact_id"] = source
            packets.append((node.updated_at, packet))
    return packets


def _facts(session, execution, previous=None):
    run = session.get(WorkflowRun, execution.id)
    count, packets = _packet_rows(session, execution.id)
    if run:
        nodes = [dict(row) for row in session.execute(select(NodeRun.node_id, NodeRun.status, NodeRun.attempt)
                 .where(NodeRun.run_id == execution.id).order_by(NodeRun.node_id)).mappings()]
        specs = json.loads(session.get(WorkflowVersion, run.workflow_version_id).graph_json)["nodes"]
        outputs = _output_packets(session, run, specs)
        count += len(outputs)
        packets = sorted(chain(packets, outputs), key=lambda item: (item[0], item[1]["id"]), reverse=True)
    else:
        nodes = [{"node_id": row.instrument_code, "status": row.status, "attempt": execution.attempt}
                 for row in session.execute(select(ExecutionInstrumentState.instrument_code, ExecutionInstrumentState.status)
                 .where(ExecutionInstrumentState.execution_id == execution.id).order_by(ExecutionInstrumentState.instrument_code))]
    return {"run_id": execution.id, "workflow_version_id": run.workflow_version_id if run else None,
            "status": run.status if run else execution.status, "execution_status": execution.status,
            "node_count": len(nodes), "nodes": nodes, "package_count": count,
            "packages": [packet for _, packet in packets[:PACKAGE_WINDOW]], "previous_round": previous}


def _view(row):
    status = "current" if row.summary_revision == row.revision else "pending"
    if status == "pending" and row.next_attempt_at is None and row.attempts:
        status = "failed"
    return {**json.loads(row.facts_json), "revision": row.revision, "summary": row.summary,
            "summary_revision": row.summary_revision, "summary_status": status}


def _merge_node_progress(nodes, saved_nodes, event):
    """Progress is scoped to the validated attempt and ordered by the executor's event time."""
    saved = {(node["node_id"], node["attempt"]): node for node in saved_nodes if "progress" in node}
    for node in nodes:
        previous = saved.get((node["node_id"], node["attempt"]))
        if previous:
            node.update(progress=previous["progress"], progress_at=previous["progress_at"])
        if event is None or event.node_id != node["node_id"] or event.attempt != node["attempt"]:
            continue
        value = event.payload.get("progress")
        if type(value) is int or (type(value) is float and math.isfinite(value)):
            reported_at = event.occurred_at.astimezone(UTC).isoformat(timespec="microseconds")
            if reported_at >= node.get("progress_at", ""):
                node.update(progress=value, progress_at=reported_at)


def capture_run_context(session, run_id, *, progress_event=None):
    """Capture accepted, flushed facts in the same transaction as their owning execution."""
    session.flush()
    execution = session.scalar(select(Execution).where(Execution.id == run_id).with_for_update())
    if execution is None:
        raise NotFoundError("运行实例不存在")
    row = session.scalar(select(WorkflowRunContext).where(WorkflowRunContext.run_id == run_id)
                         .with_for_update().execution_options(populate_existing=True))
    saved = json.loads(row.facts_json) if row else {}
    # Earlier revisions may already contain a captured previous round.
    facts = _facts(session, execution, saved.get("previous_round"))
    _merge_node_progress(facts["nodes"], saved.get("nodes", ()), progress_event)
    encoded = canonical_json(facts)
    if row is None:
        row = WorkflowRunContext(run_id=run_id, facts_json=encoded, revision=1)
        session.add(row)
    elif row.facts_json != encoded:
        row.revision += 1
        row.facts_json = encoded
        row.attempts = 0
        row.claim_token = None
        row.next_attempt_at = utcnow()
    session.flush()
    return _view(row)


def _hidden_workflow(session, run):
    version = session.get(WorkflowVersion, run.workflow_version_id)
    return is_deleted(session, "workflow", version.definition_id)


def read_run_context(session, run_id, command_id=None, package_id=None):
    execution = session.get(Execution, run_id)
    run = session.get(WorkflowRun, run_id)
    if execution is None or is_deleted(session, "run", run_id) or (run and _hidden_workflow(session, run)):
        raise NotFoundError("运行实例不存在")
    if command_id is not None or package_id is not None:
        if run is None and package_id is not None and command_id is None:
            package = session.scalar(select(DataPackage.id).where(DataPackage.id == package_id,
                                     DataPackage.execution_id == run_id))
            frozen = json.loads(execution.dispatch_payload).get("run_context")
            if package and isinstance(frozen, dict) and frozen.get("run_id") == run_id:
                return frozen
            raise NotFoundError("未找到对应的派发上下文")
        query = select(NodeAttempt.command_json).join(NodeRun, NodeRun.id == NodeAttempt.node_run_id).where(NodeRun.run_id == run_id)
        if command_id is not None:
            query = query.where(NodeAttempt.command_id == command_id)
        if package_id is not None:
            query = (query.join(NodeDataPackageLink, NodeDataPackageLink.node_attempt_id == NodeAttempt.id)
                     .join(DataPackage, DataPackage.id == NodeDataPackageLink.data_package_id)
                     .where(DataPackage.execution_id == run_id, DataPackage.id == package_id))
        raw = session.scalar(query)
        if raw:
            frozen = json.loads(raw).get("payload", {}).get("execution_context", {}).get("run_context")
            if isinstance(frozen, dict) and frozen.get("run_id") == run_id:
                return frozen
        raise NotFoundError("未找到对应的派发上下文")
    row = session.get(WorkflowRunContext, run_id)
    if row:
        return _view(row)
    return {**_facts(session, execution), "revision": 0, "summary": None,
            "summary_revision": None, "summary_status": "historical"}
