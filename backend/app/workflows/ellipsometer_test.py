"""Explicit, idempotent one-shot scheduling; no broker, adapter or hardware I/O."""

import hashlib
import json
from uuid import uuid4

from pydantic import TypeAdapter

from app.models import Execution, Schedule
from app.services.exceptions import ConflictError
from app.workflows.definitions import DefinitionService, canonical_json
from app.workflows.engine import WorkflowEngine, db_time
from app.workflows.messaging import MessagingService
from app.workflows.projection import workflow_runtime_read
from app.workflows.schemas import Identifier, WorkflowGraph
from app.workflows.templates import ellipsometer_test_graph


TEST_TARGET = "test-flow:ellipsometer"


def edited_test_graph(experiment_gateway, parser_gateway, edited):
    baseline = ellipsometer_test_graph(experiment_gateway, parser_gateway)
    if edited is None:
        return baseline
    graph = WorkflowGraph.model_validate(edited).model_copy(deep=True)
    actual = graph.model_dump(mode="json", by_alias=True)
    expected = baseline.model_dump(mode="json", by_alias=True)
    if len(graph.nodes) != 2 or {node.id for node in graph.nodes} != {"experiment", "parse"}:
        raise ValueError("当前运行仅支持椭偏仪实验与解析两个节点")
    by_id = {node.id: node for node in graph.nodes}
    if (by_id["experiment"].config.get("instrument_code") != "ellipsometer" or
            by_id["parse"].config.get("parser_id") != "ellipsometer"):
        raise ValueError("当前运行必须使用椭偏仪实验与解析配置")
    expected["positions"] = actual["positions"]
    for node in expected["nodes"]:
        source = by_id[node["id"]].model_dump(mode="json", by_alias=True)
        for field in ("label", "runtime_params", "config", "timeouts", "retry_policy", "input_values"):
            node[field] = source[field]
    if canonical_json(actual) != canonical_json(expected):
        raise ValueError("当前流程的节点类型、执行端、端口或连线与椭偏仪测试协议不匹配")
    return graph


class EllipsometerTestService:
    def __init__(self, session, topic_prefix="scheduler"):
        self.session, self.topic_prefix = session, topic_prefix

    def start(self, request_id, experiment_gateway, parser_gateway, now, *, node_runtime_params=None, graph=None):
        if not isinstance(request_id, str) or not request_id.strip() or len(request_id) > 128:
            raise ValueError("test request_id must contain 1-128 characters")
        for gateway in (experiment_gateway, parser_gateway):
            TypeAdapter(Identifier).validate_python(gateway)
        now = db_time(now)
        request = {"experiment_gateway": experiment_gateway, "parser_gateway": parser_gateway}
        from app.workflows.parameters import resolve_runtime_params

        supplied_graph = graph
        graph = edited_test_graph(experiment_gateway, parser_gateway, supplied_graph)
        if supplied_graph is not None:
            request["graph"] = graph.model_dump(mode="json", by_alias=True)
        overrides = {} if node_runtime_params is None else node_runtime_params
        resolve_runtime_params(graph, overrides)
        # Keep the digest of historical requests with no parameters stable.
        if overrides:
            request["node_runtime_params"] = overrides
        canonical = canonical_json(request)
        row, fresh = MessagingService(self.session, self.topic_prefix)._reserve(
            "ellipsometer-test-start", request_id, hashlib.sha256(canonical.encode()).hexdigest(), canonical, now)
        if not fresh:
            if row.digest != hashlib.sha256(canonical.encode()).hexdigest() or row.status != "applied":
                raise ConflictError("test request ID was reused with different bindings or unresolved state")
            result = json.loads(row.envelope_json)["result"]
            return {**result, "runtime": workflow_runtime_read(self.session, result["run_id"])}
        definitions = DefinitionService(self.session)
        draft = definitions.create("椭偏仪单次测试", graph)
        version = definitions.publish(draft.id, draft.revision)
        from app.workflows.compact import WIRE_PROTOCOL

        marker = {"test_flow": "ellipsometer", "single_run": True, "wire_protocol": WIRE_PROTOCOL}
        if overrides:
            marker["node_runtime_params"] = overrides
        schedule = Schedule(name="椭偏仪单次测试", target=TEST_TARGET, status="active",
            payload=canonical_json(marker), next_run_at=now, base_interval_seconds=3600,
            min_interval_seconds=3600, max_interval_seconds=3600, retry_delay_seconds=30,
            feedback_timeout_seconds=3600, max_consecutive_failures=1,
            created_at=now, updated_at=now)
        self.session.add(schedule)
        self.session.flush()
        definitions.bind(schedule.id, version.id)
        run_id = str(uuid4())
        context = {**marker, "workflow_version_id": version.id, "run_id": run_id,
                   "experiment_round_index": 1, "experiment_batch_id": f"ELLIP-{run_id}-R01",
                   "sample_id": f"ELLIP-{run_id}", "task_id": schedule.id}
        execution = Execution(id=run_id, schedule_id=schedule.id, scheduled_for=now, dispatched_at=now,
                              dispatch_payload=canonical_json(context), status="awaiting_feedback")
        self.session.add(execution)
        self.session.flush()
        schedule.last_dispatched_at = now
        WorkflowEngine(self.session, self.topic_prefix).start(execution, version, now)
        result = {"run_id": run_id, "schedule_id": schedule.id, "workflow_version_id": version.id}
        row.status, row.envelope_json = "applied", canonical_json({"request": request, "result": result})
        self.session.flush()
        return {**result, "runtime": workflow_runtime_read(self.session, run_id)}
