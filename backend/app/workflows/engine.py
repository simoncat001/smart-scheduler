from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
import math
import operator
import re
from uuid import uuid4

import networkx as nx
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import Execution, Schedule
from app.services.exceptions import ConflictError, NotFoundError
from app.workflows.definitions import (
    RETIRED_MODEL_NODE_ERROR, RETIRED_MODEL_NODE_TYPE, canonical_json, validate_graph,
)
from app.workflows.models import MessageOutbox, NodeAttempt, NodeRun, WorkflowRun, WorkflowVersion
from app.workflows import planning_resources
from app.workflows.registry import validate_value
from app.workflows.run_context import capture_run_context
from app.workflows.schemas import EventDisposition, ExecutorBinding, MessageEnvelope, NodeDefinition, WorkflowGraph


TERMINAL_NODES = {"completed", "failed", "cancelled", "skipped"}
TERMINAL_RUNS = {"completed", "failed", "cancelled"}


def db_time(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None) if value.utcoffset() is not None else value


def validate_topic_prefix(value: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,100}", value):
        raise ValueError("invalid Kafka topic prefix")
    return value


def validated_ports(ports, values: dict) -> dict:
    if not isinstance(values, dict) or values.keys() - ports.keys():
        raise ValueError("unknown or invalid output ports")
    result = dict(values)
    for name, port in ports.items():
        if name not in result and port.use_default:
            result[name] = port.default
        if name not in result:
            if port.required:
                raise ValueError(f"missing required port {name}")
            continue
        validate_value(port.json_schema, result[name], f"port {name}")
    return result


class WorkflowEngine:
    """Flush-only coordinator. Admission, attempt and outbox share the caller's transaction."""

    def __init__(self, session: Session, topic_prefix: str = "scheduler"):
        self.session = session
        self.topic_prefix = validate_topic_prefix(topic_prefix)

    def _lock_execution(self, execution_id: str) -> Execution:
        self.session.flush()
        schedule_id = self.session.scalar(select(Execution.schedule_id).where(Execution.id == execution_id))
        if schedule_id is None:
            raise NotFoundError("execution not found")
        self.session.scalar(select(Schedule).where(Schedule.id == schedule_id).with_for_update()
                            .execution_options(populate_existing=True))
        return self.session.scalar(select(Execution).where(Execution.id == execution_id).with_for_update()
                                   .execution_options(populate_existing=True))

    def _locked(self, run_id: str):
        self._lock_execution(run_id)
        run = self.session.scalar(select(WorkflowRun).where(WorkflowRun.execution_id == run_id)
                                  .with_for_update().execution_options(populate_existing=True))
        if run is None:
            raise NotFoundError("workflow run not found")
        version = self.session.get(WorkflowVersion, run.workflow_version_id)
        graph = WorkflowGraph.model_validate_json(version.graph_json)
        nodes = {node.node_id: node for node in self.session.scalars(
            select(NodeRun).where(NodeRun.run_id == run_id).order_by(NodeRun.node_id)
            .with_for_update().execution_options(populate_existing=True)
        )}
        return run, graph, nodes

    def start(self, execution: Execution, version: WorkflowVersion, now: datetime) -> WorkflowRun:
        execution = self._lock_execution(execution.id)
        current = self.session.scalar(select(WorkflowRun).where(WorkflowRun.execution_id == execution.id)
                                      .with_for_update().execution_options(populate_existing=True))
        if current is not None:
            if current.workflow_version_id != version.id:
                raise ConflictError("run already pins another workflow version")
            return current
        if execution.status != "awaiting_feedback":
            raise ConflictError("cannot start a closed execution")
        context = json.loads(execution.dispatch_payload)
        if not isinstance(context, dict) or context.get("workflow_version_id") != version.id:
            raise ConflictError("start requires a newly created workflow-owned execution")
        published = self.session.get(WorkflowVersion, version.id)
        if published is None:
            raise NotFoundError("published workflow version not found")
        graph = WorkflowGraph.model_validate_json(published.graph_json)
        validate_graph(graph)
        other = self.session.scalar(select(Execution.id).where(
            Execution.schedule_id == execution.schedule_id, Execution.id != execution.id,
            Execution.status == "awaiting_feedback",
        ).limit(1).with_for_update())
        if other:
            raise ConflictError("schedule already has another active execution")
        schedule = self.session.get(Schedule, execution.schedule_id)
        if schedule.status != "active":
            raise ConflictError("workflow schedule is not active")
        from app.workflows.parameters import resolve_runtime_params

        context["resolved_runtime_params"] = resolve_runtime_params(graph, context.get("node_runtime_params", {}))
        execution.dispatch_payload = canonical_json(context)
        schedule.awaiting_feedback, schedule.feedback_deadline_at = True, None
        run = WorkflowRun(execution_id=execution.id, workflow_version_id=published.id, status="running")
        self.session.add(run)
        self.session.flush()
        self.session.add_all(NodeRun(run_id=execution.id, node_id=node.id) for node in graph.nodes)
        self.session.flush()
        self.advance(run.execution_id, now)
        return run

    def tick_schedules(self, now: datetime, limit: int = 100) -> list[WorkflowRun]:
        from app.workflows.scheduling import WorkflowSchedulingService

        return WorkflowSchedulingService(self.session, self.topic_prefix).tick(now, limit)

    def _sync_runtime(self, run, now, *, progress_event=None):
        from app.services.feedback import FeedbackService
        from app.services.state_projection import StateProjectionService
        from app.schemas import FeedbackCreate

        self.session.flush()
        if run.status in {"failed", "cancelled"}:
            planning_resources.discard_waiting(self.session, run.execution_id)
        execution = self.session.get(Execution, run.execution_id)
        StateProjectionService(self.session).sync_execution(execution, now=now, workflow_authoritative=True)
        if run.status in {"completed", "failed"} and execution.status == "awaiting_feedback":
            active = self.session.scalar(select(NodeRun.id).where(
                NodeRun.run_id == run.execution_id,
                NodeRun.status.in_(["queued", "accepted", "running", "collecting", "needs_attention", "cancel_requested"]),
            ).limit(1).with_for_update())
            if active is None:
                FeedbackService(self.session).finalize_workflow_execution(
                    run.execution_id, FeedbackCreate(outcome="success" if run.status == "completed" else "failure",
                                                     note="finalized by the pinned workflow engine"), now,
                )
        context = json.loads(execution.dispatch_payload)
        if context.get("single_run") is True and execution.status != "awaiting_feedback":
            schedule = self.session.get(Schedule, execution.schedule_id)
            schedule.status, schedule.awaiting_feedback, schedule.feedback_deadline_at = "paused", False, None
            self.session.flush()
        capture_run_context(self.session, run.execution_id, progress_event=progress_event)

    def _inputs(self, spec, incoming, nodes):
        values = dict(spec.input_values)
        for edge in incoming:
            if edge.target_port is not None:
                output = json.loads(nodes[edge.source].outputs_json)
                if edge.source_port in output:
                    values[edge.target_port] = output[edge.source_port]
        return validated_ports(spec.inputs, values)

    def _enqueue(self, run, node, spec: NodeDefinition, inputs, now):
        from app.workflows.protocol import command_metadata, command_topic

        admission = planning_resources.admit(self.session, node, spec, now)
        if admission is False:
            return
        version = self.session.get(WorkflowVersion, run.workflow_version_id)
        messaging_version = WorkflowGraph.model_validate_json(version.graph_json).messaging_version
        node.attempt += 1
        command_id = str(uuid4())
        local_analysis = spec.type == "inference_analysis"
        binding = (ExecutorBinding(kind="compute", gateway_id="local-analysis", adapter_id="inference_analysis")
                   if local_analysis else spec.executor)
        execution = self.session.get(Execution, run.execution_id)
        context = json.loads(execution.dispatch_payload)
        node.status = "queued"
        context["run_context"] = capture_run_context(self.session, run.execution_id)
        command = MessageEnvelope(
            message_id=command_id, message_type="command.execute", run_id=run.execution_id,
            workflow_version_id=run.workflow_version_id, node_id=node.node_id, node_run_id=node.id,
            attempt=node.attempt, command_id=command_id, gateway_id=binding.gateway_id,
            adapter_id=binding.adapter_id, occurred_at=now.replace(tzinfo=UTC),
            expires_at=(now + timedelta(seconds=spec.timeouts.delivery_seconds +
                                         spec.timeouts.acceptance_seconds)).replace(tzinfo=UTC),
            payload={**({} if local_analysis else command_metadata(spec.type, messaging_version)),
                     "node_type": spec.type, "type_version": spec.type_version,
                     **({"completion_policy": spec.completion_policy} if spec.completion_policy else {}),
                     **({"wire_protocol": context["wire_protocol"]} if context.get("wire_protocol") else {}),
                     "executor_kind": binding.kind,
                     "input_ports": {name: port.model_dump(mode="json", by_alias=True) for name, port in spec.inputs.items()},
                     "output_ports": {name: port.model_dump(mode="json", by_alias=True) for name, port in spec.outputs.items()},
                     "timeouts": spec.timeouts.model_dump(mode="json"),
                     "config": spec.config, "inputs": inputs,
                     "runtime_params": context.get("resolved_runtime_params", {}).get(spec.id, spec.runtime_params),
                     "execution_context": context},
        )
        attempt = NodeAttempt(
            node_run_id=node.id, attempt=node.attempt, command_id=command_id,
            inputs_json=canonical_json(inputs), command_json=command.model_dump_json(), status="queued",
            delivery_deadline_at=now + timedelta(seconds=spec.timeouts.delivery_seconds), created_at=now,
        )
        self.session.add(attempt)
        if admission:
            planning_resources.reserve(self.session, admission, attempt, now)
        if local_analysis:
            return
        topic = command_topic(self.topic_prefix, spec, messaging_version)
        self.session.add(MessageOutbox(
            message_id=command_id, topic=topic, message_key=node.id,
            envelope_json=command.model_dump_json(), status="pending", next_attempt_at=now,
        ))

    def _advance_locked(self, run, graph, nodes, now, *, progress_event=None, poll=False):
        schedule = self.session.get(Execution, run.execution_id).schedule
        if run.status == "running" and schedule.status != "active":
            run.status = "paused"
        if run.status in {"running", "paused"} and all(
            node.status in {"completed", "skipped"} for node in nodes.values()
        ):
            run.status = "completed"
        if run.status != "running":
            self._sync_runtime(run, now, progress_event=progress_event)
            return
        specs = {node.id: node for node in graph.nodes}
        planning_resources.lock_parallel_routes(self.session, graph.nodes, nodes)
        waiting = {key: n.status for key, n in nodes.items()} if poll else {}
        dag = nx.DiGraph()
        dag.add_nodes_from(specs)
        dag.add_edges_from((edge.source, edge.target) for edge in graph.edges)
        incoming = {node_id: [] for node_id in specs}
        for edge in graph.edges:
            incoming[edge.target].append(edge)
        for node_id in nx.topological_sort(dag):
            node, spec = nodes[node_id], specs[node_id]
            if node.status == "retry_wait":
                previous = self.session.scalar(select(NodeAttempt).where(
                    NodeAttempt.node_run_id == node.id, NodeAttempt.attempt == node.attempt,
                ))
                if (previous and previous.status == "failed" and previous.completed_at
                        and now >= previous.completed_at + timedelta(seconds=spec.retry_policy.delay_seconds)):
                    node.error = None
                    self._enqueue(run, node, spec, json.loads(previous.inputs_json), now)
                continue
            if node.status not in {"waiting_dependencies", "waiting_resource"}:
                continue
            edges = incoming[node_id]
            if any(nodes[edge.source].status not in {"completed", "skipped"} for edge in edges):
                continue
            active = [edge for edge in edges if nodes[edge.source].status == "completed" and
                      (edge.route is None or json.loads(nodes[edge.source].outputs_json).get("__route__") == edge.route)]
            if edges and not active:
                node.status = "skipped"
                continue
            if spec.type == RETIRED_MODEL_NODE_TYPE:
                node.status, node.error = "needs_attention", RETIRED_MODEL_NODE_ERROR
                run.status = "needs_attention"
                break
            try:
                inputs = self._inputs(spec, active, nodes)
                if spec.executor is not None or spec.type == "inference_analysis":
                    self._enqueue(run, node, spec, inputs, now)
                elif spec.type == "manual_approval":
                    node.status = "waiting_approval"
                else:
                    outputs = validated_ports(spec.outputs, {name: inputs[name] for name in spec.outputs if name in inputs})
                    if spec.type == "condition":
                        value = inputs[spec.config["field"]]
                        if path := spec.config.get("value_path"):
                            for key in path.split("."):
                                if not key.strip() or not isinstance(value, dict):
                                    raise ValueError("invalid metric path")
                                value = value[key]
                            # Never treat missing data, numeric strings or booleans as a route decision.
                            if type(value) not in (int, float) or (isinstance(value, float) and not math.isfinite(value)):
                                raise ValueError("invalid metric value")
                        operations = {"eq": operator.eq, "ne": operator.ne, "gt": operator.gt,
                                      "gte": operator.ge, "lt": operator.lt, "lte": operator.le,
                                      "in": lambda left, right: left in right}
                        matched = operations[spec.config["operator"]](value, spec.config["value"])
                        outputs["__route__"] = spec.config["match_route" if matched else "default_route"]
                    node.outputs_json, node.status = canonical_json(outputs), "completed"
            except (ValueError, KeyError, TypeError):
                node.status, node.error = "needs_attention", "node inputs or internal outputs failed validation"
                if spec.type == "condition" and spec.config.get("value_path"):
                    node.error = "条件节点校验失败，请核对输入对象、指标路径和数值类型。"
                run.status = "needs_attention"
                break
        if all(node.status in {"completed", "skipped"} for node in nodes.values()):
            run.status = "completed"
        if (poll and run.status == "running" and any(s in {"waiting_resource", "retry_wait"} for s in waiting.values())
                and all(n.status == waiting[key] for key, n in nodes.items())):
            # Polling an occupied device or a future retry must not rewrite all runtime projections.
            return
        self.session.flush()
        self._sync_runtime(run, now, progress_event=progress_event)

    def advance(self, run_id: str, now: datetime) -> None:
        run, graph, nodes = self._locked(run_id)
        self._advance_locked(run, graph, nodes, db_time(now), poll=True)

    def apply_event(self, event: MessageEnvelope, now: datetime) -> EventDisposition:
        if not event.message_type.startswith("node."):
            return EventDisposition.QUARANTINED
        try:
            run, graph, nodes = self._locked(event.run_id)
        except NotFoundError:
            return EventDisposition.QUARANTINED
        node = nodes.get(event.node_id)
        spec = next((item for item in graph.nodes if item.id == event.node_id), None)
        if node is None or spec is None or spec.executor is None:
            return EventDisposition.QUARANTINED
        binding = spec.executor
        if (event.workflow_version_id != run.workflow_version_id or event.node_run_id != node.id or
                event.attempt != node.attempt or event.gateway_id != binding.gateway_id or
                event.adapter_id != binding.adapter_id or event.fencing_generation is not None):
            return EventDisposition.QUARANTINED
        attempt = self.session.scalar(select(NodeAttempt).where(
            NodeAttempt.node_run_id == node.id, NodeAttempt.attempt == node.attempt,
        ).with_for_update().execution_options(populate_existing=True))
        if attempt is None or attempt.command_id != event.command_id:
            return EventDisposition.QUARANTINED
        if spec.type == RETIRED_MODEL_NODE_TYPE:
            return EventDisposition.IGNORED_STALE
        from app.workflows.protocol import messaging_version, validate_business_event

        try:
            original = MessageEnvelope.model_validate_json(attempt.command_json)
            if messaging_version(original.payload.get("messaging_version", 1)) != graph.messaging_version:
                raise ValueError("attempt contract does not match pinned graph")
            if original.payload.get("completion_policy") != spec.completion_policy:
                raise ValueError("attempt collection contract does not match pinned graph")
            body = validate_business_event(event, original)
            event = event.model_copy(update={"payload": body})
        except ValueError:
            return EventDisposition.QUARANTINED
        if node.status in TERMINAL_NODES or node.status == "retry_wait" or run.status in {"completed", "cancelled"}:
            return EventDisposition.IGNORED_STALE
        now = db_time(now)
        if event.message_type == "node.completed":
            try:
                if event.payload.keys() != {"outputs"}:
                    raise ValueError("invalid result payload")
                outputs = validated_ports(spec.outputs, event.payload["outputs"])
                if spec.completion_policy == "collection":
                    from app.workflows.lifecycle import validate_result_scope

                    validate_result_scope(original, outputs)
                if spec.type == "data_collect":
                    from app.workflows.collection import validate_collection_outputs

                    validate_collection_outputs(original, spec, outputs)
            except ValueError:
                return EventDisposition.QUARANTINED
            node.outputs_json = attempt.outputs_json = canonical_json(outputs)
            node.status = attempt.status = "completed"
            node.error = attempt.error = None
            attempt.completed_at = now
            if run.status == "needs_attention" and not any(item.status == "needs_attention" for item in nodes.values()):
                run.status = "running"
        elif event.message_type in {"node.failed", "node.cancelled"}:
            error = event.payload.get("error", "executor reported cancellation")
            if not isinstance(error, str) or len(error) > 2000 or event.payload.keys() - {"error"}:
                return EventDisposition.QUARANTINED
            retry = (event.message_type == "node.failed" and spec.type == "data_parse"
                     and binding.kind == "compute" and spec.config.get("auto_retry") is True
                     and node.attempt < spec.retry_policy.max_attempts
                     and node.status not in {"needs_attention", "cancel_requested"}
                     and run.status in {"running", "paused"})
            attempt.status = "failed" if event.message_type == "node.failed" else "cancelled"
            node.error = attempt.error = error
            attempt.completed_at = now
            node.status = "retry_wait" if retry else attempt.status
            if not retry:
                run.status = "failed"
                for sibling in nodes.values():
                    if sibling.status in {"waiting_dependencies", "waiting_approval", "waiting_resource", "retry_wait"}:
                        sibling.status = "skipped"
        elif event.message_type == "node.needs_attention":
            if event.payload.keys() != {"error"} or not isinstance(event.payload["error"], str) or len(event.payload["error"]) > 2000:
                return EventDisposition.QUARANTINED
            node.status = attempt.status = "needs_attention"
            node.error = attempt.error = event.payload["error"]
            if run.status == "running":
                run.status = "needs_attention"
        elif event.message_type in {"node.accepted", "node.started", "node.collecting", "node.progress"}:
            if event.payload.keys() - {"progress", "note"}:
                return EventDisposition.QUARANTINED
            if node.status in {"needs_attention", "cancel_requested"}:
                return EventDisposition.IGNORED_STALE
            if event.message_type == "node.accepted" and node.status in {"running", "collecting"}:
                return EventDisposition.IGNORED_STALE
            if event.message_type == "node.started" and node.status == "collecting":
                if attempt.started_at is not None:
                    return EventDisposition.IGNORED_STALE
                attempt.started_at = db_time(event.occurred_at)
                deadline = attempt.started_at + timedelta(seconds=spec.timeouts.execution_seconds)
                attempt.execution_deadline_at = min(attempt.execution_deadline_at, deadline) if attempt.execution_deadline_at else deadline
                self.session.flush()
                self._sync_runtime(run, now)
                return EventDisposition.APPLIED
            if event.message_type == "node.progress":
                if node.status not in {"running", "collecting"}:
                    return EventDisposition.IGNORED_STALE
            else:
                if attempt.accepted_at is None:
                    attempt.accepted_at = now
                    if graph.messaging_version == 1:
                        attempt.execution_deadline_at = now + timedelta(seconds=spec.timeouts.execution_seconds)
                if event.message_type == "node.started":
                    attempt.started_at = attempt.started_at or (db_time(event.occurred_at) if graph.messaging_version == 2 else now)
                    if graph.messaging_version == 2:
                        attempt.execution_deadline_at = attempt.started_at + timedelta(seconds=spec.timeouts.execution_seconds)
                if event.message_type == "node.collecting" and attempt.execution_deadline_at is None:
                    attempt.execution_deadline_at = db_time(event.occurred_at) + timedelta(seconds=spec.timeouts.execution_seconds)
                node.status = attempt.status = {"node.started": "running", "node.collecting": "collecting", "node.accepted": "accepted"}[event.message_type]
        self.session.flush()
        if event.message_type in {"node.completed", "node.cancelled"} and spec.executor and spec.executor.kind == "device":
            planning_resources.release_on_receipt(self.session, attempt, now)
        self._advance_locked(run, graph, nodes, now, progress_event=event if event.message_type == "node.progress" else None)
        return EventDisposition.APPLIED

    def expire(self, now: datetime) -> int:
        now, count = db_time(now), 0
        run_ids = list(self.session.scalars(select(WorkflowRun.execution_id).where(
            WorkflowRun.status.in_(["running", "paused", "needs_attention", "failed"]),
            NodeRun.status.in_(["queued", "accepted", "running", "collecting", "cancel_requested"]),
        ).join(NodeRun, NodeRun.run_id == WorkflowRun.execution_id).distinct().order_by(WorkflowRun.execution_id)))
        for run_id in run_ids:
            run, graph, nodes = self._locked(run_id)
            if run.status in {"completed", "cancelled"}:
                continue
            specs = {node.id: node for node in graph.nodes}
            for node in nodes.values():
                if node.status not in {"queued", "accepted", "running", "collecting", "cancel_requested"}:
                    continue
                attempt = self.session.scalar(select(NodeAttempt).where(
                    NodeAttempt.node_run_id == node.id, NodeAttempt.attempt == node.attempt,
                ).with_for_update().execution_options(populate_existing=True))
                deadline = attempt.execution_deadline_at
                if graph.messaging_version == 2 and node.status == "accepted" and attempt.accepted_at is not None:
                    deadline = attempt.accepted_at + timedelta(seconds=specs[node.node_id].timeouts.acceptance_seconds)
                if node.status == "queued":
                    outbox = self.session.scalar(select(MessageOutbox).where(
                        MessageOutbox.message_id == attempt.command_id,
                    ).with_for_update().execution_options(populate_existing=True))
                    deadline = attempt.delivery_deadline_at
                    if outbox and outbox.sent_at:
                        deadline = outbox.sent_at + timedelta(seconds=specs[node.node_id].timeouts.acceptance_seconds)
                        attempt.acceptance_deadline_at = deadline
                retired = specs[node.node_id].type == RETIRED_MODEL_NODE_TYPE
                if retired or (deadline is not None and deadline <= now):
                    node.status = attempt.status = "needs_attention"
                    node.error = attempt.error = (RETIRED_MODEL_NODE_ERROR if retired
                                                  else "deadline exceeded; execution not automatically retried")
                    if run.status == "running":
                        run.status = "needs_attention"
                    count += 1
            self._sync_runtime(run, now)
        self.session.flush()
        return count

    def pause(self, run_id: str, now: datetime) -> None:
        run, _, _ = self._locked(run_id)
        if run.status not in {"running", "paused"}:
            raise ConflictError("only a running workflow can be paused")
        run.status = "paused"
        capture_run_context(self.session, run.execution_id)

    def resume(self, run_id: str, now: datetime) -> None:
        run, graph, nodes = self._locked(run_id)
        if run.status != "paused":
            raise ConflictError("only a paused workflow can be resumed")
        run.status = "needs_attention" if any(node.status == "needs_attention" for node in nodes.values()) else "running"
        self._advance_locked(run, graph, nodes, db_time(now))
        self.session.flush()

    def approve(self, node_run_id: str, outputs: dict, now: datetime) -> None:
        run_id = self.session.scalar(select(NodeRun.run_id).where(NodeRun.id == node_run_id))
        if run_id is None:
            raise NotFoundError("node run not found")
        run, graph, nodes = self._locked(run_id)
        node = next(item for item in nodes.values() if item.id == node_run_id)
        spec = next(item for item in graph.nodes if item.id == node.node_id)
        if run.status in TERMINAL_RUNS or node.status != "waiting_approval":
            raise ConflictError("node is not awaiting approval")
        node.outputs_json = canonical_json(validated_ports(spec.outputs, outputs))
        node.status = "completed"
        self._advance_locked(run, graph, nodes, db_time(now))
        self.session.flush()
