"""Workflow-owned, immutable one-shot instances; callers own the transaction."""
from datetime import timezone
import hashlib
import json
from uuid import uuid4

from sqlalchemy import Integer, exists, func, select
from sqlalchemy.orm import defer

from app.models import Execution, Schedule
from app.services.exceptions import ConflictError, NotFoundError
from app.workflows.definitions import DefinitionService, canonical_json, validate_graph
from app.workflows.engine import WorkflowEngine, db_time
from app.workflows.messaging import MessagingService
from app.workflows.list_deletion import visible_entry, TERMINAL_RUNS, TERMINAL_NODES
from app.workflows.models import WorkflowDefinition, WorkflowVersion, WorkflowRun, NodeRun
from app.workflows.parameters import resolve_runtime_params
from app.workflows.projection import workflow_runtime_read
from app.workflows.schemas import DraftGraph


def utc_iso(value):
    return value.replace(tzinfo=timezone.utc).isoformat() if value else None


class WorkflowRunService:
    def __init__(self, session, topic_prefix='scheduler'):
        self.session, self.topic_prefix = session, topic_prefix

    def definition(self, workflow_id):
        row = self.session.scalar(
            select(WorkflowDefinition).options(defer(WorkflowDefinition.draft_graph_json))
            .where(WorkflowDefinition.id == workflow_id, visible_entry("workflow", WorkflowDefinition.id))
        )
        if row is None:
            raise NotFoundError('workflow not found')
        return row

    def read(self, workflow_id, run_id):
        self.definition(workflow_id)
        return workflow_runtime_read(self.session, run_id, workflow_id=workflow_id)

    def list(self, workflow_id, limit=100, offset=0):
        self.definition(workflow_id)
        rows = self.session.execute(
            select(WorkflowRun.execution_id, WorkflowRun.status, Execution.status.label("execution_status"),
                   Execution.dispatched_at, Execution.closed_at)
            .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
            .join(Execution, Execution.id == WorkflowRun.execution_id)
            .where(WorkflowVersion.definition_id == workflow_id, visible_entry("run", WorkflowRun.execution_id))
            .order_by(Execution.dispatched_at.desc(), Execution.id).offset(offset).limit(limit)
        ).all()
        if not rows:
            return []
        counts = {run_id: (total, done, unresolved) for run_id, total, done, unresolved in self.session.execute(
            select(NodeRun.run_id, func.count(), func.sum(
                NodeRun.status.in_(['completed', 'skipped']).cast(Integer)),
                func.sum(NodeRun.status.not_in(TERMINAL_NODES).cast(Integer)))
            .where(NodeRun.run_id.in_([row.execution_id for row in rows])).group_by(NodeRun.run_id))}
        result = []
        for row in rows:
            total, completed, unresolved = counts.get(row.execution_id, (0, 0, 0))
            result.append({
                'run_id': row.execution_id, 'workflow_id': workflow_id, 'status': row.status,
                'started_at': utc_iso(row.dispatched_at), 'finished_at': utc_iso(row.closed_at),
                'total_nodes': total, 'completed_nodes': completed or 0,
                'can_delete': row.status in TERMINAL_RUNS and row.execution_status != 'awaiting_feedback'
                              and not unresolved,
            })
        return result

    def start(self, workflow_id, revision, request_id, now, *, node_runtime_params=None):
        now = db_time(now)
        request = {'workflow_id': workflow_id, 'revision': revision, 'node_runtime_params': node_runtime_params or {}}
        canonical = canonical_json(request)
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        row, fresh = MessagingService(self.session, self.topic_prefix)._reserve(
            'workflow-run-start', request_id, digest, canonical, now)
        if not fresh:
            if row.digest != digest or row.status != 'applied':
                raise ConflictError('运行请求已被其他内容使用，或尚未完成确认')
            result = json.loads(row.envelope_json)['result']
            return {**result, 'runtime': self.read(workflow_id, result['run_id'])}
        definitions = DefinitionService(self.session)
        draft = definitions._lock_definition(workflow_id, revision)
        graph = DraftGraph.model_validate_json(draft.draft_graph_json)
        validate_graph(graph)
        resolved_params = resolve_runtime_params(graph, request['node_runtime_params'])
        version = self.session.scalar(select(WorkflowVersion).where(
            WorkflowVersion.definition_id == workflow_id).order_by(WorkflowVersion.version.desc()).limit(1))
        if version is None or version.graph_json != draft.draft_graph_json:
            version = definitions.publish(workflow_id, revision)
        marker = {'single_run': True, 'workflow_id': workflow_id, 'node_runtime_params': request['node_runtime_params']}
        nodes = {node.id: node for node in graph.nodes}
        if (set(nodes) == {'experiment', 'parse'} and
                nodes['experiment'].config.get('instrument_code') == 'ellipsometer' and
                nodes['parse'].config.get('parser_id') == 'ellipsometer'):
            from app.workflows.ellipsometer_test import edited_test_graph
            from app.workflows.compact import WIRE_PROTOCOL
            edited_test_graph(nodes['experiment'].executor.gateway_id, nodes['parse'].executor.gateway_id,
                              graph.model_dump(mode='json', by_alias=True))
            marker.update(test_flow='ellipsometer', wire_protocol=WIRE_PROTOCOL)
        elif graph.messaging_version == 2 and all(
                node.type in {'instrument_task', 'data_parse'} and
                node.completion_policy == 'collection' and
                node.executor is not None and node.executor.adapter_id == 'kafka_gateway' and
                not (node.config.keys() & node.inputs.keys()) and
                not ({'sample_id', 'experiment_batch_id'} & (node.config.keys() | node.inputs.keys())) and
                not (resolved_params.get(node.id) and 'runtime_params' in (node.config.keys() | node.inputs.keys()))
                for node in graph.nodes):
            # Ordinary experiment flows use the same compact receiver contract.
            # Keep conflicting parameter namespaces in their original envelope.
            # Freeze the choice on this run; existing attempts keep their format.
            from app.workflows.compact import WIRE_PROTOCOL

            marker['wire_protocol'] = WIRE_PROTOCOL
        # Reuse the reserved one-shot target so scheduler ticks and manual legacy
        # triggers cannot accidentally dispatch a second round of this instance.
        from app.workflows.ellipsometer_test import TEST_TARGET
        schedule = Schedule(name=draft.name, target=TEST_TARGET, status='active', payload=canonical_json(marker),
            next_run_at=now, base_interval_seconds=3600, min_interval_seconds=3600, max_interval_seconds=3600,
            retry_delay_seconds=30, feedback_timeout_seconds=3600, max_consecutive_failures=1,
            created_at=now, updated_at=now)
        self.session.add(schedule)
        self.session.flush()
        definitions.bind(schedule.id, version.id)
        run_id = str(uuid4())
        prefix = 'ELLIP' if marker.get('test_flow') else 'WF'
        context = {**marker, 'workflow_version_id': version.id, 'run_id': run_id, 'experiment_round_index': 1,
                   'experiment_batch_id': f'{prefix}-{run_id}-R01', 'sample_id': f'{prefix}-{run_id}', 'task_id': schedule.id}
        execution = Execution(id=run_id, schedule_id=schedule.id, scheduled_for=now, dispatched_at=now,
                              dispatch_payload=canonical_json(context), status='awaiting_feedback')
        self.session.add(execution)
        self.session.flush()
        schedule.last_dispatched_at = now
        WorkflowEngine(self.session, self.topic_prefix).start(execution, version, now)
        result = {'workflow_id': workflow_id, 'run_id': run_id, 'workflow_version_id': version.id}
        row.status, row.envelope_json = 'applied', canonical_json({'request': request, 'result': result})
        self.session.flush()
        return {**result, 'runtime': self.read(workflow_id, run_id)}


def workflow_summaries(session, definitions):
    ids = [row.id for row in definitions]
    stats = {workflow_id: (count, running, last) for workflow_id, count, running, last in session.execute(
        select(WorkflowVersion.definition_id, func.count(), func.sum(
            ((WorkflowRun.status.not_in(TERMINAL_RUNS)) | (Execution.status == 'awaiting_feedback') |
             exists(select(NodeRun.id).where(NodeRun.run_id == WorkflowRun.execution_id, NodeRun.status.not_in(TERMINAL_NODES)))).cast(Integer)),
            func.max(Execution.dispatched_at)).join(WorkflowRun, WorkflowRun.workflow_version_id == WorkflowVersion.id)
        .join(Execution, Execution.id == WorkflowRun.execution_id)
        .where(WorkflowVersion.definition_id.in_(ids), visible_entry('run', WorkflowRun.execution_id)).group_by(WorkflowVersion.definition_id))} if ids else {}
    from app.workflows.ellipsometer_test import TEST_TARGET
    from app.workflows.models import WorkflowScheduleBinding
    bound = set(session.scalars(select(WorkflowVersion.definition_id)
        .join(WorkflowScheduleBinding, WorkflowScheduleBinding.workflow_version_id == WorkflowVersion.id)
        .join(Schedule, Schedule.id == WorkflowScheduleBinding.schedule_id)
        .where(WorkflowVersion.definition_id.in_(ids), Schedule.target != TEST_TARGET))) if ids else set()
    return [{'id': row.id, 'name': row.name, 'revision': row.revision,
             'can_delete': not stats.get(row.id, (0,0,None))[1] and row.id not in bound,
             'delete_block_reason': '仍有关联的周期调度' if row.id in bound else '仍有运行中的实例' if stats.get(row.id, (0,0,None))[1] else '',
             'node_count': len(json.loads(row.draft_graph_json)['nodes']),
             'run_count': stats.get(row.id, (0,0,None))[0], 'running_count': stats.get(row.id, (0,0,None))[1] or 0,
             'last_run_at': utc_iso(stats.get(row.id, (0,0,None))[2]),
             'updated_at': utc_iso(row.updated_at)} for row in definitions]
