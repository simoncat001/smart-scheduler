"""Explicit platform termination; immutable commands and equipment history remain."""
import hashlib
import json
from datetime import timedelta

from sqlalchemy import select

from app.models import Execution, Schedule
from app.services.exceptions import ConflictError, DomainError, NotFoundError
from app.workflows.definitions import canonical_json
from app.workflows.engine import WorkflowEngine, db_time
from app.workflows.list_deletion import TERMINAL_NODES, TERMINAL_RUNS, WorkflowListDeletionService, is_deleted
from app.workflows.messaging import MessagingService
from app.workflows.models import WorkflowRun, WorkflowVersion, NodeAttempt, MessageOutbox
from app.workflows.runs import WorkflowRunService


class WorkflowTerminationService:
    def __init__(self, session, topic_prefix='scheduler'):
        self.session = session
        self.engine = WorkflowEngine(session, topic_prefix)
        self.messages = MessagingService(session, topic_prefix)

    def _state(self, workflow_id, run_id):
        WorkflowRunService(self.session).definition(workflow_id)
        run = self.session.get(WorkflowRun, run_id)
        version = self.session.get(WorkflowVersion, run.workflow_version_id) if run else None
        if not version or version.definition_id != workflow_id or is_deleted(self.session, 'run', run_id):
            raise NotFoundError('workflow run not found')
        run, _, nodes = self.engine._locked(run_id)
        attempts = list(self.session.scalars(select(NodeAttempt).where(
            NodeAttempt.node_run_id.in_([node.id for node in nodes.values()]))
            .order_by(NodeAttempt.id).with_for_update().execution_options(populate_existing=True)))
        # Node-run keys are unique across instances. Only command topics belong
        # here; events and the shared dead-letter queue must never be purged.
        prefix = self.engine.topic_prefix
        outbox = list(self.session.scalars(select(MessageOutbox).where(
            MessageOutbox.message_key.in_([node.id for node in nodes.values()]),
            (MessageOutbox.topic.startswith(prefix + '.commands.', autoescape=True)) |
            MessageOutbox.topic.in_([prefix + '.model.commands', prefix + '.parse.commands']))
            .order_by(MessageOutbox.message_id).with_for_update().execution_options(populate_existing=True)))
        execution = self.session.get(Execution, run_id)
        if (run.status in TERMINAL_RUNS and execution.status != 'awaiting_feedback'
                and all(node.status in TERMINAL_NODES for node in nodes.values())):
            raise ConflictError('实例已结束，请直接使用删除操作')
        return run, list(nodes.values()), attempts, outbox

    def _preview(self, workflow_id, run, nodes, attempts, outbox):
        execution = self.session.get(Execution, run.execution_id)
        state = {'workflow_id': workflow_id, 'run_id': run.execution_id, 'status': run.status,
                 'execution_status': execution.status,
                 'nodes': [(n.id, n.status, n.attempt) for n in nodes],
                 'attempts': [(a.id, a.status, a.command_id, bool(a.accepted_at), bool(a.started_at)) for a in attempts],
                 'outbox': [(o.message_id, o.status, o.attempts, o.lease_owner) for o in outbox]}
        pending = sum(o.status == 'pending' for o in outbox)
        sent = sum(o.status == 'sent' for o in outbox)
        uncertain = sum(o.status == 'publishing' or (o.status in {'pending', 'expired'} and o.attempts > 0) for o in outbox)
        active = any((a.accepted_at or a.started_at or a.status in {'accepted', 'running', 'collecting', 'cancel_requested'})
                     and json.loads(a.command_json).get('adapter_id') != 'inference_analysis' for a in attempts)
        return {'workflow_id': workflow_id, 'run_id': run.execution_id, 'status': run.status,
                'pending_command_count': pending, 'sent_command_count': sent,
                'delivery_uncertain_count': uncertain,
                'requires_acknowledgement': bool(sent or uncertain or active),
                'confirmation_token': hashlib.sha256(canonical_json(state).encode()).hexdigest()}

    def preview(self, workflow_id, run_id):
        return self._preview(workflow_id, *self._state(workflow_id, run_id))

    def terminate(self, workflow_id, run_id, request, now):
        now = db_time(now)
        body = {'workflow_id': workflow_id, 'run_id': run_id, 'request': request.model_dump(mode='json')}
        encoded = canonical_json(body)
        digest = hashlib.sha256(encoded.encode()).hexdigest()
        receipt, fresh = self.messages._reserve('workflow-terminate', request.request_id, digest, encoded, now)
        if not fresh:
            if receipt.digest != digest:
                raise ConflictError('请求标识已用于另一项清理操作，请刷新后重试')
            return json.loads(receipt.envelope_json)['result']
        run, nodes, attempts, outbox = self._state(workflow_id, run_id)
        view = self._preview(workflow_id, run, nodes, attempts, outbox)
        if request.confirmation_token != view['confirmation_token']:
            raise ConflictError('实例或消息状态已变化，请重新查看清理影响并确认')
        if view['requires_acknowledgement'] and not request.acknowledge_dispatched:
            raise DomainError('请确认：已发出或发送中的命令可能已到达设备，平台清理不能确认设备停止')
        execution = self.session.get(Execution, run_id)
        schedule = self.session.get(Schedule, execution.schedule_id)
        # A periodic schedule may contain other instances: pause only the
        # private single-run schedule, never an unrelated recurring workflow.
        if json.loads(execution.dispatch_payload).get('single_run') is True:
            schedule.status = 'paused'
        if execution.status == 'awaiting_feedback':
            execution.status, execution.closed_at = 'failure', now
            execution.note = '用户终止平台实例并清理待发命令；未确认设备实际停止'
            schedule.awaiting_feedback, schedule.feedback_deadline_at = False, None
            # A workflow-owned round keeps its original due date while running.
            # Do not replace an explicitly terminated instance on the very next tick.
            if schedule.status == 'active':
                schedule.next_run_at = max(schedule.next_run_at, now + timedelta(seconds=schedule.base_interval_seconds))
        run.status = 'cancelled'
        for node in nodes:
            if node.status not in TERMINAL_NODES:
                node.status, node.error = 'cancelled', '用户终止平台实例；设备停止状态需单独核实'
        for attempt in attempts:
            if attempt.status not in TERMINAL_NODES:
                attempt.status, attempt.completed_at = 'cancelled', now
                attempt.error = '用户终止平台实例；设备停止状态需单独核实'
                attempt.delivery_deadline_at = attempt.acceptance_deadline_at = None
                attempt.execution_deadline_at = attempt.validation_deadline_at = None
        expired = 0
        for command in outbox:
            if command.status in {'pending', 'publishing'}:
                command.status, command.lease_owner, command.leased_until = 'expired', None, None
                command.last_error = '用户终止平台实例；停止后续发送'
                expired += 1
        self.engine._sync_runtime(run, now)
        WorkflowListDeletionService(self.session).run(workflow_id, run_id)
        result = {'workflow_id': workflow_id, 'run_id': run_id, 'status': 'cancelled', 'hidden': True,
                  'pending_expired': expired, 'sent_command_count': view['sent_command_count'],
                  'delivery_uncertain_count': view['delivery_uncertain_count'], 'equipment_stop_confirmed': False}
        receipt.status, receipt.envelope_json = 'applied', canonical_json(dict(body, result=result))
        self.session.flush()
        return result
