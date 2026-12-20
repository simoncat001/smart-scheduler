"""Remove list entries while retaining immutable execution and message history."""
from sqlalchemy import exists, select

from app.models import Execution, Schedule, utcnow
from app.services.exceptions import ConflictError, NotFoundError
from app.workflows.persistence import insert_once
from app.workflows.models import (
    WorkflowDefinition, WorkflowVersion, WorkflowRun, NodeRun,
    WorkflowScheduleBinding, WorkflowListDeletion,
)

TERMINAL_RUNS = ('completed', 'failed', 'cancelled')
TERMINAL_NODES = ('completed', 'failed', 'cancelled', 'skipped')


def visible_entry(kind, identity):
    return ~exists(select(WorkflowListDeletion.entity_id).where(
        WorkflowListDeletion.kind == kind, WorkflowListDeletion.entity_id == identity,
        WorkflowListDeletion.deleted_at.is_not(None)))


def is_deleted(session, kind, identity, *, current=False):
    if current:
        # Materialize a live metadata row before locking it. A locking SELECT
        # for a missing MySQL key gap-locks unrelated entries and can deadlock
        # concurrent deletions when they subsequently insert their markers.
        values = {'kind': kind, 'entity_id': identity, 'deleted_at': None}
        insert_once(session, WorkflowListDeletion, values, conflict_columns=('kind', 'entity_id'))
    statement = select(WorkflowListDeletion.deleted_at).where(
        WorkflowListDeletion.kind == kind, WorkflowListDeletion.entity_id == identity)
    if current:
        statement = statement.with_for_update()
    return session.scalar(statement) is not None


class WorkflowListDeletionService:
    def __init__(self, session):
        self.session = session

    def _mark(self, kind, identity):
        row = self.session.get(WorkflowListDeletion, (kind, identity))
        row.deleted_at = utcnow()
        self.session.flush()

    def _require_closed(self, rows):
        if any(run.status not in TERMINAL_RUNS or execution.status == 'awaiting_feedback'
               for run, execution in rows):
            raise ConflictError('仍有运行中的实例，结束后才能删除')
        ids = [run.execution_id for run, _ in rows]
        unresolved = self.session.scalar(select(NodeRun.id).where(
            NodeRun.run_id.in_(ids), NodeRun.status.not_in(TERMINAL_NODES))
            .order_by(NodeRun.id).limit(1).with_for_update()) if ids else None
        if unresolved:
            raise ConflictError('实例仍有未结束的节点，暂不能删除')

    def run(self, workflow_id, run_id):
        # Use the engine's schedule → execution → run lock order.
        from app.workflows.engine import WorkflowEngine
        from app.workflows.runs import WorkflowRunService
        WorkflowRunService(self.session).definition(workflow_id)
        run = self.session.get(WorkflowRun, run_id)
        version = self.session.get(WorkflowVersion, run.workflow_version_id) if run else None
        if not version or version.definition_id != workflow_id:
            raise NotFoundError('workflow run not found')
        WorkflowEngine(self.session)._lock_execution(run_id)
        run = self.session.scalar(select(WorkflowRun).where(WorkflowRun.execution_id == run_id)
            .with_for_update().execution_options(populate_existing=True))
        if is_deleted(self.session, 'run', run_id, current=True):
            return
        execution = self.session.get(Execution, run_id)
        self._require_closed([(run, execution)])
        self._mark('run', run_id)

    def workflow(self, workflow_id, revision):
        definition = self.session.scalar(select(WorkflowDefinition).where(WorkflowDefinition.id == workflow_id)
            .with_for_update().execution_options(populate_existing=True))
        if definition is None:
            raise NotFoundError('workflow not found')
        if is_deleted(self.session, 'workflow', workflow_id, current=True):
            return
        if definition.revision != revision:
            raise ConflictError('流程已被修改，请刷新列表后再删除')
        # Binding and startup first lock this definition. Its immutable
        # ownership links can be read while acquiring each runtime parent in
        # the same schedule → execution → run order used by the engine.
        from app.workflows.ellipsometer_test import TEST_TARGET
        bound = self.session.scalar(select(WorkflowScheduleBinding.schedule_id)
            .join(WorkflowVersion, WorkflowVersion.id == WorkflowScheduleBinding.workflow_version_id)
            .join(Schedule, Schedule.id == WorkflowScheduleBinding.schedule_id)
            .where(WorkflowVersion.definition_id == workflow_id, Schedule.target != TEST_TARGET).limit(1))
        if bound:
            raise ConflictError('流程仍关联周期调度，请先解除关联后再删除')
        identities = self.session.execute(select(WorkflowRun.execution_id, Execution.schedule_id)
            .join(WorkflowVersion, WorkflowVersion.id == WorkflowRun.workflow_version_id)
            .join(Execution, Execution.id == WorkflowRun.execution_id)
            .where(WorkflowVersion.definition_id == workflow_id)
            .order_by(Execution.schedule_id, Execution.id)).all()
        from app.workflows.engine import WorkflowEngine
        engine = WorkflowEngine(self.session)
        rows = []
        for run_id, _ in identities:
            execution = engine._lock_execution(run_id)
            run = self.session.scalar(select(WorkflowRun).where(WorkflowRun.execution_id == run_id)
                .with_for_update().execution_options(populate_existing=True))
            rows.append((run, execution))
        self._require_closed(rows)
        self._mark('workflow', workflow_id)
