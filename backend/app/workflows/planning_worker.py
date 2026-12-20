"""Advance already-running workflows whose resources or retry timers may now be ready."""
import asyncio
import logging

from sqlalchemy import select
from sqlalchemy.orm import sessionmaker

from app.models import Execution, Schedule, utcnow
from app.workflows.engine import WorkflowEngine
from app.workflows.models import NodeRun, WorkflowRun


logger = logging.getLogger(__name__)
_BATCH_SIZE = 32


class PlanningWorker:
    def __init__(self, database, settings):
        self.database = database
        self.enabled = settings.messaging_enabled
        self.topic_prefix = settings.kafka.topic_prefix
        self.interval = max(1, settings.scheduler_poll_interval_seconds)
        self._factory = database.session_factory
        self._cursor = None
        self._stop = asyncio.Event()
        self._runner = None

    def start(self):
        if self.enabled and self._runner is None:
            self._stop = asyncio.Event()
            self._runner = asyncio.create_task(self._loop())

    async def stop(self):
        self._stop.set()
        if self._runner is not None:
            await self._runner
            self._runner = None

    def _pending(self):
        statement = (
            select(NodeRun.run_id)
            .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
            .join(Execution, Execution.id == WorkflowRun.execution_id)
            .join(Schedule, Schedule.id == Execution.schedule_id)
            .where(NodeRun.status.in_(("waiting_resource", "retry_wait")),
                   WorkflowRun.status == "running", Schedule.status == "active")
            .distinct().order_by(NodeRun.run_id).limit(_BATCH_SIZE)
        )
        # Move past blocked and failed runs. Repeatedly reading page one can starve other devices.
        if self._cursor is not None:
            statement = statement.where(NodeRun.run_id > self._cursor)
        with self._factory() as session:
            ids = list(session.scalars(statement))
        self._cursor = ids[-1] if len(ids) == _BATCH_SIZE else None
        return ids

    def _advance(self, run_id):
        with self._factory.begin() as session:
            # The engine locks the schedule and run and rechecks readiness and admission.
            WorkflowEngine(session, self.topic_prefix).advance(run_id, utcnow())

    async def run_once(self):
        if not self.enabled or self._stop.is_set():
            return 0
        processed = 0
        for run_id in await asyncio.to_thread(self._pending):
            if self._stop.is_set():
                break
            try:
                await asyncio.to_thread(self._advance, run_id)
                processed += 1
            except Exception as error:
                logger.warning("Planning worker could not advance %s (%s)", run_id, type(error).__name__)
        return processed

    async def _loop(self):
        engine = None
        if self.database.engine.dialect.name in {"postgresql", "mysql"}:
            from app.workflows.embedded import bounded_engine

            engine = bounded_engine(self.database.engine)
            self._factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        try:
            while not self._stop.is_set():
                try:
                    await self.run_once()
                except Exception as error:
                    logger.warning("Planning worker poll failed (%s)", type(error).__name__)
                # A full page can consist entirely of occupied or offline resources.
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=self.interval)
                except TimeoutError:
                    pass
        finally:
            self._factory = self.database.session_factory
            if engine is not None:
                engine.dispose()
