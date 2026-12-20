"""Deadline reconciliation independent of automatic dispatch and broker readiness."""
import threading
import time

from sqlalchemy.orm import sessionmaker

from app.models import utcnow
from app.workflows.engine import WorkflowEngine


class WorkflowTimeoutMonitor:
    def __init__(self, database, *, enabled, topic_prefix='scheduler',
                 poll_interval_seconds=2, clock=utcnow):
        self.database, self.enabled = database, enabled
        self.topic_prefix, self.interval, self.clock = topic_prefix, poll_interval_seconds, clock
        self._stop = threading.Event()
        self._guard = threading.Lock()
        self._thread = None
        self._engine = None
        self._last_tick = None
        self._snapshot = {'enabled': enabled, 'state': 'starting' if enabled else 'disabled',
                          'last_cycle_at': None, 'error': None}

    def _update(self, **values):
        with self._guard:
            self._snapshot.update(values)

    def health(self):
        with self._guard:
            result = dict(self._snapshot)
            if result['state'] == 'running' and self._last_tick is not None:
                if time.monotonic() - self._last_tick > max(30, self.interval * 3):
                    result['state'] = 'stale'
            return result

    def start(self):
        if not self.enabled or self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name='workflow-timeouts', daemon=True)
        self._thread.start()

    def _run(self):
        factory = self.database.session_factory
        try:
            if self.database.engine.dialect.name in {'postgresql', 'mysql'}:
                from app.workflows.embedded import bounded_engine
                self._engine = bounded_engine(self.database.engine)
                factory = sessionmaker(bind=self._engine, expire_on_commit=False)
            while not self._stop.is_set():
                try:
                    now = self.clock()
                    with factory.begin() as session:
                        # Deliberately never advance a node or tick a schedule here.
                        WorkflowEngine(session, self.topic_prefix).expire(now)
                    with self._guard:
                        self._last_tick = time.monotonic()
                        self._snapshot.update(state='running', last_cycle_at=now.isoformat(), error=None)
                except Exception:
                    self._update(state='error', error='超时检查暂不可用，正在重试')
                self._stop.wait(self.interval)
        finally:
            if self._engine is not None:
                self._engine.dispose()
            self._update(state='stopped')

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=20)
            if self._thread.is_alive():
                self._update(state='stopping')
