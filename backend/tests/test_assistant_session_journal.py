"""The same request/lease contract runs on SQLite and a dedicated PostgreSQL schema."""
import multiprocessing
import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from app.assistant_runtime.errors import StoreConflictError, StoreNotFoundError
from app.assistant_runtime.session_journal import requests
from app.assistant_runtime.storage import AssistantStore


@pytest.fixture(params=["sqlite", "postgresql"])
def store_url(tmp_path, request):
    if request.param == "sqlite":
        yield f"sqlite:///{tmp_path / 'sessions.db'}"
        return
    target = os.getenv("SMART_SCHEDULER_TEST_POSTGRES_URL")
    if not target:
        pytest.skip("requires dedicated PostgreSQL test URL")
    address = make_url(target)
    if address.drivername == "postgresql":
        address = address.set(drivername="postgresql+psycopg")
    engine = create_engine(address)
    name = "test_session_" + uuid4().hex
    with engine.begin() as db:
        db.exec_driver_sql(f"CREATE SCHEMA {name}")
    try:
        yield address.update_query_dict({"options": "-csearch_path=" + name}).render_as_string(hide_password=False)
    finally:
        with engine.begin() as db:
            db.exec_driver_sql(f"DROP SCHEMA {name} CASCADE")
        engine.dispose()


def _answer(t):
    t.tool_receipts = [{"tool": "get_run_evidence", "ok": True}]
    t.record_turn("当前状态", "待确认")
    return {"answer": "待确认", "evidence": ["n1"]}


def _unreachable(_):
    pytest.fail("accepted request must replay without invoking the model")


def test_replay_and_forgotten_initial_turn(store_url):
    a, b = AssistantStore(store_url), AssistantStore(store_url)
    args = dict(request={"question": "当前状态"}, request_id="request-1")
    first = a.run_turn("owner:a", invoke=_answer, **args)
    assert b.run_turn("owner:a", invoke=_unreachable, **args) == first
    sid = first["session_id"]
    assert b.history("owner:a", sid)["turns"] == [
        {"question": "当前状态", "answer": "待确认", "tool_receipts": first["tool_receipts"]}]
    with pytest.raises(StoreConflictError):
        b.run_turn("owner:a", sid, invoke=_unreachable, **args)
    with pytest.raises(StoreConflictError):
        a.run_turn("owner:a", request_id="request-1", request={"question": "different"}, invoke=_unreachable)
    independent = a.run_turn("owner:b", invoke=_answer, **args)
    assert independent["session_id"] != sid
    b.forget("owner:a", sid)
    with pytest.raises(StoreNotFoundError):
        a.run_turn("owner:a", invoke=_unreachable, **args)
    assert b.list_sessions("owner:a") == []
    a.close()
    b.close()


def _worker(url, sid, started, release, outcome):
    store = AssistantStore(url)

    def slow(turn):
        started.set()
        if not release.wait(30):
            raise TimeoutError("test timeout")
        return _answer(turn)

    try:
        store.run_turn("owner", sid, request_id="slow", request={"input": "read"}, invoke=slow)
        outcome.put("committed")
    except StoreConflictError:
        outcome.put("fenced")
    finally:
        store.close()


def test_two_processes_conflict_and_stale_worker_cannot_commit(store_url):
    store = AssistantStore(store_url)
    sid = store.run_turn("owner", request_id="first", request={}, invoke=_answer)["session_id"]
    mp = multiprocessing.get_context("spawn")
    started, release, outcome = mp.Event(), mp.Event(), mp.Queue()
    child = mp.Process(target=_worker, args=(store_url, sid, started, release, outcome))
    child.start()
    try:
        assert started.wait(25)
        for identity in ["slow", "different-id"]:
            with pytest.raises(StoreConflictError):
                store.run_turn("owner", sid, request_id=identity, request={"input": "read"}, invoke=_unreachable)
        # Expire the lease with a controlled database clock value; no wall-clock sleep.
        with store.engine.begin() as db:
            db.execute(requests.update().where(requests.c.scope == "owner", requests.c.request_id == "slow")
                       .values(lease_until=0))
        fresh = store.run_turn("owner", sid, request_id="slow", request={"input": "read"}, invoke=_answer)
        assert fresh["session_id"] == sid
    finally:
        release.set()
        child.join(25)
        if child.is_alive():
            child.kill()
            child.join()
    assert child.exitcode == 0 and outcome.get(timeout=3) == "fenced"
    assert len(store.history("owner", sid)["turns"]) == 2
    store.close()


def test_unaccepted_turn_does_not_leave_history_or_memory(store_url):
    store = AssistantStore(store_url)
    def rejected(turn):
        turn.remember("XRD rejected")
        _answer(turn)
        raise ValueError("host rejected validation")

    args = dict(scope="owner", request_id="invalid-then-valid", request={"question": "当前状态"})
    with pytest.raises(ValueError, match="host rejected"):
        store.run_turn(invoke=rejected, **args)
    assert store.list_sessions("owner") == [] and store.list_memories("owner") == []
    with pytest.raises(StoreConflictError):
        store.run_turn("owner", request_id="invalid-then-valid", request={"input": "changed"}, invoke=_unreachable)
    response = store.run_turn(invoke=_answer, **args)
    assert len(store.history("owner", response["session_id"])["turns"]) == 1
    store.close()
