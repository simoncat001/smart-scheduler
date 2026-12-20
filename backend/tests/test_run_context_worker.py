import asyncio
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest

from app.database import Database
from app.models import utcnow
from app.workflows.models import WorkflowRunContext
from app.workflows.run_context_worker import ContextWorker
from workflow_fixtures import make_execution


@pytest.fixture
def db(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'contexts.db'}")
    database.create_schema()
    yield database
    database.dispose()


def add_context(db, **fields):
    with db.session_factory.begin() as session:
        execution, _ = make_execution(session)
        fields.setdefault("facts_json", json.dumps({"run_id": execution.id, "status": "running"}))
        session.add(WorkflowRunContext(run_id=execution.id, **fields))
        return execution.id


def settings(base_url="", model="", path=None):
    return SimpleNamespace(assistant_base_url=base_url, assistant_model=model, assistant_api_key=None,
                           assistant_database_url=None, assistant_settings_path=path)


def worker(db):
    return ContextWorker(db, settings("https://model.invalid", "mock"))


def use_model(monkeypatch, generate):
    monkeypatch.setattr("app.workflows.run_context_worker.AssistantModel.generate_json_async", generate)


def test_workers_deduplicate_inflight_and_discard_superseded_response(db, monkeypatch):
    run_id = add_context(db, revision=2, summary="Earlier summary", summary_revision=1)

    async def scenario():
        entered, resume = asyncio.Event(), asyncio.Event()

        async def generate(_self, _system, _prompt, evidence):
            assert evidence["status"] == "running"
            entered.set()
            await resume.wait()
            return {"summary": "Superseded"}

        use_model(monkeypatch, generate)
        first, second = worker(db), worker(db)
        pending = asyncio.create_task(first.run_once())
        await asyncio.wait_for(entered.wait(), 3)
        assert not await second.run_once()
        with db.session_factory.begin() as session:
            row = session.get(WorkflowRunContext, run_id)
            row.facts_json = json.dumps({"status": "completed"})
            row.revision += 1
            row.claim_token, row.attempts, row.next_attempt_at = None, 0, utcnow()
        resume.set()
        assert await pending
        with db.session() as session:
            row = session.get(WorkflowRunContext, run_id)
            assert (row.summary, row.summary_revision) == ("Earlier summary", 1)

        async def current(_self, _system, _prompt, evidence):
            assert evidence["status"] == "completed"
            return {"summary": "Completed"}

        use_model(monkeypatch, current)
        assert await second.run_once()
        assert not await first.run_once()

    asyncio.run(scenario())
    with db.session() as session:
        row = session.get(WorkflowRunContext, run_id)
        assert (row.summary, row.summary_revision) == ("Completed", 3)


def test_expired_worker_cannot_overwrite_replacement_same_revision(db, monkeypatch):
    run_id = add_context(db)

    async def scenario():
        entered, resume = asyncio.Event(), asyncio.Event()

        async def slow(_self, _system, _prompt, _evidence):
            entered.set()
            await resume.wait()
            return {"summary": "From expired worker"}

        use_model(monkeypatch, slow)
        pending = asyncio.create_task(worker(db).run_once())
        await asyncio.wait_for(entered.wait(), 3)
        with db.session_factory.begin() as session:
            session.get(WorkflowRunContext, run_id).next_attempt_at = utcnow() - timedelta(seconds=1)

        async def replacement(_self, _system, _prompt, _evidence):
            return {"summary": "Recovered"}

        use_model(monkeypatch, replacement)
        assert await worker(db).run_once()
        resume.set()
        assert await pending

    asyncio.run(scenario())
    with db.session() as session:
        row = session.get(WorkflowRunContext, run_id)
        assert (row.summary, row.summary_revision, row.claim_token) == ("Recovered", 1, None)


def test_bad_output_persistently_retries_with_backoff_and_other_runs_make_progress(db, monkeypatch):
    first = add_context(db)
    second = add_context(db)

    async def generate(_self, _system, _prompt, evidence):
        return {"summary": "  " if evidence["run_id"] == first else "Other run"}

    use_model(monkeypatch, generate)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        row = session.get(WorkflowRunContext, first)
        assert row.summary is None and row.attempts == 1 and row.next_attempt_at > utcnow()
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        assert session.get(WorkflowRunContext, second).summary == "Other run"
    assert not asyncio.run(worker(db).run_once())
    for _ in range(2):
        with db.session_factory.begin() as session:
            session.get(WorkflowRunContext, first).next_attempt_at = utcnow()
        assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        row = session.get(WorkflowRunContext, first)
        assert (row.attempts, row.next_attempt_at, row.summary) == (3, None, None)


def test_worker_automatically_summarizes_after_configuration_becomes_available(db, monkeypatch, tmp_path):
    settings_file = tmp_path / "settings.json"
    run_id = add_context(db)
    instance = ContextWorker(db, settings(path=settings_file))

    async def generate(self, _system, _prompt, _evidence):
        assert self.settings.model == "updated"
        return {"summary": "Automatic update"}

    use_model(monkeypatch, generate)

    async def scenario():
        assert not await instance.run_once()
        settings_file.write_text(json.dumps({"base_url": "https://model.invalid", "model": "updated"}))
        settings_file.chmod(0o600)
        instance.start()
        try:
            async with asyncio.timeout(4):
                while True:
                    with db.session() as session:
                        if session.get(WorkflowRunContext, run_id).summary == "Automatic update":
                            break
                    await asyncio.sleep(.01)
        finally:
            await instance.stop()

    asyncio.run(scenario())


def test_model_reads_bounded_facts_and_keeps_counts_for_samples(db, monkeypatch):
    nodes = [{"node_id": f"node-{n}", "status": "running", "attempt": 1, "raw": "OMIT-ME"} for n in range(256)]
    nodes[0]["progress"] = 0.375
    nodes[1]["progress"] = "OMIT-ME"
    packets = [{"id": str(n), "instrument_code": "长" * 200, "source": "material", "payload": "OMIT-ME"}
               for n in range(120)]
    facts = {"nodes": nodes, "node_count": 256, "packages": packets, "package_count": 120,
             "previous_round": {"status": "completed", "summary": "Previous round", "package_count": 1,
                                "packages": [{"id": "prior", "payload": "OMIT-ME"}]}, "path": "OMIT-ME"}
    run_id = add_context(db, facts_json=json.dumps(facts))

    async def generate(_self, _system, _prompt, evidence):
        encoded = json.dumps(evidence, ensure_ascii=False)
        assert len(encoded.encode("utf-8")) < 64 * 1024 and "OMIT-ME" not in encoded
        assert evidence["nodes_sampled"] and 0 < len(evidence["nodes"]) < evidence["node_count"] == 256
        assert evidence["nodes"][0]["progress"] == 0.375
        assert evidence["packages_sampled"] and 0 < len(evidence["packages"]) < evidence["package_count"] == 120
        assert evidence["previous_round"]["summary"] == "Previous round"
        assert evidence["previous_round"]["packages"] == [{"id": "prior"}]
        assert evidence["node_status_counts"] == {"running": 256}
        return {"summary": "Snapshot processed"}

    use_model(monkeypatch, generate)
    assert asyncio.run(worker(db).run_once())
    with db.session() as session:
        assert session.get(WorkflowRunContext, run_id).summary == "Snapshot processed"


def test_shutdown_releases_cancelled_claim_so_new_process_can_resume(db, monkeypatch):
    run_id = add_context(db)

    async def scenario():
        entered = asyncio.Event()

        async def slow(_self, _system, _prompt, _evidence):
            entered.set()
            await asyncio.Event().wait()

        use_model(monkeypatch, slow)
        instance = worker(db)
        instance.start()
        await asyncio.wait_for(entered.wait(), 3)
        await asyncio.wait_for(instance.stop(), 3)
        with db.session() as session:
            row = session.get(WorkflowRunContext, run_id)
            assert row.claim_token is None and row.attempts == 0 and row.next_attempt_at <= utcnow()

    asyncio.run(scenario())
