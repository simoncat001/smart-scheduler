from __future__ import annotations

from datetime import datetime, timedelta
import json
from pathlib import Path

from fastapi.testclient import TestClient
import numpy as np
import pytest
from sqlalchemy import select

from app.config import Settings
from app.database import Database
from app.enums import ScheduleStatus
from app.main import create_app
from app.materials import extract_predicted_composition
from app.models import CampaignScheduleLink, ModelInferenceRun, RecommendationRecord, Schedule, utcnow
from app.schemas import (
    DataPackageCreate,
    FeedbackCreate,
    InstrumentUploadCreate,
    ScheduleCreate,
    ScheduleUpdate,
)
from app.services.acquisition import InstrumentUploadService
from app.services.closed_loop import ClosedLoopService
from app.services.feedback import FeedbackService
from app.services.manage_db_client import ManageDbClient, ManageDbRecord
from app.services.manage_db_raw_parser import ManageDbRawParser
from app.services.scheduler import SchedulerService


@pytest.fixture()
def database(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'test.db'}")
    database.create_schema()
    yield database
    database.dispose()


@pytest.fixture()
def session(database):
    with database.session_factory() as session:
        yield session


def test_success_feedback_updates_health_and_releases_closed_loop(session):
    service = SchedulerService(session)
    now = utcnow()
    schedule = service.create_schedule(
        ScheduleCreate(
            name="demo",
            target="etl/demo",
            base_interval_seconds=60,
            min_interval_seconds=10,
            max_interval_seconds=300,
            retry_delay_seconds=10,
            feedback_timeout_seconds=30,
            priority=5,
        ),
        now=now,
    )

    executions, timed_out = service.dispatch_due_schedules(now=now)
    assert timed_out == 0
    assert len(executions) == 1
    execution = executions[0]
    assert execution.status == "awaiting_feedback"

    FeedbackService(session).submit_feedback(
        execution.id,
        FeedbackCreate(
            outcome="success",
            quality_score=0.95,
            latency_ms=1500,
            observation={"metric_name": "c/a ratio", "metric_value": "4.99"},
            note="healthy run",
        ),
        now=now + timedelta(seconds=5),
    )

    session.refresh(schedule)
    session.refresh(execution)

    assert execution.status == "success"
    assert schedule.awaiting_feedback is False
    assert schedule.consecutive_failures == 0
    assert schedule.health_score > 0.5
    assert schedule.next_run_at > now + timedelta(seconds=60)
    assert execution.feedback_observation == '{"metric_name":"c/a ratio","metric_value":"4.99"}'


def test_failure_feedback_shortens_retry_window_and_raises_priority(session):
    service = SchedulerService(session)
    now = utcnow()
    schedule = service.create_schedule(
        ScheduleCreate(
            name="retryable",
            target="worker/retryable",
            base_interval_seconds=120,
            min_interval_seconds=5,
            max_interval_seconds=300,
            retry_delay_seconds=10,
            feedback_timeout_seconds=20,
            priority=4,
        ),
        now=now,
    )

    execution = service.dispatch_due_schedules(now=now)[0][0]
    FeedbackService(session).submit_feedback(
        execution.id,
        FeedbackCreate(outcome="failure", quality_score=0.1, latency_ms=2500),
        now=now + timedelta(seconds=2),
    )

    session.refresh(schedule)
    assert schedule.consecutive_failures == 1
    assert schedule.dynamic_priority > schedule.priority

    retry_window = schedule.next_run_at - (now + timedelta(seconds=2))
    assert retry_window.total_seconds() == 10


def test_tick_auto_closes_timeout_and_pauses_after_threshold(session):
    from app.workflows.run_context import read_run_context

    service = SchedulerService(session)
    now = utcnow()
    schedule = service.create_schedule(
        ScheduleCreate(
            name="timeout-sensitive",
            target="alerts/check",
            base_interval_seconds=30,
            min_interval_seconds=1,
            max_interval_seconds=120,
            retry_delay_seconds=1,
            feedback_timeout_seconds=5,
            max_consecutive_failures=1,
            priority=6,
        ),
        now=now,
    )

    dispatched, _ = service.dispatch_due_schedules(now=now)
    executions, timed_out = service.dispatch_due_schedules(now=now + timedelta(seconds=6))

    session.refresh(schedule)
    assert executions == []
    assert timed_out == 1
    assert schedule.status == "paused"
    assert schedule.awaiting_feedback is False
    assert read_run_context(session, dispatched[0].id)["execution_status"] == "timeout"


def test_api_smoke_flow(database):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        created = client.post(
            "/api/v1/schedules",
            json={
                "name": "api-flow",
                "target": "api/task",
                "base_interval_seconds": 30,
                "min_interval_seconds": 5,
                "max_interval_seconds": 120,
            },
        )
        assert created.status_code == 200
        schedule = created.json()

        tick = client.post("/api/v1/engine/tick")
        assert tick.status_code == 200
        body = tick.json()
        assert body["dispatched_count"] == 1

        execution_id = body["executions"][0]["id"]
        feedback = client.post(
            f"/api/v1/executions/{execution_id}/feedback",
            json={
                "outcome": "success",
                "quality_score": 0.9,
                "latency_ms": 900,
                "observation": {
                    "metric_name": "capacity_retention",
                    "metric_value": "93.2",
                    "metric_unit": "%",
                },
            },
        )
        assert feedback.status_code == 200
        assert feedback.json()["feedback_observation"]["metric_name"] == "capacity_retention"

        fetched = client.get(f"/api/v1/schedules/{schedule['id']}")
        assert fetched.status_code == 200
        assert fetched.json()["awaiting_feedback"] is False


def test_root_serves_ui_entry_or_build_hint(database):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        response = client.get("/")
        assert response.status_code == 200
        assert "Smart Scheduler UI" in response.text
        assert "/assets/" in response.text or "前端构建产物尚未生成" in response.text


def test_ui_caches_only_versioned_bundles(tmp_path, monkeypatch):
    index = tmp_path / "index.html"
    index.write_text("<html></html>")
    assets = tmp_path / "assets"
    assets.mkdir()
    monkeypatch.setattr("app.main.UI_INDEX_FILE", index)
    monkeypatch.setattr("app.main.UI_ASSETS_DIR", assets)
    for name in ("workflow-node-P9_aB-z0.js", "index-AbCd8765.css", "config.js"):
        (assets / name).write_text("/* test */")

    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'ui.db'}", scheduler_enabled=False))
    with TestClient(app) as client:
        for path in ("/", "/assets/config.js"):
            assert client.get(path).headers["cache-control"] == "no-cache"
        for name in ("workflow-node-P9_aB-z0.js", "index-AbCd8765.css"):
            response = client.get(f"/assets/{name}")
            assert response.status_code == 200
            assert response.headers["cache-control"] == "max-age=31536000, immutable"
        assert client.get("/assets/missing-AbCd8765.js").status_code == 404


def test_local_model_endpoints_are_removed(database):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        assert client.get("/api/v1/recommendations").status_code == 404
        assert client.get("/api/v1/mat-model/space").status_code == 404


def test_tizrnbv_schedule_normalizes_workflow_payload(session):
    service = SchedulerService(session)
    schedule = service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-loop",
            target="materials/sputter-cluster-01",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "sample_batch": "TZNV-0320-A",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
                "target_hardness_gpa": 13.5,
            },
        )
    )

    payload = schedule_to_dict(schedule.payload)
    assert payload["workflow_kind"] == "tizrnbv_hardness_loop"
    assert payload["workflow_steps"][0]["code"] == "magnetron_sputtering"
    assert payload["workflow_steps"][-1]["code"] == "nanoindentation"
    assert extract_predicted_composition(payload) == {
        "ti_at": 25.0,
        "zr_at": 25.0,
        "nb_at": 30.0,
        "v_at": 20.0,
    }

    execution = service.dispatch_due_schedules(now=utcnow())[0][0]
    dispatch_payload = execution.dispatch_payload
    dispatch_data = schedule_to_dict(dispatch_payload)
    assert dispatch_data["experiment_round_index"] == 1
    assert dispatch_data["experiment_batch_id"] == "TZNV-0320-A-R01"
    assert dispatch_data["workflow_run"]["current_step"] == "xrd"
    assert dispatch_data["workflow_run"]["steps"][0]["status"] == "completed"
    assert dispatch_data["workflow_run"]["steps"][1]["status"] == "current"


def test_closed_loop_campaign_is_created_with_schedule(session):
    service = SchedulerService(session)
    schedule = service.create_schedule(
        ScheduleCreate(
            name="closed-loop-context",
            target="materials/sputter-cluster-ctx",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "sample_batch": "TZNV-CTX-01",
                "objective": "maximize hardness while keeping bcc phase",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
            },
        )
    )

    payload = schedule_to_dict(schedule.payload)
    campaigns = ClosedLoopService(session).list_campaigns(limit=10)

    assert payload["task_id"] == schedule.id
    assert payload["campaign_id"]
    assert len(campaigns) == 1
    assert campaigns[0].id == payload["campaign_id"]
    assert campaigns[0].name == "TZNV-CTX-01"


def test_dispatch_legacy_schedule_without_campaign_link_creates_single_link(session):
    now = utcnow()
    legacy_payload = {
        "sample_batch": "TZNV-LEGACY-01",
        "workflow_kind": "tizrnbv_hardness_loop",
        "target_hardness_gpa": 13.5,
    }
    schedule = Schedule(
        name="legacy-without-link",
        description="",
        target="materials/sputter-cluster-legacy",
        payload=json.dumps(legacy_payload, separators=(",", ":"), sort_keys=True),
        base_interval_seconds=1800,
        min_interval_seconds=300,
        max_interval_seconds=7200,
        retry_delay_seconds=120,
        feedback_timeout_seconds=900,
        max_consecutive_failures=3,
        priority=5,
        dynamic_priority=5,
        health_score=0.5,
        consecutive_failures=0,
        status=ScheduleStatus.ACTIVE.value,
        awaiting_feedback=False,
        next_run_at=now,
        created_at=now,
        updated_at=now,
    )
    session.add(schedule)
    session.commit()

    executions, timed_out = SchedulerService(session).dispatch_due_schedules(now=now)

    assert timed_out == 0
    assert len(executions) == 1
    assert executions[0].schedule_id == schedule.id

    links = list(
        session.query(CampaignScheduleLink).filter(CampaignScheduleLink.schedule_id == schedule.id)
    )
    assert len(links) == 1

    campaign = ClosedLoopService(session).campaign_for_schedule(schedule.id)
    assert campaign is not None
    assert campaign.id == links[0].campaign_id


def test_api_rejects_invalid_tizrnbv_sum(database):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        response = client.post(
            "/api/v1/schedules",
            json={
                "name": "bad-sum",
                "target": "materials/sputter-cluster-01",
                "base_interval_seconds": 1800,
                "min_interval_seconds": 300,
                "max_interval_seconds": 7200,
                "payload": {
                    "ti_at": 20,
                    "zr_at": 20,
                    "nb_at": 20,
                    "v_at": 20,
                },
            },
        )
        assert response.status_code == 422


def test_patch_updates_schedule_payload_after_feedback(database):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        created = client.post(
            "/api/v1/schedules",
            json={
                "name": "patchable-loop",
                "target": "materials/furnace-04",
                "base_interval_seconds": 1800,
                "min_interval_seconds": 300,
                "max_interval_seconds": 7200,
                "payload": {
                    "experiment_stage": "annealing",
                    "temperature_c": 780,
                    "duration_h": 10,
                    "target_metric_value": 1.6,
                    "measurement_metric": "I(003)/I(104)",
                    "optimize_goal": "maximize",
                },
            },
        )
        schedule_id = created.json()["id"]

        tick = client.post("/api/v1/engine/tick")
        execution_id = tick.json()["executions"][0]["id"]
        client.post(
            f"/api/v1/executions/{execution_id}/feedback",
            json={
                "outcome": "partial",
                "quality_score": 0.8,
                "latency_ms": 1800,
                "observation": {
                    "metric_name": "I(003)/I(104)",
                    "metric_value": "1.44",
                },
            },
        )

        updated = client.patch(
            f"/api/v1/schedules/{schedule_id}",
            json={"payload": {"temperature_c": 790}, "description": "updated temperature"},
        )
        assert updated.status_code == 200
        assert updated.json()["payload"]["temperature_c"] == 790.0
        assert updated.json()["description"] == "updated temperature"


def test_tizrnbv_feedback_schedules_next_round_with_existing_payload(session):
    service = SchedulerService(session)
    now = utcnow()
    schedule = service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-complete-loop",
            target="materials/sputter-cluster-08",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "ti_at": 24,
                "zr_at": 26,
                "nb_at": 30,
                "v_at": 20,
                "target_hardness_gpa": 13.8,
            },
        ),
        now=now,
    )

    original_payload = schedule.payload
    execution = service.dispatch_due_schedules(now=now)[0][0]
    completed_at = now + timedelta(minutes=5)
    FeedbackService(session).submit_feedback(
        execution.id,
        FeedbackCreate(
            outcome="success",
            quality_score=0.94,
            latency_ms=2200,
            observation={
                "deposition_sample_id": "TZNV-0320-C08-01",
                "sputter_run_id": "SPT-20260320-08",
                "xrd_phase": "bcc",
                "hardness_gpa": 14.1,
                "measured_composition_at_percent": {
                    "ti_at": 24.3,
                    "zr_at": 25.8,
                    "nb_at": 29.9,
                    "v_at": 20.0,
                },
            },
        ),
        now=completed_at,
    )

    session.refresh(schedule)
    session.refresh(execution)
    observation = schedule_to_dict(execution.feedback_observation)
    assert execution.status == "success"
    assert schedule.awaiting_feedback is False
    assert observation["closed_loop_ready"] is True
    assert observation["workflow_progress"]["is_complete"] is True
    assert observation["workflow_progress"]["completed_count"] == 4
    assert "auto_dispatch" not in observation
    assert session.scalar(select(ModelInferenceRun.id)) is None
    assert session.scalar(select(RecommendationRecord.id)) is None
    assert schedule.payload == original_payload
    due = schedule.next_run_at
    assert due == completed_at + timedelta(seconds=1800)
    assert service.dispatch_due_schedules(now=due - timedelta(microseconds=1))[0] == []
    [next_execution], _ = service.dispatch_due_schedules(now=due)
    next_payload = schedule_to_dict(next_execution.dispatch_payload)
    assert schedule.awaiting_feedback is True
    assert next_execution.status == "awaiting_feedback"
    assert next_payload["experiment_round_index"] == 2
    assert next_payload["ti_at"] == 24
    assert "mat_model_candidate_rank" not in next_payload


def test_tizrnbv_success_feedback_requires_all_steps(session):
    service = SchedulerService(session)
    now = utcnow()
    service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-incomplete-success",
            target="materials/sputter-cluster-09",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
            },
        ),
        now=now,
    )

    execution = service.dispatch_due_schedules(now=now)[0][0]
    with pytest.raises(Exception, match="success 反馈必须补齐全部实验步骤"):
        FeedbackService(session).submit_feedback(
            execution.id,
            FeedbackCreate(
                outcome="success",
                quality_score=0.9,
                latency_ms=1500,
                observation={
                    "deposition_sample_id": "TZNV-0320-C09-01",
                    "xrd_phase": "bcc",
                },
            ),
            now=now + timedelta(minutes=5),
        )


def test_periodic_dispatch_leaves_historical_recommendation_unchanged(session):
    scheduler = SchedulerService(session)
    feedback = FeedbackService(session)
    schedule = scheduler.create_schedule(
        ScheduleCreate(name="legacy-recommendation", target="legacy/task", base_interval_seconds=60)
    )
    [source], _ = scheduler.dispatch_due_schedules(now=schedule.next_run_at)
    success = FeedbackCreate(outcome="success", quality_score=0.8)
    feedback.submit_feedback(
        source.id, success, now=source.dispatched_at + timedelta(seconds=1)
    )
    history = ModelInferenceRun(
        schedule_id=schedule.id, source_execution_id=source.id, status="dispatch_scheduled",
    )
    session.add(history)
    session.add(RecommendationRecord(
        schedule_id=schedule.id, task_id=schedule.id, source_execution_id=source.id,
        approval_status="applied", fingerprint="historical",
    ))
    scheduler.update_schedule(
        schedule.id, ScheduleUpdate(payload={"recommended_from_execution_id": source.id})
    )

    [next_execution], _ = scheduler.dispatch_due_schedules(now=schedule.next_run_at)

    assert history.dispatched_execution_id is None
    assert history.status == "dispatch_scheduled"
    dispatch = json.loads(next_execution.dispatch_payload)
    assert "recommended_from_execution_id" not in dispatch
    assert dispatch["run_context"]["previous_round"] is None
    assert json.loads(schedule.payload)["recommended_from_execution_id"] == source.id


def test_reading_historical_recommendation_does_not_create_inference_record(database, session):
    scheduler = SchedulerService(session)
    schedule = scheduler.create_schedule(
        ScheduleCreate(name="legacy-history", target="legacy/task", base_interval_seconds=60)
    )
    [execution], _ = scheduler.dispatch_due_schedules(now=schedule.next_run_at)
    recommendation = RecommendationRecord(
        schedule_id=schedule.id, task_id=schedule.id, source_execution_id=execution.id,
        summary="Historical recommendation", fingerprint="historical",
    )
    session.add(recommendation)
    session.commit()

    app = create_app(Settings(database_url=str(database.engine.url), scheduler_enabled=False))
    with TestClient(app) as client:
        response = client.get(f"/api/v1/runs/{execution.id}")
        assert response.status_code == 200, response.text
        run = response.json()
        assert run["execution"]["model_inference"] is None
        assert [row["recommendation_id"] for row in run["recommendations"]] == [recommendation.id]
        assert session.scalar(select(ModelInferenceRun.id)) is None

        history = ModelInferenceRun(
            schedule_id=schedule.id, source_execution_id=execution.id, recommendation_id=recommendation.id,
            status="refreshed", summary="Saved inference",
        )
        session.add(history)
        session.commit()
        response = client.get(f"/api/v1/runs/{execution.id}")
        assert response.status_code == 200, response.text
        inference = response.json()["execution"]["model_inference"]
        assert inference["id"] == history.id
        assert inference["summary"] == "Saved inference"


def test_experiment_batch_increments_for_each_round(session):
    service = SchedulerService(session)
    now = utcnow()
    service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-batches",
            target="materials/sputter-cluster-10",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "sample_batch": "TZNV-0320-D",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
            },
        ),
        now=now,
    )

    first_execution = service.dispatch_due_schedules(now=now)[0][0]
    first_payload = schedule_to_dict(first_execution.dispatch_payload)
    assert first_payload["experiment_batch_id"] == "TZNV-0320-D-R01"

    FeedbackService(session).submit_feedback(
        first_execution.id,
        FeedbackCreate(
            outcome="partial",
            quality_score=0.6,
            latency_ms=1000,
            observation={"deposition_sample_id": "TZNV-0320-D-R01"},
        ),
        now=now + timedelta(minutes=5),
    )

    second_execution = service.manual_trigger(
        first_execution.schedule_id, now=now + timedelta(minutes=6)
    )
    second_payload = schedule_to_dict(second_execution.dispatch_payload)
    assert second_payload["experiment_round_index"] == 2
    assert second_payload["experiment_batch_id"] == "TZNV-0320-D-R02"


def test_manual_trigger_pauses_other_active_schedules(session):
    service = SchedulerService(session)
    now = utcnow()
    first = service.create_schedule(
        ScheduleCreate(
            name="exclusive-first",
            target="materials/first",
            base_interval_seconds=60,
            min_interval_seconds=10,
            max_interval_seconds=300,
        ),
        now=now,
    )
    second = service.create_schedule(
        ScheduleCreate(
            name="exclusive-second",
            target="materials/second",
            base_interval_seconds=60,
            min_interval_seconds=10,
            max_interval_seconds=300,
        ),
        now=now,
    )

    execution = service.manual_trigger(second.id, now=now + timedelta(seconds=1))

    session.refresh(first)
    session.refresh(second)

    assert execution.schedule_id == second.id
    assert second.status == ScheduleStatus.ACTIVE.value
    assert first.status == ScheduleStatus.PAUSED.value


def test_dispatch_due_schedules_runs_only_one_active_schedule(session):
    service = SchedulerService(session)
    now = utcnow()
    first = service.create_schedule(
        ScheduleCreate(
            name="due-first",
            target="materials/due-first",
            base_interval_seconds=60,
            min_interval_seconds=10,
            max_interval_seconds=300,
            priority=5,
        ),
        now=now,
    )
    second = service.create_schedule(
        ScheduleCreate(
            name="due-second",
            target="materials/due-second",
            base_interval_seconds=60,
            min_interval_seconds=10,
            max_interval_seconds=300,
            priority=9,
        ),
        now=now,
    )

    executions, timed_out = service.dispatch_due_schedules(now=now)

    session.refresh(first)
    session.refresh(second)

    assert timed_out == 0
    assert len(executions) == 1
    assert executions[0].schedule_id == second.id
    assert second.status == ScheduleStatus.ACTIVE.value
    assert first.status == ScheduleStatus.PAUSED.value


def test_instrument_upload_service_auto_completes_round_when_all_data_ready(session):
    service = SchedulerService(session)
    now = utcnow()
    schedule = service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-upload",
            target="materials/sputter-cluster-02",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "sample_batch": "TZNV-ACQ-01",
                "deposition_chamber": "Sputter-Cluster-02",
                "xrd_component_id": "xrd-lab-02",
                "eds_component_id": "eds-lab-02",
                "nanoindentation_component_id": "nanoindentation-lab-02",
                "ti_at": 22,
                "zr_at": 28,
                "nb_at": 30,
                "v_at": 20,
                "target_hardness_gpa": 14.0,
            },
        ),
        now=now,
    )

    execution = service.dispatch_due_schedules(now=now)[0][0]
    dispatch_payload = schedule_to_dict(execution.dispatch_payload)
    batch_id = dispatch_payload["experiment_batch_id"]
    upload_service = InstrumentUploadService(session)

    first = upload_service.ingest_upload(
        InstrumentUploadCreate(
            instrument_code="xrd",
            component_id="xrd-lab-02",
            experiment_batch_id=batch_id,
            observation={"xrd_phase": "bcc", "xrd_note": "single-phase"},
        ),
        now=now + timedelta(minutes=1),
    )
    second = upload_service.ingest_upload(
        InstrumentUploadCreate(
            instrument_code="eds",
            component_id="eds-lab-02",
            experiment_batch_id=batch_id,
            observation={
                "eds_ti_at": 22.1,
                "eds_zr_at": 27.8,
                "eds_nb_at": 30.0,
                "eds_v_at": 20.1,
            },
        ),
        now=now + timedelta(minutes=2),
    )
    third = upload_service.ingest_upload(
        InstrumentUploadCreate(
            instrument_code="nanoindentation",
            component_id="nanoindentation-lab-02",
            experiment_batch_id=batch_id,
            observation={"hardness_gpa": 14.3},
        ),
        now=now + timedelta(minutes=3),
    )

    assert first.round_completed is False
    assert second.round_completed is False
    assert third.round_completed is True

    session.refresh(schedule)
    session.refresh(execution)
    observation = schedule_to_dict(execution.feedback_observation)
    assert execution.status == "success"
    assert schedule.awaiting_feedback is False
    assert observation["xrd_phase"] == "bcc"
    assert observation["hardness_gpa"] == 14.3
    assert observation["workflow_progress"]["is_complete"] is True
    assert "auto_dispatch" not in observation
    [next_execution], _ = service.dispatch_due_schedules(now=schedule.next_run_at)
    next_payload = schedule_to_dict(next_execution.dispatch_payload)
    assert schedule.awaiting_feedback is True
    assert next_execution.status == "awaiting_feedback"
    assert next_payload["experiment_round_index"] == 2
    assert next_payload["experiment_batch_id"].endswith("-R02")
    assert next_payload["ti_at"] == 22


def test_xrd_upload_can_parse_raw_xy_files(session, tmp_path):
    def synthetic_trace(
        x_values: np.ndarray,
        peaks: list[tuple[float, float, float]],
        *,
        baseline: float,
    ) -> np.ndarray:
        y_values = baseline + 0.002 * (x_values - float(x_values.min()))
        for amplitude, center, sigma in peaks:
            y_values = y_values + amplitude * np.exp(-((x_values - center) ** 2) / (2.0 * sigma**2))
        return y_values

    def write_xy_file(path, x_values: np.ndarray, y_values: np.ndarray) -> None:
        lines = ['Id: "" Comment: "synthetic test"']
        lines.extend(
            f"{x_value:.6f} {y_value:.9f}" for x_value, y_value in zip(x_values, y_values)
        )
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    service = SchedulerService(session)
    now = utcnow()
    service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-xrd-raw-upload",
            target="materials/sputter-cluster-06",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "sample_batch": "TZNV-XRD-01",
                "deposition_chamber": "Sputter-Cluster-06",
                "xrd_component_id": "xrd-lab-06",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
            },
        ),
        now=now,
    )

    execution = service.dispatch_due_schedules(now=now)[0][0]
    batch_id = schedule_to_dict(execution.dispatch_payload)["experiment_batch_id"]

    low_x = np.linspace(25.0, 43.0, 1200)
    high_x = np.linspace(45.0, 75.0, 1600)
    low_file = tmp_path / "40-006-0000_exported.xy"
    high_file = tmp_path / "60-006-0000_exported.xy"
    write_xy_file(low_file, low_x, synthetic_trace(low_x, [(8.0, 39.0, 0.18)], baseline=0.12))
    write_xy_file(
        high_file,
        high_x,
        synthetic_trace(high_x, [(6.0, 57.0, 0.2), (5.0, 70.0, 0.22)], baseline=0.1),
    )

    result = InstrumentUploadService(session).ingest_upload(
        InstrumentUploadCreate(
            instrument_code="xrd",
            component_id="xrd-lab-06",
            experiment_batch_id=batch_id,
            observation={
                "xrd_low_angle_file": str(low_file),
                "xrd_high_angle_file": str(high_file),
            },
        ),
        now=now + timedelta(minutes=1),
    )

    assert result.round_completed is False
    assert result.observation["xrd_phase"] == "bcc"
    assert "xrd_fit_summary" in result.observation
    assert result.observation["xrd_peak_positions"]["bcc_110"] > 38.5


def test_xrd_upload_can_read_raw_files_from_directory(session, tmp_path):
    def synthetic_trace(
        x_values: np.ndarray,
        peaks: list[tuple[float, float, float]],
        *,
        baseline: float,
    ) -> np.ndarray:
        y_values = baseline + 0.002 * (x_values - float(x_values.min()))
        for amplitude, center, sigma in peaks:
            y_values = y_values + amplitude * np.exp(-((x_values - center) ** 2) / (2.0 * sigma**2))
        return y_values

    def write_xy_file(path, x_values: np.ndarray, y_values: np.ndarray) -> None:
        lines = ['Id: "" Comment: "synthetic test"']
        lines.extend(
            f"{x_value:.6f} {y_value:.9f}" for x_value, y_value in zip(x_values, y_values)
        )
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    service = SchedulerService(session)
    now = utcnow()
    service.create_schedule(
        ScheduleCreate(
            name="tizrnbv-xrd-dir-upload",
            target="materials/sputter-cluster-07",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "material_system": "Ti-Zr-Nb-V quaternary thin film",
                "sample_batch": "TZNV-XRD-02",
                "deposition_chamber": "Sputter-Cluster-07",
                "xrd_component_id": "xrd-lab-07",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
            },
        ),
        now=now,
    )

    execution = service.dispatch_due_schedules(now=now)[0][0]
    batch_id = schedule_to_dict(execution.dispatch_payload)["experiment_batch_id"]

    low_x = np.linspace(25.0, 43.0, 1200)
    high_x = np.linspace(45.0, 75.0, 1600)
    write_xy_file(
        tmp_path / "40-007-0000_exported.xy",
        low_x,
        synthetic_trace(low_x, [(8.0, 39.0, 0.18)], baseline=0.12),
    )
    write_xy_file(
        tmp_path / "60-007-0000_exported.xy",
        high_x,
        synthetic_trace(high_x, [(6.0, 57.0, 0.2), (5.0, 70.0, 0.22)], baseline=0.1),
    )

    result = InstrumentUploadService(session, xrd_data_dir=tmp_path).ingest_upload(
        InstrumentUploadCreate(
            instrument_code="xrd",
            component_id="xrd-lab-07",
            experiment_batch_id=batch_id,
            observation={
                "xrd_sample_id": "7",
            },
        ),
        now=now + timedelta(minutes=1),
    )

    assert result.round_completed is False
    assert result.observation["xrd_phase"] == "bcc"
    assert result.observation["xrd_sample_id"] == "7"
    assert result.observation["xrd_data_dir"] == str(tmp_path.resolve())
    assert result.observation["xrd_low_angle_file"].endswith("40-007-0000_exported.xy")
    assert result.observation["xrd_high_angle_file"].endswith("60-007-0000_exported.xy")


def test_instrument_upload_api_auto_completes_round(database, monkeypatch):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        created = client.post(
            "/api/v1/schedules",
            json={
                "name": "tick-upload",
                "target": "materials/sputter-cluster-05",
                "base_interval_seconds": 1800,
                "min_interval_seconds": 300,
                "max_interval_seconds": 7200,
                "payload": {
                    "material_system": "Ti-Zr-Nb-V quaternary thin film",
                    "sample_batch": "TZNV-TICK-01",
                    "deposition_chamber": "Sputter-Cluster-05",
                    "xrd_component_id": "xrd-lab-05",
                    "eds_component_id": "eds-lab-05",
                    "nanoindentation_component_id": "nanoindentation-lab-05",
                    "ti_at": 25,
                    "zr_at": 25,
                    "nb_at": 30,
                    "v_at": 20,
                },
            },
        )
        assert created.status_code == 200

        first_tick = client.post("/api/v1/engine/tick")
        execution = first_tick.json()["executions"][0]
        batch_id = execution["dispatch_payload"]["experiment_batch_id"]
        uploads = [
            {
                "instrument_code": "xrd",
                "component_id": "xrd-lab-05",
                "experiment_batch_id": batch_id,
                "observation": {"xrd_phase": "bcc"},
            },
            {
                "instrument_code": "eds",
                "component_id": "eds-lab-05",
                "experiment_batch_id": batch_id,
                "observation": {
                    "eds_ti_at": 25,
                    "eds_zr_at": 25,
                    "eds_nb_at": 30,
                    "eds_v_at": 20,
                },
            },
            {
                "instrument_code": "nanoindentation",
                "component_id": "nanoindentation-lab-05",
                "experiment_batch_id": batch_id,
                "observation": {"hardness_gpa": 13.7},
            },
        ]
        final_response = None
        for index, payload in enumerate(uploads):
            response = client.post("/api/v1/instrument-uploads", json=payload)
            assert response.status_code == 200
            if index < 2:
                assert response.json()["round_completed"] is False
            final_response = response

        assert final_response is not None
        assert final_response.json()["round_completed"] is True

        assert "auto_dispatch" not in final_response.json()["observation"]
        schedule = client.get(f"/api/v1/schedules/{created.json()['id']}")
        assert schedule.status_code == 200
        due = datetime.fromisoformat(schedule.json()["next_run_at"])
        monkeypatch.setattr("app.services.scheduler.utcnow", lambda: due)
        second_tick = client.post("/api/v1/engine/tick")
        assert second_tick.status_code == 200
        assert second_tick.json()["dispatched_count"] == 1

        executions = client.get("/api/v1/executions?limit=5")
        payload = executions.json()
        latest = next(item for item in payload if item["status"] == "awaiting_feedback")
        closed = next(item for item in payload if item["status"] == "success")
        observation = closed["feedback_observation"]
        assert observation["xrd_phase"] == "bcc"
        assert observation["hardness_gpa"] == 13.7
        assert latest["id"] == second_tick.json()["executions"][0]["id"]
        assert latest["status"] == "awaiting_feedback"
        assert latest["dispatch_payload"]["experiment_round_index"] == 2
        assert closed["status"] == "success"


def test_edge_context_and_data_package_api(database, monkeypatch):
    def no_live_record(self, *, record_id, standard_ref):
        assert standard_ref["record_id"] == "devdata-001"
        return None

    monkeypatch.setattr(ManageDbClient, "fetch_development_data", no_live_record)
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )
    with TestClient(app) as client:
        created = client.post(
            "/api/v1/schedules",
            json={
                "name": "data-package-loop",
                "target": "materials/sputter-cluster-13",
                "base_interval_seconds": 1800,
                "min_interval_seconds": 300,
                "max_interval_seconds": 7200,
                "payload": {
                    "sample_batch": "TZNV-DPK-01",
                    "deposition_chamber": "Sputter-Cluster-13",
                    "xrd_component_id": "xrd-lab-13",
                    "ti_at": 25,
                    "zr_at": 25,
                    "nb_at": 30,
                    "v_at": 20,
                },
            },
        )
        assert created.status_code == 200

        tick = client.post("/api/v1/engine/tick")
        execution = tick.json()["executions"][0]
        run_id = execution["id"]

        context_response = client.get(
            f"/api/v1/executions/{run_id}/edge-context?instrument_code=xrd"
        )
        assert context_response.status_code == 200
        context = context_response.json()[0]
        initial_context = context["run_context"]
        assert initial_context["run_id"] == run_id and initial_context["package_count"] == 0
        sample_plan_response = client.get(f"/api/v1/executions/{run_id}/sample-plan")
        assert sample_plan_response.status_code == 200
        sample_plan = sample_plan_response.json()
        assert context["run_id"] == run_id
        assert context["task_id"] == execution["schedule_id"]
        assert context["component_id"] == "xrd-lab-13"
        assert context["sample_id"] == sample_plan["round_sample_id"]

        package_response = client.post(
            "/api/v1/closed-loop/data-packages",
            json={
                "run_id": run_id,
                "task_id": execution["schedule_id"],
                "campaign_id": context["campaign_id"],
                "experiment_batch_id": context["experiment_batch_id"],
                "instrument_code": "xrd",
                "instrument_id": context["instrument_id"],
                "component_id": context["component_id"],
                "sample_id": context["sample_id"],
                "template_id": "xrd-template-001",
                "validation_status": "validated",
                "raw_files": {"pattern_file": "/tmp/fake.xy"},
                "metadata": {"experiment_name": "demo-xrd"},
                "result_data": {"xrd_phase": "bcc"},
                "scheduler_observation": {"xrd_phase": "bcc"},
                "standard_data_ref": {
                    "system": "manage_db",
                    "base_url": "http://127.0.0.1:8000",
                    "record_id": "devdata-001",
                    "resource_path": "/api/development-data/devdata-001",
                    "record": {"raw": "should-not-be-stored"},
                },
            },
        )
        assert package_response.status_code == 200
        body = package_response.json()
        assert body["data_package"]["instrument_code"] == "xrd"
        assert body["data_package"]["validation_status"] == "validated"
        assert body["round_completed"] is False
        assert body["execution"]["id"] == run_id
        latest_context = client.get(f"/api/v1/executions/{run_id}/edge-context?instrument_code=xrd").json()[0]["run_context"]
        assert latest_context["revision"] == body["context_revision"] > initial_context["revision"]
        assert latest_context["packages"][0]["id"] == body["data_package"]["id"]
        frozen = client.get(f"/api/v1/executions/{run_id}/context", params={"package_id": body["data_package"]["id"]})
        assert frozen.json() == initial_context

        run_response = client.get(f"/api/v1/runs/{run_id}")
        assert run_response.status_code == 200
        run_body = run_response.json()
        assert run_body["campaign"]["id"] == context["campaign_id"]
        assert len(run_body["data_packages"]) == 1
        package = run_body["data_packages"][0]
        assert package["id"] == body["data_package"]["id"]
        assert package["raw_files"] == {}
        assert package["metadata"]["mode"] == "reference_only"
        assert "experiment_name" not in package["metadata"]
        assert package["result_data"]["xrd_phase"] == "bcc"
        assert package["standard_data_ref"]["record_id"] == "devdata-001"
        assert "record" not in package["standard_data_ref"]
        assert run_body["execution"]["feedback_observation"]["xrd_phase"] == "bcc"
        event_types = [item["event_type"] for item in run_body["events"]]
        assert "data.uploaded" in event_types
        assert "data.validated" in event_types
        assert "instrument.uploaded" in event_types


def test_data_package_ingest_reads_live_manage_db_payload(database, monkeypatch):
    app = create_app(
        Settings(
            database_url=f"sqlite:///{(database.engine.url.database)}",
            scheduler_enabled=False,
            auto_create_schema=False,
        )
    )

    def fake_fetch(self, *, record_id, standard_ref):
        assert record_id == "devdata-live-001"
        assert standard_ref["record_id"] == "devdata-live-001"
        return ManageDbRecord(
            record_id="devdata-live-001",
            payload={
                "xrd_phase": "bcc",
                "template_name": "live-xrd-template",
                "review_status": "approved",
            },
            source_url="http://manage-db.local/api/development-data/devdata-live-001",
            base_url="http://manage-db.local",
        )

    monkeypatch.setattr(ManageDbClient, "fetch_development_data", fake_fetch)

    with TestClient(app) as client:
        created = client.post(
            "/api/v1/schedules",
            json={
                "name": "data-package-live-loop",
                "target": "materials/sputter-cluster-14",
                "base_interval_seconds": 1800,
                "min_interval_seconds": 300,
                "max_interval_seconds": 7200,
                "payload": {
                    "sample_batch": "TZNV-DPK-LIVE-01",
                    "deposition_chamber": "Sputter-Cluster-14",
                    "xrd_component_id": "xrd-lab-14",
                    "ti_at": 25,
                    "zr_at": 25,
                    "nb_at": 30,
                    "v_at": 20,
                },
            },
        )
        assert created.status_code == 200

        tick = client.post("/api/v1/engine/tick")
        execution = tick.json()["executions"][0]
        run_id = execution["id"]

        context_response = client.get(
            f"/api/v1/executions/{run_id}/edge-context?instrument_code=xrd"
        )
        context = context_response.json()[0]

        package_response = client.post(
            "/api/v1/closed-loop/data-packages",
            json={
                "run_id": run_id,
                "task_id": execution["schedule_id"],
                "campaign_id": context["campaign_id"],
                "experiment_batch_id": context["experiment_batch_id"],
                "instrument_code": "xrd",
                "instrument_id": context["instrument_id"],
                "component_id": context["component_id"],
                "sample_id": context["sample_id"],
                "template_id": "xrd-template-live-001",
                "validation_status": "validated",
                "manage_db_record_id": "devdata-live-001",
                "standard_data_ref": {
                    "system": "manage_db",
                    "base_url": "http://manage-db.local",
                    "record_id": "devdata-live-001",
                },
            },
        )
        assert package_response.status_code == 200
        body = package_response.json()
        assert body["data_package"]["manage_db_record_id"] == "devdata-live-001"
        run_response = client.get(f"/api/v1/runs/{run_id}")
        assert run_response.status_code == 200
        run = run_response.json()
        assert len(run["data_packages"]) == 1
        package = run["data_packages"][0]
        assert package["id"] == body["data_package"]["id"]
        assert package["metadata"]["mode"] == "manage_db_live"
        assert package["metadata"]["template_name"] == "live-xrd-template"
        assert package["result_data"]["xrd_phase"] == "bcc"
        assert package["standard_data_ref"]["lookup_url"].endswith(
            "/api/development-data/devdata-live-001"
        )
        assert package["scheduler_observation"]["xrd_phase"] == "bcc"
        assert run["execution"]["feedback_observation"]["xrd_phase"] == "bcc"


def test_build_run_view_refreshes_manage_db_snapshot(session, monkeypatch):
    service = SchedulerService(session)
    now = utcnow()
    service.create_schedule(
        ScheduleCreate(
            name="refresh-live-run",
            target="materials/sputter-cluster-15",
            base_interval_seconds=1800,
            min_interval_seconds=300,
            max_interval_seconds=7200,
            payload={
                "sample_batch": "TZNV-DPK-LIVE-02",
                "deposition_chamber": "Sputter-Cluster-15",
                "xrd_component_id": "xrd-lab-15",
                "ti_at": 25,
                "zr_at": 25,
                "nb_at": 30,
                "v_at": 20,
            },
        ),
        now=now,
    )
    execution = service.dispatch_due_schedules(now=now)[0][0]
    batch_id = schedule_to_dict(execution.dispatch_payload)["experiment_batch_id"]

    ingest_service = ClosedLoopService(session)

    def stale_fetch(self, *, record_id, standard_ref):
        return ManageDbRecord(
            record_id=str(record_id),
            payload={"xrd_phase": "bcc"},
            source_url="http://manage-db.local/api/development-data/devdata-live-002",
            base_url="http://manage-db.local",
        )

    monkeypatch.setattr(ManageDbClient, "fetch_development_data", stale_fetch)
    ingested = ingest_service.ingest_data_package(
        DataPackageCreate(
            run_id=execution.id,
            task_id=execution.schedule_id,
            experiment_batch_id=batch_id,
            instrument_code="xrd",
            instrument_id="xrd-lab-15",
            component_id="xrd-lab-15",
            template_id="xrd-template-live-002",
            validation_status="validated",
            manage_db_record_id="devdata-live-002",
            standard_data_ref={
                "system": "manage_db",
                "base_url": "http://manage-db.local",
                "record_id": "devdata-live-002",
            },
        ),
        now=now + timedelta(minutes=1),
    )

    assert json.loads(ingested.data_package.result_data_json)["xrd_phase"] == "bcc"

    def refreshed_fetch(self, *, record_id, standard_ref):
        return ManageDbRecord(
            record_id=str(record_id),
            payload={"xrd_phase": "hcp", "review_status": "approved"},
            source_url="http://manage-db.local/api/development-data/devdata-live-002",
            base_url="http://manage-db.local",
        )

    monkeypatch.setattr(ManageDbClient, "fetch_development_data", refreshed_fetch)
    _, _, data_packages, _, _ = ClosedLoopService(session).build_run_view(execution.id)
    assert json.loads(data_packages[0].result_data_json) == {"review_status": "approved", "xrd_phase": "hcp"}
    assert json.loads(data_packages[0].metadata_json)["mode"] == "manage_db_live"


def test_manage_db_raw_parser_extracts_structured_batch_data(tmp_path):
    from openpyxl import Workbook

    # Give each grid a distinct centre so taking the first cell cannot pass.
    def write_grid(path, sheets):
        workbook = Workbook(write_only=True)
        for name, (background, centre) in sheets.items():
            sheet = workbook.create_sheet(name)
            for row in range(13):
                sheet.append([centre if row == col == 6 else background for col in range(13)])
        workbook.save(path)

    eds = tmp_path / "Ti-Zr-Nb-V成分数据.xlsx"
    xrd = tmp_path / "Ti-Zr-Nb-V结构数据.xlsx"
    nano = tmp_path / "Ti-Zr-Nb-V纳米压痕数据.txt"
    write_grid(eds, {"Ti": (25, 21.578422), "Zr": (25, 28.421578), "Nb": (25, 30), "V": (25, 20)})
    write_grid(xrd, {"结构": ("FCC", "BCC")})
    hardness = np.full((13, 13), 4500.0)
    hardness[0, 0] = hardness[-1, -1] = np.nan
    hardness[6, 6] = 6131.91
    np.savetxt(nano, hardness, fmt="%.3f", delimiter="\t")

    class LocalClient:
        def download_bytes(self, resource, *, base_url=None, retry_on_unauthorized=True):
            return Path(resource).read_bytes()

    parser = ManageDbRawParser(client=LocalClient())

    def parse_batch(instrument, path):
        record = ManageDbRecord(
            record_id=f"{instrument}-batch",
            payload={"原始文件": {"原始数据文件": str(path)}},
            source_url=f"local://{instrument}",
        )
        return parser.parse_record(record, instrument_code=instrument, sample_id="TZNV-TEST-R01-S01")

    parsed_eds = parse_batch("eds", eds)
    parsed_xrd = parse_batch("xrd", xrd)
    parsed_nano = parse_batch("nanoindentation", nano)

    assert parsed_eds is not None
    assert len(parsed_eds.sample_rows) == 169
    assert parsed_eds.summary_observation["measured_composition_at_percent"]["ti_at"] == pytest.approx(21.578422)

    assert parsed_xrd is not None
    assert len(parsed_xrd.sample_rows) == 169
    assert parsed_xrd.summary_observation["xrd_phase"] == "BCC"

    assert parsed_nano is not None
    assert len(parsed_nano.sample_rows) == 167
    assert parsed_nano.summary_observation["hardness_gpa"] == pytest.approx(6.13191)


def schedule_to_dict(raw: str):
    return json.loads(raw)
