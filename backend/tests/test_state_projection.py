import json

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.config import Settings
from app.database import Database
from app.main import create_app
from app.models import Campaign, CampaignRound, CampaignScheduleLink, Execution, ExecutionFeedbackSnapshot
from app.schemas import ScheduleCreate
from app.services.scheduler import SchedulerService
from app.services.closed_loop import ClosedLoopService
from app.services.state_projection import StateProjectionService
from workflow_fixtures import NOW


@pytest.mark.parametrize("existing_index", [None, 17])
def test_duplicate_history_preserves_original_round_and_execution(existing_index, tmp_path, monkeypatch):
    database = Database(f"sqlite:///{tmp_path / 'projection.db'}")
    database.create_schema()
    try:
        with database.session_factory() as session:
            schedule = SchedulerService(session).create_schedule(ScheduleCreate(
                name="History", target="test", base_interval_seconds=60,
                min_interval_seconds=10, max_interval_seconds=300,
                feedback_timeout_seconds=30,
            ), now=NOW)
            campaign = session.get(Campaign, session.get(CampaignScheduleLink, schedule.id).campaign_id)
            first = Execution(schedule_id=schedule.id, scheduled_for=NOW, dispatched_at=NOW,
                              dispatch_payload=json.dumps({"experiment_round_index": 16}),
                              status="success")
            second = Execution(schedule_id=schedule.id, scheduled_for=NOW, dispatched_at=NOW,
                               dispatch_payload=json.dumps({"experiment_round_index": 16}),
                               status="timeout")
            session.add_all([first, second])
            session.flush()
            projection = StateProjectionService(session)
            projection.sync_execution(first, campaign_id=campaign.id, now=NOW)
            if existing_index is not None:
                session.add(CampaignRound(campaign_id=campaign.id, schedule_id=schedule.id,
                                         execution_id=second.id, round_index=existing_index,
                                         status="running", started_at=NOW))
            session.commit()
            payload = second.dispatch_payload
            for _ in range(2):
                projection.sync_execution(second, campaign_id=campaign.id, now=NOW)
                session.commit()
            rounds = list(session.scalars(select(CampaignRound).order_by(CampaignRound.round_index)))
            assert rounds[0].execution_id == first.id
            assert rounds[0].status == "completed"
            assert len(rounds) == (1 if existing_index is None else 2)
            if existing_index is not None:
                assert rounds[1].round_index == existing_index
                assert rounds[1].status == "running"
            assert second.dispatch_payload == payload
            assert session.get(ExecutionFeedbackSnapshot, second.id) is not None
        monkeypatch.setattr(ClosedLoopService, "reconcile_execution_feedbacks", lambda *args: None)
        monkeypatch.setattr(ClosedLoopService, "refresh_executions_from_manage_db", lambda *args: None)
        app = create_app(Settings(database_url=str(database.engine.url),
                                  scheduler_enabled=False, auto_create_schema=False))
        with TestClient(app) as client:
            response = client.get("/api/v1/executions?limit=24")
            assert response.status_code == 200
            assert {item["id"] for item in response.json()} == {first.id, second.id}
    finally:
        database.dispose()
