from fastapi.testclient import TestClient
import pytest

from app.config import Settings
from app.database import Database
from app.main import create_app


def test_disabled_health_preserves_existing_fields(tmp_path):
    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'health.db'}", scheduler_enabled=False))
    with TestClient(app) as client:
        result = client.get("/api/v1/messaging/health").json()
        assert result["embedded"]["enabled"] is False
        assert result["embedded"]["state"] == "disabled"
        assert {"outbox", "inbox", "workers", "broker"} <= result.keys()
        assert result["broker"]["status"] == "unknown"


@pytest.mark.parametrize("state,broker", [("standby", "unknown"), ("running", "online"), ("degraded", "offline")])
def test_live_controller_snapshot_is_used_without_removing_counts(tmp_path, state, broker):
    app = create_app(Settings(database_url=f"sqlite:///{tmp_path / 'health.db'}", scheduler_enabled=False))
    class Controller:
        def health(self):
            return {"enabled": True, "state": state, "owner": state != "standby",
                    "error": None, "topics": {"status": "unknown", "count": 0},
                    "broker": {"status": broker, "reason": "sanitized"}}
    with TestClient(app) as client:
        app.state.messaging = Controller()
        result = client.get("/api/v1/messaging/health").json()
        assert result["embedded"]["state"] == state
        assert result["broker"]["status"] == broker
        assert result["outbox"]["pending"] == 0


def test_enabled_startup_validates_before_any_ddl(tmp_path, monkeypatch):
    from app.workflows.embedded import EmbeddedMessaging
    calls = []
    original_create = Database.create_schema
    def create(database):
        calls.append("ddl")
        original_create(database)
    def reject(self):
        raise ValueError("initialize workflow schema")
    monkeypatch.setattr(Database, "create_schema", create)
    monkeypatch.setattr(EmbeddedMessaging, "validate_database", reject)
    settings = Settings(database_url=f"sqlite:///{tmp_path / 'uninitialized.db'}",
                        messaging_enabled=True, scheduler_enabled=False, auto_create_schema=True)
    with pytest.raises(ValueError, match="initialize workflow schema"):
        with TestClient(create_app(settings)):
            pass
    assert calls == []
