from fastapi.testclient import TestClient

from app.config import Settings, get_settings
from app.database import Database
from app.setup_postgres import create_setup_app


def test_file_configuration_can_be_used_for_cutover_without_running_scheduler(tmp_path, monkeypatch):
    path = tmp_path / "private.json"
    original = "sqlite:///" + str(tmp_path / "legacy.db")
    monkeypatch.setenv("SMART_CHEDULER_DATABASE_URL", original)
    monkeypatch.setenv("SMART_CHEDULER_ASSISTANT_SETTINGS_PATH", str(path))
    monkeypatch.setenv("SMART_CHEDULER_USE_CONFIGURED_POSTGRES", "false")
    app = create_setup_app(Settings(database_url=original, assistant_settings_path=path))
    with TestClient(app) as client:
        response = client.put("/api/v1/workflow-assistant/settings",
                              json={"database_url": "postgresql://localhost/disposable"})
        assert response.status_code == 200, response.text
        assert response.json()["backend_database_backend"] == "sqlite"
        assert client.get("/api/v1/schedules").status_code == 404
    assert get_settings().database_url == original
    assert not (tmp_path / "legacy.db").exists()
    monkeypatch.setenv("SMART_CHEDULER_USE_CONFIGURED_POSTGRES", "true")
    switched = get_settings()
    assert switched.database_url == "postgresql://localhost/disposable"
    database = Database(switched.database_url)
    try:
        assert database.engine.dialect.driver == "psycopg"
    finally:
        database.dispose()
    assert get_settings(use_configured_postgres=False).database_url == original
