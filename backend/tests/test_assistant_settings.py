from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient
import pytest

from app.config import Settings
from app.workflows.assistant_settings import effective_assistant_settings, register_assistant_settings


@pytest.fixture
def setup(tmp_path):
    app = FastAPI()
    settings = Settings(database_url="sqlite:///:memory:", assistant_base_url="http://localhost:9000/v1", assistant_model="initial",
                        assistant_api_key="test-existing-key", assistant_settings_path=str(tmp_path / "runtime" / "settings.json"))
    app.state.settings = settings
    router = APIRouter()
    register_assistant_settings(router)
    app.include_router(router)
    return app, settings


URL = "/workflow-assistant/settings"


def test_settings_write_read_merge_and_keep_secrets_private(setup):
    app, settings = setup
    client = TestClient(app)
    res = client.get(URL).json()
    assert res["editable"] and res["api_key_configured"] and res["backend_database_backend"] == "sqlite"
    db = "postgresql://sample:example-password@localhost/sample"
    with ThreadPoolExecutor(2) as pool:
        responses = list(pool.map(lambda body: client.put(URL, json=body), [{"model": "new"}, {"database_url": db}]))
    assert all(r.status_code == 200 and "example-password" not in r.text for r in responses)
    resp = client.put(URL, json={"api_key": "", "database_url": " "})
    assert resp.status_code == 200 and "test-existing-key" not in resp.text
    assert resp.json()["database_backend"] == "postgresql"
    fresh = effective_assistant_settings(settings)
    assert (fresh.model, fresh.api_key, fresh.database_url) == ("new", "test-existing-key", db)
    assert Path(settings.assistant_settings_path).stat().st_mode & 0o777 == 0o600
    assert settings.database_url == "sqlite:///:memory:"
    invalid = client.put(URL, json={"database_url": "this-value-is-confidential"})
    assert invalid.status_code == 422 and "confidential" not in invalid.text


@pytest.mark.parametrize("headers", [
    {"Origin": "https://external.example"}, {"Host": "external.example"},
    {"Host": "localhost:8001", "Origin": "http://localhost:9999"},
    {"X-Forwarded-For": "192.0.2.7"}, {"X-Forwarded-Host": "external.example"},
])
def test_remote_cannot_inspect_or_change_configuration(setup, headers):
    app, settings = setup
    client = TestClient(app)
    assert not client.get(URL, headers=headers).json()["editable"]
    assert client.get(URL, headers=headers).json()["base_url"] == ""
    assert client.put(URL, headers=headers, json={"model": "edit"}).status_code == 403
    assert not Path(settings.assistant_settings_path).exists()


def test_local_dev_proxy_preserves_original_browser_authority(setup):
    app, _ = setup
    client = TestClient(app)
    headers = {"Host": "127.0.0.1:8001", "Origin": "http://localhost:5174",
               "X-Forwarded-Host": "localhost:5174", "X-Forwarded-For": "::ffff:127.0.0.1"}
    assert client.put(URL, headers=headers, json={"model": "local"}).json()["model"] == "local"
