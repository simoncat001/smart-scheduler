import json

import httpx
import pytest

from app.assistant_runtime.model import ModelSettings
from app.services.assistant_model import (
    AssistantModel, AssistantOutputError, AssistantConfigurationError, AssistantGatewayError,
)


def configured(handler):
    settings = ModelSettings(base_url="http://model.test/v1", model="lab-model")
    return AssistantModel(settings, transport=httpx.MockTransport(handler))


def reply(content, reason="stop"):
    return httpx.Response(200, json={"choices": [{
        "message": {"role": "assistant", "content": content}, "finish_reason": reason,
    }]})


def test_hermes_repairs_invalid_json_and_keeps_requests_isolated():
    requests = []

    def handle(request):
        assert request.url.path == "/v1/chat/completions"
        body = json.loads(request.content)
        assert body["model"] == "lab-model" and "tools" not in body
        requests.append(body)
        return reply("invalid" if len(requests) == 1 else '{"answer":"完成"}')

    model = configured(handle)
    assert model.complete_json("输出 JSON", {"question": "first-run-unique"}) == {"answer": "完成"}
    assert model.complete_json("输出 JSON", {"question": "second-run-unique"}) == {"answer": "完成"}
    assert len(requests) == 3
    assert "first-run-unique" not in str(requests[-1])
    assert "completion-evidence" in str(requests[1])


def test_invalid_json_stops_at_bound():
    calls = []

    def handle(request):
        calls.append(request.url.path)
        return reply("[]")

    with pytest.raises(AssistantOutputError):
        configured(handle).complete_json("输出 JSON", {"prompt": "draft"})
    assert len(calls) == 2


def test_gateway_error_hides_upstream_body_and_config_is_explicit():
    with pytest.raises(AssistantGatewayError) as exc:
        configured(lambda _: httpx.Response(401, text="private body")).complete_json("system", {})
    assert "private body" not in str(exc.value)
    with pytest.raises(AssistantConfigurationError):
        AssistantModel(ModelSettings()).complete_json("system", {})


def test_truncated_json_is_never_accepted():
    with pytest.raises(AssistantOutputError):
        configured(lambda _: reply('{"valid":true}', reason="length")).complete_json("system", {})
