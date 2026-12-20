"""FastAPI binding for the reusable assistant runtime."""
import json

from fastapi import HTTPException, Request

from app.assistant_runtime.errors import AssistantConfigurationError, AssistantGatewayError, AssistantOutputError
from app.assistant_runtime.model import AssistantModel as RuntimeModel, ModelSettings


class AssistantModel(RuntimeModel):
    def complete_json(self, system, payload):
        facts = dict(payload)
        field = "question" if "question" in facts else "request"
        question = facts.pop(field, "请根据本轮数据生成 JSON。")
        if self.turn and "templates" in facts and "base_graph" not in facts:
            previous = self.turn.sessions.get(self.turn.session_id)
            if previous and previous.messages:
                last = previous.messages[-1]
                if last["role"] == "assistant" and last.get("content"):
                    facts["previous_accepted_edits"] = json.loads(last["content"])
        return self.generate_json(system, question, facts)


def get_assistant_model(request: Request):
    from app.workflows.assistant_settings import effective_assistant_settings

    try:
        config = effective_assistant_settings(request.app.state.settings)
    except AssistantConfigurationError as exc:
        raise HTTPException(503, str(exc)) from None
    return AssistantModel(ModelSettings(config.base_url, config.model, config.api_key))


__all__ = ["AssistantConfigurationError", "AssistantGatewayError", "AssistantModel", "AssistantOutputError",
           "get_assistant_model"]
