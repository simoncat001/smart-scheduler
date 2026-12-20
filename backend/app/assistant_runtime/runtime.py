"""Public host interface for JSON turns with conversations, tool receipts and recall."""
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .errors import AssistantOutputError
from .model import AssistantModel
from .storage import AssistantStore


@dataclass
class AssistantRuntime:
    store: AssistantStore
    model: AssistantModel
    tool_factory: Callable[[dict], Any] | None = None

    def ask(self, scope: str, question: str, *, system: str, session_id: str | None = None,
            request_id: str | None = None, evidence: dict | None = None, answer_field: str = "answer") -> dict:
        """Commit only an accepted JSON answer. Replay returns the original response and receipts."""
        facts = {} if evidence is None else evidence
        request = {"system": system, "question": question, "evidence": facts, "answer_field": answer_field}

        def invoke(turn):
            bound = self.model.for_turn(turn, self.tool_factory)
            result = bound.generate_json(system, question, facts)
            answer = result.get(answer_field)
            if not isinstance(answer, str) or not answer.strip():
                raise AssistantOutputError("模型答复缺少指定的文本字段。")
            turn.record_turn(question, answer)
            return {"output": result}

        return self.store.run_turn(scope, session_id, request_id=request_id, request=request, invoke=invoke)
