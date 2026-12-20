from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Literal


class InvalidToolArgumentsError(ValueError):
    """A model tool candidate is not a JSON object; dispatch is unsafe."""


@dataclass(frozen=True, slots=True)
class Usage:
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0

    def __add__(self, other: Usage) -> Usage:
        return Usage(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            total_tokens=self.total_tokens + other.total_tokens,
        )


@dataclass(slots=True)
class ToolCall:
    id: str
    name: str
    arguments: dict[str, Any] = field(default_factory=dict)

    def as_message_item(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "type": "function",
            "function": {
                "name": self.name,
                "arguments": json.dumps(self.arguments, ensure_ascii=False),
            },
        }


@dataclass(slots=True)
class AssistantReply:
    content: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    finish_reason: str | None = None
    usage: Usage = field(default_factory=Usage)
    raw: Any = None

    def as_message(self) -> dict[str, Any]:
        message: dict[str, Any] = {"role": "assistant", "content": self.content or ""}
        if self.tool_calls:
            message["tool_calls"] = [call.as_message_item() for call in self.tool_calls]
        return message


ModelStreamKind = Literal["text_delta", "tool_call_delta", "usage", "finish"]


@dataclass(frozen=True, slots=True)
class ModelStreamEvent:
    """One provider-neutral delta emitted by a model adapter.

    Tool call identifiers, names, and arguments are fragments. Consumers must
    concatenate fragments with the same ``tool_call_index`` before executing a
    tool. Exactly one ``finish`` event terminates a successful model stream.
    """

    kind: ModelStreamKind
    text: str = ""
    tool_call_index: int | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    arguments_delta: str = ""
    finish_reason: str | None = None
    usage: Usage = field(default_factory=Usage)
    raw: Any = field(default=None, repr=False, compare=False)


@dataclass(slots=True)
class ToolTrace:
    call: ToolCall
    result: str
    is_error: bool = False


@dataclass(slots=True)
class GrowthEvent:
    kind: str
    detail: str
    identifier: str | None = None


@dataclass(slots=True)
class ChatResult:
    content: str
    session_id: str
    model_ref: str
    tool_traces: list[ToolTrace] = field(default_factory=list)
    growth_events: list[GrowthEvent] = field(default_factory=list)
    iterations: int = 0
    usage: Usage = field(default_factory=Usage)
    stop_reason: str | None = None
    completion_accepted: bool = True


StreamEventKind = Literal[
    "start",
    "text_delta",
    "tool_call_delta",
    "tool_result",
    "usage",
    "growth",
    "complete",
    "error",
]


@dataclass(frozen=True, slots=True)
class StreamEvent:
    """Public event emitted while an agent turn is running."""

    kind: StreamEventKind
    session_id: str = ""
    model_ref: str = ""
    iteration: int = 0
    text: str = ""
    tool_call_index: int | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    arguments_delta: str = ""
    tool_call: ToolCall | None = None
    tool_trace: ToolTrace | None = None
    usage: Usage | None = None
    growth_event: GrowthEvent | None = None
    result: ChatResult | None = None
    error: str | None = None
