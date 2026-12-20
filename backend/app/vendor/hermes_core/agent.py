from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import AsyncGenerator

from .cognitive_graph import (
    CognitiveGraph,
    CognitiveGraphResult,
    CognitiveGraphRunError,
    CompletionGuard,
    GraphEventEnvelope,
    GraphEventSink,
    ProtocolCheckpoint,
)
from .config import AgentConfig
from .ports import MemoryContextPort, ModelPort, SessionPort, ToolPort
from .sessions import SessionRecord
from .types import ChatResult, StreamEvent, ToolCall, ToolTrace, Usage

_CORE_SYSTEM_POLICY = """

Backend capabilities:
- Tools are available through structured function calls. Never invent tool results.
- When a tool fails, inspect its error and either correct the call or explain the limit.
""".rstrip()


class Agent:
    """Stable Agent API backed by one compiled Cognitive Graph."""

    def __init__(
        self,
        config: AgentConfig,
        models: ModelPort,
        tools: ToolPort,
        sessions: SessionPort,
        memory: MemoryContextPort,
    ) -> None:
        self.config = config
        self.models = models
        self.tools = tools
        self.sessions = sessions
        self.memory = memory
        self.graph = CognitiveGraph(config)
        self._session_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    def _system_prompt(self) -> str:
        return self.compose_system_prompt(self.config.system_prompt)

    @staticmethod
    def compose_system_prompt(system_prompt: str) -> str:
        """Return the byte-stable policy prefix used for Session binding."""

        return f"{str(system_prompt).strip()}\n\n{_CORE_SYSTEM_POLICY}"

    @staticmethod
    def _turn_context_messages(
        messages: list[dict] | None,
    ) -> list[dict]:
        """Validate non-transcript evidence injected for only this turn."""

        result: list[dict] = []
        for message in messages or []:
            if not isinstance(message, dict) or message.get("role") != "system":
                raise ValueError("turn context messages must be system evidence objects")
            content = message.get("content")
            if not isinstance(content, str) or not content.strip():
                raise ValueError("turn context message content cannot be empty")
            if set(message).difference({"role", "content"}):
                raise ValueError("turn context messages cannot contain tool or transport fields")
            result.append({"role": "system", "content": content})
        return result

    def _get_session(
        self,
        session_id: str,
        *,
        model_ref: str | None = None,
    ) -> SessionRecord:
        resolved_ref = self.models.resolve(model_ref).ref
        record = self.sessions.get_or_create(
            session_id,
            model_ref=resolved_ref,
            system_prompt=self._system_prompt(),
            tool_names=self.tools.names(),
            tool_schemas=self.tools.schemas(),
        )
        if model_ref and record.model_ref != resolved_ref:
            self.sessions.switch_model(session_id, resolved_ref)
            record.model_ref = resolved_ref
        return record

    @staticmethod
    def _user_content(request: str) -> str:
        return f"<user-request>\n{str(request).strip()}\n</user-request>"

    async def chat(
        self,
        request: str,
        *,
        session_id: str = "default",
        model_ref: str | None = None,
        context_messages: list[dict] | None = None,
        event_sink: GraphEventSink | None = None,
        completion_guard: CompletionGuard | None = None,
        protocol_checkpoint: ProtocolCheckpoint | None = None,
    ) -> ChatResult:
        request = str(request).strip()
        if not request:
            raise ValueError("request cannot be empty")
        async with self._session_locks[session_id]:
            record = self._get_session(session_id, model_ref=model_ref)
            state = self.graph.initial_state(
                request=request,
                messages=[
                    *record.messages,
                    {"role": "user", "content": self._user_content(request)},
                ],
                context_messages=self._turn_context_messages(context_messages),
                model_ref=record.model_ref,
                system_prompt=record.system_prompt,
                tool_names=record.tool_names,
                tool_schemas=record.tool_schemas,
            )
            try:
                graph_result = await self.graph.run(
                    state,
                    models=self.models,
                    tools=self.tools,
                    memory=self.memory,
                    event_sink=event_sink,
                    completion_guard=completion_guard,
                    protocol_checkpoint=protocol_checkpoint,
                )
            except CognitiveGraphRunError as error:
                self.sessions.save(
                    record,
                    messages=error.state["messages"],
                    turn_count=record.turn_count,
                )
                raise
            return self._commit(record, graph_result)

    async def stream_chat(
        self,
        request: str,
        *,
        session_id: str = "default",
        model_ref: str | None = None,
        context_messages: list[dict] | None = None,
        event_sink: GraphEventSink | None = None,
        completion_guard: CompletionGuard | None = None,
        protocol_checkpoint: ProtocolCheckpoint | None = None,
        request_kind: str = "user",
    ) -> AsyncGenerator[StreamEvent, None]:
        if request_kind not in {"user", "runtime_event"}:
            raise ValueError("unknown request kind")
        request = str(request).strip()
        if not request:
            raise ValueError("request cannot be empty")
        async with self._session_locks[session_id]:
            record = self._get_session(session_id, model_ref=model_ref)
            state = self.graph.initial_state(
                request=request,
                messages=[
                    *record.messages,
                    (
                        {"role": "user", "content": self._user_content(request)}
                        if request_kind == "user"
                        else {
                            "role": "system",
                            "content": f"<runtime-event>\n{request}\n</runtime-event>",
                        }
                    ),
                ],
                context_messages=self._turn_context_messages(context_messages),
                model_ref=record.model_ref,
                system_prompt=record.system_prompt,
                tool_names=record.tool_names,
                tool_schemas=record.tool_schemas,
            )
            yield StreamEvent(
                kind="start",
                session_id=session_id,
                model_ref=record.model_ref,
            )
            try:
                async for item in self.graph.stream(
                    state,
                    models=self.models,
                    tools=self.tools,
                    memory=self.memory,
                    event_sink=event_sink,
                    completion_guard=completion_guard,
                    protocol_checkpoint=protocol_checkpoint,
                ):
                    if isinstance(item, CognitiveGraphResult):
                        result = self._commit(record, item)
                        yield StreamEvent(
                            kind="complete",
                            session_id=session_id,
                            model_ref=record.model_ref,
                            iteration=item.iterations,
                            usage=item.usage,
                            result=result,
                        )
                        continue
                    event = self._stream_event(item, session_id, record.model_ref)
                    if event is not None:
                        yield event
            except asyncio.CancelledError:
                raise
            except Exception as error:
                yield StreamEvent(
                    kind="error",
                    session_id=session_id,
                    model_ref=record.model_ref,
                    iteration=state["iterations"],
                    error=f"{type(error).__name__}: {error}",
                )
                raise

    def _commit(
        self,
        record: SessionRecord,
        graph_result: CognitiveGraphResult,
    ) -> ChatResult:
        accepted = graph_result.completion_accepted and graph_result.stop_reason is None
        next_turn = record.turn_count + int(accepted)
        self.sessions.save(
            record,
            messages=graph_result.messages,
            turn_count=next_turn,
            usage=record.usage + graph_result.usage,
        )
        return ChatResult(
            content=graph_result.content,
            session_id=record.session_id,
            model_ref=record.model_ref,
            tool_traces=[self._tool_trace(item) for item in graph_result.tool_traces],
            growth_events=[],
            iterations=graph_result.iterations,
            usage=graph_result.usage,
            stop_reason=graph_result.stop_reason,
            completion_accepted=graph_result.completion_accepted,
        )

    @staticmethod
    def _stream_event(
        event: GraphEventEnvelope,
        session_id: str,
        model_ref: str,
    ) -> StreamEvent | None:
        payload = event["payload"]
        common = {
            "session_id": session_id,
            "model_ref": model_ref,
            "iteration": event["iteration"],
        }
        if event["kind"] == "model.text_delta":
            return StreamEvent(kind="text_delta", text=str(payload["text"]), **common)
        if event["kind"] == "model.tool_call_delta":
            return StreamEvent(
                kind="tool_call_delta",
                tool_call_index=int(payload["index"]),
                tool_call_id=str(payload["id"]),
                tool_name=str(payload["name"]),
                arguments_delta=str(payload["arguments_delta"]),
                **common,
            )
        if event["kind"] == "model.usage":
            return StreamEvent(
                kind="usage",
                usage=Usage(
                    input_tokens=int(payload["input_tokens"]),
                    output_tokens=int(payload["output_tokens"]),
                    total_tokens=int(payload["total_tokens"]),
                ),
                **common,
            )
        if event["kind"] == "tool.completed":
            trace = Agent._tool_trace(payload)
            return StreamEvent(
                kind="tool_result",
                tool_call_id=trace.call.id,
                tool_name=trace.call.name,
                tool_call=trace.call,
                tool_trace=trace,
                **common,
            )
        return None

    @staticmethod
    def _tool_trace(value: dict) -> ToolTrace:
        return ToolTrace(
            call=ToolCall(
                id=str(value["id"]),
                name=str(value["name"]),
                arguments=dict(value.get("arguments") or {}),
            ),
            result=str(value.get("result") or ""),
            is_error=bool(value.get("is_error")),
        )

    def switch_model(self, session_id: str, model_ref: str) -> str:
        normalized = self.models.resolve(model_ref).ref
        record = self.sessions.get(session_id)
        if record is None:
            self.sessions.create(
                session_id,
                model_ref=normalized,
                system_prompt=self._system_prompt(),
                tool_names=self.tools.names(),
                tool_schemas=self.tools.schemas(),
            )
        else:
            self.sessions.switch_model(session_id, normalized)
        return normalized

    async def switch_model_locked(self, session_id: str, model_ref: str) -> str:
        async with self._session_locks[session_id]:
            return self.switch_model(session_id, model_ref)

    def delete_session(self, session_id: str) -> bool:
        return self.sessions.delete(session_id)

    async def delete_session_locked(self, session_id: str) -> bool:
        async with self._session_locks[session_id]:
            return self.delete_session(session_id)
