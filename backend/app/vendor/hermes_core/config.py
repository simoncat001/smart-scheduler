"""Minimal configuration contracts owned by the four-core engine."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class AgentConfig:
    max_tool_iterations: int | None = None
    system_prompt: str = "You are a reliable AI agent. Use available tools when helpful."
    # Opt-in output continuation, bounded until a successful tool result. Each
    # new request passes the host model port's normal admission checks.
    max_output_continuations: int = 0
    max_parallel_tool_calls: int = 4

    def __post_init__(self) -> None:
        if type(self.max_parallel_tool_calls) is not int or not 1 <= self.max_parallel_tool_calls <= 16:
            raise ValueError("max_parallel_tool_calls must be an integer from 1 to 16")
        if type(self.max_output_continuations) is not int or self.max_output_continuations < 0:
            raise ValueError("max_output_continuations must be a nonnegative integer")
__all__ = ["AgentConfig"]
