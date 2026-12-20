"""Provider-neutral model identity used by the Hermes loop."""

from __future__ import annotations

from dataclasses import dataclass
from dataclasses import field as dataclass_field


@dataclass(frozen=True, slots=True)
class ModelRuntime:
    provider: str
    model: str
    base_url: str
    api_key: str = dataclass_field(repr=False)
    api_mode: str
    adapter: str
    headers: dict[str, str]
    timeout_seconds: float

    @property
    def ref(self) -> str:
        return f"{self.provider}:{self.model}"


__all__ = ["ModelRuntime"]
