from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

ExecutionEventType = Literal[
    "action_started",
    "action_completed",
    "action_failed",
    "action_blocked",
    "action_suspended",
]
ExecutionStatus = Literal["running", "succeeded", "failed", "blocked", "suspended"]
ObservationKind = Literal["state", "screenshot", "uia", "multimodal", "combined"]
_EVENT_STATUS = {
    "action_started": "running",
    "action_completed": "succeeded",
    "action_failed": "failed",
    "action_blocked": "blocked",
    "action_suspended": "suspended",
}
_OBSERVATION_KINDS = {"state", "screenshot", "uia", "multimodal", "combined"}


def _required(value: str, label: str) -> str:
    normalized = str(value or "").strip()
    if not normalized:
        raise ValueError(f"{label} cannot be empty")
    return normalized


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return _utc(value)
    return _utc(datetime.fromisoformat(str(value).replace("Z", "+00:00")))


@dataclass(frozen=True, slots=True)
class ExecutionCorrelation:
    """Causal identity shared by Hermes, admission, executor, and memory."""

    run_id: str
    turn_id: str
    plan_step_id: str
    action_id: str

    def __post_init__(self) -> None:
        for name in ("run_id", "turn_id", "plan_step_id", "action_id"):
            object.__setattr__(self, name, _required(getattr(self, name), name))


@dataclass(frozen=True, slots=True)
class ExecutionTarget:
    application_identity: str
    instrument_id: int | None = None
    window_handle: int | None = None
    window_role: str = ""
    process_name: str = ""
    process_path: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "application_identity",
            _required(self.application_identity, "application_identity"),
        )
        if self.instrument_id is not None and self.instrument_id < 1:
            raise ValueError("instrument_id must be positive")
        if self.window_handle is not None and self.window_handle < 1:
            raise ValueError("window_handle must be positive")


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    artifact_id: str
    uri: str
    media_type: str
    checksum: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "artifact_id", _required(self.artifact_id, "artifact_id"))
        object.__setattr__(self, "uri", _required(self.uri, "uri"))
        object.__setattr__(self, "media_type", _required(self.media_type, "media_type"))


@dataclass(frozen=True, slots=True)
class Observation:
    observation_id: str
    kind: ObservationKind
    target: ExecutionTarget
    captured_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    data: dict[str, Any] = field(default_factory=dict)
    artifacts: tuple[ArtifactRef, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "observation_id",
            _required(self.observation_id, "observation_id"),
        )
        object.__setattr__(self, "captured_at", _utc(self.captured_at))
        if self.kind not in _OBSERVATION_KINDS:
            raise ValueError(f"unsupported observation kind: {self.kind}")


@dataclass(frozen=True, slots=True)
class AdmittedAction:
    """An exact action already approved by the host Action Admission boundary."""

    correlation: ExecutionCorrelation
    action_code: str
    target: ExecutionTarget
    permit_id: str
    proposal_hash: str
    admission_proof: dict[str, Any]
    parameters: dict[str, Any] = field(default_factory=dict)
    admitted_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        object.__setattr__(self, "action_code", _required(self.action_code, "action_code"))
        object.__setattr__(self, "permit_id", _required(self.permit_id, "permit_id"))
        object.__setattr__(
            self,
            "proposal_hash",
            _required(self.proposal_hash, "proposal_hash"),
        )
        if not self.admission_proof:
            raise ValueError("admission_proof cannot be empty")
        proof_permit_id = str(self.admission_proof.get("permit_id") or "")
        proof_proposal_hash = str(self.admission_proof.get("proposal_hash") or "")
        if proof_permit_id != self.permit_id:
            raise ValueError("admission_proof permit_id mismatch")
        if proof_proposal_hash != self.proposal_hash:
            raise ValueError("admission_proof proposal_hash mismatch")
        object.__setattr__(self, "admitted_at", _utc(self.admitted_at))


@dataclass(frozen=True, slots=True)
class ExecutionEnvelope:
    """Versioned executor feedback that can be audited and projected into memory."""

    event_id: str
    correlation: ExecutionCorrelation
    sequence: int
    event_type: ExecutionEventType
    status: ExecutionStatus
    action_code: str
    target: ExecutionTarget
    permit_id: str
    started_at: datetime
    completed_at: datetime | None = None
    duration_ms: int = 0
    before: Observation | None = None
    after: Observation | None = None
    artifacts: tuple[ArtifactRef, ...] = ()
    postcondition: dict[str, Any] = field(default_factory=dict)
    output: dict[str, Any] = field(default_factory=dict)
    error_code: str = ""
    error_message: str = ""
    verified: bool = False
    schema_version: str = "1.0"

    def __post_init__(self) -> None:
        object.__setattr__(self, "event_id", _required(self.event_id, "event_id"))
        object.__setattr__(self, "action_code", _required(self.action_code, "action_code"))
        object.__setattr__(self, "permit_id", _required(self.permit_id, "permit_id"))
        object.__setattr__(self, "schema_version", _required(self.schema_version, "schema_version"))
        if self.sequence < 0:
            raise ValueError("sequence cannot be negative")
        if self.duration_ms < 0:
            raise ValueError("duration_ms cannot be negative")
        object.__setattr__(self, "started_at", _utc(self.started_at))
        if self.completed_at is not None:
            completed_at = _utc(self.completed_at)
            if completed_at < self.started_at:
                raise ValueError("completed_at cannot precede started_at")
            object.__setattr__(self, "completed_at", completed_at)
        expected_status = _EVENT_STATUS.get(self.event_type)
        if expected_status is None:
            raise ValueError(f"unsupported execution event type: {self.event_type}")
        if self.status != expected_status:
            raise ValueError(f"{self.event_type} requires {expected_status} status")
        if self.verified and self.status != "succeeded":
            raise ValueError("only succeeded execution can be verified")

    def to_dict(self) -> dict[str, Any]:
        return _json_value(asdict(self))

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> ExecutionEnvelope:
        before = value.get("before")
        after = value.get("after")
        return cls(
            event_id=str(value.get("event_id") or ""),
            correlation=ExecutionCorrelation(**dict(value.get("correlation") or {})),
            sequence=int(value.get("sequence") or 0),
            event_type=str(value.get("event_type") or "action_failed"),  # type: ignore[arg-type]
            status=str(value.get("status") or "failed"),  # type: ignore[arg-type]
            action_code=str(value.get("action_code") or ""),
            target=ExecutionTarget(**dict(value.get("target") or {})),
            permit_id=str(value.get("permit_id") or ""),
            started_at=_datetime(value.get("started_at")),
            completed_at=(
                _datetime(value.get("completed_at")) if value.get("completed_at") else None
            ),
            duration_ms=int(value.get("duration_ms") or 0),
            before=_observation(before) if isinstance(before, dict) else None,
            after=_observation(after) if isinstance(after, dict) else None,
            artifacts=tuple(_artifact(item) for item in value.get("artifacts") or []),
            postcondition=dict(value.get("postcondition") or {}),
            output=dict(value.get("output") or {}),
            error_code=str(value.get("error_code") or ""),
            error_message=str(value.get("error_message") or ""),
            verified=bool(value.get("verified", False)),
            schema_version=str(value.get("schema_version") or "1.0"),
        )


def _artifact(value: dict[str, Any]) -> ArtifactRef:
    return ArtifactRef(
        artifact_id=str(value.get("artifact_id") or ""),
        uri=str(value.get("uri") or ""),
        media_type=str(value.get("media_type") or ""),
        checksum=str(value.get("checksum") or ""),
        metadata=dict(value.get("metadata") or {}),
    )


def _observation(value: dict[str, Any]) -> Observation:
    return Observation(
        observation_id=str(value.get("observation_id") or ""),
        kind=str(value.get("kind") or "state"),  # type: ignore[arg-type]
        target=ExecutionTarget(**dict(value.get("target") or {})),
        captured_at=_datetime(value.get("captured_at")),
        data=dict(value.get("data") or {}),
        artifacts=tuple(_artifact(item) for item in value.get("artifacts") or []),
    )


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return _utc(value).isoformat()
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return value


__all__ = [
    "AdmittedAction",
    "ArtifactRef",
    "ExecutionCorrelation",
    "ExecutionEnvelope",
    "ExecutionEventType",
    "ExecutionStatus",
    "ExecutionTarget",
    "Observation",
    "ObservationKind",
]
