"""Planning previews and explicit queue decisions, isolated from command dispatch."""
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
import json
from math import floor
from typing import Annotated, Literal
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import Field, model_validator
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError

from app.models import utcnow
from app.services.assistant_model import get_assistant_model
from app.services.exceptions import ConflictError, DomainError, NotFoundError
from app.workflows.models import PlanningDecision
from app.workflows.planner import build_plan, build_plans, current_plan
from app.workflows.planning_advisor import ExperimentRequest, advise_experiment, parse_intent
from app.workflows.planning_board import finish_board, read_board
from app.workflows.planning_insights import compare_options, impact
from app.workflows.planning_observations import observations
from app.workflows.planning_preflight import Preflight, device_suggestions, preflight
from app.workflows.planning_resources import configure, confirm_stopped, require_revision, snapshot
from app.workflows.schemas import Identifier, StrictModel


Mode = Literal["live", "demo", "replay"]
Strategy = Literal["balanced", "deadline", "flow"]
Revision = Annotated[str, Field(min_length=64, max_length=64)]
Name = Annotated[str, Field(min_length=1, max_length=120, pattern=r"\S")]
Priority = Annotated[int, Field(ge=1, le=10)]
Deadline = Annotated[int, Field(ge=-525600, le=525600)]
Duration = Annotated[int, Field(ge=1, le=525600)]
TTL = timedelta(minutes=10)


class Resource(StrictModel):
    revision: Revision
    name: Name
    gateway_id: Identifier
    adapter_id: Identifier
    instrument_code: Identifier | Literal[""] = ""
    managed: bool
    prior_stopped: bool = False
    capacity: int = Field(ge=1, le=16)
    status: Literal["available", "offline", "maintenance"]


class DueTime(StrictModel):
    deadline: Deadline | None = None
    deadline_at: str | None = Field(default=None, max_length=40)

    @model_validator(mode="after")
    def validate_time(self):
        if "deadline_at" in self.model_fields_set:
            if "deadline" in self.model_fields_set or not self.deadline_at:
                raise ValueError("截止时间只能填写一种，清空请使用 deadline=null")
            try:
                instant = datetime.fromisoformat(self.deadline_at)
                if instant.tzinfo is None:
                    raise ValueError
                self.deadline_at = instant.astimezone(UTC).isoformat()
            except (ValueError, OverflowError):
                raise ValueError("截止时间需要包含有效的日期、时间和时区") from None
        return self


class Override(DueTime):
    id: Name
    priority: Priority | None = None
    duration: Duration | None = None

    @model_validator(mode="after")
    def validate_change(self):
        if any(getattr(self, k) is None for k in self.model_fields_set - {"deadline"}):
            raise ValueError("优先级或耗时不可为空")
        return self


class Insertion(DueTime):
    id: str = Field(pattern=r"^extra-[a-zA-Z0-9_-]{1,64}$")
    name: Name
    priority: Priority
    duration: Duration
    resource_ids: list[Identifier] = Field(min_length=1, max_length=16)


class Scenario(StrictModel):
    mode: Mode
    revision: Revision
    horizon: int = Field(default=1440, ge=1, le=10080)
    overrides: list[Override] = Field(default_factory=list, max_length=120)
    extra: list[Insertion] = Field(default_factory=list, max_length=30)


class Preview(Scenario):
    strategy: Strategy = "balanced"
    scope_id: Name | None = None
    prompt: str = Field(default="", max_length=1000)
    use_model: bool = False


class Confirmed(StrictModel):
    confirmed: bool

    @model_validator(mode="after")
    def check_confirmation(self):
        if not self.confirmed:
            raise ValueError("请先确认操作")
        return self


class Apply(Confirmed):
    token: str = Field(min_length=36, max_length=36)


class Release(Confirmed):
    reason: str = Field(min_length=1, max_length=500, pattern=r"\S")


@contextmanager
def _errors():
    try:
        yield
    except DomainError as exc:
        code = 409 if isinstance(exc, ConflictError) else 404 if isinstance(exc, NotFoundError) else 400
        raise HTTPException(code, str(exc)) from exc
    except IntegrityError as exc:
        raise HTTPException(409, "资源已被其他操作更新，请刷新后重试") from exc


def _resources(board):
    return [row for row in board["resources"] if board["mode"] != "live" or row["managed"]]


def _plan(board, horizon, strategy="balanced"):
    try:
        return build_plan(board["tasks"], _resources(board), horizon=horizon, strategy=strategy)
    except ValueError as exc:
        raise DomainError(str(exc)) from exc


def _current(board, horizon):
    if board["mode"] == "live":
        board["current"] = current_plan(board["tasks"], _resources(board),
                                        board["anchor"].replace(tzinfo=None), horizon)
        board["current"]["tasks"] = [dict(item) for item in board["tasks"]]
        return board["current"]
    return _plan(board, horizon)


def _edit(task, values, anchor):
    task.update(values)
    if "duration" in values:
        task["duration_source"] = "manual"
    if "deadline_at" in values:
        offset = floor((datetime.fromisoformat(values["deadline_at"]) - anchor).total_seconds() / 60)
        if not -525600 <= offset <= 525600:
            raise DomainError("截止时间须在排程起点前后 365 天以内")
        task["deadline"] = offset
    elif "deadline" in values:
        task["deadline_at"] = (None if values["deadline"] is None else
                               (anchor + timedelta(minutes=values["deadline"])).isoformat())


def _scenario(board, body, *, comparing=False):
    if board["revision"] != body.revision:
        raise ConflictError("排程依据已变化，请刷新后重试")
    tasks = {item["id"]: item for item in board["tasks"]}
    resources = {item["id"] for item in _resources(board)}
    if len(tasks) + len(body.extra) > 120:
        raise DomainError("含插单每轮最多排程 120 项任务")
    # An unedited demo or replay uses the first (balanced) comparison result as its reference.
    reuse = comparing and body.mode != "live" and not (body.extra or body.overrides)
    previous = None if reuse else _current(board, body.horizon)
    for extra in body.extra:
        unique = set(extra.resource_ids)
        if extra.id in tasks or not unique <= resources or len(unique) != len(extra.resource_ids):
            raise DomainError("请检查模拟任务编号和候选设备")
        tasks[extra.id] = dict(ready=0, wait=0, depends_on=[], samples=0, deadline=None)
        _edit(tasks[extra.id], extra.model_dump(exclude_unset=True), board["anchor"])
        board["tasks"].append(tasks[extra.id])
    if len({item.id for item in body.overrides}) != len(body.overrides):
        raise DomainError("请合并同一任务的调整")
    for item in body.overrides:
        if item.id not in tasks:
            raise DomainError("待调整任务不存在")
        _edit(tasks[item.id], item.model_dump(exclude_unset=True), board["anchor"])
    return tasks, previous


def _preview(board, body, model):
    tasks, previous = _scenario(board, body)
    if body.scope_id and body.scope_id not in tasks:
        raise DomainError("指定的任务已离开队列，请重新选择")
    local = board["anchor"].astimezone(timezone(timedelta(hours=8)))
    targets = [tasks[body.scope_id]] if body.scope_id else board["tasks"]
    intent = parse_intent(body.prompt, targets, local, model) if body.prompt.strip() else {
        "source": "rules", "summary": "已生成预览，请核对设备安排和任务顺序。", "overrides": [],
    }
    for change in intent["overrides"]:
        _edit(tasks[change["id"]], change, board["anchor"])
    changed = (body.mode == "live" or body.strategy != "balanced" or body.extra or body.overrides or intent["overrides"])
    plan = _plan(board, body.horizon, body.strategy) if changed else previous
    board.update(intent=intent, plan=plan, impact=impact(previous, plan), token=None)


def _save_preview(session, board, body, now):
    if (body.mode != "live" or body.extra or board["truncated"] or not board["plan"]["entries"]
            or body.prompt.strip() and not board["intent"]["overrides"]):
        return
    positions = {entry["id"]: i for i, entry in enumerate(board["plan"]["entries"], start=1)}
    edited = {c.id: c.model_dump(exclude_unset=True) for c in body.overrides}
    for item in board["intent"]["overrides"]:
        edited.setdefault(item["id"], {}).update(item)
    changes = []
    for task in board["tasks"]:
        change = dict(id=task["id"], position=positions.get(task["id"]), priority=task["priority"])
        fields = edited.get(task["id"], {})
        if "duration" in fields:
            change["duration"] = task["duration"]
        if "deadline" in fields or "deadline_at" in fields:
            date = task["deadline_at"]
            change["deadline_at"] = datetime.fromisoformat(date).replace(tzinfo=None).isoformat() if date else None
        changes.append(change)
    session.execute(delete(PlanningDecision).where(
        PlanningDecision.applied_at.is_(None), PlanningDecision.created_at < now - TTL))
    board["token"] = str(uuid4())
    # A missing receipt leaves the queue revision unchanged. Stop trusting the forecast
    # as soon as an occupied slot reaches its estimated release time.
    release_times = (timedelta(minutes=t) for device in _resources(board) if device["status"] == "busy"
                     for t in device["available"] if t)
    expires = now + min(TTL, min(release_times, default=TTL))
    board["expires_at"] = expires.replace(tzinfo=UTC)
    payload = {"expires_at": expires.isoformat(), "changes": changes}
    session.add(PlanningDecision(id=board["token"], revision=board["revision"],
                                 changes_json=json.dumps(payload), created_at=now))
    session.commit()


def _apply(session, token, now):
    decision = session.scalar(select(PlanningDecision).where(PlanningDecision.id == token).with_for_update())
    if not decision or decision.revision == "manual-release" or decision.created_at + TTL <= now:
        raise ConflictError("预览已过期或不存在，请重新模拟")
    if decision.applied_at:
        raise ConflictError("该排程已经应用，请刷新队列")
    changes = json.loads(decision.changes_json)
    if isinstance(changes, dict):  # Older previews stored the change list directly.
        if datetime.fromisoformat(changes["expires_at"]) <= now:
            raise ConflictError("设备已到预计可用时间，请核对回执后重新试排")
        changes = changes["changes"]
    pool = snapshot(session, lock=True)
    require_revision(pool, decision.revision)
    rows = {q.node_run_id: q for q, *_ in pool.waiting}
    for change in changes:
        item = rows[change["id"]]
        item.position = change["position"]
        item.priority = change["priority"]
        if "duration" in change:
            item.duration = change["duration"]
        if "deadline_at" in change:
            item.deadline_at = datetime.fromisoformat(change["deadline_at"]) if change["deadline_at"] else None
    decision.applied_at = now
    session.commit()
    return {"applied": len(changes)}


def build_planning_router(get_session):
    router = APIRouter(prefix="/api/v1/planning", tags=["planning"])

    @router.post("/preflight")
    def preview_workflow(body: Preflight, session=Depends(get_session)):
        with _errors():
            return preflight(session, body, utcnow())

    @router.get("/device-suggestions")
    def suggest_resources(session=Depends(get_session)):
        with _errors():
            return {"suggestions": device_suggestions(session)}

    @router.get("/revision")
    def revision(session=Depends(get_session)):
        with _errors():
            return {"revision": snapshot(session).revision, "now": utcnow().replace(tzinfo=UTC)}

    @router.get("/board")
    def board(mode: Mode = "live", horizon: int = Query(1440, ge=1, le=10080), session=Depends(get_session)):
        with _errors():
            data = read_board(session, mode, utcnow())
            session.rollback()
            if mode == "live":
                _current(data, horizon)
            data["plan"] = _plan(data, horizon)
            if mode == "live":
                data["impact"] = impact(data["current"], data["plan"])
            return finish_board(data)

    @router.post("/compare")
    def compare(body: Scenario, session=Depends(get_session)):
        with _errors():
            data = read_board(session, body.mode, utcnow())
            session.rollback()
            _, previous = _scenario(data, body, comparing=True)
            try:
                plans = build_plans(data["tasks"], _resources(data), horizon=body.horizon)
            except ValueError as exc:
                raise DomainError(str(exc)) from exc
            return dict(revision=data["revision"], anchor=data["anchor"],
                        **compare_options(previous or plans[0], plans, body.horizon))

    @router.post("/simulate")
    def simulate(body: Preview, request: Request, session=Depends(get_session)):
        with _errors():
            now = utcnow()
            data = read_board(session, body.mode, now)
            session.rollback()  # Never hold a database transaction during model calls or optimization.
            model = None
            if body.use_model and body.prompt.strip():
                try:
                    model = get_assistant_model(request)
                except HTTPException:
                    pass
            _preview(data, body, model)
            _save_preview(session, data, body, now)
            return finish_board(data)

    @router.post("/apply")
    def apply(body: Apply, session=Depends(get_session)):
        with _errors():
            return _apply(session, body.token, utcnow())

    @router.put("/resources/{resource_id}")
    def resource(resource_id: Identifier, body: Resource, session=Depends(get_session)):
        with _errors():
            configure(session, resource_id, body, now=utcnow())
            session.commit()
            return {"id": resource_id}

    @router.post("/release/{reservation_id}")
    def release(reservation_id: str, body: Release, session=Depends(get_session)):
        with _errors():
            confirm_stopped(session, reservation_id, body.reason.strip(), utcnow())
            session.commit()
            return {"released": reservation_id}

    @router.get("/observations")
    def history(metric: str = Query(min_length=1, max_length=200),
                parameters: str = Query(min_length=1, max_length=1211), session=Depends(get_session)):
        names = [name.strip() for name in parameters.split(",")]
        if len(names) > 12 or any(not name or len(name) > 100 for name in names) or len(set(names)) != len(names):
            raise HTTPException(422, "请输入 1 到 12 个不同的参数名称")
        return {"observations": observations(session, metric, names)}

    @router.post("/experiment")
    def experiment(body: ExperimentRequest):
        return advise_experiment(body.model_dump())

    return router
