"""Workflow assistant HTTP bindings. Only accepted turns commit conversation state."""
import hashlib
import re
import secrets
from contextlib import contextmanager
from threading import Lock
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, model_validator
from sqlalchemy.exc import SQLAlchemyError

from app.assistant_runtime.errors import (
    AssistantConfigurationError, AssistantGatewayError, AssistantOutputError, StoreConflictError, StoreNotFoundError,
)
from app.services.assistant_model import AssistantModel, get_assistant_model
from app.services.exceptions import NotFoundError
from app.workflows.assistant_diagnosis import diagnose_execution
from app.workflows.assistant_draft import generate_draft
from app.workflows.assistant_settings import effective_assistant_settings, register_assistant_settings
from app.workflows.assistant_tools import workflow_tools
from app.workflows.runs import WorkflowRunService
from app.workflows.schemas import DraftGraph


class TurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: UUID | None = None
    request_id: UUID | None = None


class DraftRequest(TurnRequest):
    prompt: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=4000)]
    workflow_id: UUID | None = None
    base_graph: DraftGraph | None = None

    @model_validator(mode="after")
    def require_canvas_and_workflow_together(self):
        if (self.workflow_id is None) != (self.base_graph is None):
            raise ValueError("workflow_id 和 base_graph 必须同时提供")
        return self


class DiagnosisRequest(TurnRequest):
    question: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]


class NoteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1000)]


class EditNoteRequest(NoteRequest):
    expected_revision: int = Field(ge=1)


class MemoryLifecycleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["activate", "archive", "expire", "set_expiry", "refute"]
    expected_revision: int = Field(ge=1)
    expires_at: AwareDatetime | None = None


_SCOPE = Annotated[str, Query(pattern=(
    r"^(draft(:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})?|execution:[0-9a-zA-Z_-]{1,64})$"
))]
_COOKIE = "scheduler_assistant_owner"
_store_lock = Lock()


def _scope(request, response, scope):
    owner = request.cookies.get(_COOKIE, "")
    if not re.fullmatch(r"[0-9a-f]{64}", owner):
        owner = secrets.token_hex(32)
        if request.method == "POST" or request.url.path.endswith("/workflow-assistant/sessions"):
            response.set_cookie(_COOKIE, owner, httponly=True, samesite="strict",
                                secure=request.url.scheme == "https", max_age=365 * 86400, path="/api/v1")
    return hashlib.sha256(owner.encode()).hexdigest() + ":" + scope


@contextmanager
def _assistant_errors():
    try:
        yield
    except (StoreNotFoundError, NotFoundError) as exc:
        raise HTTPException(404, str(exc)) from None
    except StoreConflictError as exc:
        raise HTTPException(409, str(exc)) from None
    except (AssistantGatewayError, AssistantOutputError) as exc:
        raise HTTPException(502, str(exc)) from None
    except AssistantConfigurationError as exc:
        raise HTTPException(503, str(exc)) from None
    except SQLAlchemyError:
        raise HTTPException(503, "助手数据暂时不可用，请检查数据库连接。") from None


def get_assistant_store(request: Request):
    with _store_lock, _assistant_errors():
        state = request.app.state
        url = effective_assistant_settings(state.settings).database_url
        if not url and state.settings.database_url.startswith(("sqlite:", "postgres:", "postgresql:", "postgresql+psycopg:")):
            url = state.settings.database_url
        if not url:
            raise AssistantConfigurationError("请在助手配置页设置 PostgreSQL 目标库。")
        if getattr(state, "assistant_store_url", None) != url or getattr(state, "assistant_store", None) is None:
            from app.assistant_runtime.storage import AssistantStore

            try:
                replacement = AssistantStore(url)
            except ValueError:
                raise AssistantConfigurationError("助手数据库配置无效，请检查连接设置。") from None
            old = getattr(state, "assistant_store", None)
            state.assistant_store, state.assistant_store_url = replacement, url
            if old is not None:
                old.close()
        return state.assistant_store


def build_assistant_router(get_session):
    router = APIRouter(prefix="/api/v1", tags=["workflow assistant"])
    register_assistant_settings(router)

    def run_turn(store, scope, body, model, question, invoke, answer_key, *, request_context=None):
        def execute(turn):
            bound = model.for_turn(turn, workflow_tools) if isinstance(model, AssistantModel) else model
            result = invoke(bound)
            turn.record_turn(question, result[answer_key])
            return result

        with _assistant_errors():
            return store.run_turn(scope, str(body.session_id) if body.session_id else None,
                                  request_id=str(body.request_id) if body.request_id else None,
                                  request={"question": question, **(request_context or {})}, invoke=execute)

    @router.post("/executions/{execution_id}/assistant/diagnose")
    def diagnose(execution_id: UUID, body: DiagnosisRequest, request: Request, response: Response,
                 session=Depends(get_session), model=Depends(get_assistant_model), store=Depends(get_assistant_store)):
        execution_id = str(execution_id)
        scope = _scope(request, response, "execution:" + execution_id)
        return run_turn(store, scope, body, model, body.question,
                        lambda bound: diagnose_execution(session, execution_id, body.question, bound), "answer")

    @router.post("/workflow-assistant/draft")
    def draft(body: DraftRequest, request: Request, response: Response,
              session=Depends(get_session), model=Depends(get_assistant_model), store=Depends(get_assistant_store)):
        scope = "draft"
        context = None
        if body.workflow_id is not None:
            workflow_id = str(body.workflow_id)
            with _assistant_errors(), session.begin():
                WorkflowRunService(session).definition(workflow_id)
            scope = f"draft:{workflow_id}"
            context = {"workflow_id": workflow_id, "base_graph": body.base_graph.model_dump(mode="json", by_alias=True)}
        return run_turn(store, _scope(request, response, scope), body, model, body.prompt,
                        lambda bound: generate_draft(body.prompt, bound, base_graph=body.base_graph), "summary",
                        request_context=context)

    @router.get("/workflow-assistant/sessions")
    def sessions(scope: _SCOPE, request: Request, response: Response, store=Depends(get_assistant_store)):
        with _assistant_errors():
            return {"sessions": store.list_sessions(_scope(request, response, scope))}

    @router.get("/workflow-assistant/sessions/{session_id}")
    def history(session_id: UUID, scope: _SCOPE, request: Request, response: Response, store=Depends(get_assistant_store)):
        with _assistant_errors():
            item = store.history(_scope(request, response, scope), str(session_id))
            return {"session_id": str(session_id), "turns": item["turns"]}

    @router.delete("/workflow-assistant/sessions/{session_id}", status_code=204)
    def forget(session_id: UUID, scope: _SCOPE, request: Request, response: Response, store=Depends(get_assistant_store)):
        with _assistant_errors():
            store.forget(_scope(request, response, scope), str(session_id))
        return Response(status_code=204)

    @router.get("/workflow-assistant/memories")
    def memories(scope: _SCOPE, request: Request, response: Response,
                 include_inactive: bool = False, store=Depends(get_assistant_store)):
        with _assistant_errors():
            return {"memories": store.list_memories(_scope(request, response, scope), include_inactive=include_inactive)}

    @router.get("/workflow-assistant/memories/detail")
    def memory_detail(scope: _SCOPE, request: Request, response: Response, ref: str = Query(min_length=1, max_length=512),
                      offset: int = Query(0, ge=0), max_chars: int = Query(800, ge=1, le=800),
                      store=Depends(get_assistant_store)):
        with _assistant_errors():
            return store.read_memory_detail(_scope(request, response, scope), ref, offset=offset, max_chars=max_chars)

    @router.get("/workflow-assistant/memories/{memory_id}/audit")
    def memory_audit(memory_id: UUID, scope: _SCOPE, request: Request, response: Response, store=Depends(get_assistant_store)):
        with _assistant_errors():
            return {"revisions": store.memory_audit(_scope(request, response, scope), str(memory_id))}

    @router.patch("/workflow-assistant/memories/{memory_id}")
    def edit_memory(memory_id: UUID, scope: _SCOPE, body: EditNoteRequest, request: Request, response: Response,
                    store=Depends(get_assistant_store)):
        with _assistant_errors():
            try:
                return store.update_memory(_scope(request, response, scope), str(memory_id), body.text,
                                           expected_revision=body.expected_revision)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None

    @router.post("/workflow-assistant/memories/{memory_id}/lifecycle")
    def memory_lifecycle(memory_id: UUID, scope: _SCOPE, body: MemoryLifecycleRequest, request: Request,
                         response: Response, store=Depends(get_assistant_store)):
        with _assistant_errors():
            try:
                return store.change_memory_lifecycle(_scope(request, response, scope), str(memory_id), body.action,
                                                     expected_revision=body.expected_revision, expires_at=body.expires_at)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None

    @router.post("/workflow-assistant/sessions/{session_id}/memories")
    def remember(session_id: UUID, body: NoteRequest, scope: _SCOPE, request: Request, response: Response,
                 store=Depends(get_assistant_store)):
        with _assistant_errors():
            try:
                return store.remember(_scope(request, response, scope), str(session_id), body.text)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None

    @router.delete("/workflow-assistant/memories/{memory_id}", status_code=204)
    def forget_note(memory_id: UUID, scope: _SCOPE, request: Request, response: Response, store=Depends(get_assistant_store)):
        with _assistant_errors():
            store.forget_memory(_scope(request, response, scope), str(memory_id))
        return Response(status_code=204)

    return router
