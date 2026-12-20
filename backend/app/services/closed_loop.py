from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
from typing import Any, TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.enums import ExecutionStatus
from app.models import (
    Campaign,
    CampaignScheduleLink,
    ClosedLoopEvent,
    DataPackage,
    Execution,
    FeedbackEvent,
    RecommendationRecord,
    Schedule,
    utcnow,
)
from app.schemas import (
    DataPackageCreate,
    EdgeContextRead,
    ExecutionSamplePlanRead,
    SamplePlanItemRead,
)
from app.services.data_packages import (
    VALIDATED_STATUSES,
    apply_data_package_snapshot,
    has_manage_db_reference,
    prepare_data_package,
    refresh_data_package_snapshot,
)
from app.services.exceptions import ConflictError, NotFoundError
from app.workflows.ownership import is_workflow_execution, require_legacy_execution

if TYPE_CHECKING:
    from app.workflows.results import PreparedResult


def _dump_json(value: Any) -> str:
    return json.dumps(value or {}, separators=(",", ":"), sort_keys=True)


def _load_json(value: str | None) -> dict[str, Any]:
    if not value:
        return {}
    return json.loads(value)


def _coerce_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass(slots=True)
class DataPackageIngestResult:
    context_revision: int
    data_package: DataPackage
    execution: Execution | None
    round_completed: bool
    missing_steps: list[dict[str, Any]]


class ClosedLoopService:
    def __init__(self, session: Session, *, workflow_topic_prefix: str = "scheduler") -> None:
        self.session = session
        self.workflow_topic_prefix = workflow_topic_prefix

    def prepare_workflow_data_package(self, payload: DataPackageCreate):
        if self.session.new or self.session.dirty or self.session.deleted:
            raise ConflictError("prepare workflow data packages in a clean API session before state writes")
        from app.workflows.results import ResultService, require_request_id, upload_request

        execution = self._resolve_execution(payload)
        if not is_workflow_execution(self.session, execution.id):
            return None
        require_request_id(payload.request_id)
        if not payload.component_id:
            raise ConflictError("workflow data package requires component_id")
        service = ResultService(self.session, self.workflow_topic_prefix)
        if service.lookup(payload.request_id, upload_request("data-package", payload)) is not None:
            return {}, {}, None
        attempt = service.resolve(
            execution.id, payload.instrument_code, payload.component_id, payload.node_run_id, payload.attempt)
        prepared = service.pin(attempt, upload_request("data-package", payload))
        batch_id = _load_json(execution.dispatch_payload).get("experiment_batch_id")
        if self.session.new or self.session.dirty or self.session.deleted:
            raise ConflictError("prepare workflow data packages in a clean API session before state writes")
        self.session.rollback()
        return prepared.with_data(prepare_data_package(payload, experiment_batch_id=batch_id))

    def reconcile_execution_feedbacks(
        self,
        executions: list[Execution],
        *,
        commit: bool = True,
    ) -> bool:
        repaired = False
        for execution in executions:
            repaired = self._reconcile_execution_feedback(execution) or repaired

        if repaired and commit:
            self.session.commit()
            for execution in executions:
                self.session.refresh(execution)
        return repaired

    def _reconcile_execution_feedback(self, execution: Execution) -> bool:
        if is_workflow_execution(self.session, execution.id):
            return False
        if execution.status == ExecutionStatus.AWAITING_FEEDBACK.value:
            return False

        latest_event = self.session.scalar(
            select(FeedbackEvent)
            .where(FeedbackEvent.execution_id == execution.id)
            .order_by(FeedbackEvent.created_at.desc(), FeedbackEvent.id.desc())
            .limit(1)
        )
        if latest_event is None or not latest_event.observation:
            return False
        if latest_event.observation == (execution.feedback_observation or "{}"):
            return False

        execution.feedback_observation = latest_event.observation
        self.session.add(execution)
        return True

    def ensure_campaign_for_schedule(
        self,
        schedule: Schedule,
        payload: dict[str, Any] | None = None,
        *,
        now: datetime | None = None,
    ) -> Campaign:
        link = self.session.get(CampaignScheduleLink, schedule.id)
        if link is not None:
            campaign = self.session.get(Campaign, link.campaign_id)
            if campaign is None:
                raise NotFoundError(f"campaign {link.campaign_id} not found")
            return campaign

        now = now or utcnow()
        payload = payload or _load_json(schedule.payload)
        objective = str(payload.get("objective") or "").strip()
        stop_condition = str(payload.get("stop_condition") or "").strip()
        target_hardness = payload.get("target_hardness_gpa")
        if not objective and target_hardness not in (None, ""):
            objective = f"maximize hardness to >= {target_hardness} GPa"
        if not stop_condition:
            stop_condition = self._derive_stop_condition(payload)

        campaign = Campaign(
            name=str(payload.get("sample_batch") or schedule.name or schedule.id),
            objective=objective,
            stop_condition=stop_condition,
            current_round=0,
            max_round=_coerce_int(payload.get("max_round")),
            global_status="active",
            metadata_json=_dump_json(
                {
                    "schedule_name": schedule.name,
                    "target": schedule.target,
                    "sample_batch": payload.get("sample_batch"),
                    "workflow_kind": payload.get("workflow_kind"),
                }
            ),
            created_at=now,
            updated_at=now,
        )

        created = False
        try:
            with self.session.begin_nested():
                self.session.add(campaign)
                self.session.flush()
                self.session.add(
                    CampaignScheduleLink(
                        schedule_id=schedule.id,
                        campaign_id=campaign.id,
                        created_at=now,
                    )
                )
                self.session.flush()
                created = True
        except IntegrityError:
            link = self.session.get(CampaignScheduleLink, schedule.id)
            if link is None:
                raise
            campaign = self.session.get(Campaign, link.campaign_id)
            if campaign is None:
                raise NotFoundError(f"campaign {link.campaign_id} not found")
            return campaign

        if not created:
            return campaign

        self.record_event(
            "task.created",
            campaign_id=campaign.id,
            schedule_id=schedule.id,
            task_id=schedule.id,
            run_id=None,
            payload={
                "schedule_name": schedule.name,
                "target": schedule.target,
                "sample_batch": payload.get("sample_batch"),
                "objective": campaign.objective,
                "stop_condition": campaign.stop_condition,
            },
            created_at=now,
        )
        return campaign

    def campaign_for_schedule(self, schedule_id: str) -> Campaign | None:
        link = self.session.get(CampaignScheduleLink, schedule_id)
        if link is None:
            return None
        return self.session.get(Campaign, link.campaign_id)

    def list_campaigns(self, *, limit: int = 100) -> list[Campaign]:
        return list(
            self.session.scalars(
                select(Campaign).order_by(Campaign.updated_at.desc()).limit(limit)
            )
        )

    def get_campaign(self, campaign_id: str) -> Campaign:
        campaign = self.session.get(Campaign, campaign_id)
        if campaign is None:
            raise NotFoundError(f"campaign {campaign_id} not found")
        return campaign

    def record_dispatch(
        self,
        *,
        schedule: Schedule,
        execution: Execution,
        dispatch_payload: dict[str, Any],
        now: datetime | None = None,
    ) -> Campaign:
        now = now or utcnow()
        campaign = self.ensure_campaign_for_schedule(schedule, dispatch_payload, now=now)
        # MySQL enforces the closed_loop_events execution_id foreign key immediately,
        # so the execution row must exist before we append dispatch events.
        self.session.flush()
        round_index = _coerce_int(dispatch_payload.get("experiment_round_index")) or 0
        if round_index > campaign.current_round:
            campaign.current_round = round_index
            campaign.updated_at = now
        if campaign.global_status != "active":
            campaign.global_status = "active"

        self.record_event(
            "task.dispatched",
            campaign_id=campaign.id,
            schedule_id=schedule.id,
            execution_id=execution.id,
            task_id=schedule.id,
            run_id=execution.id,
            payload={
                "experiment_batch_id": dispatch_payload.get("experiment_batch_id"),
                "experiment_round_index": round_index,
                "instrument_components": dispatch_payload.get("instrument_components"),
            },
            created_at=now,
        )
        self.record_event(
            "run.started",
            campaign_id=campaign.id,
            schedule_id=schedule.id,
            execution_id=execution.id,
            task_id=schedule.id,
            run_id=execution.id,
            payload={
                "status": execution.status,
                "experiment_batch_id": dispatch_payload.get("experiment_batch_id"),
            },
            created_at=now,
        )
        return campaign

    def record_feedback(
        self,
        *,
        schedule: Schedule,
        execution: Execution,
        outcome: str,
        observation: dict[str, Any],
        now: datetime | None = None,
    ) -> None:
        now = now or utcnow()
        campaign = self.ensure_campaign_for_schedule(schedule, _load_json(schedule.payload), now=now)
        if schedule.status == "paused":
            campaign.global_status = "paused"
        else:
            campaign.global_status = "active"
        campaign.updated_at = now

        event_type = {
            "success": "run.completed",
            "partial": "run.completed",
            "failure": "run.failed",
            "timeout": "run.timeout",
        }.get(outcome, "run.updated")
        self.record_event(
            event_type,
            campaign_id=campaign.id,
            schedule_id=schedule.id,
            execution_id=execution.id,
            task_id=schedule.id,
            run_id=execution.id,
            payload={
                "outcome": outcome,
                "closed_loop_ready": bool(observation.get("closed_loop_ready")),
                "workflow_progress": observation.get("workflow_progress"),
                "auto_dispatch": observation.get("auto_dispatch"),
            },
            created_at=now,
        )

    def ingest_data_package(
        self,
        payload: DataPackageCreate,
        *,
        now: datetime | None = None,
        prepared: PreparedResult | tuple | None = None,
        commit: bool = True,
    ) -> DataPackageIngestResult:
        from app.workflows.run_context import capture_run_context
        from app.schemas import InstrumentUploadCreate
        from app.services.acquisition import InstrumentUploadService

        now = now or utcnow()
        execution = self._resolve_execution(payload)
        if is_workflow_execution(self.session, execution.id):
            from app.workflows.results import PreparedResult, ResultService, require_request_id, upload_request

            require_request_id(payload.request_id)
            service = ResultService(self.session, self.workflow_topic_prefix)
            if service.lookup(payload.request_id, upload_request("data-package", payload)) is None and not isinstance(prepared, PreparedResult):
                if prepared is not None and payload.node_run_id is None:
                    raise ConflictError("prepared workflow results must preserve node attempt identity")
                attempt = service.resolve(execution.id, payload.instrument_code, payload.component_id, payload.node_run_id, payload.attempt)
                pinned = service.pin(attempt, upload_request("data-package", payload))
                if prepared is None:
                    if has_manage_db_reference(payload):
                        raise ConflictError("prepare workflow data package parsing outside the state transaction first")
                    prepared = prepare_data_package(payload)
                prepared = pinned.with_data(prepared)
            package, execution = service.ingest_package(payload, prepared, now)
            revision = capture_run_context(self.session, execution.id)["revision"]
            if commit:
                self.session.commit()
                self.session.refresh(package)
                self.session.refresh(execution)
            progress = _load_json(execution.feedback_observation).get("workflow_progress", {})
            return DataPackageIngestResult(data_package=package, execution=execution, context_revision=revision,
                round_completed=bool(progress.get("is_complete")), missing_steps=progress.get("missing_steps", []))
        require_legacy_execution(self.session, execution.id)
        schedule = self.session.get(Schedule, execution.schedule_id)
        if schedule is None:
            raise NotFoundError(f"schedule {execution.schedule_id} not found")

        campaign = self.ensure_campaign_for_schedule(schedule, _load_json(schedule.payload), now=now)
        dispatch_payload = _load_json(execution.dispatch_payload)
        instrument_components = dispatch_payload.get("instrument_components", {})
        component = (
            instrument_components.get(payload.instrument_code)
            if isinstance(instrument_components, dict)
            else None
        )
        component_id = payload.component_id or (
            str(component.get("component_id")) if isinstance(component, dict) else None
        )
        instrument_id = payload.instrument_id or component_id or payload.instrument_code
        experiment_batch_id = payload.experiment_batch_id or dispatch_payload.get("experiment_batch_id")
        run_id = execution.id
        task_id = execution.schedule_id
        standard_ref, scheduler_observation, live_record = prepare_data_package(payload, experiment_batch_id=experiment_batch_id)

        data_package = DataPackage(
            campaign_id=campaign.id,
            schedule_id=schedule.id,
            execution_id=execution.id,
            task_id=task_id,
            run_id=run_id,
            experiment_batch_id=experiment_batch_id,
            instrument_code=payload.instrument_code,
            instrument_id=str(instrument_id),
            component_id=component_id,
            sample_id=payload.sample_id
            or str(dispatch_payload.get("sample_id") or experiment_batch_id or ""),
            package_kind=payload.package_kind,
            template_id=payload.template_id,
            template_version=payload.template_version,
            validation_status=payload.validation_status,
            manage_db_record_id=payload.manage_db_record_id,
            note=payload.note,
            created_at=now,
            updated_at=now,
        )
        apply_data_package_snapshot(
            data_package,
            standard_ref=standard_ref,
            scheduler_observation=scheduler_observation,
            manage_db_record=live_record,
            fetched_at=now,
        )
        self.session.add(data_package)
        self.session.flush()

        self.record_event(
            "data.uploaded",
            campaign_id=campaign.id,
            schedule_id=schedule.id,
            execution_id=execution.id,
            data_package_id=data_package.id,
            task_id=task_id,
            run_id=run_id,
            payload={
                "instrument_code": payload.instrument_code,
                "instrument_id": instrument_id,
                "component_id": component_id,
                "validation_status": payload.validation_status,
                "template_id": payload.template_id,
            },
            created_at=now,
        )
        if payload.validation_status in VALIDATED_STATUSES:
            self.record_event(
                "data.validated",
                campaign_id=campaign.id,
                schedule_id=schedule.id,
                execution_id=execution.id,
                data_package_id=data_package.id,
                task_id=task_id,
                run_id=run_id,
                payload={
                    "instrument_code": payload.instrument_code,
                    "validation_status": payload.validation_status,
                },
                created_at=now,
            )

        round_completed = False
        missing_steps: list[dict[str, Any]] = []
        updated_execution: Execution | None = None
        if (
            component_id
            and experiment_batch_id
            and payload.validation_status in VALIDATED_STATUSES
        ):
            upload_result = InstrumentUploadService(self.session).ingest_upload(
                InstrumentUploadCreate(
                    instrument_code=payload.instrument_code,
                    component_id=component_id,
                    experiment_batch_id=str(experiment_batch_id),
                    observation=scheduler_observation,
                    note=payload.note,
                ),
                now=now,
                commit=False,
            )
            round_completed = upload_result.round_completed
            missing_steps = upload_result.missing_steps
            updated_execution = upload_result.execution
            self.record_event(
                "instrument.uploaded",
                campaign_id=campaign.id,
                schedule_id=schedule.id,
                execution_id=updated_execution.id,
                data_package_id=data_package.id,
                task_id=task_id,
                run_id=run_id,
                payload={
                    "instrument_code": payload.instrument_code,
                    "round_completed": round_completed,
                    "missing_steps": missing_steps,
                },
                created_at=now,
            )

        revision = capture_run_context(self.session, data_package.execution_id)["revision"]
        if commit:
            self.session.commit()
            self.session.refresh(data_package)
            if updated_execution is not None:
                self.session.refresh(updated_execution)

        return DataPackageIngestResult(
            data_package=data_package, context_revision=revision,
            execution=updated_execution,
            round_completed=round_completed,
            missing_steps=missing_steps,
        )

    def build_run_view(
        self,
        run_id: str,
    ) -> tuple[Campaign | None, Execution, list[DataPackage], list[RecommendationRecord], list[ClosedLoopEvent]]:
        execution = self.session.get(Execution, run_id)
        if execution is None:
            raise NotFoundError(f"run {run_id} not found")
        execution_repaired = self._reconcile_execution_feedback(execution)

        campaign = self.campaign_for_schedule(execution.schedule_id)
        data_packages = list(
            self.session.scalars(
                select(DataPackage)
                .where(DataPackage.execution_id == run_id)
                .order_by(DataPackage.created_at.desc())
            )
        )
        package_refreshed = False
        for data_package in data_packages:
            package_refreshed = self._refresh_data_package_from_manage_db(
                data_package,
                now=utcnow(),
            ) or package_refreshed
        if execution_repaired or package_refreshed:
            self.session.commit()
            self.session.refresh(execution)
            for data_package in data_packages:
                self.session.refresh(data_package)
        recommendations = list(
            self.session.scalars(
                select(RecommendationRecord)
                .where(RecommendationRecord.schedule_id == execution.schedule_id)
                .order_by(RecommendationRecord.created_at.desc())
                .limit(10)
            )
        )
        events = list(
            self.session.scalars(
                select(ClosedLoopEvent)
                .where(ClosedLoopEvent.run_id == run_id)
                .order_by(ClosedLoopEvent.created_at.asc())
                .limit(200)
            )
        )
        return campaign, execution, data_packages, recommendations, events

    def refresh_executions_from_manage_db(
        self,
        executions: list[Execution],
        *,
        now: datetime | None = None,
    ) -> bool:
        candidates = [
            execution
            for execution in executions
            if execution.status == ExecutionStatus.AWAITING_FEEDBACK.value
        ]
        if not candidates:
            return False

        refreshed = False
        refresh_now = now or utcnow()
        for execution in candidates:
            refreshed = (
                self.refresh_execution_from_manage_db(
                    execution,
                    now=refresh_now,
                    commit=False,
                )
                or refreshed
            )

        if refreshed:
            self.session.commit()
            for execution in candidates:
                self.session.refresh(execution)
        return refreshed

    def refresh_execution_from_manage_db(
        self,
        execution: Execution | str,
        *,
        now: datetime | None = None,
        commit: bool = True,
    ) -> bool:
        if isinstance(execution, str):
            resolved = self.session.get(Execution, execution)
            if resolved is None:
                raise NotFoundError(f"execution {execution} not found")
            execution = resolved

        if is_workflow_execution(self.session, execution.id):
            return False

        data_packages = list(
            self.session.scalars(
                select(DataPackage)
                .where(DataPackage.execution_id == execution.id)
                .order_by(DataPackage.created_at.desc())
            )
        )
        if not data_packages:
            return False

        refreshed = False
        refresh_now = now or utcnow()
        for data_package in data_packages:
            refreshed = (
                self._refresh_data_package_from_manage_db(
                    data_package,
                    now=refresh_now,
                )
                or refreshed
            )

        if refreshed and commit:
            self.session.commit()
            self.session.refresh(execution)
        return refreshed

    def build_edge_context(
        self,
        execution_id: str,
        *,
        instrument_code: str | None = None,
    ) -> list[EdgeContextRead]:
        from app.workflows.run_context import read_run_context

        execution = self.session.get(Execution, execution_id)
        if execution is None:
            raise NotFoundError(f"execution {execution_id} not found")

        schedule = self.session.get(Schedule, execution.schedule_id)
        if schedule is None:
            raise NotFoundError(f"schedule {execution.schedule_id} not found")

        campaign = self.campaign_for_schedule(schedule.id)
        dispatch_payload = _load_json(execution.dispatch_payload)
        instrument_components = dispatch_payload.get("instrument_components")
        if not isinstance(instrument_components, dict):
            return []

        round_sample_id = self._round_sample_id(dispatch_payload)
        run_context = read_run_context(self.session, execution.id)
        contexts: list[EdgeContextRead] = []
        for code, component in instrument_components.items():
            if instrument_code and code != instrument_code:
                continue
            component_payload = component if isinstance(component, dict) else {}
            contexts.append(
                EdgeContextRead(
                    run_context=run_context,
                    campaign_id=None if campaign is None else campaign.id,
                    task_id=str(dispatch_payload.get("task_id") or schedule.id),
                    run_id=str(dispatch_payload.get("run_id") or execution.id),
                    schedule_id=schedule.id,
                    execution_id=execution.id,
                    experiment_batch_id=dispatch_payload.get("experiment_batch_id"),
                    experiment_round_index=_coerce_int(dispatch_payload.get("experiment_round_index")),
                    sample_batch=dispatch_payload.get("sample_batch"),
                    sample_id=round_sample_id,
                    instrument_code=code,
                    instrument_id=component_payload.get("component_id") or component_payload.get("instrument_id"),
                    component_id=component_payload.get("component_id"),
                    workflow_step_code=component_payload.get("step_code"),
                    expected_outputs=list(component_payload.get("outputs") or []),
                    workflow_name=dispatch_payload.get("workflow_name"),
                    target_metric=dispatch_payload.get("measurement_metric"),
                    target_value=dispatch_payload.get("target_hardness_gpa")
                    or dispatch_payload.get("target_metric_value"),
                )
            )
        return contexts

    def build_sample_plan(self, execution_id: str) -> ExecutionSamplePlanRead:
        execution = self.session.get(Execution, execution_id)
        if execution is None:
            raise NotFoundError(f"execution {execution_id} not found")

        schedule = self.session.get(Schedule, execution.schedule_id)
        if schedule is None:
            raise NotFoundError(f"schedule {execution.schedule_id} not found")

        campaign = self.campaign_for_schedule(schedule.id)
        dispatch_payload = _load_json(execution.dispatch_payload)
        sample_plan = dispatch_payload.get("sample_plan")
        if not isinstance(sample_plan, dict):
            sample_plan = {}

        items: list[SamplePlanItemRead] = []
        raw_samples = sample_plan.get("samples")
        if isinstance(raw_samples, list):
            for sample in raw_samples:
                if not isinstance(sample, dict):
                    continue
                composition = sample.get("composition_at_percent")
                items.append(
                    SamplePlanItemRead(
                        sample_code=str(sample.get("sample_code") or sample.get("sample_id") or ""),
                        sample_id=str(
                            sample.get("sample_id")
                            or sample.get("allocated_sample_id")
                            or self._round_sample_id(dispatch_payload)
                        ),
                        grid_row=_coerce_int(sample.get("grid_row")),
                        grid_col=_coerce_int(sample.get("grid_col")),
                        snake_index=_coerce_int(sample.get("snake_index")),
                        composition_at_percent=composition if isinstance(composition, dict) else {},
                    )
                )

        if not items:
            round_sample_id = self._round_sample_id(dispatch_payload)
            items = [
                SamplePlanItemRead(
                    sample_code="S01",
                    sample_id=round_sample_id,
                )
            ]

        return ExecutionSamplePlanRead(
            campaign_id=None if campaign is None else campaign.id,
            task_id=str(dispatch_payload.get("task_id") or schedule.id),
            run_id=str(dispatch_payload.get("run_id") or execution.id),
            schedule_id=schedule.id,
            execution_id=execution.id,
            experiment_batch_id=dispatch_payload.get("experiment_batch_id"),
            experiment_round_index=_coerce_int(dispatch_payload.get("experiment_round_index")),
            round_sample_id=self._round_sample_id(dispatch_payload),
            rows=_coerce_int(sample_plan.get("rows")),
            cols=_coerce_int(sample_plan.get("cols")),
            total_samples=_coerce_int(sample_plan.get("total_samples")) or len(items),
            samples=items,
        )

    def record_event(
        self,
        event_type: str,
        *,
        campaign_id: str | None,
        schedule_id: str | None,
        execution_id: str | None = None,
        data_package_id: str | None = None,
        task_id: str | None,
        run_id: str | None,
        payload: dict[str, Any],
        created_at: datetime | None = None,
    ) -> ClosedLoopEvent:
        event = ClosedLoopEvent(
            event_type=event_type,
            campaign_id=campaign_id,
            schedule_id=schedule_id,
            execution_id=execution_id,
            data_package_id=data_package_id,
            task_id=task_id,
            run_id=run_id,
            payload_json=_dump_json(payload),
            created_at=created_at or utcnow(),
        )
        self.session.add(event)
        return event

    def _resolve_execution(self, payload: DataPackageCreate) -> Execution:
        from app.workflows.results import resolve_execution
        from app.workflows.ownership import bound_version_id

        if payload.run_id or payload.node_run_id or payload.experiment_batch_id:
            return resolve_execution(self.session, run_id=payload.run_id, node_run_id=payload.node_run_id,
                batch_id=payload.experiment_batch_id, task_id=payload.task_id)

        if payload.task_id:
            if bound_version_id(self.session, payload.task_id):
                raise ConflictError("workflow data package requires explicit execution/node/batch; not task-latest")
            execution = self.session.scalar(
                select(Execution)
                .where(Execution.schedule_id == payload.task_id)
                .order_by(Execution.dispatched_at.desc())
            )
            if execution is not None:
                if is_workflow_execution(self.session, execution.id):
                    raise ConflictError("workflow data package requires explicit execution/node/batch; not task-latest")
                return execution

        if payload.run_id:
            raise NotFoundError(f"run {payload.run_id} not found")
        if payload.experiment_batch_id:
            raise NotFoundError(
                f"execution for experiment batch {payload.experiment_batch_id} not found"
            )
        raise NotFoundError("unable to resolve execution from data package payload")

    def _refresh_data_package_from_manage_db(
        self,
        data_package: DataPackage,
        *,
        now: datetime | None = None,
    ) -> bool:
        if is_workflow_execution(self.session, data_package.execution_id):
            return False
        now = now or utcnow()
        refreshed_observation = refresh_data_package_snapshot(data_package, fetched_at=now)
        if refreshed_observation is None:
            return False

        execution = self.session.get(Execution, data_package.execution_id)
        if (
            execution is not None
            and execution.status == ExecutionStatus.AWAITING_FEEDBACK.value
            and data_package.validation_status in VALIDATED_STATUSES
            and data_package.component_id
            and data_package.experiment_batch_id
        ):
            from app.schemas import InstrumentUploadCreate
            from app.services.acquisition import InstrumentUploadService

            InstrumentUploadService(self.session).ingest_upload(
                InstrumentUploadCreate(
                    instrument_code=data_package.instrument_code,
                    component_id=data_package.component_id,
                    experiment_batch_id=data_package.experiment_batch_id,
                    observation=refreshed_observation,
                    note=data_package.note,
                ),
                now=now,
                commit=False,
            )
        return True

    @staticmethod
    def _round_sample_id(dispatch_payload: dict[str, Any]) -> str | None:
        sample_id = dispatch_payload.get("sample_id")
        if isinstance(sample_id, str) and sample_id.strip():
            return sample_id
        batch_id = dispatch_payload.get("experiment_batch_id")
        if isinstance(batch_id, str) and batch_id.strip():
            return f"{batch_id.strip()}-S01"
        return None

    @staticmethod
    def _derive_stop_condition(payload: dict[str, Any]) -> str:
        target_hardness = payload.get("target_hardness_gpa")
        max_round = payload.get("max_round")
        if target_hardness not in (None, "") and max_round not in (None, ""):
            return f"target_hardness_gpa >= {target_hardness} or current_round >= {max_round}"
        if target_hardness not in (None, ""):
            return f"target_hardness_gpa >= {target_hardness}"
        if max_round not in (None, ""):
            return f"current_round >= {max_round}"
        return "manual_stop"
