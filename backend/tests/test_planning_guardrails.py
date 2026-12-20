"""A platform cancellation is not proof that a device command was never delivered."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import select

from app.services.exceptions import ConflictError
from app.workflows.api import TerminationRequest
from app.workflows.models import DeviceResource, MessageOutbox, NodeAttempt, ResourceReservation, WorkflowVersion
from app.workflows.planning_api import Resource
from app.workflows.planning_resources import configure, confirm_stopped, snapshot
from app.workflows.termination import WorkflowTerminationService
from test_workflow_runtime import session, start
from workflow_fixtures import NOW, event_for, material_graph


def register(session, now=NOW, *, confirmed=False):
    spec = material_graph().nodes[0]
    body = Resource(
        revision=snapshot(session).revision, name="测试设备", managed=True, prior_stopped=confirmed,
        capacity=1, status="available", gateway_id=spec.executor.gateway_id, adapter_id=spec.executor.adapter_id,
        instrument_code=spec.config["instrument_code"],
    )
    configure(session, "device", body, now=now)


def terminate(session, run):
    service = WorkflowTerminationService(session)
    workflow_id = session.get(WorkflowVersion, run.workflow_version_id).definition_id
    view = service.preview(workflow_id, run.execution_id)
    body = TerminationRequest(request_id="terminate", confirmation_token=view["confirmation_token"],
                              acknowledge_dispatched=True)
    service.terminate(workflow_id, run.execution_id, body, NOW)
    session.flush()


def during_delivery(session):
    _, run = start(session)
    command = session.scalar(select(MessageOutbox))
    command.status, command.attempts, command.lease_owner = "publishing", 1, "publisher"
    session.flush()
    terminate(session, run)
    assert command.status == "expired"


def test_enable_management_refuses_inflight_delivery_then_needs_separate_acknowledgement(session):
    during_delivery(session)
    for confirmed in (False, True):
        with pytest.raises(ConflictError, match="有效期"):
            register(session, confirmed=confirmed)
    later = NOW + timedelta(minutes=4)
    with pytest.raises(ConflictError, match="^请核实历史指令"):
        register(session, later)
    assert not session.get(DeviceResource, "device")
    register(session, later, confirmed=True)
    assert session.get(DeviceResource, "device").enabled


def test_historical_unmanaged_failure_requires_confirmation(session):
    engine, run = start(session)
    event = event_for(session, run.execution_id, "magnetron_sputtering", kind="node.failed", payload={"error": "stop"})
    engine.apply_event(event, NOW)
    with pytest.raises(ConflictError, match="^请核实历史指令"):
        register(session, NOW + timedelta(hours=1))
    register(session, NOW + timedelta(hours=1), confirmed=True)
    assert session.get(DeviceResource, "device").enabled


def test_prior_stopped_cannot_bypass_active_device_commands(session):
    start(session)
    with pytest.raises(ConflictError, match="未结束"):
        register(session, NOW + timedelta(hours=1), confirmed=True)


def test_preexisting_active_reservation_without_a_planning_route_cannot_be_bypassed(session):
    during_delivery(session)
    spec = material_graph().nodes[0]
    device = DeviceResource(id="legacy", gateway_id=spec.executor.gateway_id, adapter_id=spec.executor.adapter_id)
    session.add(device)
    session.flush()
    session.add(ResourceReservation(resource_id=device.id, node_attempt_id=session.scalar(select(NodeAttempt.id)),
                                    slot=1, active_slot=1, fencing_generation=1))
    session.flush()
    with pytest.raises(ConflictError, match="仍有占用"):
        register(session, NOW + timedelta(hours=1), confirmed=True)


def test_unclaimed_expired_command_does_not_require_historical_confirmation(session):
    _, run = start(session)
    terminate(session, run)
    register(session)
    assert session.get(DeviceResource, "device").enabled


def test_manual_release_cannot_race_a_publisher_interrupted_by_termination(session):
    register(session)
    during_delivery(session)
    reservation = session.scalar(select(ResourceReservation))
    with pytest.raises(ConflictError, match="有效期"):
        confirm_stopped(session, reservation.id, "已检查", NOW + timedelta(minutes=1))
    assert reservation.active_slot == 1
    confirm_stopped(session, reservation.id, "设备已停且没有待执行命令", NOW + timedelta(minutes=3))
    assert reservation.active_slot is None and reservation.status == "confirmed"


@pytest.mark.parametrize("state", ["pending", "sent"])
def test_attempted_delivery_during_deadline_has_no_early_release(session, state):
    register(session)
    engine, _ = start(session)
    command = session.scalar(select(MessageOutbox))
    command.status, command.attempts = state, 1
    command.sent_at = NOW if state == "sent" else None
    session.flush()
    # Explicitly mark the execution uncertain before its delivery validity ends.
    attempt = session.scalar(select(NodeAttempt))
    attempt.delivery_deadline_at = NOW + timedelta(seconds=1)
    session.flush()
    assert engine.expire(NOW + timedelta(seconds=130)) == 1
    reservation = session.scalar(select(ResourceReservation))
    with pytest.raises(ConflictError, match="有效期"):
        confirm_stopped(session, reservation.id, "已检查", NOW + timedelta(seconds=140))
    assert reservation.active_slot == 1
    attempt.command_json = json.dumps({**json.loads(attempt.command_json), "expires_at": "invalid"})
    session.flush()
    with pytest.raises(ConflictError, match="有效期"):
        confirm_stopped(session, reservation.id, "已检查", NOW + timedelta(days=2))


def test_termination_does_not_restart_recurring_workflow_on_next_tick(session):
    from app.models import Execution

    _, run = start(session)
    schedule = session.get(Execution, run.execution_id).schedule
    terminate(session, run)
    assert schedule.status == "active"
    assert schedule.next_run_at == NOW + timedelta(seconds=schedule.base_interval_seconds)
