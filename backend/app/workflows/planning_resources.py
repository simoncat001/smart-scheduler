"""Opt-in, transaction-scoped admission for gateway commands. No timers free a device."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy import delete, func, inspect, select, tuple_
from sqlalchemy.orm import load_only

from app.models import Execution, Schedule, utcnow
from app.services.exceptions import ConflictError, NotFoundError
from app.workflows.planning_queue import dispatch_key
from app.workflows.models import (
    DeviceResource, MessageOutbox, NodeAttempt, NodeRun, PlanningDecision,
    PlanningQueue, PlanningRoute, ResourceReservation, WorkflowRun,
)


def installed(session):
    # Older sites can upgrade the API before installing the additive planning tables.
    if "planning_installed" not in session.info:
        session.info["planning_installed"] = inspect(session.connection()).has_table(PlanningRoute.__tablename__)
    return session.info["planning_installed"]


def _route_lock(session, gateway, adapter):
    # Also serialize first-time registration against an as-yet unregistered dispatch.
    if session.get_bind().dialect.name == "postgresql":
        session.scalar(select(func.pg_advisory_xact_lock(func.hashtext(f"planning:{gateway}:{adapter}"))))


def lock_parallel_routes(session, specs, nodes):
    """When multiple gateways may be admitted together, acquire their locks in a common order."""
    routes = {(spec.executor.gateway_id, spec.executor.adapter_id) for spec in specs
              if spec.executor and spec.executor.kind == "device"
              and nodes[spec.id].status in {"waiting_dependencies", "waiting_resource"}}
    if len(routes) <= 1 or not installed(session):
        return
    for gateway, adapter in sorted(routes):
        _route_lock(session, gateway, adapter)
    session.execute(
        select(DeviceResource.id).join(PlanningRoute, PlanningRoute.resource_id == DeviceResource.id)
        .where(tuple_(PlanningRoute.gateway_id, PlanningRoute.adapter_id).in_(sorted(routes)))
        .order_by(DeviceResource.id).with_for_update()
    ).all()


def _resources(session, *, lock=False):
    statement = select(DeviceResource, PlanningRoute).join(
        PlanningRoute, PlanningRoute.resource_id == DeviceResource.id
    ).order_by(DeviceResource.id)
    if lock:
        statement = statement.with_for_update().execution_options(populate_existing=True)
    return list(session.execute(statement))


def _waiting():
    return (select(PlanningQueue, NodeRun, Schedule, WorkflowRun)
            .options(load_only(NodeRun.id, NodeRun.run_id, NodeRun.node_id),
                     load_only(Schedule.id, Schedule.status),
                     load_only(WorkflowRun.execution_id, WorkflowRun.workflow_version_id, WorkflowRun.status))
            .join(NodeRun, NodeRun.id == PlanningQueue.node_run_id)
            .join(Execution, Execution.id == NodeRun.run_id)
            .join(Schedule, Schedule.id == Execution.schedule_id)
            .join(WorkflowRun, WorkflowRun.execution_id == Execution.id)
            .where(NodeRun.status == "waiting_resource")
            .order_by(PlanningQueue.ready_at, PlanningQueue.node_run_id))


def _active(session, resource_id=None):
    query = (select(ResourceReservation, NodeAttempt, NodeRun)
             .options(load_only(NodeAttempt.id, NodeAttempt.status, NodeAttempt.started_at),
                      load_only(NodeRun.id, NodeRun.node_id, NodeRun.run_id))
             .join(NodeAttempt, NodeAttempt.id == ResourceReservation.node_attempt_id)
             .join(NodeRun, NodeRun.id == NodeAttempt.node_run_id)
             .where(ResourceReservation.active_slot.is_not(None))
             .order_by(ResourceReservation.resource_id, ResourceReservation.active_slot))
    if resource_id is not None:
        query = query.where(ResourceReservation.resource_id == resource_id)
    return list(session.execute(query))


def active_status(attempt):
    if attempt.status == "cancelled":  # A gateway cancellation already cleared its slot.
        return "terminated"
    if attempt.status in {"needs_attention", "failed"}:
        return "needs_attention"
    return attempt.status


@dataclass
class Pool:
    resources: list
    waiting: list
    active: list
    revision: str


def snapshot(session, *, lock=False):
    if not installed(session):
        raise ConflictError("请先运行工作流初始化，创建智能调度表")
    resources = _resources(session, lock=lock)
    waiting = list(session.execute(_waiting()))
    active = _active(session)
    state = [
        [(d.id, d.capacity, d.enabled, d.fencing_generation, r.status, r.name,
          r.gateway_id, r.adapter_id, r.instrument_code) for d, r in resources],
        [(q.node_run_id, q.resource_id, q.priority, q.deadline_at, q.duration, q.position,
          s.status, run.status) for q, _, s, run in waiting],
        [(a.id, a.resource_id, a.slot, t.status, t.started_at) for a, t, _ in active],
    ]
    revision = hashlib.sha256(json.dumps(state, default=str).encode()).hexdigest()
    return Pool(resources, waiting, active, revision)


def require_revision(pool, revision):
    if revision != pool.revision:
        raise ConflictError("设备或待排任务已变化，请刷新后重新排程")


def _check_delivery(command, outbox, now):
    """A revoked publish lease cannot retract an in-flight broker send."""
    if outbox is not None and outbox.status == "publishing":
        raise ConflictError("指令仍在投递中，请待投递状态明确后再核实")
    if (outbox is not None and outbox.status in {"pending", "expired"}
            and outbox.attempts == 0 and outbox.sent_at is None):
        return False
    # Missing delivery records are uncertain too. Use the original gateway expiry,
    # not the shorter outbox delivery deadline or a mutable cancellation deadline.
    try:
        expires = datetime.fromisoformat(command["expires_at"])
        if expires.tzinfo is None:
            raise ValueError
        expires = expires.astimezone(UTC).replace(tzinfo=None)
    except (TypeError, KeyError, ValueError, OverflowError):
        raise ConflictError("无法核对原设备指令有效期，请先排查投递记录") from None
    if now < expires:
        raise ConflictError("原设备指令仍在有效期内，可能延迟到达，请在到期后核实设备和待执行指令")
    return True


def _check_unmanaged_commands(session, target, prior_stopped, now):
    # Historical attempts have no reservation. Platform termination changes their
    # status to cancelled, but only a gateway receipt confirms cancellation.
    statement = (
        select(NodeAttempt.command_json, NodeAttempt.status.label("attempt_status"),
               NodeAttempt.accepted_at, NodeAttempt.started_at, ResourceReservation.active_slot,
               MessageOutbox.status, MessageOutbox.attempts, MessageOutbox.sent_at)
        .select_from(NodeAttempt)
        .join(NodeRun, NodeRun.id == NodeAttempt.node_run_id)
        .join(WorkflowRun, WorkflowRun.execution_id == NodeRun.run_id)
        .outerjoin(ResourceReservation, ResourceReservation.node_attempt_id == NodeAttempt.id)
        .outerjoin(MessageOutbox, MessageOutbox.message_id == NodeAttempt.command_id)
        .where(ResourceReservation.active_slot.is_not(None) | (ResourceReservation.id.is_(None) & (
            NodeAttempt.status.in_(["queued", "accepted", "running", "collecting", "needs_attention",
                                    "cancel_requested", "failed"]) |
            ((NodeAttempt.status == "cancelled") & (WorkflowRun.status == "cancelled"))
        )))
        .execution_options(yield_per=32)
    )
    needs_check = False
    with session.execute(statement) as rows:
        for row in rows:
            command = json.loads(row.command_json)
            if (command.get("gateway_id"), command.get("adapter_id")) != target[:2]:
                continue
            if target[2] and command["payload"]["config"].get("instrument_code") != target[2]:
                continue
            if row.active_slot is not None:
                raise ConflictError("执行端仍有占用记录，请核实原设备占用后再启用托管")
            if row.attempt_status not in {"failed", "cancelled"}:
                raise ConflictError("执行端还有未结束的命令，请核实结束后再启用托管")
            attempted = _check_delivery(command, row, now)
            if attempted or row.attempt_status == "failed" or row.accepted_at or row.started_at:
                needs_check = True
    if needs_check and not prior_stopped:
        raise ConflictError("请核实历史指令。该执行端有失败或已在平台终止的任务，请确认设备已停止且没有待执行指令")
    return needs_check


def configure(session, key, body, *, now=None):
    _route_lock(session, body.gateway_id, body.adapter_id)
    pool = snapshot(session, lock=True)
    require_revision(pool, body.revision)
    target = (body.gateway_id, body.adapter_id, body.instrument_code)
    selected = None
    for device, route in pool.resources:
        address = (route.gateway_id, route.adapter_id, route.instrument_code)
        if key == device.id:
            if address != target:
                raise ConflictError("已登记的设备不能更换网关、适配器或仪器编码")
            selected = device, route
        elif address[:2] == target[:2] and (not address[2] or not target[2] or address[2] == target[2]):
            raise ConflictError("该执行端已被其他设备覆盖，请核对仪器编码")
    if body.managed and (not selected or not selected[0].enabled):
        now = now or utcnow()
        if _check_unmanaged_commands(session, target, body.prior_stopped, now):
            session.add(PlanningDecision(
                id=str(uuid4()), revision=body.revision, created_at=now, applied_at=now,
                changes_json=json.dumps({"resource": key, "prior_stopped": True, "route": target}),
            ))
    if not selected:
        if session.get(DeviceResource, key):
            raise ConflictError("设备编号已保留，请使用其他编号")
        device = DeviceResource(id=key, gateway_id=body.gateway_id, adapter_id=body.adapter_id,
                                enabled=False, simulated=body.adapter_id == "simulator")
        route = PlanningRoute(resource_id=key, gateway_id=body.gateway_id, adapter_id=body.adapter_id,
                              instrument_code=body.instrument_code)
        session.add(device)
        session.flush()
        session.add(route)
    else:
        device, route = selected
        occupied = any(row[0].resource_id == key for row in pool.active + pool.waiting)
        if occupied and (not body.managed or device.capacity != body.capacity):
            raise ConflictError("设备仍有占用或排队任务，不能取消托管或调整容量")
    route.name, route.status = body.name, body.status
    device.enabled, device.capacity = body.managed, body.capacity
    device.fencing_generation += 1
    session.flush()


def _order(item, now):
    return dispatch_key(item.position, item.priority, item.ready_at, item.deadline_at,
                        item.duration, item.node_run_id, now)


def admit(session, node, spec, now):
    """Return False to defer, None for an unmanaged gateway, or the locked device and slot."""
    binding = spec.executor
    if not binding or binding.kind != "device":
        return None
    if not installed(session):
        return False if node.status == "waiting_resource" else None
    _route_lock(session, binding.gateway_id, binding.adapter_id)
    pair = session.execute(select(DeviceResource, PlanningRoute).join(
        PlanningRoute, PlanningRoute.resource_id == DeviceResource.id
    ).where(PlanningRoute.gateway_id == binding.gateway_id, PlanningRoute.adapter_id == binding.adapter_id,
            PlanningRoute.instrument_code.in_(["", spec.config.get("instrument_code", "")]))
        .with_for_update().execution_options(populate_existing=True)).one_or_none()
    if not pair or not pair[0].enabled:
        return False if node.status == "waiting_resource" else None
    device, route = pair
    item = session.get(PlanningQueue, node.id)
    if item is None:
        priority = session.get(Execution, node.run_id).schedule.dynamic_priority
        item = PlanningQueue(node_run_id=node.id, resource_id=device.id, ready_at=now,
                             priority=max(1, min(10, priority)))
        session.add(item)
        node.status = "waiting_resource"
        session.flush()
    if item.resource_id != device.id or route.status != "available":
        return False
    active = _active(session, device.id)
    if any(active_status(t) in {"needs_attention", "terminated", "cancel_requested"} for _, t, _ in active):
        return False
    occupied = {a.active_slot for a, _, _ in active}
    free = [slot for slot in range(1, device.capacity + 1) if slot not in occupied]
    if not free:
        return False
    candidates = session.scalars(_waiting().where(
        PlanningQueue.resource_id == device.id, WorkflowRun.status == "running", Schedule.status == "active"
    ))
    first = sorted(candidates, key=lambda row: _order(row, now))[:len(free)]
    if item not in first:
        return False
    return device, free[0], item


def reserve(session, admission, attempt, now):
    device, slot, item = admission
    device.fencing_generation += 1
    session.delete(item)
    session.flush()
    session.add(ResourceReservation(
        resource_id=device.id, node_attempt_id=attempt.id, slot=slot, active_slot=slot,
        fencing_generation=device.fencing_generation, created_at=now, updated_at=now,
    ))
    session.flush()


def release_on_receipt(session, attempt, now):
    if not installed(session):
        return
    reservation = session.scalar(select(ResourceReservation).where(
        ResourceReservation.node_attempt_id == attempt.id, ResourceReservation.active_slot.is_not(None)
    ).with_for_update())
    if reservation:
        reservation.active_slot, reservation.status, reservation.released_at = None, "released", now
        session.flush()


def confirm_stopped(session, reservation_id, reason, now):
    item = session.get(ResourceReservation, reservation_id)
    if not item:
        raise NotFoundError("未找到占用记录")
    attempt = session.scalar(select(NodeAttempt).where(
        NodeAttempt.id == item.node_attempt_id).with_for_update().execution_options(populate_existing=True))
    session.refresh(item, with_for_update=True)
    if item.active_slot is None or active_status(attempt) not in {"needs_attention", "terminated"}:
        raise ConflictError("该占用未处于可人工核实释放的状态")
    outbox = session.scalar(select(MessageOutbox).where(MessageOutbox.message_id == attempt.command_id)
                            .with_for_update().execution_options(populate_existing=True))
    _check_delivery(json.loads(attempt.command_json), outbox, now)
    if outbox and outbox.status == "pending":
        outbox.status, outbox.last_error = "expired", "操作人已确认设备停止"
    item.active_slot, item.status, item.released_at = None, "confirmed", now
    session.add(PlanningDecision(id=str(uuid4()), revision="manual-release", created_at=now, applied_at=now,
                                 changes_json=json.dumps({"reservation": item.id, "reason": reason}, ensure_ascii=False)))


def discard_waiting(session, run_id):
    if installed(session):
        session.execute(delete(PlanningQueue).where(PlanningQueue.node_run_id.in_(
            select(NodeRun.id).where(NodeRun.run_id == run_id)
        )).execution_options(synchronize_session=False))
