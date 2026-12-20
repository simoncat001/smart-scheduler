"""Offline planning checks with synthetic minute offsets and no equipment."""
from copy import deepcopy
import sys

import pytest

from app.workflows.planner import build_plan, predict_duration


def resource(key="A", available=(0,), status="available"):
    return dict(id=key, name=key, status=status, capacity=len(available), available=list(available))


def task(key, duration=10, resources=("A",), **updates):
    return dict(id=key, name=key, duration=duration, resource_ids=list(resources),
                priority=5, wait=0, ready=0, depends_on=[], deadline=None) | updates


@pytest.fixture(params=["auto", "fallback"])
def plan(request, monkeypatch):
    if request.param == "fallback":
        monkeypatch.setitem(sys.modules, "ortools.sat.python", None)
    return build_plan


def test_alternatives_slots_and_precedence_are_respected_by_both_plans(plan):
    resources = [resource("A", (5, 0), "busy"), resource("B"), resource("C", (70,))]
    tasks = [task("join", resources=("B", "C"), depends_on=["one", "two"], ready=13),
             task("one"), task("two"), task("other", resources=("C", "B"))]
    before = deepcopy((tasks, resources))
    result = plan(tasks, resources, horizon=30)
    assert (tasks, resources) == before
    for view in (result, result["baseline"]):
        rows = {row["id"]: row for row in view["entries"]}
        assert not view["blocked"] and len(rows) == 4
        assert {rows[key]["slot"] for key in ("one", "two")} == {1, 2}
        assert rows["other"]["resource_id"] == rows["join"]["resource_id"] == "B"
        assert rows["join"]["start"] >= max(13, rows["one"]["end"], rows["two"]["end"])
        assert all(row["reason"] and row["end"] - row["start"] == 10 for row in rows.values())
        assert [row["start"] for row in view["entries"]] == sorted(row["start"] for row in rows.values())
        for row in rows.values():
            if row["resource_id"] == "A" and row["slot"] == 1:
                assert row["start"] >= 5


def test_horizon_blocks_propagate_and_unavailable_devices_are_never_used(plan):
    resources = [resource("A", (11,), "busy"), resource("B", status="offline"),
                 resource("C", status="uncertain"), resource("D", status="maintenance")]
    tasks = [task("one", resources=("B", "C", "D")), task("after", depends_on=["one"], duration=1),
             task("long"), task("early", duration=9), task("none", resources=())]
    result = plan(tasks, resources, horizon=20)
    for view in (result, result["baseline"]):
        assert [(entry["id"], entry["start"], entry["end"]) for entry in view["entries"]] == [("early", 11, 20)]
        blocked = {row["id"]: row["reason"] for row in view["blocked"]}
        assert set(blocked) == {"one", "after", "long", "none"}
        assert "前置" in blocked["after"] and "窗口" in blocked["long"]
        assert all(blocked.values())
        assert view["metrics"]["utilization"] == 100


def test_deadline_improvement_over_fcfs_and_percentile_metrics(plan):
    tasks = [task("normal", deadline=35), task("urgent", deadline=10), task("later", ready=15)]
    result = plan(tasks, [resource()], horizon=40)
    assert result["entries"][0]["id"] == "urgent"
    assert result["baseline"]["entries"][0]["id"] == "normal"
    assert result["baseline"]["metrics"]["on_time"] == 50
    assert result["metrics"] == dict(wait_p95=10, utilization=75, on_time=100, throughput=3, makespan=30)


def test_priority_and_aging_prevent_repeated_starvation(plan):
    tasks = [task("regular", priority=3), task("high", priority=10), task("old", wait=600, priority=1)]
    result = plan(tasks, [resource()], horizon=20)
    assert [row["id"] for row in result["entries"]] == ["old", "high"]
    assert result["metrics"]["wait_p95"] == 600
    assert result["blocked"][0]["id"] == "regular"


def test_not_yet_ready_task_can_leave_a_gap_and_overdue_is_soft(plan):
    result = plan([task("future", ready=12, priority=10), task("expired", deadline=-2)],
                  [resource()], horizon=22)
    assert [(e["id"], e["start"]) for e in result["entries"]] == [("expired", 0), ("future", 12)]
    assert result["metrics"]["on_time"] == result["metrics"]["wait_p95"] == 0
    assert "逾期" in result["entries"][0]["reason"]


def test_deterministic_fallback_without_solver(monkeypatch):
    monkeypatch.setitem(sys.modules, "ortools.sat.python", None)
    tasks = [task(str(i)) for i in range(6)]
    result = build_plan(tasks, [resource(available=(0, 0))], horizon=20)
    assert result["solver"] == "greedy"
    assert result == build_plan(tasks, [resource(available=(0, 0))], horizon=20)
    assert result["metrics"]["throughput"] == 4
    assert result["metrics"]["on_time"] is None


def test_missing_metric_observations_are_not_reported_as_measurements(plan):
    empty = plan([], [])
    blocked = plan([task("short", deadline=5)], [resource(status="offline")])
    for view in (empty, empty["baseline"]):
        assert view["metrics"] == dict(wait_p95=None, utilization=0, on_time=None, throughput=0, makespan=None)
    for view in (blocked, blocked["baseline"]):
        assert view["metrics"] == dict(wait_p95=None, utilization=0, on_time=0, throughput=0, makespan=None)


def test_flexible_task_leaves_the_only_eligible_slot_for_another_job(plan):
    tasks = [task("flexible", resources=("A", "B"), priority=10), task("fixed")]
    result = plan(tasks, [resource(), resource("B")], horizon=10)
    assert result["baseline"]["metrics"]["throughput"] == 1
    assert {e["id"]: e["resource_id"] for e in result["entries"]} == {"flexible": "B", "fixed": "A"}


def test_cp_sat_can_reorder_for_tight_release_and_deadline_windows():
    pytest.importorskip("ortools.sat.python.cp_model")
    tasks = [task("future", duration=5, priority=10, ready=5, deadline=15), task("now", duration=10)]
    result = build_plan(tasks, [resource()], horizon=15)
    assert result["solver"] == "cp-sat"
    assert [(e["id"], e["start"]) for e in result["entries"]] == [("now", 0), ("future", 10)]


@pytest.mark.parametrize(("tasks", "resources"), [
    ([task("x"), task("x")], [resource()]),
    ([task("x", depends_on=["missing"])], [resource()]),
    ([task("x", depends_on=["y"]), task("y", depends_on=["x"])], [resource()]),
    ([task("x", duration=0)], [resource()]),
    ([task("x", priority=True)], [resource()]),
    ([task("x", ready=-1)], [resource()]),
    ([task("x")], [resource(), resource()]),
    ([task("x")], [resource() | {"capacity": 2}]),
    ([task("x")], [resource(status="unknown")]),
])
def test_invalid_inputs_fail_closed(tasks, resources):
    with pytest.raises(ValueError):
        build_plan(tasks, resources)


def test_prediction_discards_bad_samples_and_does_not_overfit_sparse_history():
    assert predict_duration([0, -1, float("nan"), float("inf"), 9, 12], 30) == 30
    assert predict_duration([1, 11, 12, 6000], 30) == 12
    assert predict_duration([0.1, 0.2, 0.3], 30) == 1


def test_deadline_strategy_can_rescue_a_long_commitment_at_a_throughput_cost(plan):
    jobs = [task("batch", duration=50, deadline=50), task("x", duration=20),
            task("y", duration=20), task("z", duration=20)]
    balanced = plan(jobs, [resource()], horizon=60)
    assert balanced["metrics"]["throughput"] == 3
    delivery = plan(jobs, [resource()], horizon=60, strategy="deadline")
    assert [row["id"] for row in delivery["entries"]] == ["batch"]
    assert delivery["metrics"]["on_time"] == 100


def test_deadline_strategy_moves_prerequisites_on_another_device_forward(plan):
    jobs = [task("ordinary", duration=10, priority=10), task("prepare", duration=20, priority=1),
            task("scan", duration=10, resources=("B",), depends_on=["prepare"], deadline=30)]
    result = plan(jobs, [resource(), resource("B")], horizon=90, strategy="deadline")
    assert result["metrics"]["throughput"] == 3
    assert next(row["end"] for row in result["entries"] if row["id"] == "scan") == 30


def test_flow_strategy_reduces_pending_minutes_but_exposes_lost_deadlines(plan):
    jobs = [task("long", duration=30, priority=10, deadline=30),
            task("short", duration=5), task("short2", duration=5)]
    delivery = plan(jobs, [resource()], horizon=60, strategy="deadline")
    assert delivery["entries"][0]["id"] == "long"
    flow = plan(jobs, [resource()], horizon=60, strategy="flow")
    assert [e["start"] for e in flow["entries"]] == [0, 5, 10]
    assert flow["metrics"]["on_time"] == 0
    assert flow["baseline"] == delivery["baseline"]


def test_unknown_strategy_does_not_silently_choose_a_different_goal():
    with pytest.raises(ValueError, match="策略"):
        build_plan([task("a")], [resource()], strategy="other")


def test_an_overdue_slot_is_unavailable_but_does_not_hide_its_other_slot(plan):
    devices = [resource("A", available=(None, 3), status="busy")]
    result = plan([task("a"), task("b")], devices, horizon=23)
    assert [(item["slot"], item["start"]) for item in result["entries"]] == [(2, 3), (2, 13)]
    assert result["metrics"]["utilization"] == 100


def test_queue_project_reuses_ranks_across_simultaneous_slots_and_unblocks_joins(monkeypatch):
    from datetime import datetime
    from app.workflows import planning_queue

    jobs = [task(str(i), priority=i % 10 + 1) for i in range(80)]
    devices = [resource("A", (5,) * 16)]
    jobs += [task("join", duration=0, priority=10, resources=(), depends_on=["9", "19"]),
             task("after", duration=10, priority=10, depends_on=["join"])]
    comparisons = []
    original = planning_queue.dispatch_key

    def ranked(*args):
        comparisons.append(args[-2:])
        return original(*args)

    monkeypatch.setattr(planning_queue, "dispatch_key", ranked)
    before = deepcopy((jobs, devices))
    result = planning_queue.project(jobs, devices, datetime(2026, 12, 1))
    assert (jobs, devices) == before
    assert result["join"]["end"] == result["after"]["start"] == 15
    assert len(result) == len(jobs)
    assert len(comparisons) == len(set(comparisons))
