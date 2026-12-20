from datetime import datetime

import pytest
from pydantic import ValidationError

from app.workflows.planning_advisor import (
    ExperimentRequest, advise_experiment, diagnose, parse_intent,
)


NOW = datetime(2026, 12, 18, 14, 30)
TASKS = [
    {"id": "t1", "name": "样品甲", "resource_ids": ["device:xrd"], "priority": 5, "deadline": None},
    {"id": "t10", "name": "样品乙", "resource_ids": ["eds"], "priority": 5, "deadline": None},
]


def test_rules_scope_priority_and_deadline_to_named_task_and_resources():
    result = parse_intent("XRD 优先，今天下午五点前完成；样品乙优先级设为 3，明天 9:30 前交付", TASKS, NOW)
    assert result["source"] == "rules"
    assert result["overrides"] == [
        {"id": "t1", "priority": 10, "deadline": 150},
        {"id": "t10", "priority": 3, "deadline": 1140},
    ]
    assert parse_intent("t10 两小时内完成", TASKS, NOW)["overrides"] == [{"id": "t10", "deadline": 120}]
    assert parse_intent("样品甲优先级调整为5，下周一14:30前完成", TASKS, NOW)["overrides"] == [
        {"id": "t1", "priority": 5, "deadline": 4320},
    ]
    assert parse_intent("所有任务 90 分钟内完成", TASKS, NOW)["overrides"] == [
        {"id": "t1", "deadline": 90}, {"id": "t10", "deadline": 90},
    ]
    assert TASKS[0]["priority"] == 5 and TASKS[0]["deadline"] is None


def test_specific_task_names_override_instrument_aliases_and_short_ids():
    tasks = [
        {"id": "b", "name": "B 组制备", "resource_ids": ["sputter"]},
        {"id": "a-xrd", "name": "A 组 XRD", "resource_ids": ["xrd-1"]},
        {"id": "b-xrd", "name": "B 组 XRD", "resource_ids": ["xrd-1"]},
        {"id": "b-eds", "name": "B 组 EDS 面扫", "resource_ids": ["eds"]},
    ]
    assert parse_intent("优先安排 B组 XRD", tasks, NOW)["overrides"] == [{"id": "b-xrd", "priority": 10}]
    assert parse_intent("B组 EDS 半小时内完成", tasks, NOW)["overrides"] == [{"id": "b-eds", "deadline": 30}]
    assert parse_intent("XRD优先级调到9", tasks, NOW)["overrides"] == [
        {"id": "a-xrd", "priority": 9}, {"id": "b-xrd", "priority": 9},
    ]


@pytest.mark.parametrize("text", [
    "无需优先 XRD", "未知设备加急", "样品甲优先级 11", "XRD 27:63前完成", "EDS 耗时 3 小时",
    "XRD 不加急", "XRD 优先级 8.2", "XRD 9999 天内完成", "XRD 2027-02-01 11:00前完成",
])
def test_rules_skip_ambiguous_or_invalid_requests(text):
    assert not parse_intent(text, TASKS, NOW)["overrides"]


def test_model_receives_only_scheduling_fields():
    class Model:
        def complete_json(self, system, payload):
            assert "private" not in str(payload)
            return {"overrides": [{"id": "t10", "priority": 9, "deadline": 80}]}

    result = parse_intent("先处理第二批", [dict(t, observations="private") for t in TASKS], NOW, Model())
    assert result["source"] == "model"
    assert result["overrides"] == [{"id": "t10", "priority": 9, "deadline": 80}]


@pytest.mark.parametrize("invalid", [
    {"id": "unknown", "priority": 5}, {"id": "t1", "priority": 11},
    {"id": "t1", "deadline": True}, {"id": "t1", "retry": True}, None,
])
def test_model_failure_or_invalid_answer_falls_back_without_partial_updates(invalid):
    class Model:
        def complete_json(self, system, payload):
            if invalid is None:
                raise TimeoutError("private")
            return {"overrides": [{"id": "t10", "priority": 9}, invalid]}

    result = parse_intent("样品甲加急", TASKS, NOW, Model())
    assert result["source"] == "rules" and "private" not in str(result)
    assert result["overrides"] == [{"id": "t1", "priority": 10}]


@pytest.mark.parametrize("kind", ["instrument_task", "data_collect", "data_upload"])
def test_never_recommend_replaying_equipment(kind):
    diagnosis = diagnose("needs_attention", kind, "deadline exceeded; execution not automatically retried")
    assert "超时" in diagnosis["category"] and diagnosis["severity"] == "error"
    assert "核实" in diagnosis["action"] and "重试" not in diagnosis["action"]
    assert "取消" in diagnose("cancel_requested", kind, "")["action"]


def test_distinguish_model_data_and_approval_issues_without_echoing_raw_error():
    model = diagnose("needs_attention", "inference_analysis", "推理分析模型尚未配置")
    assert "模型" in model["action"] and "重试" in model["action"]
    data = diagnose("failed", "data_parse", "private output failed validation")
    assert "校验" in data["category"] and "private" not in str(data)
    assert "审批" in diagnose("waiting_approval", "manual_approval", "")["action"]


def experiment(values=(), **changes):
    payload = {
        "metric": "硬度 (GPa)", "target": 20, "direction": "max", "bounds": {"x": [0, 1]},
        "observations": [{"parameters": {"x": x}, "value": value} for x, value in values],
    }
    payload.update(changes)
    return ExperimentRequest.model_validate(payload).model_dump()


@pytest.mark.parametrize("changes", [
    {"bounds": {}}, {"bounds": {"x": [0, 0]}}, {"bounds": {"x": [0, float("inf")]}},
    {"metric": "  "}, {"direction": "either"}, {"target": float("nan")}, {"count": True},
    {"count": 11}, {"observations": [{"parameters": {"z": 1}, "value": 1}]},
    {"observations": [{"parameters": {"x": 2}, "value": 2}]},
    {"observations": [{"parameters": {"x": False}, "value": 1}]},
    {"observations": [{"parameters": {"x": 1}, "value": float("nan")}]},
])
def test_invalid_experiments_rejected(changes):
    with pytest.raises(ValidationError):
        experiment(**changes)


def test_cold_start_is_deterministic_diverse_bounded_and_has_no_invented_predictions():
    payload = experiment(bounds={"功率": [100, 200], "时间": [4, 6]}, count=6)
    result = advise_experiment(payload)
    assert advise_experiment(payload) == result
    trials = result["recommendations"]
    assert len({tuple(item["parameters"].values()) for item in trials}) == 6
    assert trials[0]["parameters"] == {"功率": 150, "时间": 5}
    for trial in trials:
        assert trial["estimate"] is None
        assert 100 <= trial["parameters"]["功率"] <= 200
        assert 4 <= trial["parameters"]["时间"] <= 6


@pytest.mark.parametrize("direction,target", [("min", 1), ("max", 3)])
def test_goal_stops_on_observation_but_conflicting_replicates_need_confirmation(direction, target):
    result = advise_experiment(experiment([(0, 1), (0.5, 2), (1, 3)], direction=direction, target=target))
    assert "达标" in result["decision"] and not result["recommendations"]
    result = advise_experiment(experiment([(0.3, 1), (0.3, 3)], direction=direction, target=target))
    assert "补测" in result["decision"]
    assert result["recommendations"][0]["parameters"] == {"x": 0.3}


def test_insufficient_distinct_points_do_not_generate_predictions_or_repeat_samples():
    result = advise_experiment(experiment([(0, 2), (0, 2), (1, 3)]))
    assert all(t["estimate"] is None and 0 < t["parameters"]["x"] < 1 for t in result["recommendations"])


def test_flat_response_uses_exploration_even_if_its_mean_is_not_exactly_representable():
    result = advise_experiment(experiment([(0, 0.1), (0.5, 0.1), (1, 0.1)]))
    assert all(t["estimate"] is None for t in result["recommendations"])


def test_bayesian_recommendations_respond_to_direction_and_measured_history():
    data = [(0, 1), (0.25, 2), (0.5, 3), (0.75, 4), (1, 5)]
    maximum = advise_experiment(experiment(data))
    minimum = advise_experiment(experiment(data, direction="min", target=0))
    reversed_data = advise_experiment(experiment([(x, 6 - y) for x, y in data]))
    assert "贝叶斯" in maximum["method"]
    assert maximum["recommendations"][0]["parameters"]["x"] > 0.5
    assert minimum["recommendations"][0]["parameters"]["x"] < 0.5
    assert reversed_data["recommendations"][0]["parameters"]["x"] < 0.5
    for advice in (maximum, minimum):
        points = {trial["parameters"]["x"] for trial in advice["recommendations"]}
        assert len(points) == 3 and not points.intersection(dict(data))
        assert all(t["estimate"] is not None and 0 < t["estimate"] < 6 for t in advice["recommendations"])


def test_duplicate_task_names_require_disambiguation_or_explicit_group_intent():
    tasks = [dict(task, name="样品复测", run_id=prefix + "-1234-4000-8000-000000000012")
             for task, prefix in zip(TASKS, ["31afbc01", "43afbc02"])]

    class MisleadingModel:
        def complete_json(self, *args):
            raise AssertionError("Ambiguity must be resolved before calling a model")

    uncertain = parse_intent("优先安排样品复测，两小时内完成", tasks, NOW, MisleadingModel())
    assert uncertain["overrides"] == []
    assert set(uncertain["choices"]) == {"t1", "t10"}
    assert "同名" in uncertain["summary"]
    assert parse_intent("样品复测 · 43afbc02 加急，两小时内完成", tasks, NOW)["overrides"] == [
        {"id": "t10", "priority": 10, "deadline": 120},
    ]
    assert not parse_intent("优先安排样品复测 · 99999999", tasks, NOW)["overrides"]
    assert len(parse_intent("所有样品复测加急", tasks, NOW)["overrides"]) == 2
    assert parse_intent("样品复测 t10 优先", tasks, NOW)["overrides"] == [{"id": "t10", "priority": 10}]


def test_longer_names_do_not_modify_other_jobs_with_shorter_shared_names():
    tasks = [dict(TASKS[0], name="薄膜"), dict(TASKS[1], name="薄膜复测")]
    assert parse_intent("优先安排薄膜复测", tasks, NOW)["overrides"] == [{"id": "t10", "priority": 10}]


@pytest.mark.parametrize(("phrase", "expected"), [
    ("一小时三十分钟内", 90), ("1 小时 20 分钟后", 80), ("一个半小时内", 90), ("两小时半内", 150),
    ("1天2小时15分钟内", 1575), ("1.5 小时内", 90), ("三十分钟内", 30),
])
def test_relative_deadline_uses_the_whole_duration(phrase, expected):
    assert parse_intent("样品甲" + phrase + "完成", TASKS, NOW)["overrides"] == [{"id": "t1", "deadline": expected}]


def test_pasted_labels_in_separate_clauses_do_not_reassign_the_second_instruction():
    tasks = [dict(task, name="样品复测", run_id=prefix + "-1234-4000-8000-000000000012")
             for task, prefix in zip(TASKS, ["31afbc01", "43afbc02"])]
    request = "样品复测 · 31afbc01 加急，两小时内完成；样品复测 · 43afbc02 优先级设为 2"
    assert parse_intent(request, tasks, NOW)["overrides"] == [
        {"id": "t1", "priority": 10, "deadline": 120}, {"id": "t10", "priority": 2}]
    assert not parse_intent(request.replace("43afbc02", "abcdef00"), tasks, NOW)["overrides"]
    assert parse_intent("样品复测 · " + tasks[1]["run_id"] + " 优先", tasks, NOW)["overrides"] == [
        {"id": "t10", "priority": 10}]


def test_model_cannot_redirect_an_explicitly_named_task_to_another_task():
    class Model:
        def complete_json(self, system, payload):
            seen.extend(t["id"] for t in payload["tasks"])
            return {"overrides": [{"id": "t10", "priority": 1}]}

    seen = []
    result = parse_intent("样品甲加急", TASKS, NOW, Model())
    assert seen == ["t1"] and result["source"] == "rules"
    assert result["overrides"] == [{"id": "t1", "priority": 10}]
