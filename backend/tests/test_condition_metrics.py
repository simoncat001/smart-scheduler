import json

import pytest

from app.workflows.definitions import WorkflowValidationError, validate_graph
from app.workflows.schemas import WorkflowGraph
from test_workflow_runtime import session, start
from workflow_fixtures import NOW, node_run, outboxes


def graph(path="metrics.hardness_gpa", *, operator="gte", threshold=18):
    port = {"schema": {"type": "object" if path else "number"}}
    return WorkflowGraph.model_validate({"nodes": [
        {"id": "review", "type": "manual_approval", "label": "核对观测", "outputs": {"result": port}},
        {"id": "gate", "type": "condition", "label": "硬度目标",
         "inputs": {"reading": port}, "outputs": {"reading": port},
         "config": {"field": "reading", "value_path": path, "operator": operator, "value": threshold,
                    "match_route": "pass", "default_route": "below"}},
        {"id": "finish", "type": "manual_approval", "label": "确认达标"},
        {"id": "repeat", "type": "manual_approval", "label": "评估下一轮"},
    ], "edges": [
        {"source": "review", "target": "gate", "source_port": "result", "target_port": "reading"},
        {"source": "gate", "target": "finish", "route": "pass"},
        {"source": "gate", "target": "repeat", "route": "below"},
    ]})


@pytest.mark.parametrize("value,expected", [(18, "finish"), (17.95, "repeat"), (23.1, "finish")])
def test_measured_threshold_routes_without_replacing_the_input_object(session, value, expected):
    engine, run = start(session, graph())
    result = {"metrics": {"hardness_gpa": value, "unit": "GPa"}}
    engine.approve(node_run(session, run.execution_id, "review").id, {"result": result}, NOW)
    assert node_run(session, run.execution_id, expected).status == "waiting_approval"
    other = "finish" if expected == "repeat" else "repeat"
    assert node_run(session, run.execution_id, other).status == "skipped"
    assert json.loads(node_run(session, run.execution_id, "gate").outputs_json)["reading"] == result
    assert not outboxes(session)


@pytest.mark.parametrize("path,value", [
    ("metrics.unknown", 24), ("metrics..hardness_gpa", 24),
    ("metrics.hardness_gpa", True), ("metrics.hardness_gpa", "22"),
    ("metrics.hardness_gpa", None), ("metrics.hardness_gpa", [22]),
])
def test_missing_or_invalid_metric_holds_both_branches(session, path, value):
    engine, run = start(session, graph(path, operator="ne"))
    engine.approve(node_run(session, run.execution_id, "review").id,
                   {"result": {"metrics": {"hardness_gpa": value}}}, NOW)
    assert run.status == "needs_attention"
    assert node_run(session, run.execution_id, "gate").status == "needs_attention"
    for node_id in ("repeat", "finish"):
        assert node_run(session, run.execution_id, node_id).status == "waiting_dependencies"
    assert not outboxes(session)


@pytest.mark.parametrize("path", ["", None])
def test_unset_path_keeps_legacy_scalar_behavior(session, path):
    engine, run = start(session, graph(path, operator="in", threshold=[18, 22]))
    engine.approve(node_run(session, run.execution_id, "review").id, {"result": 22}, NOW)
    assert node_run(session, run.execution_id, "finish").status == "waiting_approval"


@pytest.mark.parametrize("operator,threshold", [("eq", "18"), ("lt", False), ("in", [0, "18"])])
def test_metric_threshold_must_be_numeric(operator, threshold):
    with pytest.raises(WorkflowValidationError):
        validate_graph(graph(operator=operator, threshold=threshold))
