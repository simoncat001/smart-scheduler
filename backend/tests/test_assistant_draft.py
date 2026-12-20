import pytest

from app.services.assistant_model import AssistantOutputError
from app.workflows.assistant_draft import generate_draft
from app.workflows.definitions import validate_graph
from app.workflows.schemas import WorkflowGraph
from app.workflows.templates import default_materials_graph


class Reply:
    def __init__(self, **reply):
        self.reply = reply

    def complete_json(self, system, payload):
        assert payload["request"]
        assert "materials" in payload["templates"]
        assert "manual_approval" in payload["node_types"]
        assert "model_inference" not in payload["node_types"]
        return self.reply


def test_parallel_materials_draft_removes_the_branch_and_its_join_ports():
    model = Reply(template="materials", remove_nodes=["nanoindentation"], summary="XRD 与 EDS 并行")
    result = generate_draft("只做 XRD 和 EDS，两个都完成后汇合", model)
    graph = WorkflowGraph.model_validate(result["graph"])
    validate_graph(graph)
    assert {node.id for node in graph.nodes} == {"magnetron_sputtering", "xrd", "eds", "gate"}
    assert not any(edge.target == "eds" and edge.source == "xrd" for edge in graph.edges)
    assert {edge.target_port for edge in graph.edges if edge.target == "gate"} == {"xrd", "eds"}
    gate = next(node for node in graph.nodes if node.id == "gate")
    assert set(gate.inputs) == set(gate.outputs) == {"xrd", "eds"}
    assert not any(edge.source == "gate" for edge in graph.edges)


def test_registry_node_can_extend_template_with_control_edge():
    result = generate_draft("解析完成后人工审核", Reply(template="experiment-data", summary="解析后审核",
        upsert_nodes=[{"id": "review", "label": "人工审核", "type": "manual_approval"}],
        add_edges=[{"source": "parse", "target": "review"}]))
    graph = WorkflowGraph.model_validate(result["graph"])
    validate_graph(graph)
    assert graph.messaging_version == 2
    assert graph.edges[-1].target == "review"


def test_invalid_new_edge_is_rejected_in_materials_template():
    model = Reply(template="materials", summary="错误流程",
        add_edges=[{"source": "xrd", "target": "gate", "source_port": "no_port", "target_port": "eds"}])
    with pytest.raises(AssistantOutputError, match="port"):
        generate_draft("材料实验", model)


@pytest.mark.parametrize("changes", [
    {"template": "fake-template"},
    {"upsert_nodes": [{"id": "bogus", "label": "无效", "type": "unknown"}]},
    {"remove_nodes": ["unknown"]},
    {"upsert_nodes": [{"id": "task", "label": "测试", "type": "instrument_task",
        "config": {"instrument_code":"xrd"}, "executor": {"kind":"device","gateway_id":"invented","adapter_id":"kafka_gateway"}}]},
])
def test_rejects_invented_nodes_bindings_and_templates(changes):
    with pytest.raises(AssistantOutputError):
        generate_draft("材料实验", Reply(**{"template":"materials", "summary":"预览", **changes}))


def test_cannot_add_retired_model_node_to_assistant_draft():
    model = Reply(template="materials", summary="添加预测", upsert_nodes=[{
        "id":"model_inference", "type":"model_inference", "label":"预测",
    }])
    with pytest.raises(AssistantOutputError, match="外部模型推理.*已停用"):
        generate_draft("材料实验", model)


def test_assistant_can_remove_retired_model_node_and_its_decision_reference():
    graph = WorkflowGraph.model_validate({"nodes": [
        {"id": "review", "type": "manual_approval", "label": "复核"},
        {"id": "predict", "type": "model_inference", "label": "预测"},
    ], "edges": [{"source": "review", "target": "predict"}], "decision_node_id": "predict"})
    model = Reply(template="current", summary="移除已停用的预测", remove_nodes=["predict"])
    edited = WorkflowGraph.model_validate(generate_draft("删除预测节点", model, base_graph=graph)["graph"])
    assert [node.id for node in edited.nodes] == ["review"]
    assert edited.edges == []
    assert edited.decision_node_id is None


def test_current_materials_branch_edit_keeps_operator_device_binding():
    graph = default_materials_graph()
    xrd = next(node for node in graph.nodes if node.id == "xrd")
    xrd.executor.gateway_id = "custom-device"
    xrd.runtime_params = {"angle": 3}
    reply = Reply(template="current", summary="保留双分支并更新 XRD 名称", remove_nodes=["eds"],
                  upsert_nodes=[{"id": xrd.id, "type": xrd.type, "label": "XRD 表征"}])
    result = generate_draft("删除 EDS，更新 XRD 名称", reply, base_graph=graph)
    edited = next(node for node in result["graph"]["nodes"] if node["id"] == xrd.id)
    assert edited["config"] == xrd.config
    assert edited["executor"]["gateway_id"] == "custom-device"
    assert edited["runtime_params"] == {"angle": 3}
    gate = next(node for node in result["graph"]["nodes"] if node["id"] == "gate")
    assert set(gate["inputs"]) == {"xrd", "nanoindentation"}
    assert set(graph.nodes[-1].inputs) == {"xrd", "eds", "nanoindentation"}
    assert result["graph"]["positions"][xrd.id] == graph.positions[xrd.id].model_dump()


def test_current_canvas_rejects_an_invented_replacement_binding():
    graph = default_materials_graph()
    node = graph.nodes[0]
    node.executor.gateway_id = "user-device"
    reply = Reply(template="current", summary="替换绑定", upsert_nodes=[{
        "id": node.id, "type": node.type, "label": node.label,
        "executor": {**node.executor.model_dump(), "gateway_id": "invented-device"},
    }])
    with pytest.raises(AssistantOutputError, match="执行端绑定"):
        generate_draft("修改名称", reply, base_graph=graph)


def test_partial_node_update_preserves_nested_siblings_and_replaces_lists():
    graph = default_materials_graph()
    device = graph.nodes[0]
    device.timeouts.acceptance_seconds = 777
    device.retry_policy.delay_seconds = 88
    device.runtime_params = {"profile": {"gain": 4, "steps": [1, 2]}, "enabled": True}
    device.executor.gateway_id = "my-worker"
    device.executor.resource_id = "my-resource"
    reply = Reply(template="current", summary="更新设置", upsert_nodes=[{
        "id": device.id, "type": device.type, "label": device.label,
        "config": {"action": "prepare"},
        "timeouts": {"execution_seconds": 888}, "retry_policy": {"delay_seconds": 99},
        "runtime_params": {"profile": {"steps": [3]}}, "executor": {"gateway_id": "my-worker"},
        "outputs": {"sample": {"default": {"id": "sample"}}},
    }])
    result = generate_draft("更新设备设置", reply, base_graph=graph)["graph"]["nodes"][0]
    assert result["timeouts"] == {**device.timeouts.model_dump(), "execution_seconds": 888}
    assert result["retry_policy"] == {**device.retry_policy.model_dump(), "delay_seconds": 99}
    assert result["config"] == {**device.config, "action": "prepare"}
    assert result["runtime_params"] == {"profile": {"gain": 4, "steps": [3]}, "enabled": True}
    assert result["executor"] == device.executor.model_dump()
    assert result["outputs"]["sample"] == {
        **device.outputs["sample"].model_dump(by_alias=True), "default": {"id": "sample"},
    }


def test_replacing_port_and_param_maps_drops_only_keys_omitted_from_explicit_replacements():
    graph = WorkflowGraph.model_validate({"nodes": [{"id": "review", "type": "manual_approval", "label": "复核",
        "outputs": {"keep": {}, "drop": {}}, "runtime_params": {"keep": 0, "drop": 1}}]})
    edit = {"id": "review", "type": "manual_approval", "label": "复核", "outputs": {"keep": {}},
            "runtime_params": {}, "replace_fields": ["outputs", "runtime_params"]}
    result = generate_draft("删除多余的输出和参数", Reply(template="current", summary="整理节点", upsert_nodes=[edit]),
                            base_graph=graph)["graph"]["nodes"][0]
    assert set(result["outputs"]) == {"keep"}
    assert result["runtime_params"] == {}
    del edit["outputs"]
    with pytest.raises(AssistantOutputError, match="replace_fields"):
        generate_draft("整理节点", Reply(template="current", summary="整理节点", upsert_nodes=[edit]), base_graph=graph)
