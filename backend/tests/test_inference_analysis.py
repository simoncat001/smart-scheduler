import asyncio
from copy import deepcopy

import pytest

from app.services.assistant_model import AssistantConfigurationError, AssistantModel, AssistantOutputError, ModelSettings
from app.workflows.analysis import MAX_EVIDENCE_BYTES, analyze
from app.workflows.assistant_draft import generate_draft
from app.workflows.definitions import validate_graph
from app.workflows.registry import validate_node_type
from app.workflows.schemas import NodeDefinition, WorkflowGraph


class Model:
    def __init__(self, views=(), summary="根据本轮数据，温度上升时响应增大。"):
        self.reply = {"summary": summary, "visualizations": list(views)}
        self.calls = []

    async def generate_json_async(self, system, request, evidence):
        self.calls.append((system, request, deepcopy(evidence)))
        return self.reply


def run(model, inputs=None, context=None):
    return asyncio.run(analyze(inputs or {"data": [{"temperature": 10, "response": 2},
                                                  {"temperature": 20, "response": 5}]},
                               context or {"run_id": "current", "packages": [{"id": "packet-1"}]},
                               "分析变化趋势", model))


@pytest.mark.parametrize("kind", ["line", "bar", "scatter"])
def test_model_selects_chart_and_server_copies_actual_values(kind):
    model = Model([{"type": kind, "title": "响应趋势", "source": "/inputs/data", "x": "temperature", "y": ["response"]}])
    result = run(model)
    assert result["visualizations"][0]["type"] == kind
    assert result["visualizations"][0]["data"] == [{"temperature": 10, "response": 2}, {"temperature": 20, "response": 5}]
    _, instruction, evidence = model.calls[0]
    assert instruction == "分析变化趋势"
    assert evidence["context"]["packages"][0]["id"] == "packet-1"
    assert evidence["response_schema"]["additionalProperties"] is False


def test_table_metric_and_json_pointer_escape_keep_original_values():
    model = Model([
        {"type": "table", "title": "表征结果", "source": "/inputs/raw~1data", "columns": ["sample", "hardness"]},
        {"type": "metric", "title": "硬度", "source": "/inputs/raw~1data/0", "value": "hardness"},
        {"type": "metric", "title": "备注", "source": "/inputs/note~0text"},
        {"type": "table", "title": "数据包", "source": "/context/packages", "columns": ["id"]},
    ])
    result = run(model, {"raw/data": [{"sample": "A", "hardness": 0, "ignored": 100}], "note~text": "<script>data only</script>"})
    assert [view["data"] for view in result["visualizations"]] == [
        [{"sample": "A", "hardness": 0}], 0, "<script>data only</script>", [{"id": "packet-1"}],
    ]


def test_columnar_parsed_data_is_zipped_without_inventing_values():
    model = Model([{"type": "line", "title": "光谱", "source": "/inputs/data/parsed_data", "x": "wavelength", "y": ["psi", "delta"]}])
    result = run(model, {"data": {"parsed_data": {"wavelength": [500, 600], "psi": [2.0, None], "delta": [4.0, 6.0]}}})
    assert result["visualizations"][0]["data"] == [{"wavelength": 500, "psi": 2.0, "delta": 4.0},
                                                  {"wavelength": 600, "psi": None, "delta": 6.0}]


@pytest.mark.parametrize("changes", [
    {"source": "https://example.com/data"}, {"source": "/inputs/missing"},
    {"source": "/inputs/data/00"}, {"source": "/inputs/invalid~2"},
    {"type": "html"}, {"data": [{"temperature": 10, "response": 999}]},
    {"y": ["invented"]}, {"x": "response", "y": ["response"]}, {"columns": ["temperature"]},
    {"value": "response"}, {"y": None},
])
def test_invalid_or_fabricated_views_fail_instead_of_faking_success(changes):
    view = {"type": "line", "title": "趋势", "source": "/inputs/data", "x": "temperature", "y": ["response"]}
    with pytest.raises(AssistantOutputError, match="推理分析结果无效"):
        run(Model([{**view, **changes}]))


@pytest.mark.parametrize("data", [
    [], [{"temperature": 10}], [{"temperature": 10, "response": "5"}],
    [{"temperature": 10, "response": True}], [{"temperature": 10, "response": None}],
    {"temperature": [10, 20], "response": [5]},
])
def test_chart_rejects_empty_missing_and_incompatible_data(data):
    with pytest.raises(AssistantOutputError):
        run(Model([{"type": "line", "title": "趋势", "source": "/inputs/data", "x": "temperature", "y": ["response"]}]), {"data": data})


def test_only_references_can_return_a_clear_data_gap_without_fake_chart():
    model = Model(summary="只收到数据包引用，请先连接 data_parse 节点返回实际测量值。")
    result = run(model, {"data": {"artifact_ref": {"artifact_id": "artifact-1"}}})
    assert result["visualizations"] == []
    assert "data_parse" in result["summary"]


def test_oversized_input_fails_explicitly_before_sending_to_model():
    model = Model()
    with pytest.raises(AssistantOutputError, match="96 KB"):
        run(model, {"data": "x" * MAX_EVIDENCE_BYTES})
    assert model.calls == []


def test_missing_model_configuration_is_not_replaced_with_sample_analysis():
    with pytest.raises(AssistantConfigurationError):
        run(AssistantModel(ModelSettings()))


def analysis_node(**changes):
    return {"id": "analyze", "label": "推理分析", "type": "inference_analysis",
            "config": {"instruction": "分析趋势"}, "inputs": {"data": {}},
            "input_values": {"data": [{"x": 1, "y": 2}]},
            "outputs": {"result": {"schema": {"type": "object"}}}, **changes}


def test_analysis_node_has_no_external_executor_and_accepts_array_inputs():
    graph = WorkflowGraph.model_validate({"nodes": [analysis_node()]})
    validate_graph(graph)
    assert validate_node_type(graph.nodes[0]).executor_kind is None


@pytest.mark.parametrize("changes", [
    {"inputs": {}}, {"inputs": {"data": {"required": False}}},
    {"outputs": {}}, {"outputs": {"different": {"schema": {"type": "object"}}}},
    {"outputs": {"result": {"schema": {"type": "array"}}}},
    {"outputs": {"result": {"schema": {"type": "object"}, "required": False}}},
    {"config": {"instruction": "   "}},
    {"executor": {"kind": "compute", "adapter_id": "kafka_gateway", "gateway_id": "external"}},
])
def test_invalid_analysis_node_contract_is_rejected_before_publication(changes):
    with pytest.raises(ValueError):
        validate_node_type(NodeDefinition.model_validate(analysis_node(**changes)))


def test_assistant_can_add_analysis_after_parser_using_registry_contract():
    class DraftModel:
        def complete_json(self, system, payload):
            assert "inference_analysis" in payload["node_types"]
            assert "data_parse" in system
            return {"template": "experiment-data", "summary": "解析后分析并生成图表", "upsert_nodes": [analysis_node(input_values={})],
                    "add_edges": [{"source": "parse", "target": "analyze", "source_port": "result", "target_port": "data"}]}

    draft = generate_draft("解析后分析并生成图表", DraftModel())
    graph = WorkflowGraph.model_validate(draft["graph"])
    validate_graph(graph)
    assert graph.nodes[-1].type == "inference_analysis"
    assert graph.nodes[-1].executor is None
