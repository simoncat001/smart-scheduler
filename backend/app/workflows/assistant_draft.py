"""Apply assistant edits to a canvas or template and return a validated preview."""

from typing import Annotated, Literal

from pydantic import Field, JsonValue, StringConstraints, ValidationError

from app.services.assistant_model import AssistantOutputError
from app.workflows.definitions import WorkflowValidationError, validate_graph
from app.workflows.registry import NODE_TYPES
from app.workflows.schemas import EdgeDefinition, Identifier, NodeDefinition, StrictModel, WorkflowGraph
from app.workflows.templates import default_materials_graph, ellipsometer_test_graph, experiment_collect_parse_graph


class NodeEdit(NodeDefinition):
    # Validate the complete executor binding after applying edits to the existing node.
    executor: dict[str, JsonValue] | None = None
    replace_fields: list[Literal[
        "config", "runtime_params", "inputs", "outputs", "input_values", "executor", "timeouts", "retry_policy"
    ]] = Field(default_factory=list, max_length=8)


class DraftEdits(StrictModel):
    template: Literal["current", "materials", "experiment-data", "ellipsometer", "blank"]
    summary: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=600)]
    issues: list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=300)]] = Field(
        default_factory=list, max_length=12
    )
    remove_nodes: list[Identifier] = Field(default_factory=list, max_length=256)
    upsert_nodes: list[NodeEdit] = Field(default_factory=list, max_length=256)
    remove_edges: list[EdgeDefinition] = Field(default_factory=list, max_length=1024)
    add_edges: list[EdgeDefinition] = Field(default_factory=list, max_length=1024)


SYSTEM_PROMPT = """你是材料实验流程编排助手。根据 request 生成可编辑的草稿，返回一个 JSON 对象。
若本轮包含非空 base_graph，以该画布为唯一编辑起点，template 填 current。只输出本轮要求的改动。
修改已有节点时提供 id、type、label 和需要修改的字段。保留用户已配置的执行端、参数和端口。
在当前画布修改同类型节点时，对象逐键递归合并，未提供的键保留；数组、标量和 null 替换原值。
需要删除对象里的键或端口时，在该节点的 replace_fields 中列出对应顶层字段，同时提供该字段完整的新对象。
例如删除所有运行参数可用 "replace_fields":["runtime_params"],"runtime_params":{}。新增节点应提供完整定义。
画布外的模板仅供查询节点格式。若 base_graph 为空，可按请求从模板起草。
若本轮包含 previous_accepted_edits，用户在上一版草稿上继续修改。以该编辑结果为起点，返回相对于原始模板的完整编辑集合。
从模板起草时，template 选 materials、experiment-data、ellipsometer 或 blank。
summary 用中文概括实际改动。可选 issues 为还需人工确认的具体事项。其余允许的键仅有
remove_nodes (节点 ID 数组)、upsert_nodes (新增或替换的完整节点对象)、remove_edges、add_edges (完整边对象)。
尽量从最接近的模板做最少改动。节点/连线沿用 templates 的格式；已保留节点、边无需重复输出。
移除材料表征分支时只用 remove_nodes，后端同步移除相关边和 gate 对应端口。
例：只要 XRD 和 EDS 并行、等二者完成后汇合，可用 {"template":"materials","remove_nodes":["nanoindentation"],
"summary":"保留 XRD 与 EDS 两个并行分支，完成后汇合"}。
仅使用 node_types 已注册类型，新增执行节点须复用模板执行端绑定。
如果用户要求清理历史画布中已停用的外部模型节点，将这些节点列入 remove_nodes。
推理分析用 inference_analysis，executor 为 null，config.instruction 填分析目标；至少一个必需输入接上游返回数据，
固定 outputs.result 为必需 object 端口。该节点结合运行上下文分析，选择图表、表格或指标展示，不改变调度配方。
数据包只有 artifact_ref 等引用时，先接 data_parse 获得实际数据，再连到推理分析的输入。
设备、参数值和数据源须以用户请求或模板为依据。需要补充的配置写入 issues。
数据端口连接提供 source_port 和 target_port，依赖多个输入可用 join。"""


def _compact(graph):
    return graph.model_dump(mode="json", by_alias=True, exclude_unset=True)


def _merge_objects(previous, changes):
    merged = previous.copy()
    for key, value in changes.items():
        if isinstance(value, dict) and isinstance(previous.get(key), dict):
            merged[key] = _merge_objects(previous[key], value)
        else:
            merged[key] = value
    return merged


def _apply_edits(edits, templates, request, base_graph):
    current = base_graph is not None and bool(base_graph.nodes)
    if not current and edits.template == "current":
        raise AssistantOutputError("当前画布为空，请选择模板或从 blank 开始。")
    source = base_graph if current else templates.get(edits.template)
    data = source.model_dump(mode="json", by_alias=True) if source else {"messaging_version": 2, "nodes": []}
    nodes = {node["id"]: node for node in data["nodes"]}
    if len(nodes) != len(data["nodes"]):
        raise AssistantOutputError("画布包含重复的节点 ID。")
    edges = [edge.model_dump(mode="json", exclude_none=True) for edge in source.edges] if source else []
    removed = set(edits.remove_nodes)
    if removed - nodes.keys():
        raise AssistantOutputError("模型指定了不存在的待删除节点。")
    for edge in edits.remove_edges:
        target = edge.model_dump(mode="json", exclude_none=True)
        if target not in edges:
            raise AssistantOutputError("模型指定了不存在的待删除连线。")
        edges.remove(target)

    removed_inputs = {edge.source for edge in (source.edges if source else []) if edge.source in removed
                      and nodes[edge.source]["type"] == "data_upload" and edge.target == "gate"
                      and edge.target_port == edge.source}
    for node_id in removed:
        del nodes[node_id]
        data.get("positions", {}).pop(node_id, None)
    if data.get("decision_node_id") in removed:
        data.pop("decision_node_id")
    edges = [edge for edge in edges if edge["source"] not in removed and edge["target"] not in removed]

    if removed_inputs and nodes.get("gate", {}).get("type") == "join":
        # In the materials template each characterization owns one named channel through the join.
        gate = nodes["gate"]
        for name in removed_inputs:
            gate.get("inputs", {}).pop(name, None)
            gate.get("outputs", {}).pop(name, None)

    prototypes = [node for graph in templates.values() for node in graph.nodes]
    edited_ids = set()
    for edit in edits.upsert_nodes:
        if edit.id in edited_ids or edit.id in removed:
            raise AssistantOutputError(f"节点 {edit.id} 包含冲突或重复的编辑。")
        edited_ids.add(edit.id)
        changes = edit.model_dump(mode="json", by_alias=True, exclude_unset=True, exclude={"replace_fields"})
        previous = nodes.get(edit.id) if current else None
        if previous and previous["type"] != edit.type:
            previous = None
        if edit.replace_fields and (previous is None or not set(edit.replace_fields).issubset(changes)):
            raise AssistantOutputError("replace_fields 只适用于当前画布同类型的已有节点，需提供每个替换字段的完整值。")
        old_node = NodeDefinition.model_validate(previous) if previous else None
        if previous:
            changes = _merge_objects({key: value for key, value in previous.items() if key not in edit.replace_fields},
                                     changes)
        node = NodeDefinition.model_validate(changes)
        same_binding = old_node is not None and node.executor == old_node.executor
        if node.executor and not same_binding and not any(
            node.type == item.type and node.executor == item.executor for item in prototypes
        ):
            raise AssistantOutputError(f"{node.id} 的执行端绑定不在模板中，请在编排页配置。")
        for key in ("component_id", "instrument_code", "source_id"):
            value = node.config.get(key)
            if old_node is not None and old_node.config.get(key) == value:
                continue
            if value is not None and not any(item.config.get(key) == value for item in prototypes):
                if not isinstance(value, str) or value not in request:
                    raise AssistantOutputError(f"{node.id} 的 {key} 在用户请求和模板中均无依据。")
        nodes[node.id] = _compact(node)
    data["nodes"] = list(nodes.values())
    data["edges"] = [*edges, *(edge.model_dump(mode="json", exclude_none=True) for edge in edits.add_edges)]
    return WorkflowGraph.model_validate(data)


def generate_draft(prompt, model, *, base_graph=None):
    templates = {"materials": default_materials_graph(), "experiment-data": experiment_collect_parse_graph(),
                 "ellipsometer": ellipsometer_test_graph()}
    payload = {
        "request": prompt,
        "templates": {name: _compact(graph) for name, graph in templates.items()},
        "node_types": {name: {"version": entry.version, "config": entry.config_schema.model_json_schema(),
                              "adapters": sorted(entry.adapter_ids)} for name, entry in NODE_TYPES.items()},
    }
    if base_graph is not None:
        payload["base_graph"] = base_graph.model_dump(mode="json", by_alias=True)
    reply = model.complete_json(SYSTEM_PROMPT, payload)
    try:
        edits = DraftEdits.model_validate(reply)
        graph = _apply_edits(edits, templates, prompt, base_graph)
        validate_graph(graph)
    except ValidationError as exc:
        path = ".".join(str(part) for part in exc.errors(include_input=False)[0]["loc"])
        raise AssistantOutputError(f"模型返回的流程草稿格式无效（{path or '草稿'}）。") from exc
    except WorkflowValidationError as exc:
        raise AssistantOutputError(f"模型生成的连线或配置未通过流程校验：{exc}") from exc
    issues = []
    if any(node.executor and node.executor.adapter_id == "simulator" for node in graph.nodes):
        issues.append("草稿包含模拟执行端。实际实验前请核对设备路由与适配器。")
    issues.extend(edits.issues)
    return {"graph": graph.model_dump(mode="json", by_alias=True), "summary": edits.summary,
            "issues": list(dict.fromkeys(issues))}
