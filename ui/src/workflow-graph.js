export const TYPE_LABELS = {
  instrument_task: "设备任务", data_collect: "数据采集", data_upload: "数据上传", data_parse: "数据解析",
  condition: "条件分支", join: "并行汇合", manual_approval: "人工审批", inference_analysis: "推理分析",
};
export const RETIRED_MODEL_NODE_TYPE = "model_inference";

export function cloneJson(value) {
  return JSON.parse(JSON.stringify(value));
}

export function normalizeWorkflowGraph(input = {}) {
  const graph = cloneJson(input);
  const ports = definitions => Object.fromEntries(Object.entries(definitions || {}).map(([name, port]) => [name,
    port && typeof port === "object" && !Array.isArray(port) ? { required: true, use_default: false, default: null, ...port } : port,
  ]));
  const executor = value => {
    if (!value) return null;
    const { resource_id, ...binding } = value;
    return resource_id == null ? binding : { ...binding, resource_id };
  };
  return {
    schema_version: graph.schema_version ?? 1,
    messaging_version: graph.messaging_version === undefined ? 1 : graph.messaging_version,
    nodes: (graph.nodes || []).map(node => ({
      ...node, type_version: node.type_version ?? 1, config: node.config || {},
      runtime_params: node.runtime_params || {},
      completion_policy: node.completion_policy ?? null,
      inputs: ports(node.inputs), outputs: ports(node.outputs), input_values: node.input_values || {},
      executor: executor(node.executor),
      retry_policy: { max_attempts: 1, delay_seconds: 30, ...node.retry_policy },
      timeouts: { delivery_seconds: 60, acceptance_seconds: 120, execution_seconds: 3600, validation_seconds: 120, ...node.timeouts },
    })),
    edges: (graph.edges || []).map(edge => ({
      source: edge.source, target: edge.target, source_port: edge.source_port ?? null,
      target_port: edge.target_port ?? null, route: edge.route ?? null,
    })),
    positions: graph.positions || {},
    ...(graph.decision_node_id != null ? { decision_node_id: graph.decision_node_id } : {}),
  };
}

function ordered(value) {
  if (Array.isArray(value)) return value.map(ordered);
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.keys(value).sort().map(key => [key, ordered(value[key])]));
  }
  return value;
}

export function canonicalGraphJson(input) {
  return JSON.stringify(ordered(normalizeWorkflowGraph(input)));
}

export function validateEditorGraph(input) {
  const graph = normalizeWorkflowGraph(input);
  const errors = [];
  const nodes = new Map();
  const report = (code, message) => errors.push({ code, message });
  if (![1, 2].includes(graph.messaging_version)) report("messaging_version", "消息协议版本只能为 1 或 2");
  if (graph.messaging_version !== 2 && graph.nodes.some(node => node.type === "data_collect")) report("collection_protocol", "数据采集节点需要 V2 业务协议");
  if (!graph.nodes.length) report("empty", "流程至少需要一个节点");
  for (const node of graph.nodes) {
    if (node.type === RETIRED_MODEL_NODE_TYPE) report("retired_node", `请删除已停用的节点：${node.label || node.id}`);
    if (node.type === "inference_analysis") {
      if (typeof node.config.instruction !== "string" || !node.config.instruction.trim()) report("analysis_instruction", `${node.label || node.id} 需要填写分析要求`);
      if (!Object.values(node.inputs).some(port => port?.required)) report("analysis_input", "推理分析节点至少需要一个必填的数据输入端口");
      if (Object.keys(node.outputs).length !== 1 || !node.outputs.result?.required || node.outputs.result?.schema?.type !== "object") report("analysis_output", "推理分析节点需要固定的 result 对象输出端口");
      if (node.executor) report("analysis_executor", "推理分析由平台内部执行，无需配置执行端");
    }
    if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(node.id)) report("node_id", `节点 ID 不合法：${node.id}`);
    if (nodes.has(node.id)) report("duplicate_node", `节点 ID 重复：${node.id}`);
    nodes.set(node.id, node);
    if (node.completion_policy !== null && (node.completion_policy !== "collection" || graph.messaging_version !== 2 || !["instrument_task", "data_parse"].includes(node.type))) report("completion_policy", "采集完成策略只能用于 V2 实验或解析节点");
    if (!node.label?.trim()) report("label", `${node.id} 缺少名称`);
    for (const direction of ["inputs", "outputs"]) {
      for (const [name, port] of Object.entries(node[direction])) {
        if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(name) || !port || typeof port !== "object" || Array.isArray(port) || !("schema" in port)) {
          report("port", `${node.id} 的 ${name} 端口缺少合法名称或 schema`);
        }
      }
    }
  }
  const signatures = new Set(); const writers = new Set();
  for (const edge of graph.edges) {
    const source = nodes.get(edge.source); const target = nodes.get(edge.target);
    if (!source || !target) { report("unknown_node", `连线引用了不存在的节点：${edge.source} → ${edge.target}`); continue; }
    if (source.id === target.id) report("self_edge", `${source.id} 不能连接自身`);
    const signature = JSON.stringify(edge);
    if (signatures.has(signature)) report("duplicate_edge", "重复连线");
    signatures.add(signature);
    if (Boolean(edge.source_port) !== Boolean(edge.target_port)) report("mixed_port", "数据连线两端都必须选择端口");
    if (edge.source_port && edge.target_port) {
      const output = source.outputs[edge.source_port]; const inputPort = target.inputs[edge.target_port];
      if (!output || !inputPort) report("unknown_port", `未知端口：${edge.source}.${edge.source_port} → ${edge.target}.${edge.target_port}`);
      const key = `${edge.target}:${edge.target_port}`;
      if (writers.has(key)) report("multiple_writers", `输入端口已连接：${key}`);
      writers.add(key);
    }
  }
  // Server validation is authoritative for DAG, branch coverage and JSON Schema compatibility.
  return errors;
}

function uniqueNodeId(base, nodes) {
  const ids = new Set(nodes.map(node => node.id));
  const stem = base.slice(0, 56);
  let id = stem; let suffix = 2;
  while (ids.has(id)) id = `${stem}_${suffix++}`;
  return id;
}

export function deleteWorkflowNode(input, id) {
  const graph = normalizeWorkflowGraph(input);
  graph.nodes = graph.nodes.filter(node => node.id !== id);
  graph.edges = graph.edges.filter(edge => edge.source !== id && edge.target !== id);
  delete graph.positions[id];
  if (graph.decision_node_id === id) delete graph.decision_node_id;
  return graph;
}

export function duplicateWorkflowNode(input, id) {
  const graph = normalizeWorkflowGraph(input);
  const source = graph.nodes.find(node => node.id === id);
  if (!source) throw new Error("节点不存在");
  const newId = uniqueNodeId(`${id.slice(0, 51)}_copy`, graph.nodes);
  graph.nodes.push({ ...cloneJson(source), id: newId, label: `${source.label} 副本`.slice(0, 120) });
  const position = graph.positions[id] || { x: 200, y: 200 };
  graph.positions[newId] = { x: position.x + 40, y: position.y + 120 };
  return graph;
}

export function connectWorkflowPorts(input, connection) {
  const graph = normalizeWorkflowGraph(input);
  const edge = normalizeWorkflowGraph({ edges: [connection] }).edges[0];
  graph.edges.push(edge);
  const errors = validateEditorGraph(graph).filter(error => [
    "mixed_port", "unknown_port", "unknown_node", "duplicate_edge", "multiple_writers", "self_edge",
  ].includes(error.code));
  if (errors.length) throw new Error(errors.map(error => error.message).join("；"));
  return graph;
}

export function createWorkflowNode(entry, nodes) {
  const defaults = {
    instrument_task: { instrument_code: "instrument", action: "execute" },
    data_upload: { instrument_code: "instrument" }, data_parse: { parser_id: "manage_db" },
    data_collect: { instrument_code: "instrument", source_kind: "artifact", source_id: "artifact-store" },
    condition: { field: "value", operator: "eq", value: true, match_route: "matched", default_route: "default" },
    join: { policy: "all_success" }, manual_approval: {},
    inference_analysis: { instruction: "分析输入数据，结合本轮上下文解释主要发现，并选择合适的图表、表格或指标展示结果。" },
  };
  return normalizeWorkflowGraph({ nodes: [{
    id: uniqueNodeId(entry.type, nodes), type: entry.type, type_version: entry.type_version,
    label: TYPE_LABELS[entry.type] || entry.type, config: defaults[entry.type] || {},
    ...(entry.type === "data_collect" ? {
      inputs: { experiment: { schema: { type: "object", minProperties: 1 } } },
      outputs: { package: { schema: { type: "object", minProperties: 1 } } },
    } : entry.type === "inference_analysis" ? {
      inputs: { data: { schema: {} } },
      outputs: { result: { schema: { type: "object" } } },
      retry_policy: { max_attempts: 3, delay_seconds: 30 },
    } : {}),
    executor: entry.executor_kind ? {
      kind: entry.executor_kind, gateway_id: entry.type === "data_collect" ? "collector-01" : entry.executor_kind === "device" ? "device-gateway" : "parser-worker",
      adapter_id: entry.adapter_ids.includes("kafka_gateway") ? "kafka_gateway" : entry.adapter_ids[0],
    } : null,
  }] }).nodes[0];
}

export function toFlowGraph(input) {
  const graph = normalizeWorkflowGraph(input);
  return {
    nodes: graph.nodes.map((node, index) => {
      const center = graph.positions[node.id] || { x: 160 + (index % 4) * 280, y: 160 + Math.floor(index / 4) * 160 };
      return { id: node.id, type: "workflow", position: { x: center.x - 100, y: center.y - 45 }, data: { definition: node } };
    }),
    edges: graph.edges.map((edge, index) => ({
      id: `edge-${index}`, source: edge.source, target: edge.target, type: "smoothstep",
      sourceHandle: edge.source_port ? `output:${edge.source_port}` : "control-out",
      targetHandle: edge.target_port ? `input:${edge.target_port}` : "control-in",
      label: edge.route || (edge.source_port ? `${edge.source_port} → ${edge.target_port}` : ""),
      data: { index },
    })),
  };
}

const nodeFieldLabels = {
  label: "节点名称", type: "节点类型", type_version: "节点版本", config: "配置", runtime_params: "运行参数",
  inputs: "输入端口", outputs: "输出端口", input_values: "输入常量", executor: "执行端", retry_policy: "重试策略",
  timeouts: "超时", completion_policy: "完成策略",
};

function changedFields(before, after, field, changes) {
  if (before === after) return;
  const record = value => value !== null && typeof value === "object" && !Array.isArray(value);
  if (record(before) && record(after)) {
    for (const key of new Set([...Object.keys(before), ...Object.keys(after)])) {
      changedFields(before[key], after[key], field ? field + "." + key : nodeFieldLabels[key] || key, changes);
    }
    return;
  }
  const display = value => value === undefined ? "未设置" : typeof value === "string" ? value : JSON.stringify(ordered(value));
  if (JSON.stringify(ordered(before)) !== JSON.stringify(ordered(after))) {
    changes.push({field, before:display(before), after:display(after)});
  }
}

export function previewFlowGraph(original, suggested) {
  const before = normalizeWorkflowGraph(original);
  const after = normalizeWorkflowGraph(suggested);
  const originalNodes = new Map(before.nodes.map(node => [node.id, node]));
  const remainingNodes = new Set(after.nodes.map(node => node.id));
  const originalEdges = new Set(before.edges.map(edge => JSON.stringify(edge)));
  const suggestedEdges = new Set(after.edges.map(edge => JSON.stringify(edge)));
  const removedEdges = before.edges.filter(edge => !suggestedEdges.has(JSON.stringify(edge)));
  const edges = [...after.edges, ...removedEdges];
  const result = toFlowGraph({ ...after, edges });
  const removedFlowNodes = toFlowGraph(before).nodes.filter(node => !remainingNodes.has(node.id));
  result.nodes.push(...removedFlowNodes);
  for (const node of result.nodes) {
    const old = originalNodes.get(node.id);
    if (!old) node.data.change = "新增";
    else if (!remainingNodes.has(node.id)) node.data.change = "移除";
    else {
      const edits = [];
      changedFields(old, node.data.definition, "", edits);
      changedFields(before.positions[node.id], after.positions[node.id], "画布位置", edits);
      if (!edits.length) continue;
      node.data.edits = edits;
      node.data.change = "修改";
      // Keep old handles visible so deleted data connections can still be drawn.
      node.data.previewInputs = { ...old.inputs, ...node.data.definition.inputs };
      node.data.previewOutputs = { ...old.outputs, ...node.data.definition.outputs };
    }
  }
  result.edges.forEach((edge, index) => {
    const removed = index >= after.edges.length;
    if (removed || !originalEdges.has(JSON.stringify(edges[index]))) {
      edge.data.change = removed ? "移除" : "新增";
      edge.data.definition = edges[index];
      edge.class = removed ? "wf-edge-removed" : "wf-edge-added";
      edge.label = [edge.data.change, edge.label].filter(Boolean).join(" · ");
    }
  });
  return result;
}

export function ellipsometerBindings(input, fixed) {
  if (!fixed) return null;
  const graph = normalizeWorkflowGraph(input); const baseline = normalizeWorkflowGraph(fixed);
  const experiment = graph.nodes.find(node => node.id === "experiment");
  const parser = graph.nodes.find(node => node.id === "parse");
  if (experiment?.config?.instrument_code !== "ellipsometer" || parser?.config?.parser_id !== "ellipsometer") return null;
  const bindings = { experiment_gateway: experiment?.executor?.gateway_id, parser_gateway: parser?.executor?.gateway_id };
  if (Object.values(bindings).some(value => typeof value !== "string" || !/^[a-z0-9][a-z0-9_-]{0,63}$/.test(value))) return null;
  graph.positions = baseline.positions = {};
  const parameters = {};
  for (const node of graph.nodes) {
    const original = baseline.nodes.find(item => item.id === node.id);
    if (!original || !node.executor) return null;
    if (Object.keys(node.runtime_params).length) parameters[node.id] = cloneJson(node.runtime_params);
    node.runtime_params = original.runtime_params;
    node.label = original.label; node.executor.gateway_id = original.executor.gateway_id;
    for (const field of ["config", "timeouts", "retry_policy", "input_values"]) node[field] = original[field];
  }
  if (Object.keys(parameters).length) bindings.node_runtime_params = parameters;
  return canonicalGraphJson(graph) === canonicalGraphJson(baseline) ? bindings : null;
}
