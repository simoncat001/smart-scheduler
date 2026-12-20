import test from "node:test";
import assert from "node:assert/strict";
import { buildAnalysisPlot, visualizationError, displayAnalysisValue } from "../src/analysis-visualization.js";
import AnalysisResult from "../src/components/analysis-result.js";
import { createWorkflowNode, connectWorkflowPorts, validateEditorGraph } from "../src/workflow-graph.js";
import { WorkflowDraftSession } from "../src/workflow-api.js";
import { availableNodeOperations, workflowStateLabel } from "../src/workflow-monitor.js";

const series = { title: "测试数据", source: "/inputs/data", x: "time", y: ["value"], data: [{ time: 1, value: -3 }, { time: 2, value: 0 }, { time: 3, value: 7 }] };
const analysisNode = () => createWorkflowNode({ type: "inference_analysis", type_version: 1, executor_kind: null, adapter_ids: [] }, []);

test("analysis node connects upstream data, edits instruction and round-trips through a saved draft", async () => {
  const node = analysisNode();
  assert.equal(node.executor, null);
  assert.deepEqual(node.inputs.data.schema, {});
  assert.equal(node.outputs.result.required, true);
  assert.equal(node.retry_policy.max_attempts, 3);
  const producer = { id: "upload", type: "data_upload", label: "数据", outputs: { result: { schema: { type: "array" } } } };
  const graph = connectWorkflowPorts({ nodes: [producer, node] }, { source: "upload", target: node.id, source_port: "result", target_port: "data" });
  const session = new WorkflowDraftSession();
  session.load({ id: "analysis-flow", name: "分析", revision: 1, graph });
  session.graph.nodes[1].config.instruction = "比较各次测量的变化";
  await session.save({ save: async (id, revision, saved, name) => {
    assert.deepEqual(saved.edges[0], { source: "upload", target: node.id, source_port: "result", target_port: "data", route: null });
    assert.equal(saved.nodes[1].config.instruction, "比较各次测量的变化");
    assert.deepEqual(validateEditorGraph(saved), []);
    return { id, revision: revision + 1, name, graph: saved };
  } });
  assert.equal(session.dirty, false);
});

test("analysis authoring rejects missing instruction, inputs, fixed output or external executor", () => {
  for (const patch of [{ config: { instruction: " " } }, { config: { instruction: 1 } }, { inputs: {} }, { outputs: {} }, { executor: { kind: "compute" } }]) {
    assert.ok(validateEditorGraph({ nodes: [{ ...analysisNode(), ...patch }] }).some(item => item.code.startsWith("analysis_")));
  }
});

test("model-selected line, bar and scatter generate finite geometry from exact provided data", () => {
  for (const type of ["line", "bar", "scatter"]) {
    const view = { ...series, type };
    const original = structuredClone(view);
    const plot = buildAnalysisPlot(view);
    assert.ok(plot);
    assert.equal(plot.series[0].points.length, 3);
    assert.ok(plot.series[0].points.every(point => Number.isFinite(point.x) && Number.isFinite(point.y)));
    assert.ok(plot.series[0].points[0].label.includes("-3"));
    if (type === "bar") {
      assert.equal(plot.series[0].bars[1].height, 0);
      assert.ok(plot.series[0].bars.every(bar => bar.height >= 0 && bar.y >= plot.top));
    }
    if (type === "line") assert.ok(plot.series[0].path.startsWith("M"));
    assert.deepEqual(view, original);
  }
});

test("categorical plots retain repeated rows and all-zero series renders without invalid coordinates", () => {
  const view = { ...series, type: "bar", data: [{ time: "A", value: 0 }, { time: "A", value: 0 }] };
  const plot = buildAnalysisPlot(view);
  assert.notEqual(plot.series[0].bars[0].x, plot.series[0].bars[1].x);
  assert.deepEqual(plot.xTicks.map(tick => tick.label), ["A", "A"]);
  assert.ok(plot.series[0].points.every(point => Number.isFinite(point.y)));
});

test("table and metrics preserve zero, false, string and nested source data", () => {
  for (const data of [0, false, "<script>text</script>"]) {
    assert.equal(visualizationError({ type: "metric", data }), "");
    assert.equal(displayAnalysisValue(data), String(data));
  }
  assert.equal(visualizationError({ type: "table", columns: ["sample"], data: [{ sample: { id: "A" } }] }), "");
  assert.equal(displayAnalysisValue({ id: "A" }), '{"id":"A"}');
  assert.equal(displayAnalysisValue(null), "—");
});

test("missing, malformed or unknown visualization is visibly rejected, never silently charted as zero", () => {
  for (const view of [null, { type: "html" }, { type: "metric", data: null }, { type: "table", columns: [], data: [{}] },
    { ...series, type: "bar", data: [] }, { ...series, type: "line", data: [{ time: 1 }] },
    { ...series, type: "scatter", data: [{ time: "A", value: 1 }] }]) {
    assert.ok(visualizationError(view));
    assert.equal(buildAnalysisPlot(view), null);
  }
  const view = AnalysisResult.computed.views.call({ result: { visualizations: [null] } });
  assert.ok(view[0].error);
  assert.match(AnalysisResult.computed.emptyMessage.call({ status: "failed" }), /未完成/);
  assert.match(AnalysisResult.computed.emptyMessage.call({ status: "running" }), /等待/);
});

test("null measurements leave gaps in lines and omit bars/scatter points without becoming zero", () => {
  const data = [{ time: 1, value: 2 }, { time: 2, value: null }, { time: 3, value: 8 }];
  for (const type of ["line", "bar", "scatter"]) {
    const view = { ...series, type, data };
    assert.equal(visualizationError(view), "");
    const plot = buildAnalysisPlot(view);
    assert.equal(plot.series[0].points.length, 2);
    if (type === "line") assert.equal(plot.series[0].path.match(/M/g).length, 2, "line must restart after the gap");
    if (type === "bar") assert.equal(plot.series[0].bars.length, 2);
  }
  const empty = buildAnalysisPlot({ ...series, type: "line", data: [{ time: 1, value: null }] });
  assert.equal(empty.hasValues, false);
  assert.deepEqual(empty.series[0].points, []);
  assert.equal(empty.series[0].path, null);
});

test("analysis exposes internal retry/cancel while retired model nodes remain disabled", () => {
  const node = { type: "inference_analysis", rawStatus: "needs_attention", attempt: 1, definition: analysisNode() };
  assert.deepEqual(availableNodeOperations(node), ["retry", "cancel"]);
  assert.deepEqual(availableNodeOperations({ ...node, attempt: 3 }), ["cancel"]);
  assert.deepEqual(availableNodeOperations({ ...node, rawStatus: "completed" }), []);
  assert.equal(workflowStateLabel("running", node.type), "推理分析中");
});
