import { randomUUID } from "node:crypto";

const clone = value => JSON.parse(JSON.stringify(value));
const objectPort = { schema: { type: "object", minProperties: 1 }, required: true, use_default: false, default: null };

function backendGraph(graph) {
  const result = clone(graph);
  for (const node of result.nodes) {
    node.completion_policy ??= null;
    node.runtime_params ??= {};
    if (node.executor) node.executor.resource_id ??= null;
    for (const port of [...Object.values(node.inputs), ...Object.values(node.outputs)]) {
      port.required ??= true; port.use_default ??= false;
      if (!("default" in port)) port.default = null;
    }
  }
  const sorted = value => Array.isArray(value) ? value.map(sorted) : value && typeof value === "object"
    ? Object.fromEntries(Object.keys(value).sort().map(key => [key, sorted(value[key])])) : value;
  return sorted(result);
}

export function materialsGraph() {
  const definitions = [
    ["magnetron_sputtering", "instrument_task", "磁控溅射制备", 104, 320],
    ["xrd", "data_upload", "XRD表征结构", 576, 180],
    ["eds", "data_upload", "EDS表征成分", 576, 320],
    ["nanoindentation", "data_upload", "纳米压痕表征硬度", 576, 460],
    ["gate", "join", "表征实验未完成", 1042, 320],
  ];
  return { schema_version: 1, positions: Object.fromEntries(definitions.map(([id, , , x, y]) => [id, { x, y }])),
    nodes: definitions.map(([id, type, label]) => ({ id, type, type_version: 1, label,
      config: type === "join" ? { policy: "all_success" } : { instrument_code: id, component_id: `${id}-test` },
      inputs: id === "magnetron_sputtering" ? {} : id === "gate" ? { xrd: clone(objectPort), eds: clone(objectPort), nano: clone(objectPort) } : { sample: clone(objectPort) },
      outputs: id === "magnetron_sputtering" ? { sample: clone(objectPort) } : id === "gate" ? { xrd: clone(objectPort), eds: clone(objectPort), nano: clone(objectPort) } : { result: clone(objectPort) },
      input_values: {}, executor: type === "join" ? null : { kind: "device", gateway_id: "device-gateway", adapter_id: "simulator" },
      retry_policy: { max_attempts: 1, delay_seconds: 30 }, timeouts: { delivery_seconds: 60, acceptance_seconds: 120, execution_seconds: 3600, validation_seconds: 120 },
    })),
    edges: ["xrd", "eds", "nanoindentation"].flatMap((id, index) => [
      { source: "magnetron_sputtering", target: id, source_port: "sample", target_port: "sample", route: null },
      { source: id, target: "gate", source_port: "result", target_port: ["xrd", "eds", "nano"][index], route: null },
    ]),
  };
}

export function ellipsometerGraph() {
  const base = materialsGraph().nodes[0];
  return { schema_version: 1, messaging_version: 2, decision_node_id: null,
    nodes: [
      { ...clone(base), id: "experiment", label: "椭偏仪实验执行", completion_policy: "collection",
        config: { instrument_code: "ellipsometer" }, executor: { kind: "device", gateway_id: "ellipsometer-01", adapter_id: "kafka_gateway" }, outputs: { package: clone(objectPort) } },
      { ...clone(base), id: "parse", type: "data_parse", label: "椭偏仪数据解析", completion_policy: "collection",
        config: { parser_id: "ellipsometer" }, executor: { kind: "compute", gateway_id: "ellipsometer-parser-01", adapter_id: "kafka_gateway" }, inputs: { package: clone(objectPort) }, outputs: { result: clone(objectPort) } },
    ], edges: [{ source: "experiment", target: "parse", source_port: "package", target_port: "package", route: null }],
    positions: { experiment: { x: 280, y: 320 }, parse: { x: 900, y: 320 } },
  };
}

export class BrowserFixture {
  constructor() {
    this.drafts = []; this.versions = []; this.calls = []; this.binding = null; this.mode = "legacy";
    this.createdSchedules = [];
    this.terminationRequests = new Map(); this.failTerminationOnce = false; this.terminationToken = "a".repeat(64);
    this.failOperationOnce = false; this.graph = materialsGraph(); this.states = {};
    this.deletedWorkflows = new Set(); this.deletedRuns = new Set(); this.workflowRuns = []; this.testRequests = new Map(); this.testCommands = []; this.failTestStartOnce = false; this.runStatus = "running";
    this.payload = { experiment_round_index: 39, experiment_batch_id: "PREVIEW-R39",
      instrument_components: { magnetron_sputtering: { component_id: "Sputter-Cluster-01" }, xrd: { component_id: "xrd-lab-01" }, eds: { component_id: "eds-lab-01" }, nanoindentation: { component_id: "nanoindentation-lab-01" } } };
    this.schedule = { id: "preview-schedule", name: "TiZrNbV-preview", status: "active", payload: this.payload, updated_at: "2026-10-12T00:00:00Z" };
  }
  execution() {
    const result = { id: "preview-run", schedule_id: this.schedule.id, status: this.runStatus === "completed" ? "success" : "awaiting_feedback", attempt: this.payload.experiment_round_index, dispatched_at: "2026-10-12T00:00:00Z", dispatch_payload: clone(this.payload), feedback_observation: {} };
    if (this.mode === "workflow") {
      result.dispatch_payload.workflow_version_id = "browser-pinned-version";
      result.workflow_runtime = { run_id: result.id, workflow_version_id: "browser-pinned-version", definition_id: this.workflowId || "browser-draft", version: 1, graph: clone(this.graph), status: this.runStatus,
        nodes: this.graph.nodes.map(node => ({ node_id: node.id, node_run_id: `job-${node.id}`, attempt: node.id === "magnetron_sputtering" ? 1 : 0, status: node.id === "magnetron_sputtering" ? "completed" : "waiting_dependencies", outputs: {}, error: null, ...this.states[node.id] })) };
    }
    return result;
  }
  async install(page) {
    await page.route("**/api/**", route => this.handle(route));
  }
  advanceEllipsometer(node, status) {
    this.states[node] = { status, attempt: 1, outputs: status === "completed" ? { [node === "experiment" ? "package" : "result"]: { simulated: true } } : {} };
    if (node === "experiment" && status === "completed" && !this.testCommands.includes("data.parse")) {
      this.testCommands.push("data.parse"); this.states.parse = { status: "queued", attempt: 1 };
    }
    if (node === "parse" && status === "completed") { this.runStatus = "completed"; this.schedule.status = "paused"; }
  }
  async handle(route) {
    const request = route.request(); const url = new URL(request.url()); const path = url.pathname.replace("/api/v1", ""); const method = request.method();
    const body = request.postDataJSON(); this.calls.push({ path, method, body: clone(body) });
    const respond = (data, status = 200) => route.fulfill(status === 204 ? { status, body: "" } : { status, json: clone(data) });
    const fail = (detail, status = 400) => respond({ detail }, status);
    if (path === "/workflow-types") return respond([
      ["instrument_task", "device", ["simulator", "kafka_gateway"]], ["data_collect", "device", ["simulator", "kafka_gateway"]], ["data_upload", "device", ["simulator", "kafka_gateway"]], ["data_parse", "compute", ["manage_db", "kafka_gateway"]], ["condition", null, []], ["join", null, []], ["manual_approval", null, []], ["inference_analysis", null, []],
    ].map(([type, executor_kind, adapter_ids]) => ({ type, type_version: 1, executor_kind, adapter_ids, config_schema: { type: "object" } })));
    if (path === "/workflow-templates/materials") return respond({ name: "Materials characterization", graph: materialsGraph() });
    if (path === "/test-flows/ellipsometer") return respond({ name: "椭偏仪单次测试", graph: ellipsometerGraph() });
    if (path === "/test-flows/ellipsometer/runs") {
      const prior = this.testRequests.get(body.request_id);
      if (prior && JSON.stringify(prior.request) !== JSON.stringify(body)) return fail("test request conflict", 409);
      if (!prior) {
        this.testRequests.set(body.request_id, { request: clone(body), run_id: "preview-run" });
        this.mode = "workflow"; this.graph = body.graph ? clone(body.graph) : ellipsometerGraph();
        this.graph.nodes[0].executor.gateway_id = body.experiment_gateway; this.graph.nodes[1].executor.gateway_id = body.parser_gateway;
        this.schedule.name = "[隔离预览] 椭偏仪单次测试"; this.testCommands.push("experiment.execute");
        this.states = { experiment: { status: "queued", attempt: 1 }, parse: { status: "waiting_dependencies", attempt: 0 } };
      }
      if (this.failTestStartOnce) { this.failTestStartOnce = false; return fail("模拟响应丢失，运行已创建", 503); }
      return respond({ run_id: "preview-run", schedule_id: this.schedule.id, workflow_version_id: "browser-pinned-version" }, 201);
    }
    if (path === "/workflow-templates/experiment-data") {
      const base = materialsGraph().nodes[0];
      const graph = { messaging_version: 2, schema_version: 1, decision_node_id: null,
        nodes: [
          { ...clone(base), id: "experiment", label: "执行实验", config: { instrument_code: "xrd" }, executor: { kind: "device", gateway_id: "device-01", adapter_id: "simulator" }, outputs: { result: clone(objectPort) } },
          { ...clone(base), id: "collect", type: "data_collect", label: "数据采集", config: { instrument_code: "xrd", source_kind: "artifact", source_id: "xrd-store" }, executor: { kind: "device", gateway_id: "collector-01", adapter_id: "simulator" }, inputs: { experiment: clone(objectPort) }, outputs: { package: clone(objectPort) } },
          { ...clone(base), id: "parse", type: "data_parse", label: "数据解析", config: { parser_id: "manage_db" }, executor: { kind: "compute", gateway_id: "parser-01", adapter_id: "manage_db" }, inputs: { package: clone(objectPort) }, outputs: { result: clone(objectPort) } },
        ],
        edges: [{ source: "experiment", target: "collect", source_port: "result", target_port: "experiment", route: null },
                { source: "collect", target: "parse", source_port: "package", target_port: "package", route: null }],
        positions: { experiment: { x: 160, y: 240 }, collect: { x: 480, y: 240 }, parse: { x: 800, y: 240 } },
      };
      return respond({ name: "Experiment collection parsing (simulation)", graph });
    }
    if (path === "/schedules") {
      if (method === "POST") {
        const schedule = {
          ...body, id: randomUUID(), status: "active", payload: {},
          next_run_at: new Date(Date.now() + body.start_in_seconds * 1000).toISOString(),
        };
        this.createdSchedules.push(schedule);
        return respond(schedule);
      }
      return respond([this.schedule, ...this.createdSchedules]);
    }
    if (path === `/schedules/${this.schedule.id}/workflow/parameters`) {
      const version = this.versions.find(item => item.id === this.binding?.workflow_version_id);
      if (!version) return fail("workflow binding not found", 404);
      if (method === "PUT") this.schedule.payload.node_runtime_params = clone(body.node_runtime_params);
      const overrides = this.schedule.payload.node_runtime_params || {};
      return respond({ schedule_id: this.schedule.id, workflow_version_id: version.id, node_runtime_params: overrides,
        nodes: version.graph.nodes.filter(node => node.executor).map(node => ({ id: node.id, label: node.label,
          defaults: node.runtime_params || {}, effective: { ...node.runtime_params, ...overrides[node.id] } })) });
    }
    if (path === "/executions") return respond([this.execution()]);
    if (path === "/messaging/health") return respond({ broker: { status: "unknown" }, outbox: { pending: 3, sent: 1 }, inbox: { applied: 1 }, workers: {} });
    if (path.startsWith("/runs/")) {
      const execution = this.execution();
      execution.id = decodeURIComponent(path.slice("/runs/".length));
      if (execution.workflow_runtime) execution.workflow_runtime.run_id = execution.id;
      return respond({ execution, recommendations: [], data_packages: [], events: [] });
    }
    const contextRun = path.match(/^\/executions\/([^/]+)\/context$/);
    if (contextRun) {
      const execution = this.execution();
      const nodes = (execution.workflow_runtime?.nodes || []).map(({ node_id, status, attempt }) => ({ node_id, status, attempt }));
      return respond({ run_id: decodeURIComponent(contextRun[1]), revision: 1,
        status: execution.workflow_runtime?.status || execution.status, nodes, node_count: nodes.length,
        packages: [], package_count: 0, summary: null, summary_revision: null, previous_round: null });
    }
    if (path.endsWith("/sample-plan")) return respond(null);
    if (path === "/workflows") {
      if (method === "GET") {
        const available = this.drafts.filter(draft=>!this.deletedWorkflows.has(draft.id));
        const rows=url.searchParams.has("summary") ? available.map(draft=>({...draft, graph:undefined,
          node_count:draft.graph.nodes.length,run_count:this.workflowRuns.filter(run=>run.workflow_id===draft.id&&!this.deletedRuns.has(run.run_id)).length,
          running_count:this.workflowRuns.filter(run=>run.workflow_id===draft.id&&run.status==='running').length,
          can_delete:!this.workflowRuns.some(run=>run.workflow_id===draft.id&&run.status==='running')})) : available;
        const offset=Number(url.searchParams.get('offset')||0),limit=Number(url.searchParams.get('limit')||500);
        return respond(rows.slice(offset,offset+limit));
      }
      const draft = { id: randomUUID(), name: body.name, revision: 1, graph: backendGraph(body.graph) };
      this.drafts.push(draft); return respond(draft, 201);
    }
    const match = path.match(/^\/workflows\/([^/]+)(?:\/(.*))?$/);
    if (match) {
      const draft = this.drafts.find(item => item.id === match[1] && !this.deletedWorkflows.has(item.id)); const tail = match[2];
      if (!draft) return fail("draft not found", 404);
      if (tail === "runs") {
        if (method === 'GET') return respond(this.workflowRuns.filter(run=>run.workflow_id===draft.id&&!this.deletedRuns.has(run.run_id)).map(run=>({...run,can_delete:['completed','failed','cancelled'].includes(run.status)})).slice(Number(url.searchParams.get('offset')||0),Number(url.searchParams.get('offset')||0)+Number(url.searchParams.get('limit')||50)));
        const prior=this.testRequests.get(body.request_id);
        if(prior && (prior.workflow_id!==draft.id||JSON.stringify(prior.request)!==JSON.stringify(body)))return fail('request conflict',409);
        if(!prior){
          if(body.revision!==draft.revision)return fail('revision conflict',409);
          const run_id=this.workflowRuns.length ? randomUUID() : 'preview-run';
          this.testRequests.set(body.request_id,{request:clone(body),run_id,workflow_id:draft.id});
          this.workflowRuns.unshift({run_id,workflow_id:draft.id,status:'running',completed_nodes:0,total_nodes:draft.graph.nodes.length,started_at:new Date().toISOString(),finished_at:null,graph:clone(draft.graph)});
          this.mode='workflow';this.graph=clone(draft.graph);this.workflowId=draft.id;
          this.schedule.name=draft.name;this.testCommands.push('experiment.execute');
          this.states={experiment:{status:'queued',attempt:1},parse:{status:'waiting_dependencies',attempt:0}};
        }
        if(this.failTestStartOnce){this.failTestStartOnce=false;return fail('模拟响应丢失，运行已创建',503);}
        return respond({workflow_id:draft.id,run_id:this.testRequests.get(body.request_id).run_id},201);
      }
      const terminationMatch=tail?.match(/^runs\/([^/]+)\/(termination-preview|terminate)$/);
      if(terminationMatch) {
        const run=this.workflowRuns.find(run=>run.workflow_id===draft.id&&run.run_id===terminationMatch[1]);
        if(!run)return fail('run not found',404);
        if(terminationMatch[2]==='termination-preview')return respond({run_id:run.run_id,status:run.status,pending_command_count:0,sent_command_count:1,delivery_uncertain_count:0,requires_acknowledgement:true,confirmation_token:this.terminationToken});
        const prior=this.terminationRequests.get(body.request_id);
        if(prior && JSON.stringify(prior)!==JSON.stringify(body))return fail('request conflict',409);
        if(!prior) {
          if(body.confirmation_token!==this.terminationToken)return fail('实例或消息状态已变化，请重新查看清理影响并确认',409);
          if(!body.acknowledge_dispatched)return fail('acknowledgement required');
          this.terminationRequests.set(body.request_id,clone(body));run.status='cancelled';this.deletedRuns.add(run.run_id);
        }
        if(this.failTerminationOnce){this.failTerminationOnce=false;return fail('模拟响应丢失，清理结果尚未确认',503);}
        return respond({run_id:run.run_id,hidden:true,equipment_stop_confirmed:false});
      }
      if(tail?.startsWith('runs/')){
        const run=this.workflowRuns.find(run=>run.workflow_id===draft.id&&run.run_id===tail.slice(5));
        if (method==='DELETE') {
          if(!run)return fail('run not found',404);
          if(!['completed','failed','cancelled'].includes(run.status))return fail('实例仍在运行',409);
          this.deletedRuns.add(run.run_id);return respond(null,204);
        }
        if(this.deletedRuns.has(run?.run_id))return fail('run not found',404);
        return run ? respond({...this.execution().workflow_runtime,graph:run.graph,workflow_id:draft.id,definition_id:draft.id}) : fail('run not found',404);
      }
      if (tail === "versions") return respond(this.versions.filter(version => version.definition_id === draft.id).reverse());
      if (tail?.startsWith("versions/")) return respond(this.versions.find(version => version.id === tail.slice(9)));
      if (method === "GET") return respond(draft);
      const revision = body?.revision ?? Number(url.searchParams.get("revision"));
      if (revision !== draft.revision) return fail("revision conflict", 409);
      if (method === "PUT") { draft.name = body.name ?? draft.name; draft.graph = backendGraph(body.graph); draft.revision += 1; return respond(draft); }
      if (tail === "validate" || tail === "publish") {
        if (!draft.graph.nodes.length) return fail("workflow needs a node");
        if (draft.graph.decision_node_id || draft.graph.nodes.some(node => node.type === "model_inference")) return fail("retired workflow node");
        if (tail === "validate") return respond({ valid: true, revision: draft.revision });
        const version = { id: randomUUID(), definition_id: draft.id, version: this.versions.filter(v => v.definition_id === draft.id).length + 1, digest: "browser-fixture-digest", graph: clone(draft.graph) };
        this.versions.push(version); return respond(version, 201);
      }
      if (method === "DELETE") {
        if(this.workflowRuns.some(run=>run.workflow_id===draft.id&&run.status==='running'))return fail('实例仍在运行',409);
        this.deletedWorkflows.add(draft.id);return respond(null,204);
      }
    }
    if (path.endsWith("/workflow") && path.startsWith("/schedules/")) { this.binding = clone(body); return respond({ schedule_id: this.schedule.id, ...body }); }
    if (path.endsWith("/workflow") && path.startsWith("/executions/")) return respond(this.execution().workflow_runtime);
    if (path.endsWith("/operations")) {
      if (this.failOperationOnce) { this.failOperationOnce = false; return fail("temporary service failure", 503); }
      return respond({ applied: true });
    }
    return fail(`Unexpected test request: ${method} ${path}`, 404);
  }
}
