# Executor Business Messaging Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans for native inline execution, or superpowers:subagent-driven-development if the user selects that method. Track steps with the checkboxes below.

**Goal:** Bind each experiment/collection/parsing node to a logical executor, deliver commands through that executor's topic, and return distinct acceptance/start/completion/failure business events.

**Architecture:** Preserve the existing envelope and durable workflow engine. A shared protocol module derives operations and routes from immutable published graph/command metadata; protocol2 is explicit and protocol1 remains backward-compatible. Add a collection node, update workers and the editor, then verify an isolated simulated chain without changing original services or hardware.

**Tech Stack:** Python3.12, FastAPI, SQLAlchemy/MySQL, confluent-kafka, existing durable inbox/outbox/executor jobs, Vue/VueFlow, pytest and Node tests.

**Spec:** `docs/superpowers/specs/2026-10-13-executor-business-messaging-design.md`

## Global Constraints

- One logical scheduler; multiple fixed gateway_id recipients; no resource/occupancy management.
- Do not rename existing MessageEnvelope fields or mutate published versions, pending messages or historical graphs.
- messaging_version1 is legacy; messaging_version2 is explicit business/per-executor routing.
- Experiment/data collection actual starts must differ from acceptance; only valid completion advances dependencies.
- Kafka broker stays external. No topic deletion, automatic replay, real driver, credentials in messages or production data connector.
- Preserve homepage layout, dimensions and themes. Only add editor type/configuration and runtime labels.
- Original API8001/UI5174 and original MySQL DB remain untouched. Live checks require the isolated test DB/namespace; simulation must be explicit.
- Current workspace has no Git repository. Record task evidence in the external development ledger; do not init Git, delete unrelated changes or push without authorization.

## Review Focus

- Events that omit/forge protocol2 metadata: validate against the original attempt command, not event claims or mutable drafts.
- Shared compute topics and per-executor topics: topic and consumer group must not route another executor's work; legacy compatibility is opt-in at worker boundaries.
- Cancel arriving before execute: preserve durable tombstones and enough immutable business metadata to emit a correlated cancellation without starting work.
- Out-of-order acceptance/progress/completion: never downgrade running/terminal state, release successors on acceptance, or require an intermediate start for valid completion.
- Graph normalization and live upgrades: retain messaging_version/digest across save/load; new code cannot silently reroute an existing published version.

## Verification Commands

From backend, run `/opt/anaconda3/envs/dev/bin/python -m pytest -o addopts='' -o cache_dir=$HOME/.local/share/smart_scheduler/cache/pytest` with the existing external PYTHONPYCACHEPREFIX and MPLCONFIGDIR. Frontend: `cd ui && npm test`, then `npm run build`.
Mocks/temp databases are the default. Existing full-suite ten scheduler-feedback failures are baseline and must be reported separately, never suppressed.

### Task 1: Versioned Business Protocol and Collection Definition

**Files:** Create `backend/app/workflows/protocol.py`, `backend/tests/test_business_protocol.py`; modify `backend/app/workflows/schemas.py`, `registry.py`, `definitions.py`.

**Interfaces:**
- Add `WorkflowGraph.messaging_version: Literal[1, 2] = 1`. Historical JSON omission means1. Reject data_collect in version1 graphs at definition validation; do not reinterpret data_upload.
- Add CollectConfig with `instrument_code: Identifier`, optional component_id using existing255-character limit, `source_kind: Literal['artifact','manage_db']`, `source_id: Identifier`. source_id names a configured source, never an arbitrary URI/path or credential. Register data_collect version1, executor kind device, adapters kafka_gateway/simulator.
- `operation_for_type(node_type: str) -> str`: instrument_task -> experiment.execute, data_collect -> data.collect, data_parse -> data.parse, data_upload -> data.upload, model_inference -> model.predict. Internal nodes have no outbound operation.
- `business_event(operation: str, message_type: str) -> str`: experiment.execute uses namespace experiment; other operations retain their namespace. Support accepted/started/progress/completed/failed/cancelled/needs_attention exactly matching node message types.
- `command_topic(prefix: str, node: NodeDefinition, messaging_version: int) -> str`: v1 retains device gateway and shared model/parse topics; v2 always commands.<gateway_id>.
- `command_metadata(node_type: str, messaging_version: int) -> dict`: v2 returns messaging_version2 and operation; v1 preserves legacy payload shape where compatibility requires omission.
- `event_payload(command: MessageEnvelope, kind: str, payload: dict) -> dict`: v2 attaches messaging_version2, operation and business_event; v1 returns legacy body.
- `validate_business_event(event: MessageEnvelope, original_command: MessageEnvelope) -> dict`: validate immutable contract, exact operation/name/version for v2; return stage payload stripped of protocol metadata for existing state handling. A metadata-free event cannot downgrade a v2 attempt to legacy.

- [x] Add tests asserting omitted graph version1, strict allowed versions, immutable graph round-trip, valid collector configuration, data_collect forbidden in v1, and exact operation/event names including experiment.started and data.collect.started.
- [x] Add tests asserting v2 wrong/absent operation/business_event/version fails, v1 payload compatibility, cancel metadata mapping and unsupported message/node types fail rather than guess.
- [x] Run new protocol tests and verify RED.
- [x] Implement interfaces and definition validation; avoid introducing DB schema changes for messaging_version, since graph/command JSON pins it.
- [x] Rerun protocol and existing workflow-definition tests; record GREEN results and compatibility decisions.

### Task 2: Scheduler Routing and Correlated Event Handling

**Files:** Modify `backend/app/workflows/engine.py`, `operations.py`, `topics.py`, `projection.py`; create `backend/tests/test_business_scheduling.py`.

**Interfaces:**
- Engine command creation uses the pinned WorkflowVersion graph's messaging_version, shared command_topic/command_metadata, node_run_id key and immutable version/operation snapshot. Never select the latest draft for routing.
- Query/cancel operations preserve the original command's protocol metadata and command_id. v2 cancellation includes messaging_version and operation alongside existing reason/tombstone requirements; v1 keeps existing strict body.
- Topic discovery and validated_outbox_topic use the published graph protocol: all v2 executor kinds get their exact gateway topic. Preserve events/dlq and required v1 shared topics for retained legacy versions. Namespace publisher claim filters continue matching supported routes case-sensitively.
- Event handling validates operation/name against NodeAttempt.command_json before applying status/output changes. Preserve exact result-output schemas by stripping only validated metadata, not arbitrary extra fields.
- v2 started_at records event.occurred_at normalized to UTC-naive DB time; accepted_at is distinct. Completion may arrive before started. Late acceptance/progress cannot regress running/terminal status. Existing valid timeout-resolution rules remain.
- Runtime response adds operation/business event metadata and actual started_at from the correct attempt, without conflating multiple same-type instances or fabricating a start on acceptance.

- [x] Add failing tests for two gateways, two operations sharing one gateway, parsed result from the wrong operation/attempt/gateway, and v2 missing metadata. Assert quarantine leaves unrelated node/attempt unchanged.
- [x] Add tests for acceptance with no started_at/downstream command, started with actual event time and no successor release, valid completion without started, delayed progress/acceptance after start, duplicate completion and reverse branch order.
- [x] Add v1 route/payload regression tests and v2 cancel-before-execute command snapshot tests. Assert no published graph or preexisting outbox mutation.
- [x] Run tests to verify RED; implement scheduler, operation, provisioning and runtime integration.
- [x] Rerun new tests and existing messaging/runtime/scheduling/operations tests, including embedded topic/prefix regression tests. Record GREEN evidence.

### Task 3: Executors, CLI and Explicit Simulated Collection

**Files:** Modify `backend/app/workflows/kafka.py`, `worker.py`, `executors.py`, `adapters.py`, `templates.py`; create `backend/tests/test_business_executors.py`.

**Interfaces:**
- Extend `create_command_consumer(settings, role, executor_id, *, messaging_version=1)` and Worker CLI `--messaging-version {1,2}`. Default1 preserves current CLI behavior. Explicit2 subscribes only commands.<executor_id> for all roles. Do not silently subscribe new executors to shared legacy compute topics; operators retain a separate legacy-mode worker where needed.
- Preserve stable group derivation per namespace/logical executor. Equivalent role replicas share identity/durable jobs; topic-version mode must not create competing unrelated ownership. V1 shared compute deployment retains one logical executor per role.
- CommandConsumer validates the actual source topic and expected protocol/recipient before accepting execute/cancel. Pass a trusted topic value through the processing boundary rather than accepting a payload-provided topic.
- ExecutorService checks exact v2 operation against pinned node metadata; emit acceptance and started separately using event_payload. Simulator accepts data_collect only when explicitly enabled. Real kafka_gateway execution remains external; no backend hardware fallback.
- Cancel validation supports v2 metadata and durable cancellation-before-execute tombstones, with correlated v2 cancellation events; legacy bodies remain accepted in legacy mode.
- Simulated data_collect consumes one declared experiment-result input and emits one package-reference output with correct run/batch/sample/instrument/source identity plus simulated:true. Use existing DataPackageCreate-compatible metadata and synthetic scheduler_observation; no filesystem/network collection or remote Manage DB connection is added.
- Add `experiment_collect_parse_graph(...) -> WorkflowGraph` as explicit messaging_version2 test template. Use xrd experiment -> collector -> parser with declared compatible ports, gateways device-01/collector-01/parser-01 and pinned manage_db parser adapter. Keep default_materials_graph legacy by default for existing callers. Simulated package carries xrd_phase so the existing parser can validate without remote access.
- Model and legacy upload roles remain supported and retain current output/result semantics.

- [x] Add tests asserting v2 parser/model each subscribe only their own gateway topic; v1 still uses old shared compute topics; a foreign/wrong-version source cannot create/execute a job.
- [x] Add tests asserting accepted emits no started until the execution path begins, started has correct business name, and completed outputs match declared ports and original operation. Verify simulated collector is visibly tagged and disabled by default.
- [x] Add v2 cancel-before-execute/redelivery/restart tests, exact job identity preservation and wrong-source/operation quarantine.
- [x] Run tests to verify RED; implement CLI/consumer/executor/adapter interfaces together.
- [x] Run the complete simulated three-stage graph with mock transport and temp DB; verify exactly one successor command per valid completion and no hardware/remote parser calls. Rerun existing executor tests and record GREEN.

### Task 4: Editor Binding and Runtime Labels

**Files:** Modify `ui/src/workflow-graph.js`, `workflow-monitor.js`, `workflow-api.js`, `components/workflow-builder.js`; add assertions to `ui/tests/workflow-graph.test.js`, `workflow-editor.test.js`, `workflow-monitor.test.js`. Modify `backend/app/workflows/api.py` for the new template endpoint without replacing existing drafts.

**Interfaces:**
- normalizeWorkflowGraph preserves messaging_version, defaulting omitted graphs to1, and validates only1/2. Saving an untouched v2 draft must not turn it into v1 or leave it dirty because server defaults differ.
- TYPE_LABELS includes data_collect as 数据采集. New collector node defaults use valid CollectConfig, declared experiment/package ports and device gateway/adapter binding; no resource field is required.
- Existing executor edit fields remain the binding controls. Editing node gateway changes its future published route; changing an unsaved draft never changes an existing execution.
- Add `GET /api/v1/workflow-templates/experiment-data` returning name/graph for the new three-stage template; retain the materials endpoint unchanged. Add `workflowApi.businessTemplate()` using that endpoint.
- Add a compact template selector beside the existing template command with materials/business choices; newDraft loads the selected endpoint. In the existing metadata sidebar, add a messaging_version select with1/2 choices, editable only in a draft. New business template explicitly requests2; opening a legacy draft retains1. Preserve existing toolbar/sidebar bounds and homepage dimensions.
- Runtime labels distinguish 实验开始, 数据采集开始, 数据解析开始 from 已接收. Use pinned runtime metadata and per-attempt started_at; preserve legacy labels when runtime is v1 and current status is unchanged.

- [x] Write failing normalization/canonical-save tests for v1/v2 round-trips, collection config and bindings, and runtime acceptance/start/completion labels for same-type instances.
- [x] Implement targeted editor/monitor changes, preserving all existing panel geometry, toolbar controls and explicit custom-element end tags required by DOMParser template extraction.
- [x] Run `npm test`, `npm run build` and existing desktop/mobile browser regressions with fixtures; inspect actual homepage after final build to ensure no layout regression.
- [x] Record GREEN results and any visual integration limitation.

### Task 5: Documentation, Review and Optional Live Test Handoff

**Files:** Update `docs/workflow-executors.md`, `docs/kafka-workflows.md`, `docs/workflow-api.md`, `backend/README.md`; create `docs/executor-business-protocol.md`. Record results in the existing external ledger.

**Interfaces:**
- Provide copyable complete canonical UUID command/event examples for all three operations with acceptance, start, completion and failure. Examples must validate with the real schema; no credentials or inaccessible arbitrary device file paths.
- Document node gateway/adapter binding, exact command topic, role/version CLI mode, consumer group replication, copied correlation identities and stable event IDs. Explicitly explain accepted versus physically started and centralized result reception.
- Document version1/2 migration: leave old topics and published versions intact; do not replay pending hardware commands or restart original live services automatically. Identify current test environment as legacy until deliberately upgraded.
- Provide an external executor integration guide using the durable protocol and cancellation requirements, not a pretend production device driver.

- [x] Write docs against verified interfaces and validate example envelopes in tests.
- [x] Run protocol/definition/messaging/runtime/scheduling/API/executor/embedded tests, frontend tests/build and full backend suite. Report baseline ten failures separately.
- [x] Obtain one independent final review of routing, metadata trust boundaries, collector inputs, lifecycle and v1 compatibility. Reproduce substantive findings with RED tests, fix once and rerun affected/full focused suites.
- [x] Verify original homepage remains usable. Update plan/ledger with evidence; no Git push or original service migration.
- [ ] If the user explicitly authorizes a live simulated test, stop only known isolated test workers gracefully after checking their queue/run state; start v2 workers with exact IDs and create a new version2 test definition/schedule. Trigger only the simulated test, verify all three started/completed pairs plus single final result, and preserve original services/database. Otherwise deliver the ready configuration and mark real end-to-end execution unverified.

## Execution Handoff

Native inline execution is recommended because protocol, routes, executor payloads
and editor defaults share tightly coupled interfaces. Retain the established
inline method, with one independent final review. Review this written plan before
implementation; no product code or running-service protocol has been changed by
writing it. Live simulated execution is a separate explicit activation choice.
