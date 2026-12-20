# Workflow APIs and HTTP Results: Phase 4

The public workflow APIs support PostgreSQL with the same version, idempotency and row-locking contracts. The phase-specific MySQL deployment notes below describe the earlier rollout. See [backend configuration and migration](../backend/README.md).

## 运行上下文和数据包交接

| 调用 | 返回的上下文 |
| --- | --- |
| `GET /api/v1/executions/{run_id}/context` | 当前事实版本、节点状态、尝试次数、数值进度、最近 32 个数据包及总数。 |
| `GET /api/v1/executions/{run_id}/context?command_id={command_id}` | 对应节点本次派发时冻结的快照。重试产生新的命令标识。 |
| `GET /api/v1/executions/{run_id}/context?package_id={package_id}` | 已登记 HTTP 数据包所属节点的派发快照。旧式调度返回该实例的初始派发快照。无法定位原始快照时返回 404。 |
| `GET /api/v1/executions/{run_id}/edge-context?instrument_code={code}` | 返回仪器收包、上报所需的身份字段及当前 `run_context`。 |
| `POST /api/v1/closed-loop/data-packages` | 成功回执的 `context_revision` 是本次确认时的事实版本。用返回的 `data_package.id` 可追溯该包的派发背景。 |

节点接单、执行进度、结果、重试和运行状态变更都会进入同一实例的上下文。数据包先归属到运行及节点尝试，再派发已就绪的下游节点。节点输出记录端口和制品标识，解析结果可关联原始制品。模型读取包标识和校验状态，原始数据仍由对应数据包或制品保存。

调度事务持久化事实并递增 `revision`。模型在事务提交后异步生成摘要，`summary_revision` 标明其依据的事实版本。连续三次生成失败时，页面显示失败，下一次事实变化会重新排队。已保存的历史快照可继续查看其中的上一轮记录。旧实例首次读取时可由已有记录还原事实，版本为 0。

升级需要新增 `workflow_run_contexts` 表，启用自动建表的部署会在启动时创建。实例详情页的“运行上下文”和运行诊断助手均使用以上事实。

Phase 6 adds [durable domain workers and recorded heartbeat freshness](workflow-executors.md).
It supersedes historical unknown-worker/deferred-domain statements below. Broker
liveness and real hardware verification remain unproven.

Phase 7 adds the separate Vue Flow builder and per-instance dynamic monitoring.
The runtime read now also returns `definition_id`, `version`, and `graph` from the
run's pinned `WorkflowVersion`, never the current draft. The executions projection
retains these fields inside `workflow_runtime`; legacy runs still return null.
No schema migration is needed for these additive read fields.

For the optional resource queue and planning previews, see the
[planning API](#智能排程接口) and [operating guide](workflow-scheduling.md#智能调度中心).

## 推理分析与智能可视化

`inference_analysis`（推理分析）是本地异步节点，使用「助手配置」中的模型。
在编排器添加该节点、填写分析要求，并将上游解析结果连接到输入端口。
节点至少声明一个必填输入，输出端口固定为 `result`，类型为对象；可以把该结果继续传给下游节点。
该节点没有设备执行端，不需要 Kafka 网关配置。

每次执行冻结输入、分析要求和本轮运行上下文（包含节点状态与数据包交接记录）。
模型调用在数据库事务外进行，分析结论和可视化结果保存到本次尝试。
实例详情、节点监控和历史尝试按保存的结果展示，不会在打开页面时重新调用模型。
仅提供制品或数据包标识时，应先使用数据解析节点取得实际数据，再连接到推理分析节点。

模型返回 `summary` 和 `visualizations`，选择图表类型、标题和字段；支持
`line`、`bar`、`scatter`、`table`、`metric`（折线、柱状、散点、表格、指标卡）。
每项的 `source` 是以 `/inputs/` 或 `/context/` 开头的 JSON Pointer。
服务按该引用从本次输入中取出数据，并写入可视化项的 `data`，不接受模型自行生成图表数值或执行代码。
图表使用 `x`、`y`（字段名数组），表格使用 `columns`，指标可直接引用标量或通过 `value` 选择对象字段。

例如输入 `data={"rows":[{"sample":"A","hardness":180},{"sample":"B","hardness":210}]}`，
模型可选择以下柱状图；保存时服务将原始两行补入 `data`：

```json
{
  "summary": "样品 B 的硬度高于样品 A。",
  "visualizations": [{
    "type": "bar", "title": "样品硬度比较", "source": "/inputs/data/rows",
    "x": "sample", "y": ["hardness"]
  }]
}
```

缺少模型配置、调用失败、无效数据引用或图表描述会显示节点错误，修正后可在尝试次数范围内重试。
输入与上下文的 JSON 合计上限为 96 KB，超出时会提示先整理数据，不会静默截断。
暂停期间不启动新的分析；终止或取消后，迟到的分析结果不能继续推进流程。
该功能复用现有节点尝试和输出记录，无需新增数据库表。

## Drafts and Published Versions

| Method | Path | Request / Purpose |
| --- | --- | --- |
| GET | `/api/v1/workflow-types` | Types, config schemas, executor kind, adapters |
| GET | `/api/v1/workflow-templates/materials` | Unbound preparation, characterization and join draft |
| GET | `/api/v1/workflow-templates/experiment-data` | V2 experiment/collection/parser simulation draft |
| POST | `/api/v1/workflows` | `name`, `graph`; returns `201` |
| GET | `/api/v1/workflows` | List drafts; `limit` 1-500, default 100 |
| GET | `/api/v1/workflows/{id}` | Draft graph and current revision |
| PUT | `/api/v1/workflows/{id}` | `graph`, expected `revision`; increments revision |
| DELETE | `/api/v1/workflows/{id}?revision=N` | Unpublished drafts only; returns `204` |
| POST | `/api/v1/workflows/{id}/validate` | Expected `revision`; validates stored graph |
| POST | `/api/v1/workflows/{id}/publish` | Expected `revision`; immutable version, returns `201` |
| GET | `/api/v1/workflows/{id}/versions` | Immutable versions, newest first |
| GET | `/api/v1/workflows/{id}/versions/{version_id}` | One version within its definition |
| GET, PUT | `/api/v1/schedules/{id}/workflow` | Read binding or bind `workflow_version_id` |
| GET | `/api/v1/executions/{id}/workflow` | Pinned version and per-instance runtime |
| GET | `/api/v1/executions/{id}/workflow/nodes/{node_run_id}` | Node instance and all execution attempts, ordered by attempt number; rejects nodes from other runs with 404 |
| GET, PUT | `/api/v1/schedules/{id}/workflow/parameters` | Read effective node parameters or save schedule overrides |

### 节点运行时参数

节点记录查询为只读接口，返回固定版本中的 `definition`、节点实例状态和 `attempts`。每次尝试包含执行记录 ID、命令 ID、执行端、状态、错误、输入／输出、配置与运行时参数快照，以及带 UTC 时区的创建、接收、开始、结束时间。尚未产生执行尝试时返回空数组；不根据节点定义推造历史，也不返回整个命令信封。前端运行详情中的“节点运行记录”表按需加载这些记录，并随详情页刷新更新已展开的节点。

流程编辑器以普通表单设置节点配置；“运行时参数”用参数名、类型和值逐项填写，支持文字、数字和开关。对象或列表以及端口、重试、原始 JSON 等内容放在高级设置中。参数名与单位由执行节点的业务约定确定，调度器不自行解释试验含义。

每个执行节点可保存 `runtime_params` 默认值。选定调度后，“调度参数覆盖”显示**已绑定发布版本**的默认值；勾选“覆盖”后编辑，取消勾选即恢复默认。保存调度参数无需重新发布流程，也不会触发执行；运行中的修改用于下一次执行。

`PUT /api/v1/schedules/{id}/workflow/parameters` 请求示例：

```json
{"node_runtime_params":{"experiment":{"angle":70,"enabled":true}}}
```

节点 ID 必须属于当前绑定版本的执行节点。`{ "node_runtime_params": {} }` 清除所有调度覆盖；保存只更新这一个配置项，保留其他调度设置。GET/PUT 响应包含版本 ID、覆盖值和 `nodes`（每项包含 `id`、`label`、`defaults`、`effective`）。未绑定返回 `404`，未知节点返回 `400`，错误类型或空参数名返回 `422`。若新版本缺少已配置覆盖的节点，绑定会被拒绝；先在原绑定中清除对应覆盖，再绑定新版本。

合并按参数名进行：调度同名值覆盖默认值，未覆盖的沿用默认；嵌套对象整体替换。每轮启动时保存 `resolved_runtime_params` 快照，下游节点和命令重发使用本轮快照，不读取正在变化的调度配置。内部命令使用 `payload.runtime_params`，适配器可通过不可变执行上下文的 `runtime_params` 读取；原有配置和输入端口继续保留。

椭偏仪单次测试 `POST /api/v1/test-flows/ellipsometer/runs` 同样接受 `node_runtime_params`，仅允许 `experiment` 和 `parse`。浏览器将节点设置随启动请求保存；响应丢失后按原请求重试，不能用同一请求 ID 更换参数。未设置参数的旧流程和旧命令仍可使用，不需要数据库迁移。

单次 Run 同时提交当前完整 `graph`：点击时自动应用编辑面板，固定节点名称、默认参数、组件配置、超时和位置，运行监控与实际命令均使用该快照。无需先保存或发布；后续草稿编辑不影响已启动的运行。旧客户端未传 graph 时继续使用原模板。普通定时调度仍按已绑定的发布版本运行，修改草稿后须发布并重新绑定，才能改变后续定时执行所用的流程。

Drafts may hold unfinished graphs. Validation/publication checks DAG structure,
ports, branch coverage, adapter and configuration. Stale revisions
and active-run binding changes return `409`; missing records return `404`; domain
validation returns `400`; malformed strict bodies return `422`. Published
definitions cannot be deleted. Draft edits never affect published versions/runs.

Graphs preserve `messaging_version` (omitted means 1; explicit 2 enables business
messages and per-executor routes). `data_collect` requires 2. Runtime nodes add
`operation`, `business_event` and current-attempt `started_at`. Accepted nodes do
not acquire a fictitious start time. See [business messaging](executor-business-protocol.md).

`instrument_task` and `data_upload` config may pin `component_id` alongside
`instrument_code`. If absent, compatibility lookup uses the **attempt command's
copied** instrument components, never the schedule's current payload. Prefer
explicit component config for multiple same-type devices. Structural gateway
validation does not prove device availability or install an executor.

## HTTP Upload Correlation

Existing `POST /api/v1/instrument-uploads` and
`POST /api/v1/closed-loop/data-packages` accept `node_run_id`, `attempt` and
`request_id`. Instrument uploads also accept `run_id`. Unbound legacy executions
retain the old feedback/result path.

Workflow-owned requests require a stable request ID, matching component and an
explicit execution/node/batch. Node ID and attempt must be supplied together.
All supplied run/batch/task identities must agree; an unknown explicit run never
falls back to another round. Task-only/latest lookup is refused. Without node/
attempt, exactly one compatible waiting attempt may match, otherwise `409`.

Example (replace placeholders with actual command/runtime context):

```json
{
  "run_id": "<execution UUID>",
  "experiment_batch_id": "<this execution's batch>",
  "node_run_id": "<XRD node instance UUID>",
  "attempt": 1,
  "request_id": "<stable upload ID>",
  "instrument_code": "xrd",
  "component_id": "xrd-lab-01",
  "status": "uploaded",
  "observation": {"xrd_phase": "bcc"}
}
```

`triggered` records start; `failed` records failure. Normalization reuses existing
XRD/EDS/hardness/preparation parsers. The standard template wraps observations in
its single output port. Generic multi-port `ResultService.ingest` callers supply
the declared output map; Kafka envelopes already use `outputs`.

Data packages reuse Manage DB references and parsing. Uploaded/unvalidated
packages are stored and linked without completing a node. Only validated/
accepted/ready/synced packages apply completion. Another attempt's package,
unvalidated package or mismatched package observation cannot complete a node.

Exact durable request identity makes identical retries return the saved result/
package **without re-reading files or Manage DB**. Changed body reuse returns
`409`, including changed note, metadata or validation status. Use a new ID for a
new validation/upload action; retries retain the original body/node/attempt.

HTTP and Kafka share engine ownership, output-schema and state validation.
Package/link, inbox, node transition, downstream command and final feedback share
the caller's transaction. The round succeeds after all required parallel nodes finish.

### Parsing and Transactions

Public routes preflight in a dedicated request session, end its read transaction,
then parse/fetch raw data without database transactions or state locks. Persistence
rechecks current attempt ownership under engine locks. Programmatic callers use
`prepare_workflow_upload` / `prepare_workflow_data_package` in a clean dedicated
session before writes, then pass the immutable `PreparedResult` to ingestion.
It pins the execution, node/attempt/command identity and request digest selected
before parsing. A concurrent advance to a serial successor produces a conflict,
never a new fallback match. Remote Manage
DB parsing without a prepared result is refused by workflow persistence.
`commit=False` leaves commit/rollback to the caller; any exception requires a
rollback of the whole state transaction.

## Audited Operations

`POST /api/v1/workflow-nodes/{node_run_id}/operations` accepts `action`, stable
`request_id`, nonblank `actor`, `reason`, and optional `outputs`/`attempt`.

- `approve`: waiting manual approval only; schema-valid outputs; no executor attempt.
- `retry`: explicit compute-only `needs_attention` retry, within pinned attempt
  limit, active schedule, no failed-run reopening. New attempt/command rejects
  late old-attempt results. Expected `attempt` is required.
- `cancel`: expected attempt required; sends Kafka cancel and remains
  `cancel_requested` until executor completion/cancel/failure. Active siblings of
  failed runs can cancel. The publisher suppresses pending executes whose final
  sendability check sees cancellation. It cannot retract an earlier publisher's
  buffered bytes or guarantee broker ordering. Gateways **must persist a
  command-ID cancellation tombstone before acknowledging cancellation**, including
  cancel-before-execute delivery, and reject every later execute for that command.
  Cancel payload includes `require_cancellation_tombstone: true`. Already executing
  equipment still needs gateway reconciliation. Late start/progress cannot clear
  cancellation. This gateway behavior is a deployment prerequisite, not an
  implemented hardware adapter or a claim of physical cancellation safety.

Full request, actor, reason and result are stored in durable inbox handler
`operator`. Identical retries return the saved response; conflicting ID reuse is
`409`. Actor is a caller-supplied audit label, **not authentication**; local APIs
need access control before external exposure.

Hardware retry is refused after timeout. Cancel timeout becomes `needs_attention`,
not proof of inactivity, and holds active-round exclusion. No automatic execution
retry; transport retries retain command identity.

## Health and Remaining Work

`GET /api/v1/messaging/health` returns persisted inbox/outbox counts. Broker and
worker liveness explicitly remain `unknown`; no live probe or recorded heartbeat
in this phase. No credentials, bootstrap addresses or message bodies are exposed.
This is backlog visibility, not an end-to-end health guarantee.

Meet the [binary inbox identity requirement](kafka-workflows.md#persistence-and-initialization)
before MySQL activation. No environment file or production schema was changed.
Isolated SQLite tests do not prove MySQL races/migration or live Kafka delivery.
Durable parser/simulator jobs and
heartbeats were implemented in Phase 6. The visual builder is now implemented
in Phase 7; real disposable MySQL/Kafka integration remains the next phase.
Do not activate real equipment for preview.

## Verification

Final verification: 189 focused tests passed (6.76 seconds); full suite 217 passed /
the same ten pre-existing failures (108.49 seconds), exit 1. Evidence:
`.superpowers/sdd/2026-10-10-kafka-workflow-implementation/phase4-suite-final.log`.
Independent review reproduced and rechecked serial-upload reassignment,
cancellation-only timeout, node-only context and publisher ordering requirements;
48 API tests passed in its bounded recheck, with no remaining P1/P2 findings.
No legacy assertions were weakened. Live gateway tombstones, Kafka delivery and
MySQL concurrency remain unverified activation prerequisites.

## 流程与运行实例

用户入口采用两级管理：流程列表 → 某流程的运行实例列表。实例详情继续展示节点状态、结果和操作。流程名称与节点配置可编辑，每次运行固定自己的图与参数，后续编辑不改变已启动实例。

- `GET /api/v1/workflows?summary=true&limit=50&offset=0`：流程摘要，含节点数、实例总数、未结束实例数与最近运行时间。省略 `summary` 时保留旧版草稿接口。
- `PUT /api/v1/workflows/{workflow_id}`：携带 `revision`、`graph` 和可选 `name`，采用修订号避免覆盖他人编辑。
- `GET /api/v1/workflows/{workflow_id}/runs?limit=50&offset=0`：只返回该流程的运行实例，按开始时间倒序。
- `POST /api/v1/workflows/{workflow_id}/runs`：携带 `revision`、唯一 `request_id` 和可选 `node_runtime_params`。服务端固定当前保存的配置并启动一个实例。重复同一请求返回原实例；同一请求 ID 换内容返回 409；首次请求修订过期返回 409。响应不确定时必须重试原请求，不能生成新请求 ID。
- `GET /api/v1/workflows/{workflow_id}/runs/{run_id}`：查询该实例的固定快照与节点状态，跨流程访问返回 404。

实例归属由现有 `WorkflowRun → WorkflowVersion → WorkflowDefinition` 外键确定，版本是内部快照。底层沿用独立的 Schedule/Execution 兼容执行引擎，每个实例只运行一次；完成后暂停内部调度。旧版测试入口保留以兼容待确认请求，历史流程不按同名自动合并。

### 列表删除

两级列表均提供删除入口。删除采用逻辑移除，保留流程版本、节点尝试、消息和结果原记录，用户确认后才调用接口。

- `DELETE /api/v1/workflows/{workflow_id}?revision=N`：删除流程列表入口，同时隐藏其下的实例。修订过期返回 409；已删除的同一入口重复请求返回 204。
- `DELETE /api/v1/workflows/{workflow_id}/runs/{run_id}`：删除已结束的实例列表入口。跨流程访问返回 404，重复请求返回 204。
- 未结束的实例、仍有未结束节点的实例禁止删除（409）。仍关联周期调度的流程须先解除关联；暂停的周期调度也保留此保护。
- 列表在分页前过滤删除标记，摘要数量不包括已移除实例。删除后的流程不能再次编辑、发布或绑定；实例的原启动请求不会重复创建实例。
- 新增 `workflow_list_deletions` 列表状态表，`deleted_at` 为空表示仍可见；无需修改历史执行表。启用新版内嵌消息服务前先创建该表（使用模型表的 `create(checkfirst=True)`），再启动服务。

删除与绑定的写入先锁流程记录。流程删除随后按照调度 ID、实例 ID 的稳定顺序锁定调度、Execution 与 WorkflowRun，保持执行引擎的父子锁顺序。列表状态记录使用幂等插入后再锁定已有键，避免对不存在的标记执行间隙锁查询。

## 运行实例终止与清理

运行中的实例和 `needs_attention`（待处理）实例使用列表中的“终止并清理”。先读取
`GET /api/v1/workflows/{workflow_id}/runs/{run_id}/termination-preview`，展示平台待发、已发送、发送结果待核实的数量，再由用户确认：

```json
{"request_id":"<stable request ID>","confirmation_token":"<preview SHA-256>","acknowledge_dispatched":true}
```

提交至 `POST /api/v1/workflows/{workflow_id}/runs/{run_id}/terminate`。存在已发送、发送中、曾尝试发送或执行端已接收的命令时，必须显式确认。预览后状态改变返回 `409`，应重新读取影响并再次确认；相同请求 ID 与相同内容返回同一结果。浏览器会保留未确认结果的原请求，刷新后可继续核对，避免重复操作。

操作在一个事务内终止本实例的后续节点、关闭未结束的执行记录、作废本实例平台待发/发送中的命令并从列表隐藏实例。专用于本次运行的单次调度同时暂停；周期调度的其他实例不受影响。已经完成的节点及输出、原始命令、发布版本、发送记录和操作审计保留。已正常结束的实例使用普通删除入口，保留原执行结果。

此操作不截断 Kafka 主题，也不能撤回已经进入 Kafka 或正在网络中发送的命令；`equipment_stop_confirmed` 始终为 `false`。设备实际停止必须在执行端核实，不能把平台实例清理等同于物理设备已停止。设备占用记录不会据此自动释放。迟到的完成回传按过期结果处理，不启动下游节点。

## 智能排程接口

以下路径均以 `/api/v1/planning` 为前缀。详见[智能调度中心操作说明](workflow-scheduling.md#智能调度中心)。读取和试算不会创建运行实例或设备命令。

| 方法和路径 | 输入与用途 |
| --- | --- |
| `GET /board` | `mode=live/demo/replay`，`horizon` 为 1 到 10080 分钟，默认 1440。返回 UTC 起点、设备、任务、告警、版本、流程预测、建议方案 `plan` 和先到先排基线 `plan.baseline`。实时模式还返回当前顺序 `current` 和对比 `impact`。 |
| `GET /revision` | 读取实时队列和资源的 `revision` 与 UTC 时间 `now`，不调用求解器。 |
| `POST /preflight` | 传入 `graph`、可选的 `workflow_id` 和 `delay_minutes`（0 至 10080，默认 0）。按发布规则校验画布，返回预计完成偏移 `end`、等待总分钟数 `waiting`、各节点时间和来源 `nodes`、现有任务受影响清单 `impact`、可选替代启动方案 `suggestion`。队列截断时返回 409。不会保存、发布、排队或发放应用令牌。 |
| `GET /device-suggestions` | 返回 `suggestions`，从最近 50 个可见草稿中提取最多 100 条未登记的设备路由。按网关、适配器和仪器代码去重，排除已登记的通配路由。返回值只用于预填表单，默认 `managed=false`、`capacity=1`。 |
| `POST /compare` | 传入 `mode`、`revision` 和可选的 `horizon`、`overrides`、`extra`。返回同一快照下的 `reference`、三种策略 `options` 和建议 `recommendation`。有取舍或关键指标一致时，`recommendation.strategy` 为空。接口不调用模型，不生成应用令牌。 |
| `POST /simulate` | 在对比接口的输入基础上，可选 `strategy`（默认 `balanced`，也支持 `deadline`、`flow`）、`prompt`、`scope_id` 和 `use_model`。返回建议排程、影响清单、可选确认令牌 `token` 和到期时刻 `expires_at`。示例、回放、插单、截断队列和没有排入任何任务的预览不能应用。 |
| `POST /apply` | 传 `token` 及 `confirmed=true`。仅可应用一次，最长有效 10 分钟。预览到期时间取 10 分钟和托管设备位最早预计释放时间中的较早者，以 `expires_at` 为准。到期、队列或资源状态变化返回 409。 |
| `PUT /resources/{id}` | 传 `revision`、`name`、`gateway_id`、`adapter_id`、`instrument_code`、`capacity`（1 到 16）、`managed` 和 `status`（available、maintenance、offline）。有未核实的历史异常命令时，需完成现场检查才能提交 `prior_stopped=true`。 |
| `POST /release/{reservation_id}` | 传 `confirmed=true` 和非空 `reason`，只允许核实释放特定异常占用。 |
| `GET /observations` | `metric` 为测量字段，`parameters` 为逗号分隔的参数名。返回可导入的观测。 |
| `POST /experiment` | 传 `metric`、`direction`（max 或 min）、`target`、`bounds`、`observations` 和 `count`。返回决策、理由、方法和候选。 |

### 试排数据

- `overrides` 每项包含已有任务的 `id` 及要修改的 `priority`、`duration` 或截止要求。耗时使用整数分钟。截止要求可传相对本次起点的分钟数 `deadline`，或带时区的 ISO 8601 时刻 `deadline_at`，两者互斥。传 `deadline=null` 清除截止要求。重新试排时建议原样传回 `tasks[].deadline_at`，避免时间随起点漂移。排程使用向下取整的相对分钟，应用时保存具体时刻。
- `extra` 使用 `extra-` 开头的唯一 ID，传入 `name`、`resource_ids`、`duration`、`priority` 和可选截止要求。每轮最多 30 项插单，连同原任务不超过 120 项。实时模式仅允许托管设备作为插单候选。
- `intent.choices` 包含同名候选任务 ID。选择后可携带 `scope_id` 和原始 `prompt` 再试排。仅该任务参与意图解析，模型返回的其他任务修改无效。没有识别出修改时不会签发令牌。
- 设备位从 1 开始编号。`resources[].available` 按位置给出距起点的可用分钟，空值表示没有可靠的释放预估。任务包含 `samples` 和可选的较长耗时 `high_duration`。实时任务的 `duration_source` 为 `manual`、`history` 或 `timeout`。
- `current` 和 `plan` 分别包含 `entries`、`blocked`、`metrics` 和 `analysis`。已排任务提供乐观最早完成 `earliest_end`、较慢情形完成 `stress_end` 和交期余量 `slack`。`analysis.signals` 标明任务 ID、风险、原因和处理建议。实时模式的 `current.run_estimates` 和顶层 `run_estimates` 分别对应当前和建议安排。完工时间待定时 `end` 为空并提供原因。
- `/compare` 与 `/simulate` 的版本不匹配时返回 409。客户端应重新获取看板，核对仍有效的修改，再生成新预览。请勿重用旧令牌或自动确认应用。

实验建议的 `bounds` 将每个变量映射到上下限数组，观测项格式为 `{"parameters":{"temperature":400},"value":17.1}`。
