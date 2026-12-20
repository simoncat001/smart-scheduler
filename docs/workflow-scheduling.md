# Workflow Scheduling Integration: Phase 3

Scheduler and worker processes may share the configured PostgreSQL database. SQLite is supported for isolated tests. The MySQL deployment notes below document the earlier rollout. See [backend configuration and migration](../backend/README.md).

Phase 4 adds [workflow CRUD, operator actions and node-aware HTTP results](workflow-api.md).
The phase-3 deferred boundaries below are historical; exactly correlated uploads
with stable request IDs are no longer categorically blocked.

The original Phase 3 notes below describe backend scheduling on 2026-10-12.
See [智能调度中心](#智能调度中心) for the opt-in resource queue and planning UI.

## Implemented

- Published workflow bindings now select the workflow engine rather than the
  legacy dispatcher. Binding remains explicit; no existing schedule is converted.
- Manual trigger uses the existing schedule API. External engine workers also
  tick due bound schedules. Different bound schedules do not pause each other.
- A schedule-row lock, current execution reads and an awaiting-feedback flag
  prevent another round while any execution is active or uncertain. Runs pin the
  published version, preserve campaign/round/batch/sample metadata and copy inputs
  into their own stable-ID outbox commands in one outer transaction.
  Bound batch roots include the full schedule UUID to disambiguate same-named
  workflows/legacy batches; legacy batch IDs are unchanged.
- Unbound schedules retain the legacy path. Its global pause, dispatch and timeout
  logic exclude bound schedules; explicit owned executions also reject legacy
  feedback, uploads and inference. Historical unbound execution records remain
  legacy records even if their schedule is later bound.
- Owned run finalization updates feedback events, execution status, health,
  next-run timing, campaign events and compatibility snapshots together, without
  committing inside the engine.
- An uncertain timeout remains `needs_attention`, holding the next round. Failed
  workflows wait for already-active sibling attempts to settle. Finalized failure
  pauses automatic dispatch; it never silently starts another hardware attempt.
- Compatibility progress is derived from node states, not dispatch timestamps or
  legacy observation fields. Repeated instrument types retain separate node IDs;
  ambiguous instances are not flattened into one instrument-state row.
- Legacy read-side projection/history backfill/Manage DB refresh do not mutate
  owned state. Only the engine/finalizer writes owned snapshots under its locks.

Schedule pause prevents new downstream commands while recording received results.
Resume continues the existing run with the configured Kafka topic prefix. Pause
does not cancel already queued or executing equipment commands.
If the last in-flight result completes the graph while paused, the run/execution
finalize normally but the schedule stays paused and no next round is dispatched.

## Operational Preconditions

Use local MySQL and the existing `SMART_CHEDULER_DATABASE_URL`. Follow the
[Kafka runtime initialization and inbox storage requirements](kafka-workflows.md#persistence-and-initialization).
No database migration, environment-file rewrite or production activation was
performed by this increment. Workers still refuse a SQLite runtime; test clients
use isolated temporary databases only.

Published definitions are currently created through `DefinitionService`; public
draft CRUD and the visual builder are not implemented yet. Configure actual
gateway routing and output schemas before publishing.

**Do not use production equipment for preview.** With a live gateway connected,
triggering a bound workflow may execute its commands. Before deployment, require
the real Kafka/disposable-MySQL integration checks, gateway command deduplication
and the remaining result/domain-executor implementation.

## API Surface

### Bind a Published Version

`PUT /api/v1/schedules/{schedule_id}/workflow`

```json
{"workflow_version_id":"<published-canonical-UUID>"}
```

Binding a schedule with an active execution returns `409`. Missing schedules or
published versions return `404`. Invalid IDs/extra request fields return `422`.
Binding does not itself trigger work or resume a paused schedule.

### Trigger and Control

`POST /api/v1/schedules/{schedule_id}/trigger` keeps the existing response shape
and adds `workflow_runtime` for owned executions. Duplicate active-round triggers
return `409`. This explicit action is available in inline and external modes.

Existing `/pause` and `/resume` schedule endpoints also control the active owned
run; no layout/UI control changes were made.

### Read Runtime

`GET /api/v1/executions/{execution_id}/workflow` returns pinned version, aggregate
status and per-instance node/attempt/output/error fields. An unbound legacy
execution has no workflow runtime and returns `404` on this route.

`GET /api/v1/executions` retains legacy fields and adds `workflow_runtime` (null
for legacy records). Its compatibility snapshots cannot report preparation as
successful just because dispatch occurred.

The current homepage still uses its fixed graph; custom graph monitoring and
editing are the later frontend phase. New runtime data is available to API clients
now, not a claim that the visual builder or all frontend mappings are complete.

## Scheduler Modes

Both the API process and all worker processes must use consistent database,
topic-prefix and scheduling settings. The existing default is `inline`:

| Mode | API Background Loop | Engine Worker |
| --- | --- | --- |
| `inline` | Legacy unbound schedules only | Bound workflow schedules and node deadlines |
| `external` | None | Bound workflows plus legacy unbound scheduling |

Recommended external deployment settings, supplied explicitly without changing
the existing `.env` automatically:

```sh
export SMART_CHEDULER_SCHEDULER_MODE=external
export SMART_CHEDULER_SCHEDULER_ENABLED=true
```

`SMART_CHEDULER_SCHEDULER_ENABLED=false` disables automatic creation of rounds in
both paths. Existing node messages/deadlines can still be processed and explicit
manual triggers remain possible. In external mode `POST /api/v1/engine/tick`
returns `409` rather than creating a second automatic tick owner in the API.
In inline mode that endpoint retains its legacy-only behavior.

From `backend`, the explicit workers:

```sh
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker engine
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker publisher
/opt/anaconda3/envs/dev/bin/python -m app.workflows.worker events
```

Start with one engine process; real concurrent MySQL scheduling races have not
been integration-tested. No background workers start merely by importing the
workflow API, and external-mode API reloads do not launch scheduling workers.

## Deferred Work

Node-aware HTTP uploads are the next integration phase. For now legacy
`/instrument-uploads`, `/closed-loop/data-packages` and manual `/feedback` reject
owned runs with `409` before parsing or changing their state. This preserves old
endpoints for unbound runs without assigning a result to the wrong/latest node.
Workflow results currently arrive through the correlated Kafka event path.

A graph completion score reflects successful coordination. Regular schedule intervals can create a later bound round using the configured plan.

Real MySQL concurrency/migration and Kafka/gateway round trips remain unverified.
No real hardware workflow, broker or production worker was started.

## Verification

```sh
/opt/anaconda3/envs/dev/bin/python -m pytest tests/test_workflow_scheduling.py tests/test_workflow_definition.py tests/test_workflow_runtime.py tests/test_kafka_messaging.py
/opt/anaconda3/envs/dev/bin/python -m pytest
```

Final verification: 141 focused checks passed; the full suite had 169 passes and
the same ten pre-existing failures (110.07s), listed in the implementation plan.
Independent bounded recheck confirmed both material findings resolved with seven
targeted checks. Compilation and worker help checks passed. The legacy failures
are not skipped or relabeled as passing. Unit locking/statement checks are not
proof of live MySQL races, broker delivery or physical safety.

## 独立超时监测（2026-10-19）

启用 `SMART_CHEDULER_MESSAGING_ENABLED` 后，API 生命周期独立运行 deadline-only 监测。
即使 `SMART_CHEDULER_SCHEDULER_ENABLED=false`、使用 external 模式、未启动外部 engine
worker 或 Kafka 暂时不可用，仍检查节点投递、接收和执行期限。监测仅调用 `expire`，不调用
`advance`、`tick_schedules`，不会启动新实例、重试设备或下发下游命令。

超时实例显示为“待处理”，等待用户核实或明确终止；不会据超时假定设备已经停止。
`GET /api/v1/messaging/health` 新增独立 `timeout_monitor` 状态及最近成功检查时间，数据库故障时显示错误并自动重试。
该状态不替代 engine worker 心跳。终止并清理的确认与消息边界见 [workflow-api.md](workflow-api.md#运行实例终止与清理)。

## 智能调度中心

在会话首页、流程目录或调度监控选择「智能调度」。地址为 `/?view=planning`。直接访问 `/?view=planning&mode=demo` 可以试算示例，无须登记设备。

第一次使用可以先在示例里点「对比策略」。A 组制备更短，B 组制备和后续 XRD 有紧迫交期。比较「少等待」和「保交期」各有几项能按时完成，再展开「查看影响」。选中 B 组制备，还能按示例中的较长耗时试排，查看它对下游任务的影响。

### 初始化与启用

1. 先在隔离环境验证。新库随应用建表，已有 PostgreSQL 库如果关闭了自动建表，在 `backend` 下使用配置了目标库的环境运行 `python -m app.workflows.initialize`。它依赖已有基础表，按需创建缺失的工作流表与规划表，并保留已有草稿。先检查旧资源表的列和约束，已有表不会被自动改造。生产升级前备份并协调更新 API 和所有引擎实例，避免旧引擎绕过托管。
2. 可在后端环境安装 `python -m pip install -e '.[planning]'` 启用 OR-Tools 9.14。无此依赖时内置启发式算法可独立运行。页面显示实际使用的算法。
3. 先切到「示例数据」或「历史回放」，对比等待、准时和设备利用率。回放读取最近 80 条可见的已完成尝试，按原派发间隔、节点依赖和历史耗时重排。缺少开始时间时采用接单或派发时间。每条路由按单槽、优先级 5、无截止要求计算。回放使用已知耗时，不能代替对未来预测准确性的检验。
4. 在「实时队列 → 设备资源」选择「从流程登记」或「新增设备」。前者从最近 50 个可见草稿查找未登记路由，最多显示 100 条。系统只填入表单，默认关闭托管。核对网关 ID、适配器 ID、仪器编码和实际可安全并行的容量。多台仪器共用一个网关时请填写仪器编码。留空会覆盖同一网关和适配器下所有仪器，不能和具体仪器规则重叠。登记前核实在途命令和设备状态，勾选托管才开始限制派发。启用托管影响所有命中该路由的工作流设备节点。仅支持显式登记的路由，不自动探测设备，不修改已发布的执行端。
5. 确认队列、截止时间和变更影响，再应用预览。此操作只保存顺序和参数，后续由工作流引擎在设备空闲且依赖满足时派发。时间条和并发位是预测，实际派发时重新检查可用位。新到任务排在已确认顺序之后，未确认任务按优先级、等待时长和截止紧迫度排序。调度或运行暂停时跳过，恢复后重新检查。
6. 外部 engine worker 在正常轮询时推进队列。启用嵌入式消息服务时，独立队列任务也会推进现有运行中的 `waiting_resource` 和 `retry_wait` 节点。关闭新轮次的自动创建不会取消已在运行的流程。超时监测器只检查超时。

### 启动前预演

在流程编排页选择「排程预演」，系统会校验当前画布，包含尚未保存的节点修改。也可在已发布版本上预演。此操作不保存、不发布、不触发运行、不占用设备。点击某一行可返回画布定位节点。

- 按普通单次运行的初始优先级 5，结合现有占用和就绪队列推演。已托管设备按网关、适配器和仪器代码匹配，共用一条路由的节点共享容量。未托管设备的冲突和计算资源竞争无法判断。
- 每个节点列出预计开始、耗时来源和等待时间。「各节点合计等待」是各节点等待之和，并行等待会重叠。流程完成时间取最后一个节点预计结束的时刻。
- 设备维护、离线、占用待核实、等待审批、条件分支未决时，相关节点和整条流程的完工时间可能待定。就绪队列超出 120 项时，预演会提示先查看队列。
- 若立即启动会延误已有任务或产生等待，系统会试算几个更晚的启动时点，每个都重新计算队列影响。只有不再推迟现有就绪任务、且能避免原有延误或在完工不变晚的前提下减少等待时才建议。建议范围为未来 7 天，点击后会按最新队列重新预演。预演不考虑其他流程尚未就绪的节点、新到任务、异常重试或人员处理时间。

### 核对当前队列和建议排程

实时视图默认展示「当前队列」。这里按派发端的顺序和设备位空闲时间预测，排在前面的长任务即使跨越窗口，也会影响后面的任务。只有依赖已满足、处于托管队列且所属调度和实例均在运行的节点参与调整。已派发任务保留占用。运行实例详情的「查看本次排程」可定位相应任务。

选择「对比策略」可在同一份队列和设备状态下比较三种建议。对比本身不生成可应用的凭证。

| 策略 | 优先考虑的目标 |
| --- | --- |
| 综合 | 先增加窗口内完成数量，再提高本窗口到期任务的按时完成数，最后考虑优先级和加权等待。 |
| 保交期 | 先增加本窗口到期任务的按时完成数，再增加总完成数。长任务可能挤掉多项短任务。 |
| 少等待 | 先增加完成数量，再减少后续等待总时长。短任务可能让有交期的长任务推迟。 |

系统逐项比较按时完成数、完成总数、耗时波动风险、新增超期、移出窗口、推迟数量和平均等待。仅当某方案在所有这些指标上都达到三者中的最好值，且三者有差异时，才标记推荐。仍需检查具体任务。求解器对每种策略最多求解 0.4 秒，候选设备位组合过多、缺少依赖或没有可用解时使用启发式结果。选择预览会重新计算，结果可能随时间或求解时限变化。

### 调整与确认

1. 选择风险提示或甘特图时间条查看任务。可尝试保交期、查看最早完成时刻、检查设备、定位前置任务或切换到周视图。耗时按分钟计算，界面和日历按北京时间显示。优先级为 1 到 10，10 最高。优化时每等待 30 分钟增加 1 点权重，最多加 24 点，交期紧迫时增加 10 点。
2. 「任务清单」支持按任务、运行编号或设备搜索，按风险筛选，多选后可统一设置优先级、指定或清除截止时间。切换筛选条件会清空勾选。任务详情中的修改可以跨任务暂存，下一次试排将它们合并，也可点击「还原输入」。请先试排，再应用。
3. 排程助手默认使用本地规则，如“优先安排 B 组 XRD，今天下午五点前完成”或“样品复测，一个半小时内完成”。同名任务可选择具体运行，也可明确写“所有”。如需分别调整，使用“样品复测 · 31afbc01 加急，样品复测 · 43afbc02 优先级设为 2”，将编号换成实际运行标识。勾选「使用模型」才会发送请求文本、北京时间、候选任务 ID、名称和资源编号。本地规则已匹配到具体任务时，模型只能对匹配范围内的任务建议优先级和截止时间。模型不可用或响应无效时回到本地规则。
4. 切换日周窗口时保留已试排的参数和模拟插单。可以单独移除插单，或撤销最近的试排，最多保留 20 步输入。撤销和刷新均不会再次请求模型。刷新会按新队列重新计算，舍弃已离队或设备不再匹配的调整，并清空撤销记录。重置、切换数据来源或离开页面会清除本地调整。
5. 每轮含插单最多 120 项。示例、回放、模拟插单、空排程及被截断的队列均不可应用。可应用的预览最长有效 10 分钟，若在用设备位更早到达预计释放时间，预览在该时刻失效。确认窗口显示具体失效时刻和各项参数变更。页面可见时每 30 秒核对实时版本，返回页面时也会核对。队列变化、预览过期或设备超过预计可用时间仍无回执时，请保留调整重新试排。应用时服务器再次检查版本和凭证，成功后只保存已托管队列的顺序和参数。

### 耗时与指标口径

- 按固定版本和节点分别取最近 40 条有效完成计时。至少 3 条取中位数并向上取整，否则采用执行超时配置。预演仅使用同一流程、语义一致的已发布版本，移动画布位置不影响匹配。手动指定的排队耗时不会改写历史记录。
- 至少 5 条样本时再取第 90 百分位数（P90），按同一设备位顺序和任务依赖推演较慢情形。常规估计准时、较慢情形超期的任务会提示波动风险。这个情形不表示整条流程有 90% 的准时概率。最早完成时间按忽略竞争任务的乐观条件计算。
- 设备超过典型耗时后，若仍在历史较长耗时范围内，改用较长耗时估算剩余占用。超过可估范围的设备位显示「等待回执」，不贡献预测容量，也不会因超时被释放。
- 实时流程预计完成时间以当前或建议排程为起点，按依赖就绪顺序模拟后续节点使用已知设备位的等待。多流程共享容量，审批未决或后续设备不可用时标为待定。仅估算所读取的运行实例，不包含外部未托管占用和未来新增流程。后续节点不会被提前派发或预约。
- 等待 P95 和平均等待均统计已排入的任务，包含此前等待时间。准时率统计有截止要求且已排入或在窗口内到期的任务。策略对比的按时完成数只统计本窗口内到期的任务。设备利用率为排入任务占用分钟数除以窗口内可用的设备位分钟数。完成用时取最后一项排入任务的结束偏移。策略调整影响比较任务开始时间，启动前预演比较现有任务完成时间。

### 设备和异常

命令创建、占用和发件箱在同一事务中写入。设备超时、失败、取消待确认或平台终止时保留占用，暂停该设备新派发。有效的完成或取消回执可释放对应占用。故障和平台终止等不能自动确认的情形需现场核实设备已停且无待执行指令，填写核实记录后人工释放。若原指令可能仍在投递或有效期内，系统拒绝提前释放。网关仍需检查指令有效期、幂等性和物理安全联锁。维护、离线状态由操作人员设置，切换状态不会撤回已发命令。

显式终止周期实例后，后续自动轮次至少等一个基础间隔。单次实例的专属调度保持暂停。设备仍不自动重试。解析节点只有在 `config.auto_retry=true`、收到明确失败回执且尚有剩余尝试时，才按版本中的 `retry_policy.delay_seconds` 延迟后使用相同输入重试。`max_attempts` 包含首次尝试。超时、取消和需核实状态不会触发这个机制。

### 实验反馈与下一轮

条件节点可设置 `field=result`、`value_path=metrics.hardness_gpa`、`operator=gte` 和数值阈值。系统读取输入对象内的有限数值，缺字段或类型错误转为待处理。省略路径时保持原有比较逻辑。需要人工把关的分支可串接审批节点。

「实验决策」可手动录入或按指标路径导入历史记录。导入取同一流程、节点、参数与测量路径的最近 200 条匹配观测，忽略模拟、未验证和歧义数据。可用 `流程ID/节点ID:result.metrics.hardness_gpa` 限定来源。参数必须能从同一次尝试的运行参数中取得。多个样品的数组需先在上游明确解析。

满足实测目标时提示达标，同一参数的重复观测跨越目标时建议补测。独立组合不足 3 组或指标没有变化时按空间覆盖选点，其余使用高斯过程和期望改进推荐。范围按独立连续变量处理，配比总和、离散步长、单位和设备工艺限制需人工核对。只有实时模式允许核对后写入选定草稿中已有的同名数值参数。候选不会自行发布、启动或终止实验。
