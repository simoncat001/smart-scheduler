# 椭偏仪两节点测试流程实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans for the preserved native inline execution method. Steps use checkbox syntax for tracking.

**Goal:** 实现唯一椭偏仪单次测试流程：实验执行 → 数据解析，两个节点只有内部采集完成才算完成。

**Architecture:** 复用现有 Kafka 消费、持久化 inbox/outbox 和流程状态机，增加 collecting 活动状态及严格的采集完成回执语义。固定流程生成两个节点，测试入口幂等创建一次运行，前端显示节点状态；真实测量、采集和解析由外部执行端负责。

**Tech Stack:** Python3.12、FastAPI、SQLAlchemy/MySQL、confluent-kafka、Vue/VueFlow、pytest、Node tests。

**Spec:** `docs/superpowers/specs/2026-10-13-node-collection-lifecycle-design.md`

## Global Constraints

- 仅实验执行、数据解析两个串行节点；无独立采集节点或采集命令。
- 执行端自行采集并回报；调度器仅校验、更新状态、释放后续依赖。
- 不做旧流程迁移、兼容功能、模型推理、通用模板库或资源控制；不删除原文件/数据。
- 复用 V2 envelope、gateway_id 路由、现有持久化表；不修改凭据或初始化真实数据库。
- 不改主页尺寸、位置和浅深主题。测试入口放在现有编排工具栏，不挤占主页画布。
- 不自动启动设备、周期运行或升级现有服务。测试使用隔离数据库和模拟消息。
- 当前工作区无 Git 仓库，不 init/commit/push；执行证据写入外部开发记录。

## Review Focus

- 普通实验/解析完成回执不能提前结束节点；Task1 校验固定采集完成契约。
- 重复启动请求、重复完成回执不能多建运行/解析命令；Task1/2 测试并发唯一约束和重放。
- collecting 是活动状态，失败/取消/超时和迟到 started 不能漏处理；Task1 覆盖活动状态集合。
- 单次测试完成后不进入通用周期反馈调度；Task2 验证完成/失败及后续 tick 均不新建运行。
- 不能把 XRD/Manage DB 校验或模拟拟合冒充椭偏仪解析；Task2/3 使用独立外部绑定和明确标记的测试结果。

## Verification Commands

后端在 backend 目录使用以下命令前缀，测试数据库由 fixture 创建：

```sh
env PYTHONPYCACHEPREFIX=$HOME/.local/share/smart_scheduler/cache/python MPLCONFIGDIR=$HOME/.local/share/smart_scheduler/cache/matplotlib /opt/anaconda3/envs/dev/bin/python -m pytest -o addopts='' -o cache_dir=$HOME/.local/share/smart_scheduler/cache/pytest
```

前端在 ui 目录：`npm test`、`npm run build`。
浏览器回归：使用项目 fixture，所有 API 拦截，不触发真实设备。

## Task1 状态协议与节点状态机

**Files:** 修改 `backend/app/workflows/{schemas,protocol,engine,operations,projection,executors}.py`；新建 `backend/app/workflows/lifecycle.py`、`backend/tests/test_collection_lifecycle.py`；检查 `backend/app/services/state_projection.py` 的活动状态映射。

**Interfaces:**
- `NodeDefinition.completion_policy: Literal['collection'] | None = None`；固定测试图中两个节点均为 collection，不提供 UI 兼容开关。
- 命令快照复制 completion_policy。`requires_collection(command) -> bool` 放在 lifecycle.py，collection 只允许 V2 instrument_task/data_parse。
- `expected_business_event(command, kind: str) -> str`：collection 命令的 node.collecting -> data.collect.started，node.completed -> data.collect.completed；其余名称按所属 operation 推导。
- schema 允许 node.collecting。event_payload/validate_business_event 使用命令快照推导名称；不能依据事件自行宣称的完成策略。
- `validate_result_scope(command, outputs: dict) -> None`：校验结构化结果中的 run/sample/batch 身份，不接受与快照矛盾的显式身份。
- collecting 持久化到 NodeRun/NodeAttempt。NodeAttempt.started_at 仅来自真实 started；collecting-first 有界 deadline，不伪造 started_at，不用进度重置 deadline。
- collecting 加入 cancel、expire、活动任务查询、finalization guard、runtime 投影；迟到 accepted/started 不降级 collecting；有效采集完成可直接收敛乱序/超时。
- `ExecutorService.mark_collecting(job_id, now, *, lease_owner)` 在持有有效 job token 时持久化采集开始事件；重复调用幂等。真实执行端按文档回报，无本地硬件 fallback。

- [x] **Step1:** 写失败测试：接受和 started 不放行解析；collecting 更新状态但不结束节点；普通 experiment.completed/data.parse.completed 被隔离；data.collect.completed 才持久化结果和后续 outbox。
- [x] **Step2:** 写乱序/重复/错误节点、网关、operation、attempt、策略、数据归属测试；collecting-first 无 started_at、计时不被重置，采集中超时/取消均有效。
- [x] **Step3:** 运行 `tests/test_collection_lifecycle.py -q --tb=short`，记录 RED。
- [x] **Step4:** 实现上述协议、状态机、活动状态和 executor 接口；不新增表或独立采集命令。
- [x] **Step5:** 重跑新增测试与 `test_workflow_runtime.py`、`test_kafka_messaging.py`、`test_executor_jobs.py`；记录 GREEN 和现有测试的适用范围。

## Task2 固定流程与幂等单次运行入口

**Files:** 修改 `backend/app/workflows/{templates,registry,api,scheduling,engine}.py`；新建 `backend/app/workflows/ellipsometer_test.py`、`backend/tests/test_ellipsometer_test_flow.py`；按需在 `backend/app/services/scheduler.py` 排除该单次测试的自动调度。

**Interfaces:**
- `ellipsometer_test_graph(experiment_gateway='ellipsometer-01', parser_gateway='ellipsometer-parser-01') -> WorkflowGraph`：V2 两节点 collection 策略，唯一边 experiment.package -> parse.package，parse 输出 result；decision_node_id=None。
- 设备节点 instrument_code=ellipsometer、adapter_id=kafka_gateway；解析节点 parser_id=ellipsometer、compute kind、adapter_id=kafka_gateway（注册为明确的外部解析绑定，不调用 manage_db）。
- graph 内固定端口 schema：package 为 run_id/sample_id/experiment_batch_id/instrument_code/artifact_ref 结构化引用；result 为相同运行身份加结构化 parsed_data。允许明确的 metadata.simulated 标记，不传路径凭据或二进制。
- `GET /api/v1/test-flows/ellipsometer` 返回固定图及可替换的 gateway 默认值；不写数据库或启动流程。
- `POST /api/v1/test-flows/ellipsometer/runs` 请求 request_id、experiment_gateway、parser_gateway；request_id 必须稳定且有界，网关使用既有 Identifier 校验。
- `EllipsometerTestService.start(request_id, experiment_gateway, parser_gateway, now) -> dict`：在单一事务内复用固定图发布、创建该单次 schedule/execution、调用 engine.start，返回 run_id、schedule_id、workflow_version_id 和 runtime。
- 用现有 MessageInbox 的独立 handler 和 request_id 保存幂等请求及结果；相同内容重放返回原 run，变更内容返回409。请求失败回滚，不留下不可执行半运行。
- 测试 schedule/payload 和 dispatch_context 固定 single_run/test_flow 标识，绑定固定 workflow version；自动 scheduling/tick 明确排除。终态释放等待标记并暂停该 schedule，不生成下一轮。不能只依赖全局 SCHEDULER_ENABLED=false。

- [x] **Step1:** 写失败测试：图恰好两个节点；GET 无副作用；POST 仅实验 outbox；同 request_id 重放一个运行；不同内容409；真实外部解析绑定不落入 manage_db。
- [x] **Step2:** 写失败/完成及后续 tick 测试：实验失败不发送解析，实验采集完成恰好一个解析命令，解析采集完成运行结束，后续不会周期触发或发送 collection operation。
- [x] **Step3:** 运行 `tests/test_ellipsometer_test_flow.py -q --tb=short`，记录 RED。
- [x] **Step4:** 实现固定图、API、服务和 single_run 调度隔离，复用现有事务/排他锁；不改原服务配置或记录。
- [x] **Step5:** 重跑 Task1/2 测试及 workflow API/scheduling、embedded topic/prefix 测试，记录 GREEN。

## Task3 前端状态与显式测试入口

**Files:** 修改 `ui/src/workflow-{graph,monitor,api}.js`、`ui/src/components/{workflow-builder,dynamic-flow-panel,workflow-node}.js`；修改 `ui/tests/workflow-{graph,monitor,editor}.test.js`、`ui/tests/fixtures/workflow-browser.js`；新建 `ui/tests/browser-ellipsometer.mjs`。

**Interfaces:**
- normalizeWorkflowGraph 保留 completion_policy；运行图和 command policy 不被编辑草稿替换。
- monitor 的 collecting 标为 数据采集中；collection-policy running 按类型标 实验进行中/数据解析中。completed 标 已完成，queued 标 待实验开始/待解析开始。
- collecting 节点映射 current，并允许已有取消控件；runtime state 直接驱动节点文字，不增加独立采集卡片。
- API facade 提供 ellipsometerTest()、startEllipsometerTest(request)；替换错误的三节点业务模板入口为此唯一测试流程。保留其他原文件，不建设旧模板兼容功能。
- 现有编排工具栏添加带 Play 图标/tooltip 的显式单次测试按钮；加载固定图后才启用。每次用户发起保存一个 UUID request_id；网络失败重试复用该 ID，成功后导航到该 run 的现有监控页。
- 禁止页面加载、模板选择、定时刷新自动调用启动 API。按钮 busy 时禁用。不增加主页布局占用；保留 DOMParser 所需的显式组件闭合标签。

- [x] **Step1:** 写失败 Node 测试：策略 roundtrip、两个节点及 collecting/current/取消状态、普通进度不显示完成、启动请求失败后 request_id 稳定。
- [x] **Step2:** 实现精确状态/入口；不改主页 CSS 或画布尺寸。
- [x] **Step3:** `npm test` 和 `npm run build` 通过。
- [x] **Step4:** fixture 浏览器验证两节点串行、采集中不放行、单次按钮幂等、浅深/桌面/手机及原主页边界；测试断言无独立采集命令/节点。

## Task4 协议示例与验收

**Files:** 新建 `docs/ellipsometer-test-flow.md`、`docs/examples/ellipsometer-messages.json`、`backend/tests/test_ellipsometer_examples.py`；更新 `backend/README.md`；记录到本计划的外部开发 ledger。

**Interfaces:**
- 完整 schema 可验证示例覆盖两个命令、accepted/started/collecting/completed/failed；采集回执沿用各节点 operation 和原关联 ID。
- 外部执行端文档说明自采集、开始时间、结果端口、持久化去重、取消墓碑及需要的 Topic；不提供假装生产可用的椭偏仪算法。
- 模拟验证用隔离数据库、伪 Kafka/执行端消息。回报明确的模拟数据，不连接真实仪器或 Manage DB。

- [x] **Step1:** 用真实 schema/helper 验证文档示例；验证两个 node.completed 都是 data.collect.completed。
- [x] **Step2:** 跑全部新增/相关后端测试、全量后端测试、前端单测/构建和 fixture 浏览器测试；区分原有十项 scheduler-feedback 失败与新增问题。
- [x] **Step3:** 一次独立最终代码审查，重点检查终态门控、单次调度隔离、幂等启动和采集状态漏处理；实际问题用 RED 测试复现并修复。
- [x] **Step4:** 给出实现结果、模拟验证证据、启动入口及真实联调限制；不自动重启原服务或触发设备。

## Execution Handoff

用户已确认实施计划，已在当前会话直接实现并完成一次独立审查与修复。
验收结果见 docs/ellipsometer-verification.md；真实服务升级和仪器联调尚未执行。
