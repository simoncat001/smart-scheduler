# 精简执行端协议实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [x]`) syntax for tracking.

**Goal:** 新建椭偏仪单次运行发布精简 execute/cancel，并接收按 command_id 关联的精简状态回执。

**Architecture:** 冻结协议选择于运行上下文和内部命令快照。新增独立 compact 编解码模块，发布边界编码，接收边界恢复内部 MessageEnvelope；现有状态机、去重、结果验证及事务保持复用。

**Tech Stack:** Python、Pydantic 2、SQLAlchemy 2、pytest；Kafka 使用现有 transport。

**Spec:** `docs/superpowers/specs/2026-10-14-compact-executor-protocol-design.md`

## Global Constraints

- 精简 version 为严格整数 1；操作仅 experiment.execute/data.parse；完成策略为 collection。
- 旧运行、旧快照及旧 pending outbox 不改写；真实设备、数据库凭据和现有服务不启动或变更。
- Python 使用 `/opt/anaconda3/envs/dev/bin/python`，缓存按根 AGENTS.md 放在外部存储。
- 当前目录不是 Git 仓库；在当前目录修改，以外部源文件备份和工作记录代替 worktree/commit。

## Review Focus

- cancel 与 execute 共用 command_id，且 cancel 必须保留原冻结协议。
- 错误版本、额外字段、错误网关及未知命令不能绕过结果或隔离检查。
- 发布边界转换后的实际字节必须得到 embedded ProvisionedTransport 的路由验证。
- 相同事件 ID 改变内容不能因关联恢复而被当作普通重复事件。
- 旧运行将来创建解析命令时仍保持原协议；重发不能随当前进程版本变换格式。

## Task 1 编解码与消息边界

**Files:** 新建 `backend/app/workflows/compact.py`、`backend/tests/test_compact_protocol.py`；修改 `backend/app/workflows/{messaging,topics}.py`。

**Interfaces:** CompactCommand、CompactEvent 严格验证模型；`encode_outbox(raw: str) -> bytes`；`decode_event(event: CompactEvent, command: MessageEnvelope) -> MessageEnvelope`；`command_from_wire(session, raw: str) -> MessageEnvelope` 用于 namespace 路由验证。

- [x] 编写测试：实际参数和精简字段、完成回执还原、错误版本/字段/归属、ID 冲突、实际来源 Topic、数据库和 offset 重试、embedded 路由。
- [x] 运行新测试确认因尚无精简报文/接收功能失败。
- [x] 实现严格编解码及消息边界接入；保留旧报文路径和原事务。
- [x] 运行新测试及 messaging 回归，预期全部通过。

## Task 2 冻结协议与两节点链路

**Files:** 修改 `backend/app/workflows/{ellipsometer_test,engine,operations}.py`；扩展 `backend/tests/test_compact_protocol.py`。

**Interfaces:** 新运行 dispatch_payload.wire_protocol 固定 compact-v1，复制到每条 command_json.payload；取消从原 execute 复制。

- [x] 编写并运行失败测试：新运行两节点实际发布精简命令、解析依赖门控、取消、过期不发布、同字节重发，以及无标记历史运行保持原格式。
- [x] 实现上述冻结和复制；不根据节点名称或当前代码版本升级历史运行。
- [x] 运行 compact、collection lifecycle、ellipsometer flow、embedded 和 Kafka messaging 相关测试，预期全部通过。

## Task 3 文档、示例与验收

**Files:** 新建 `docs/compact-executor-protocol.md`、`docs/examples/compact-executor-messages.json`；更新 `docs/ellipsometer-test-flow.md`；导出外部 JSON 示例。

**Interfaces:** 示例符合 CompactCommand/CompactEvent，并由真实内部生成命令验证参数和回执输出归属。

- [x] 添加示例验证测试，先确认草案不是实际产品支持的格式，再切换到已实现协议。
- [x] 更新文档、对外开发提示词和完整精简示例，明确 version、Topic、params、outputs、取消记录及实际部署边界。
- [x] 执行完整后端测试套件；新旧命令路径、事务、数据归属均通过。
- [x] 按 requesting-code-review 派发一次只读独立审查；验证并修复影响正确性的反馈。

## 执行记录

工作记录和源文件备份位于 `$HOME/.local/share/smart_scheduler/development/compact-executor-protocol/`。用户已确认精简方案，按当前会话授权连续完成实施，不重复请求同一修改的许可。

## 验证说明

新增精简协议测试完成 RED→GREEN；修复独立审查发现的深 JSON 消费阻塞后，精简/Kafka/embedded/两节点/采集状态相关测试共98项通过。完整后端初次运行397通过、10项旧 scheduler_feedback 测试失败；通过加载修改前备份源码并禁止外部连接，复现了同样的10项失败。最终完整回归输出保存在外部工作记录中。未改动这些既有业务测试或生产逻辑；外部执行端和真实 Kafka 联调属于后续部署工作。
