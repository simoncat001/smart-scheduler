# 椭偏仪两节点测试流程设计

日期：2026-10-13。状态：用户已确认设计和实施计划，代码及隔离验证已完成；真实联调未执行。

## 本轮范围

只实现一个串行测试流程：椭偏仪实验执行 → 椭偏仪数据解析。
数据采集不是第三个节点，而是两个节点各自内部的阶段。
执行端自行采集并回报状态；调度器不发送独立的数据采集命令。

本轮不做旧流程迁移、协议兼容分支、模型推理、通用模板库、资源占用控制、
真实设备驱动或真实光学拟合算法。保留原文件和数据，不擅自删除旧记录。
复用现有 MySQL/Kafka/inbox/outbox；主页布局、尺寸和主题不变。

## 固定流程和执行端

| 节点 | 类型 | 默认逻辑执行端 | 命令 operation |
| --- | --- | --- | --- |
| 椭偏仪实验执行 | `instrument_task` | `ellipsometer-01` | `experiment.execute` |
| 椭偏仪数据解析 | `data_parse` | `ellipsometer-parser-01` | `data.parse` |

实验节点使用 `instrument_code: ellipsometer`；解析节点绑定椭偏仪解析执行端，
不复用现有 XRD/Manage DB 解析规则。上述执行端 ID 是可替换的测试配置。
两个执行端可部署在同一机器，但节点和命令关联标识独立。

实验输出 `package`，通过唯一数据边传入解析节点的 `package` 输入；解析输出
`result`。数据包为包含制品引用和 run/sample/batch 身份的结构化对象，不在
Kafka 中传输二进制文件或凭据。模拟输入和结果必须明确标记模拟，不声称
是真实椭偏仪测量或光学拟合结果。

## 调度顺序

1. 创建单次测试运行，仅生成实验命令，解析节点等待依赖。
2. 实验执行端回报已接单、实验开始、数据采集中。
3. 实验执行端回报数据采集完成及最终数据包。
4. 调度器校验身份和输出后完成实验节点，恰好生成一条解析命令。
5. 解析执行端回报已接单、解析开始、数据采集中。
6. 解析执行端回报数据采集完成及解析结果。
7. 调度器完成解析节点及整个运行，不自动开始下一轮。

实验或解析处理结束不是节点完成；可用非终态进度消息报告处理结束。
只有所属节点的数据采集完成回执可以释放后续依赖。

## Kafka 路由

使用独立测试前缀 `<prefix>`，调度器只有一个。

- 实验命令：`<prefix>.commands.ellipsometer-01`。
- 解析命令：`<prefix>.commands.ellipsometer-parser-01`。
- 两个执行端统一回报状态和结果：`<prefix>.events`。
- 非法消息隔离：`<prefix>.dlq`。

不新增采集命令 Topic。执行端消费自己绑定的命令 Topic，回执复制原命令的
run_id、workflow_version_id、node_id、node_run_id、attempt、command_id、
gateway_id、adapter_id 和 operation。命令分区键保留 node_run_id。

## 状态消息和完成规则

沿用现有 envelope 字段和显式 V2 业务消息结构。两个节点都固定采用
“采集完成才完成节点”的规则，写入固定流程及命令快照。不增加旧流程
兼容选择器或可绕过采集的完成方式。

| message_type | payload.business_event | 持久化节点状态 |
| --- | --- | --- |
| `node.accepted` | `experiment.accepted` / `data.parse.accepted` | accepted：已接单 |
| `node.started` | `experiment.started` / `data.parse.started` | running：实验进行中 / 数据解析中 |
| `node.collecting` | `data.collect.started` | collecting：数据采集中 |
| `node.completed` | `data.collect.completed` | completed：已完成 |
| `node.failed` | `experiment.failed` / `data.parse.failed` | failed：失败 |

采集阶段沿用原节点 operation，不能把实验节点 operation 改成 data.collect。
错误节点、执行端、命令、attempt 或业务名称的回执必须隔离。
普通 experiment.completed / data.parse.completed 不得提前完成节点。
采集失败使所属节点失败，实验失败后不得启动解析。

NodeRun/NodeAttempt 现有字符串状态字段增加 collecting；运行状态随之更新。
无需资源登记或采集节点。查询、超时、取消和前端都须识别此活动状态。
最终输出校验固定端口 schema 和 run/sample/batch 身份；状态、结果和后续
命令在同一数据库事务更新。成功提交数据库后才提交 Kafka offset。

## 重复、乱序和异常

- 重复采集完成不能重复发送解析命令或重复完成运行。
- collecting 之后迟到的 accepted/started 不得降级状态。
- 节点终态之后的状态更新不能覆盖结果。
- 合法采集完成可先于中间状态到达，但不能伪造开始时间。
- 开始时间使用 started 回执的实际 occurred_at。
- 执行超时包含采集阶段，不被进度消息重置；缺失 started 也须有界等待。
- 超时进入 needs_attention，不自动重复启动设备；合法迟到完成可消除不确定状态。
- 采集中同样可以请求取消；沿用原节点/命令身份和持久化取消墓碑。

## 前端和测试入口

展示这一个椭偏仪测试流程及两个节点，不展示三节点业务模板。
状态为待开始、已接单、实验进行中/数据解析中、数据采集中、已完成。
现有画布、面板尺寸、布局及浅深主题不变。

提供明确的单次测试入口。配置准备好不等于已执行；不启用周期自动调度，
不重复创建运行。失败和最终结果在当前运行详情查看。

## 验收和部署边界

隔离数据库及模拟消息测试须证明：流程恰好两个节点，实验采集完成前
不存在解析命令，解析采集完成后运行完成，没有独立采集命令。
覆盖各状态、失败、错误身份、重复、乱序、取消、采集中超时和输出校验。
前端验证状态及原布局，执行构建和桌面/手机检查。

真实测量、文件采集及解析由外部执行端负责。本轮实现调度接收和状态机，
并提供明确标记的模拟验证路径，不假装接通真实仪器。
不改写凭据、不清理现有数据库、不触发实际设备。服务升级和真实 Kafka
联调在明确指定的隔离环境中另行启动。
