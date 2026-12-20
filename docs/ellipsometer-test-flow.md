# 椭偏仪单次测试流程

测试流程只有两个节点：椭偏仪实验执行 → 椭偏仪数据解析。
每个执行端自行完成处理及内部数据采集；调度器接收状态、持久化结果，
只有数据采集完成才结束节点并放行下一节点。不发送独立采集命令。

另一台服务器真实接收命令和执行节点，见[局域网真实执行端联调](lan-executor-test.md)。本机按回车模拟上报见[手动测试精简调度流程](manual-compact-flow-test.md)。

## 页面入口

进入流程编排，点击“椭偏仪测试流程”加载固定图。节点配置中可替换
执行端标识 ID、节点名称和运行时参数。点击播放图标“启动椭偏仪单次测试”显式创建一次运行，
随后进入该运行的监控页。页面加载、选择流程和定时刷新不会启动测试。

点击 Run 会先应用当前面板编辑，再将当前画布的完整流程发送给后端，并为本次运行保存不可变版本；无需先点“应用配置”、保存或发布。运行页面显示本次编辑的节点名称，实验命令和后续解析命令使用该快照中的参数，之后编辑草稿不会改变已启动的运行。

启动保留固定两节点结构。允许调整显示位置、名称、执行端 ID、运行时参数、组件配置和超时/重试设置；节点类型、椭偏仪实验/解析标识、端口与连线须符合原两节点协议。不符合时明确报错，不回退默认模板。
请求失败时保留原 request_id；同一标签页刷新后仍可重试同一请求。
启动结果未确认前不能更换执行端绑定、节点名称或执行参数；刷新后恢复原启动快照，继续用原请求重试，避免重复启动实验。

节点显示：待实验开始/待解析开始 → 已接收 → 实验进行中/数据解析中 →
数据采集中 → 已完成。实验采集完成前解析一直等待；解析采集完成后整个
运行完成，对应调度暂停，不自动开始下一轮。

## API

`GET /api/v1/test-flows/ellipsometer` 返回固定流程及默认网关，不写数据库。

`POST /api/v1/test-flows/ellipsometer/runs` 显式启动一次运行：

```json
{
  "request_id": "d7c3a502-f5bd-4f94-9016-5d9ec4e58d20",
  "experiment_gateway": "ellipsometer-01",
  "parser_gateway": "ellipsometer-parser-01"
}
```

返回 run_id、schedule_id、workflow_version_id 和 runtime。相同 request_id/
绑定重试返回原运行；同 request_id 改绑返回409。网络失败不能更换 request_id。
浏览器还提交可选 `graph`，其结构与 GET 返回的 graph 相同，包含当前编辑的名称、默认运行时参数、配置和位置。后端校验两节点协议后直接固定这份图，不重新套用模板。提供 graph 时，图中的执行端须与请求绑定一致；同 request_id 更改图也返回409。未提供 graph 的旧客户端仍沿用原模板与原幂等摘要。
请求 ID 最多128字符且不可空白，执行端 ID 使用小写字母、数字、连字符和下划线，
最多64字符。创建运行、首次实验命令和幂等结果在同一事务提交。

查看运行：`GET /api/v1/executions/{run_id}/workflow`。状态更新来自执行端 Kafka
回执，不提供让前端直接伪造节点完成的接口。

## 执行端绑定与 Topic

默认设备代码是 ellipsometer。实验节点属于 device，解析节点属于 compute，
都绑定 kafka_gateway 外部执行端。解析配置 parser_id=ellipsometer，不调用
现有 XRD/Manage DB 解析器。

以 scheduler-test 为测试前缀，本流程涉及四个 Topic：

| Topic | 用途 |
| --- | --- |
| scheduler-test.commands.ellipsometer-01 | 实验执行命令，operation=experiment.execute |
| scheduler-test.commands.ellipsometer-parser-01 | 解析命令，operation=data.parse |
| scheduler-test.events | 两个执行端统一回报状态和结果 |
| scheduler-test.dlq | 非法或冲突消息隔离 |

网关改绑后命令 Topic 同步改为对应 ID。服务只增量创建需要的 Topic，不删除
以前已有的 Topic。Kafka Broker 独立部署；内置 publisher/events 使用现有
显式开关和 MySQL 测试库。不要同时部署额外的 publisher/events 消费发布进程。

## 状态消息契约

新建单次运行使用[执行端精简通信协议](compact-executor-protocol.md)：命令采用 version/type/command_id/run_id/gateway_id/node_id/operation/expires_at/params；回执采用 version/event_id/command_id/gateway_id/node_id/status/occurred_at，完成附加 outputs，失败附加 error。Kafka 不重复传端口 Schema 或流程展示信息。精简 version=1 与内部协议版本独立，旧任务保留原格式。

当前对外消息和开发说明以该精简协议为准。[精简 JSON 示例](examples/compact-executor-messages.json)可直接转交执行端项目。下述完整 envelope 和 business_event 用于调度器内部关联、结果校验及历史运行；执行端的新回执不需要填写这些内部字段。

envelope schema_version=1，payload.messaging_version=2。
命令固定 payload.completion_policy=collection，回执复制同一策略。
每条回执还复制原命令的 run_id、workflow_version_id、node_id、node_run_id、
attempt、command_id、gateway_id、adapter_id 和 operation，不生成另一套身份。

| message_type | business_event | 节点效果 |
| --- | --- | --- |
| node.accepted | experiment.accepted / data.parse.accepted | 已接单，不放行 |
| node.started | experiment.started / data.parse.started | 实验/解析开始，不放行 |
| node.collecting | data.collect.started | 所属节点数据采集中，不放行 |
| node.completed | data.collect.completed | 校验结果后完成节点、放行下游 |
| node.failed | experiment.failed / data.parse.failed | 节点失败，不新建下游命令 |

采集事件仍沿用原 operation。实验节点的采集回执 operation 仍是 experiment.execute，
解析节点仍是 data.parse；不得改成 data.collect。
普通 experiment.completed / data.parse.completed 不是这两个节点的完成回执。
处理结束但尚未采集完时，只发送非终态 node.progress，不发送 node.completed。

回执时间 occurred_at 必须带时区；started 使用实际开始时间，不把接单时间
当作开始时间。accepted、started、collecting 没有最终 outputs。
completed 的 payload.outputs 按命令声明的端口返回；failed 使用 payload.error。

## 数据包和解析结果

实验 outputs.package 包含：run_id、sample_id、experiment_batch_id、
instrument_code=ellipsometer、artifact_ref.artifact_id，可选 metadata。
使用执行端已配置数据源中的制品 ID，不在消息里放二进制或访问凭据。

新解析命令的 params.package（内部快照仍为 inputs.package）就是实验最终数据包；解析 outputs.result 包含
相同运行身份、source_artifact_id、非空 parsed_data，可选 metadata。
source_artifact_id 必须匹配输入制品 ID。端口 schema 随命令固定，错误数据
归属、缺失字段或其他实验的结果均隔离，不更新节点状态。

[内部完整命令与历史回执示例](examples/ellipsometer-messages.json)覆盖两个命令及每个
节点的五种回执，经过实际 schema/归属校验。示例 UUID、时间和数据均须替换；
completed/failed 是互斥结果，不应对同一次执行发送两种终态。
示例明确标记模拟，不代表真实光学拟合算法或仪器测试结果。

## 执行端责任与异常

执行端必须先持久化 command_id 去重和接单记录再确认 Kafka offset；对已接单
命令的重投不能重复启动仪器。新回执采用稳定 event_id（内部为 message_id）和持久化 outbox。
调度器在数据库提交成功后才提交事件 offset。

重复完成不能重复发送解析命令。迟到的 accepted/started 不能把 collecting
状态改回去，终态结果不可覆盖。迟到的 started 仍会记录实际开始时间并收紧
期限，不会把采集状态改回执行中。合法采集完成可先于中间消息到达，但不会
凭空补出开始时间。执行超时覆盖采集阶段，进度消息不会重置期限。
超时进入 needs_attention，不自动重试物理执行。

采集中也能请求取消。新取消消息 type=cancel，复用原 command_id、run_id、gateway_id 和 operation。
内部快照保留 require_cancellation_tombstone=true；精简协议固定要求执行端持久化取消记录，即使 execute
尚未到达也不能在之后启动。真实设备停止需执行端确认，调度器不能证明物理停止。

## 验证与当前部署

自动测试使用隔离临时数据库、伪 Kafka 回执和浏览器 API fixture，覆盖两节点
串行门控、幂等启动、采集状态、结果归属、取消/超时和单次运行终态。
真实 Kafka/MySQL 的并发故障和仪器行为需另行联调。

使用该入口前，先部署更新后的后端。实验和解析均由按本契约接入的外部
`kafka_gateway` 执行端负责。内置 parser/simulator Worker 不提供椭偏仪驱动。

隔离页面预览可使用测试 fixture：

```sh
cd ui
WORKFLOW_PREVIEW_FLOW=ellipsometer WORKFLOW_PREVIEW_PORT=5176 npm run dev:workflow-preview
```

这个预览拦截全部 API 请求，仅展示内存模拟流程，不连接 MySQL/Kafka 或仪器。
