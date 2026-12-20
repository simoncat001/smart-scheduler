# 执行端精简通信协议

日期：2026-10-14。适用范围：椭偏仪单次测试的实验和解析执行端。

## 目标和边界

使用已确认的精简消息：命令传递身份、操作和业务参数；回执传递命令 ID、状态和结果。端口 Schema、流程展示信息、节点版本和尝试标识保存在调度器的不可变命令快照中，不在 Kafka 中重复传递。

实验 → 解析仍为两个节点。各节点内部采集完成后才完成节点；调度器负责发送下一节点命令。真实设备、制品存储和解析算法由外部项目接入。

## 命令字段

| 字段 | 规则 |
| --- | --- |
| `version` | 精简协议版本，严格整数 `1`；与内部 envelope 的 schema_version、messaging_version 独立 |
| `type` | `execute` 或 `cancel` |
| `command_id` | 原命令的规范 UUID，执行端按此去重；取消沿用执行命令的 ID |
| `run_id` | 原运行的规范 UUID |
| `gateway_id` | 接收执行端 ID，必须匹配本地配置和实际命令 Topic |
| `operation` | `experiment.execute` 或 `data.parse` |
| `expires_at` | 带时区的有效期；过期命令不能新启动业务 |
| `params` | execute 必填对象；cancel 不携带 |
| `reason` | cancel 可选字符串，最多 2000 字符；execute 不携带 |

实验 params 包含 `instrument_code: ellipsometer`、`sample_id`、`experiment_batch_id`。解析 params 包含 `parser_id: ellipsometer`、`sample_id`、`experiment_batch_id` 和 `package`（原 inputs.package）。字段来自固定命令快照；不从最新草稿或最新样品推断，不允许配置字段与输入端口同名覆盖。

不增加 message_id：execute 使用 command_id 作为接单去重 ID。cancel 与 execute 是不同命令类型，执行端不能因为二者 command_id 相同而错误拒绝取消。

## 回执字段

共同必填字段：`version: 1`、`event_id`、`command_id`、`gateway_id`、`status`、`occurred_at`。event_id 为 1 至 128 字符的事件 ID，同一事件重发保持 ID、内容和时间不变；不同进度事件使用不同 ID。时间必须带时区。

| status | 含义和附加字段 |
| --- | --- |
| `accepted` | 接单已可靠保存；无最终 outputs |
| `started` | 实际启动已确认；occurred_at 为真实开始时间 |
| `collecting` | 所属节点进入内部数据采集 |
| `progress` | 可选 `progress` 和 `note`，不能重置执行期限 |
| `completed` | 采集结束、最终结果可用；必填 `outputs` 对象 |
| `failed` | 必填 `error` 字符串，最多 2000 字符 |
| `cancelled` | 未启动任务已可靠取消，或已启动任务确认实际停止；可选 error |
| `needs_attention` | 设备状态或结果无法确认；必填 error，禁止自动物理重放 |

仅允许上述字段及对应状态的附加字段。不接受另一个版本、无时区时间、错误接收端、未知命令或未声明字段。

实验 outputs 使用 `package` 端口，包含 run_id、sample_id、experiment_batch_id、instrument_code=ellipsometer 和 artifact_ref.artifact_id，可选 metadata。解析 outputs 使用 `result` 端口，包含同样身份字段、source_artifact_id 和非空 parsed_data，可选 metadata。源制品 ID 必须匹配解析命令的 params.package.artifact_ref.artifact_id。

沿用实际固定端口 Schema 与数据归属校验。采集完成不能只回报一个文件名或空对象。模拟数据使用 metadata.simulated=true；真实数据不填这个模拟标记。

## Topic 和关联

命令发到 `<prefix>.commands.<gateway_id>`，key 保持 node_run_id。状态和结果发到 `<prefix>.events`，key 为原 run_id；执行端从接单记录取回这个 ID。非法消息仍进入 `<prefix>.dlq`。

调度器按 command_id 查找唯一 NodeAttempt，并用其 command_json 找回原运行、流程版本、节点、尝试、适配器、operation 和完成策略。回执 gateway_id 必须匹配原命令。将 status 转为内部 node 事件，内部业务名称由原命令推导，不由外部回执声明。

completed 在本流程内部对应 data.collect.completed；collecting 对应 data.collect.started。调度器校验原流程及输出后，才完成节点和放行解析。未知、冲突或其他节点的消息进入隔离区，不能推进流程。

## 持久化和取消

执行端在提交消费 offset 前，持久化任务、command_id 去重记录和 accepted outbox。业务执行与消费循环分离。结果和回执 outbox 原子保存；发送失败只重发事件，不重新启动业务。

收到 cancel 必须保存取消记录，即使 execute 尚未到达。之后迟到或重投的 execute 不能启动，记录跨重启和副本保留。精简协议的 cancel 固定要求这一行为，不再每条重复传递 require_cancellation_tombstone。物理停止未确认时只能上报 needs_attention。

调度器仍先提交 inbox、状态、结果和下游 outbox，再提交 Kafka offset。去重及冲突检查以事件 ID 和规范化消息内容为依据；不能因恢复关联字段而忽略回执中改变的内容。

## 调度端实施方式

在发布和接收边界增加独立的精简协议编码器与解码器，复用现有内部 MessageEnvelope、状态机和输出校验。

新建椭偏仪单次运行时，在 Execution.dispatch_payload 中固定 `wire_protocol: compact-v1`，创建命令时复制到不可变 command_json 的 payload。解析命令读取同一次运行的固定选择；取消命令读取目标 execute 的固定选择。发布器只根据已固定的选择编码，发送重试得到相同报文。该内部字段不出现在精简 Kafka 报文中，不能仅根据进程版本或节点名称将旧运行自动切换为精简协议。

已存在的命令快照、运行和 pending outbox 不改写；缺少选择标记的历史命令继续使用原格式。原模型、模拟器、旧流程和 DLQ 格式不在本次精简范围内。无需修改数据库表或前端页面结构，也不重启正在运行的服务。

## 验收

1. 实际发布的两个 execute 和 cancel 报文符合精简字段集，不包含端口 Schema 或流程展示信息。
2. 精简 accepted、started、collecting 和 completed 推动现有状态机；实验采集完成前没有解析命令，解析采集完成后本轮结束。
3. 重复事件无重复效果；同 ID 不同内容、错误网关、未知 command_id、错误版本、错误结果和错误实际来源 Topic 被隔离。
4. 取消先于执行、采集中取消、超时和迟到结果保留原有处理；设备状态不确定时不重启物理实验。
5. 数据库及 offset 失败不丢消息，outbox 重发保持相同 ID 和内容。
6. 旧命令保持原格式；隔离数据库和 mocked Kafka 验证本次变化，执行完整后端测试套件。

## 开发交付

更新调度端编码与接收、回归测试、协议文档和可直接转交外部项目的 JSON 示例与开发提示词。真实执行端项目按此协议单独实现。

本规格记录用户已确认的精简方向。实现与测试按配套实施计划完成，对外接入以 docs/compact-executor-protocol.md 为准。
