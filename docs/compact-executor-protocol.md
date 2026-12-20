# 执行端精简通信协议

执行端收到命令后，可用其中的 `run_id` 和 `command_id` 请求 `GET /api/v1/executions/{run_id}/context?command_id={command_id}`，读取派发时的节点状态、数据包交接记录和模型摘要版本。调度器用同一份冻结记录核对回执。离线重发时继续使用原命令标识。当前事实和 HTTP 数据包的追溯接口见[运行上下文和数据包交接](workflow-api.md#运行上下文和数据包交接)。

新建椭偏仪单次测试使用此协议。流程只有实验 → 解析两个节点；每个节点采集完成后才算完成。端口 Schema 和完整流程信息保存在调度器内部，执行端按固定业务约定验证参数与输出。

普通流程通过 `POST /api/v1/workflows/{id}/runs` 启动时，如果 `messaging_version=2`，且所有节点均为 `instrument_task` 或 `data_parse`、适配器为 `kafka_gateway`、`completion_policy=collection`，也使用此精简协议。适用于“定位坐标生成 → 开始实验”和单节点“xrd实验”。其他流程保留原有完整消息格式；协议选择固定在每次运行中，修改草稿不改变已有运行或已发送命令。

兼容例外：如果输入端口与配置字段同名，或使用精简参数保留名 `sample_id`、`experiment_batch_id`，则继续使用完整消息；`runtime_params` 输入与本轮实际运行时参数发生冲突时同样保留完整消息。这样既有流程不会因为参数展开失败而积压在发送队列。

线上的 JSON 使用 `version: 1`、`type: execute`、`node_id`、`operation` 和 `params`，接收端选择 `compact-v1`。内部标记 `compact-v1-node-id` 表示本次命令要求回执携带原 `node_id`，并非另一个线上版本号。三个实验节点的 `operation` 均为 `experiment.execute`，具体工作由 `params.action` 区分：定位为 `generate_coordinates`，测量和 XRD 为 `execute`。定位完成返回 `outputs.coordinates`，后续测量命令通过 `params.coordinates` 接收；测量和 XRD 完成返回 `outputs.result`。状态、身份校验、幂等和采集完成要求沿用下文协议。

完整可转发示例见 [compact-executor-messages.json](examples/compact-executor-messages.json)。示例使用模拟数据和固定时间；同一命令的 completed、failed、cancelled 是不同的结局，不应全部发送。

## 接收任务

实验端订阅 `<prefix>.commands.ellipsometer-01`，解析端订阅 `<prefix>.commands.ellipsometer-parser-01`。执行端 ID 可由调度端绑定和本地配置共同修改。

```json
{
  "version": 1,
  "type": "execute",
  "command_id": "00000000-0000-4000-8000-000000000010",
  "run_id": "00000000-0000-4000-8000-000000000001",
  "gateway_id": "ellipsometer-01",
  "node_id": "experiment",
  "operation": "experiment.execute",
  "expires_at": "2026-10-14T00:03:00Z",
  "params": {
    "instrument_code": "ellipsometer",
    "sample_id": "ELLIP-SAMPLE-01",
    "experiment_batch_id": "ELLIP-EXAMPLE-R01"
  }
}
```

version 是严格整数 1，不接受字符串或布尔值。command_id、run_id 使用规范 UUID；gateway_id 为配置的执行端标识 ID，必须匹配实际 Topic。node_id 是所属流程节点 ID，例如 experiment、parse；由调度平台生成，执行端原样保存并在每条状态中回传，不需要用户另行配置。expires_at 带时区，过期命令不得新启动业务。

解析的 operation 为 data.parse，node_id 为 parse，params 包含 parser_id=ellipsometer、sample_id、experiment_batch_id 和 package。package 是实验输出的数据包。没有 input_ports/output_ports、Schema、workflow_run、attempt 或额外 message_id。

配置了运行时参数时，`params` 额外包含 `runtime_params` 对象，例如 `"runtime_params":{"angle":70,"enabled":true}`。它是节点默认值与调度覆盖合并后的本轮快照；节点从该对象读取业务参数并设置试验。未配置时可省略，执行端继续使用既有默认设置。参数名和单位遵循执行端约定；系统自动生成的 `sample_id`、`experiment_batch_id` 仍由调度器提供。参数设置与合并规则见[节点运行时参数](workflow-api.md#节点运行时参数)。

接单前可靠保存完整命令和 command_id 去重记录，并创建 accepted 回执 outbox，再提交 Kafka offset。重复命令不得重复启动设备；同 ID 不同内容要隔离。长时间执行业务与 Kafka 消费循环分离。

## 上报状态

两个执行端统一发布到 `<prefix>.events`，Kafka key 使用原命令 run_id。

```json
{
  "version": 1,
  "event_id": "experiment-collecting-01",
  "command_id": "00000000-0000-4000-8000-000000000010",
  "gateway_id": "ellipsometer-01",
  "node_id": "experiment",
  "status": "collecting",
  "occurred_at": "2026-10-14T00:00:02Z"
}
```

| status | 含义 | 附加字段 |
| --- | --- | --- |
| accepted | 接单已经可靠保存 | 无 |
| started | 实际执行已经开始 | 无 |
| collecting | 正在采集所属节点数据 | 无 |
| progress | 非终态进度 | 可选 progress、note |
| completed | 采集结束，最终结果可用 | 必须有 outputs |
| failed | 执行或采集失败 | 必须有 error |
| cancelled | 可靠取消或确认实际停止 | 可选 error |
| needs_attention | 设备状态或结果无法确认 | 必须有 error |

event_id 为 1 至 128 字符；同一事件重发保留 ID、内容和 occurred_at，新的事件使用新的 ID。error 为不超过 2000 字符的字符串。occurred_at 必须带时区，started 使用实际开始时间。不能把接单、处理结束或数据还在采集中报告成 completed。

除公共身份、时间和状态字段外，每个状态只携带表中的附加字段。所有节点仍共用 `<prefix>.events`，不新增节点回传 Topic。每条回执必须原样携带收到的 node_id、command_id 和 gateway_id；例如实验节点回传 node_id=experiment，解析节点回传 node_id=parse。同一执行端承担多个节点时，也须按每条原命令分别回传。

调度器先使用 command_id 找回冻结的命令、所属流程和本次节点执行，再严格校验 node_id、gateway_id 和输出归属。错误节点 ID 或新任务缺失节点 ID 会被隔离，不更新任何节点。不同流程可有相同 node_id，由 command_id 关联到正确的运行；不能仅按节点名称更新状态。回执不额外传 operation、business_event 或 run_id。

## 最终结果

实验 completed 的 outputs 为：

```json
{
  "package": {
    "run_id": "00000000-0000-4000-8000-000000000001",
    "sample_id": "ELLIP-SAMPLE-01",
    "experiment_batch_id": "ELLIP-EXAMPLE-R01",
    "instrument_code": "ellipsometer",
    "artifact_ref": {"artifact_id": "sim-ellipsometer-package"},
    "metadata": {"simulated": true}
  }
}
```

解析 completed 的 outputs 为：

```json
{
  "result": {
    "run_id": "00000000-0000-4000-8000-000000000001",
    "sample_id": "ELLIP-SAMPLE-01",
    "experiment_batch_id": "ELLIP-EXAMPLE-R01",
    "instrument_code": "ellipsometer",
    "source_artifact_id": "sim-ellipsometer-package",
    "parsed_data": {"simulated": true, "fixture_record_count": 2},
    "metadata": {"simulated": true}
  }
}
```

package 必填 run_id、sample_id、experiment_batch_id、instrument_code 和 artifact_ref；artifact_ref 只含非空 artifact_id（最多128字符）。result 必填相同身份、source_artifact_id 和非空 parsed_data 对象。两个结果都可选 metadata，不增加其他顶层字段；身份与收到的任务匹配，source_artifact_id 与输入 package.artifact_ref.artifact_id 匹配。样品和批次字符串非空且最多255字符。

数据制品必须先可靠保存，并能由解析端通过其配置的数据源读取。不传二进制、凭据或任意本地路径。metadata.simulated=true 仅用于明确的模拟数据。

调度器校验实验 completed 后才发送解析命令；解析 completed 后结束本轮，不自动开始下一轮。失败不启动后续解析。重复完成无重复效果；迟到状态不覆盖采集阶段或终态。执行期限包含采集，不因进度重置。超时不会自动重新启动仪器。

## 取消

```json
{
  "version": 1,
  "type": "cancel",
  "command_id": "00000000-0000-4000-8000-000000000010",
  "run_id": "00000000-0000-4000-8000-000000000001",
  "gateway_id": "ellipsometer-01",
  "node_id": "experiment",
  "operation": "experiment.execute",
  "expires_at": "2026-10-14T00:03:00Z",
  "reason": "operator requested stop"
}
```

cancel 沿用 execute 的 command_id 和 node_id，不携带 params，reason 可选。这个协议固定要求持久化取消记录：即使 execute 尚未到达，也要保存后再提交 offset。迟到 execute 不能启动，取消记录跨重启和副本保留。不得把合法 cancel 当成 execute 的内容冲突。

未启动任务可靠取消后可上报 cancelled；已启动任务必须确认实际停止。无法确认时上报 needs_attention，不误报完成或自动重启设备。

## 发布与部署

回执和结果使用持久化 outbox。Broker 确认成功后标记已发送；发送失败只重发事件，不重做业务。调度器在状态、结果和下游消息同事务提交后才提交消费 offset。非法、冲突及错误归属消息进入 `<prefix>.dlq`。

新运行内部固定 compact-v1-node-id，外部 version 仍为整数 1，新命令和回执必须带 node_id。历史 compact-v1 运行继续使用原来不带 node_id 的命令格式，包括重发和后续解析命令；旧回执可省略 node_id，由冻结命令补全归属，若显式传入则必须匹配。历史完整格式也保持兼容。不修改已有运行、命令快照或设备去重记录。

调度器内部仍保存完整端口和版本快照。部署更新后的调度器和外部执行端，确保执行端能接收、保存并回传 `node_id`。

## 可转交执行端项目的提示词

请在当前执行端项目接入本文件定义的精简协议 version=1，复用现有设备控制、数据采集和解析入口。按本地 gateway_id 订阅命令 Topic，接收 execute/cancel；保存每条命令的 node_id，并在所有回执中与 command_id、gateway_id 一起原样返回。按 command_id 可靠去重，接单保存后提交 offset，取消必须保存跨重启的取消记录。业务执行与消费循环分离。按 accepted、started、collecting、completed 上报实际状态；completed 只表示采集完成，按 package/result 输出结构返回最终结果。异常使用 failed 或 needs_attention。每条回执有稳定 event_id，结果和 outbox 原子保存，重发不重做业务。所有回执发共享 events Topic，key 使用接单记录中的 run_id。配置 Broker、认证、数据库、执行端 ID 和制品访问，不硬编码凭据。使用隔离数据库和 mocked 设备/Kafka 验证正常链路、重复、重启、取消先到、采集中异常和发送失败；不要把模拟结果当真实仪器结果。
