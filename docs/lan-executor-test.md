# 局域网真实执行端联调

调度器和数据存储平台运行在 Mac，真实执行端运行在另一台局域网服务器。执行端使用自己的设备控制、采集和解析服务，不需要运行 `manual_compact_flow.py`。

## 连接地址示例

联调前将下文的 `scheduler.example.test` 替换为执行端可访问的调度主机地址。端口、认证方式和 Topic 前缀按本次隔离测试环境配置。

| 服务 | 地址 |
| --- | --- |
| Kafka | `scheduler.example.test:9092` |
| Kafka 协议 | `PLAINTEXT`，当前本地联调 Broker 无 SASL 认证 |
| Topic 前缀 | `scheduler-test` |
| 调度页面 | `http://scheduler.example.test:8002` |
| 数据存储 API | `http://scheduler.example.test:8000` |
| 数据存储接口文档 | `http://scheduler.example.test:8000/docs` |
| 数据管理页面 | `http://scheduler.example.test:8080` |

数据平台使用已有账号或令牌鉴权，凭据保留在执行端配置中，不放入 Kafka 消息。这里继续使用隔离调度数据库 `smart_scheduler_kafka_test`，只在页面显式启动单次运行，周期调度关闭。

## 执行端项目配置

下面是配置值约定，变量名可按执行端项目调整：

```dotenv
KAFKA_BOOTSTRAP_SERVERS=scheduler.example.test:9092
KAFKA_SECURITY_PROTOCOL=PLAINTEXT
KAFKA_TOPIC_PREFIX=scheduler-test
MANAGE_DB_BASE_URL=http://scheduler.example.test:8000
```

分别配置两个逻辑执行端。它们可以在同一台服务器，也可以在同一个服务进程中。

| 项目 | 实验执行端 | 解析执行端 |
| --- | --- | --- |
| gateway_id | `ellipsometer-01` | `ellipsometer-parser-01` |
| 命令 Topic | `scheduler-test.commands.ellipsometer-01` | `scheduler-test.commands.ellipsometer-parser-01` |
| operation | `experiment.execute` | `data.parse` |
| 建议消费组 | `ellipsometer-01-executor` | `ellipsometer-parser-01-executor` |

两个执行端统一上报到 `scheduler-test.events`，Kafka key 使用收到的命令 `run_id`。同一逻辑执行端的等价副本共享消费组；不同逻辑执行端分别配置消费组。

首次消费者可设置 `auto.offset.reset=earliest`，关闭自动提交；可靠保存接单和回执 outbox 后再提交 offset。命令 Topic 已创建，当前没有向上述两个真实执行端发送实验命令。不要订阅 `ellipsometer-manual-01` 或 `ellipsometer-parser-manual-01`，这两个 ID 属于模拟工具。

接收和上报的 JSON 按[精简通信协议](compact-executor-protocol.md)实现。`command_id` 去重、过期检查、持久化取消记录和稳定 `event_id` 都按该协议执行。

## 在服务器先验证连接

```sh
nc -vz scheduler.example.test 9092
curl --noproxy '*' -fsS http://scheduler.example.test:8000/health/db
curl --noproxy '*' -fsS http://scheduler.example.test:8002/health
```

两个健康接口应返回 `{"status":"ok"}`。随后启动服务器上的真实执行端服务，确认 Kafka 订阅成功、数据平台鉴权成功。`nc` 仅检查 TCP；执行端仍需成功获取 Kafka 元数据及分区分配。

## 数据平台的局域网文件传输

实际文件通过数据平台 HTTP API 传输，Kafka 传命令、状态和数据引用。执行端和解析端统一配置 `MANAGE_DB_BASE_URL=http://scheduler.example.test:8000`，底层文件存储由数据平台负责。

上传文件使用 `POST /api/upload`，表单字段为 `file`。在执行端服务器上，将下面占位路径替换为自己的数据文件：

```sh
curl --noproxy '*' -fsS \
  -F 'file=@/path/to/data.csv' \
  http://scheduler.example.test:8000/api/upload
```

返回 `key`、`file_url` 和 `bucket`。`file_url` 是 `/api/download/<key>` 形式的相对路径；解析端将它与数据平台 base URL 拼接后下载。例如 `file_url=/api/download/abc.csv` 时，访问 `http://scheduler.example.test:8000/api/download/abc.csv`。

文件上传接口只保存文件；需要创建实验数据记录时，继续调用数据平台现有业务接口并使用已有账号/令牌。实验端返回的 `artifact_id` 可以按两端既定约定指向文件 key 或业务数据记录 ID；解析端必须使用相同约定找到已保存的数据。

2026-10-14 已通过局域网地址上传一个1,114,112字节临时文件，并分别通过8000接口和8080页面代理下载，内容与 SHA-256 校验一致。临时文件已删除，下载返回404；没有创建实验数据记录。执行端服务器实际连接仍需在该服务器上验证。

## 手动启动完整流程

1. 在服务器启动实验与解析两个消费者，使其保持运行。
2. 打开调度页面，进入“流程编排”，加载“椭偏仪测试流程”。
3. 将实验节点的“网关 / Worker ID”设为 `ellipsometer-01`，解析节点设为 `ellipsometer-parser-01`。
4. 在设备和执行端准备好后，点击“启动椭偏仪单次测试”，记录本次 `run_id`。
5. 实验端收到 `experiment.execute` 后保存接单，上报 `accepted`；实际开始后上报 `started`，进入采集后上报 `collecting`。
6. 实验数据采集完并可靠保存到数据平台后，上报 `completed`，返回 `outputs.package`。其中身份字段来自收到的命令；`artifact_ref.artifact_id` 使用解析端能够通过数据平台读取的真实稳定标识。
7. 调度器校验实验结果成功后，才发送 `data.parse`。解析端通过 `params.package.artifact_ref.artifact_id` 读取数据，完成真实解析和结果采集。
8. 解析端按实际阶段上报状态，最后返回 `outputs.result`，其中 `source_artifact_id` 与输入制品 ID 一致，`parsed_data` 是真实解析结果。
9. 页面应显示两个节点和本次运行均为 `completed`；本轮结束后不会自动启动下一轮。

上传成功、原始文件关闭或处理函数返回并不自动等于节点完成：最终数据必须可用。实验端和解析端需使用同一制品标识与读取约定；调度器只传递引用，外部解析端自行读取数据平台，不会替它解析文件。

当前模板接单/开始阶段超时为120秒，每个节点从实际开始到采集完成的执行期限为3600秒；命令还包含带时区的 `expires_at`。进度不会延长期限，超时不自动重启设备。

## 查看结果与排错

- 本次运行状态：`GET http://scheduler.example.test:8002/api/v1/executions/{run_id}/workflow`。
- 消息健康：`GET http://scheduler.example.test:8002/api/v1/messaging/health`，关注 broker、embedded、outbox 和 inbox。
- 数据平台页面：按执行端实际保存的记录/制品查看原始数据及解析结果。
- 收不到命令：核对 Broker 元数据地址、消费组分区分配、节点 gateway_id 和订阅 Topic。
- 实验完成后解析没启动：检查回执 `command_id`、`gateway_id`、身份字段和 outputs 是否符合协议，以及 DLQ。
- 数据平台返回401：检查执行端的数据平台账号/令牌。

2026-10-14 已在 Mac 验证 LAN 地址的 HTTP 健康，以及向 Kafka 发布独立连接探针并由 Docker 内独立客户端读取。探针使用临时 Topic，验证后已删除；没有发送真实业务命令，也没有启动设备。实际执行端服务器到 Mac 的连接和设备执行仍需按上述步骤验证。

## 本机服务维护

如使用端口转发，请在本机单独记录转发进程、监听地址和日志位置。重启前确认旧进程已退出。主机地址变化后，同步更新 Kafka 公布地址、转发监听地址及执行端连接配置，再从执行端重新验证连接。
