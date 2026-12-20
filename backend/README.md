# Smart Scheduler Backend

`smart_scheduler/backend` 是调度系统的 Python 后端，负责：

- 调度创建、触发、暂停、恢复
- 实验执行记录与反馈闭环
- 边端上传数据汇聚
- 在 `../ui/dist` 存在时托管构建后的 Vue 前端

## 目录

- `app/`：FastAPI、模型、服务层、XRD 解析
- `tests/`：后端测试
- `../ui/`：Vite + Vue 前端工程
- `../四元数据/`：XRD 数据目录

## PostgreSQL 与模型助手

运行详情页的「运行诊断」读取当前实例的节点、执行尝试和数据包。流程编排页的「自然语言编排」生成可预览的草稿。选择另存为新草稿后，可继续在画布修改并通过现有校验发布。两个入口的「助手配置」可设置模型 API 根地址（兼容 Chat Completions，如带 `/v1` 的内网网关）、模型名、可选密钥和目标 PostgreSQL 连接串。

流程编排器的「推理分析」节点使用同一模型配置，读取上游结果和本轮上下文，生成分析结论并选择图表、表格或指标卡。连接解析结果并填写分析要求即可；本地分析 worker 随 API 服务启动。结果保存在节点执行记录中，实例详情和历史尝试可以直接查看。[节点与可视化数据约定](../docs/workflow-api.md#推理分析与智能可视化)

当前 Mac 的独立解释器位于 `$HOME/.local/share/smart_scheduler/dependencies/assistant-venv/bin/python`。在其他部署中，先在后端环境安装 `requirements.txt`。尚未启动调度服务时，可在 `backend/` 单独运行配置页。该进程仅监听本机，保存设置不需要业务库在线。

```bash
python -m app.setup_postgres
```

打开 [本机配置页](http://127.0.0.1:8012/?view=assistant-settings)。密钥和连接串保存在本机私有配置文件，Unix 权限为 `0600`，页面只显示配置状态。模型配置在下一次请求生效。切换助手存储后，历史会话仍保存在原库。配置文件位置可用 `SMART_CHEDULER_ASSISTANT_SETTINGS_PATH` 指定。

迁移现有业务库前，停止源端写入，包括 API、worker 及仍在写旧库的执行端。使用 `python -m app.migrate_postgres --dry-run` 预检，确认目标后用 `--apply` 复制并校验。源连接默认取现有调度配置，目标连接可直接取配置页。完成逐表核对后，为所有 API 和 worker 统一设置 `SMART_CHEDULER_USE_CONFIGURED_POSTGRES=true` 并重启，或直接将 `SMART_CHEDULER_DATABASE_URL` 配为该 PostgreSQL 连接串。切换后的运行路径只需要 PostgreSQL。模型文件、XRD 原始数据及外部 Manage DB 的数据仍使用各自的存储。

从 MySQL 读取旧数据的环境需额外安装 `PyMySQL>=1.1,<2.0`（使用 pyproject 时可安装 `.[legacy-mysql]`）。PostgreSQL 运行环境使用 psycopg。完整的备份、切换与核对步骤见[业务数据迁移说明](../docs/postgresql-migration.md)。

在流程工作区，`POST /api/v1/workflow-assistant/draft` 接收 `workflow_id` 和 `base_graph`，后者是包含手动修改的当前画布。接口返回预览，草稿的保存仍使用现有修订号。对应会话的 `scope` 为 `draft:<workflow_id>`。

助手的两类 POST 请求都支持 `request_id`。浏览器会在结果未送达时沿用原 ID，成功的问答可在会话历史中展开工具回执。记忆详情 `GET /api/v1/workflow-assistant/memories/detail` 使用 `scope` 和带版本的 `ref`。`PATCH /api/v1/workflow-assistant/memories/{id}` 与 `POST /api/v1/workflow-assistant/memories/{id}/lifecycle` 使用 `scope` 和 `expected_revision`，可通过同一记忆的 `/audit` 查看变更。宿主应用也可直接安装独立 Python 包使用这些能力。[运行库集成说明](../packages/assistant-runtime/README.md)

## 启动

以下带 `cd` 的命令块分别从仓库根目录执行。

椭偏仪测试现在使用一个单次两节点流程：实验执行 → 数据解析，每个节点
自行采集并回报，数据采集完成才完成节点。固定配置和显式启动接口为
`GET /api/v1/test-flows/ellipsometer` 和 `POST /api/v1/test-flows/ellipsometer/runs`。
运行结束后不会自动开始下一轮。接入说明、状态契约和完整示例见
[椭偏仪单次测试流程](../docs/ellipsometer-test-flow.md)。真实设备/解析由外部
执行端负责，本地模拟验证不代表已连接真实仪器。

此前三节点业务方案记录在 [历史业务协议](../docs/executor-business-protocol.md)，
不再作为当前测试入口。当前椭偏仪流程不单独发送采集命令，已有运行服务、
历史记录和待执行消息不会自动迁移。

### 内置 Kafka 消息服务

Kafka Broker 仍需单独部署。Topic 管理、命令发布和事件接收可以随本后端启动，
无需额外启动 `publisher`、`events` 进程。默认关闭，启用时使用已经初始化的
PostgreSQL 测试库和独立 Topic 前缀；不要把现有数据库当作可清空的测试库。

```bash
export SMART_CHEDULER_MESSAGING_ENABLED=true
export SMART_CHEDULER_KAFKA_AUTO_CREATE_TOPICS=true
export SMART_CHEDULER_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
export SMART_CHEDULER_KAFKA_TOPIC_PREFIX=scheduler-test
export SMART_CHEDULER_KAFKA_GROUP_ID=scheduler-test-engine
export SMART_CHEDULER_SCHEDULER_ENABLED=false
python main.py
```

启动前，`SMART_CHEDULER_DATABASE_URL` 必须指向已初始化的 PostgreSQL 测试库。
本模块不会初始化数据库、启动 Broker、触发实验或运行模型/设备执行端。
模型、解析、模拟设备仍按 [执行端说明](../docs/workflow-executors.md) 单独启动。
不要同时部署内置收发和额外的 `publisher`、`events` Worker。

Topic 创建是增量操作，不删除或改变已有 Topic。默认新 Topic 为 1 分区、1 副本；
集群环境通过 `SMART_CHEDULER_KAFKA_TOPIC_PARTITIONS` 和
`SMART_CHEDULER_KAFKA_TOPIC_REPLICATION_FACTOR` 显式配置。
预先创建 Topic 的集群可保持 `SMART_CHEDULER_KAFKA_AUTO_CREATE_TOPICS=false`，
这样服务账号不需要创建权限，但必须能读取 Topic 元数据并正常收发。

`GET /api/v1/messaging/health` 的 `embedded` 字段报告运行、待命、降级或停止状态。
Kafka 不可用时 API 仍可使用，消息留在持久化队列，后台按有界间隔恢复；
工作线程心跳不等同于 Broker 连通性。多 API 进程由专用数据库连接选主（PostgreSQL 使用 advisory lock），
停机先结束消息线程再释放所有权及数据库连接。网络故障下已经发送的消息仍可能
重复送达，设备端必须保留原有命令去重协议。

启用内置收发时会在任何自动建表之前校验已有流程表；流程表缺失时明确拒绝
启动，必须先单独完成初始化。发送失败后的降级状态需要实际发送成功才能恢复，
空闲轮询和元数据探测成功不会清除发送错误；因此 Broker 在线时服务也可能处于降级。

可选时间参数：`SMART_CHEDULER_KAFKA_ADMIN_TIMEOUT_SECONDS` 默认 5，
`SMART_CHEDULER_KAFKA_RECONCILE_INTERVAL_SECONDS` 默认 10，
`SMART_CHEDULER_KAFKA_RECONNECT_INTERVAL_SECONDS` 默认 5。
消息收发开关和自动调度开关相互独立；已有待发送命令在启用收发后可能被发布，
因此首次启用必须审查测试库的 Outbox 和 Topic 前缀，而不是直接启用现有实验库。

```bash
cd backend
export PYTHONPYCACHEPREFIX="$HOME/.local/share/smart_scheduler/cache/python"
export MPLCONFIGDIR="$HOME/.local/share/smart_scheduler/cache/matplotlib"
/opt/anaconda3/envs/dev/bin/python main.py
```

正式运行可使用 PostgreSQL。也可直接在后端 `.env` 中配置
`SMART_CHEDULER_DATABASE_URL`，例如下面的占位格式（替换为本地配置）：

```dotenv
SMART_CHEDULER_DATABASE_URL=postgresql+psycopg://USER:PASSWORD@127.0.0.1:5432/smart_scheduler
```

新流程初始化会拒绝 SQLite。旧服务保留的 SQLite 回退仅用于兼容测试，
不应作为此项目的运行数据库。

如果你还想保留热重载，也可以：

```bash
cd backend
export PYTHONPYCACHEPREFIX="$HOME/.local/share/smart_scheduler/cache/python"
export MPLCONFIGDIR="$HOME/.local/share/smart_scheduler/cache/matplotlib"
SMART_CHEDULER_RELOAD=1 /opt/anaconda3/envs/dev/bin/python main.py
```

## 前端开发

开发模式：

```bash
cd ui
npm install
npm run dev
```

访问：

- [http://127.0.0.1:5174](http://127.0.0.1:5174)

构建并交给 FastAPI 托管：

```bash
cd ui
npm run build
```

构建后访问：

- [http://127.0.0.1:8001](http://127.0.0.1:8001)

## 测试

```bash
cd backend
export PYTHONPYCACHEPREFIX="$HOME/.local/share/smart_scheduler/cache/python"
export MPLCONFIGDIR="$HOME/.local/share/smart_scheduler/cache/matplotlib"
/opt/anaconda3/envs/dev/bin/python -m pytest -o cache_dir="$HOME/.local/share/smart_scheduler/cache/pytest"
```

本机旧 `.venv` 是不可用的 Linux 环境，已移到项目外归档。
依赖与产物迁移方式、新建外部虚拟环境的方法见[项目说明](../README.md)。

## 可配置流程改造

Vue Flow 编排页用于定义节点、预演排程和管理流程版本。运行监控按节点实例显示状态。流程复用现有调度触发、暂停与恢复接口，通过 Kafka 收发消息，与旧反馈路径隔离。未托管设备沿用原有派发逻辑。显式托管的设备按并发位和队列顺序派发，预测到期不会释放占用。参见[智能调度中心](../docs/workflow-scheduling.md#智能调度中心)。

流程 API 支持草稿保存、版本发布、节点级 HTTP 上传、幂等结果关联和操作审计。解析器和模拟器执行端支持持久化任务、取消去重、独立计算循环和固定版本结果回传；推理分析节点在本地后台完成模型分析并保存输出。正式运行设备前须完成真实消息与数据库联调。
初始化步骤和当前边界见[流程基础层说明](../docs/workflow-foundation.md)。
新增流程支持 PostgreSQL，初始化命令不会启用设备或触发实验。
独立 worker 启动方式和消息约定见[Kafka 流程说明](../docs/kafka-workflows.md)。
流程绑定、运行状态接口和外部调度模式见[调度接入说明](../docs/workflow-scheduling.md)。
流程管理、节点上传、审批/取消/计算重试及当前健康状态边界见[流程 API 说明](../docs/workflow-api.md)。
固定模型版本、各 worker 启动方式和取消/恢复边界见[执行端说明](../docs/workflow-executors.md)。

## 常用环境变量

- `SMART_CHEDULER_DATABASE_URL`
- `SMART_CHEDULER_SCHEDULER_ENABLED`
- `SMART_CHEDULER_SCHEDULER_MODE` (`inline` / `external`)
- `SMART_CHEDULER_MANAGE_DB_BASE_URL`
- `SMART_CHEDULER_MANAGE_DB_USERNAME`
- `SMART_CHEDULER_MANAGE_DB_PASSWORD`
- `SMART_CHEDULER_MANAGE_DB_TIMEOUT_SECONDS`
- `SMART_CHEDULER_XRD_DATA_DIR`

## 配置边界

`smart_scheduler/backend` 只读取自己的 `.env` 和 `SMART_CHEDULER_*` 环境变量。

- 不会读取 `remote_trans/config/config.json`
- 不会复用 `manage_db` 的 `.env`
- `manage_db` 凭据必须在 `smart_scheduler/backend/.env` 里单独配置

## 闭环链路

当前调度闭环已经按这条链路工作：

1. 调度派发本轮执行，生成 `experiment_batch_id` 和本轮 `sample_id`
2. 边端先请求：
   - `GET /api/v1/executions/{execution_id}/edge-context`
   - `GET /api/v1/executions/{execution_id}/sample-plan`
3. `remote_trans` 在上传 `manage_db` 前，把本轮 `sample_id` 写入待上传元数据
4. 上传完成后，边端回调：
   - `POST /api/v1/closed-loop/data-packages`
5. 调度库保存 `manage_db_record_id`
6. 流程按有效回执推进，并保存节点和数据包的运行上下文。
