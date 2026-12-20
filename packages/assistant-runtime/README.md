# Smart Scheduler Assistant Runtime 0.2

这个 Python 包把会话提交、模型与工具循环、记忆写入和召回封装在同一套接口后。应用提供用户身份、模型网关以及允许读取的数据。调度平台的运行诊断和草稿编排使用相同的实现。

## 安装与调用

支持 Python 3.11 及以上。安装 wheel 或同版本的源码发行包后，从 `smart_scheduler_assistant` 导入。宿主项目可以保留自己的 `app` 包。0.1 版的 `app.assistant_runtime` 和 `app.vendor.hermes_core` 导入路径在可访问时仍受支持。

```sh
python -m pip install ./smart_scheduler_assistant_runtime-0.2.0-py3-none-any.whl
```

下面的示例使用一个已配置的模型网关和 PostgreSQL。宿主根据登录身份生成 `scope`，为每次用户提交分配 `request_id`。响应丢失时，宿主用原 ID、原输入和原会话 ID 再提交一次。

```python
import os
from uuid import uuid4

from smart_scheduler_assistant import (
    AssistantModel, AssistantRuntime, AssistantStore, ModelSettings, ReadTool, ReadToolCatalog,
)

catalog = ReadToolCatalog([
    ReadTool(
        name="get_task_status",
        description="查看当前任务的审核状态",
        input_schema={"type": "object", "properties": {}, "additionalProperties": False},
        project=lambda snapshot: snapshot["status"],
        read=lambda status, args: {"status": status},
    )
])
store = AssistantStore(os.environ["ASSISTANT_DATABASE_URL"])
runtime = AssistantRuntime(
    store,
    AssistantModel(ModelSettings(os.environ["MODEL_BASE_URL"], os.environ["MODEL_NAME"], os.getenv("MODEL_API_KEY"))),
    tool_factory=lambda facts: catalog.bind(facts, allowed=["get_task_status"]),
)
scope = "project:demo:user:operator"
request_id = str(uuid4())
try:
    reply = runtime.ask(
        scope, "任务目前是什么状态？",
        system="请查询任务状态，用中文回答。返回一个含 answer 字符串的 JSON 对象。",
        evidence={"status": "待复核"}, request_id=request_id,
    )
    session_id = reply["session_id"]
    print(reply["output"]["answer"])
    print(reply.get("tool_receipts", []))
    note = store.remember(scope, session_id, "审核时优先检查样品编号")
    print(store.history(scope, session_id)["turns"])
finally:
    store.close()
```

继续会话时传回 `session_id` 并生成新的提交 ID。`runtime.ask` 对齐原输入时会返回已验收的完整结果，包括会话 ID 和工具回执。需要自定义结果校验时，可直接使用 `store.run_turn(..., invoke=...)`，先验证模型生成的业务对象，再调用 `turn.record_turn`。异步宿主可使用 `AssistantModel.generate_json_async`。[回合租约、事务与重试](session-contract.md)

## 三组接口

| 用途 | 接口与行为 |
|---|---|
| 会话 | `run_turn`、`list_sessions`、`history`、`forget`。按业务范围隔离。成功提交时一起保存对话、工具回执、记忆写入和回复。冲突的写入返回 `StoreConflictError`。删除会话后，旧请求 ID 无法重建会话。 |
| 工具 | `ReadToolCatalog.bind` 为每轮选择工具并校验参数。已有 Hermes `ToolRegistry` 也可直接接入。会话内允许查询已脱敏的历史，以及本轮已召回的记忆详情。工具回执记录调用号、工具名、状态、参数与结果的 SHA-256。持有原始 Hermes trace 的宿主可调用 `verify_tool_receipt(receipt, trace, registry)` 核对。 |
| 记忆 | `remember`、`list_memories`、`update_memory`、`change_memory_lifecycle`、`read_memory_detail`、`memory_audit`、`forget_memory`。同会话的相同结论去重，召回保留范围与预算。修改用 `expected_revision` 防止覆盖另一项编辑。归档、到期、反驳或修改都会使旧证据引用失效。 |

在上例关闭 `store` 前，可以修订记忆、分页查证和归档。

```python
changed = store.update_memory(scope, note["id"], "审核时检查样品编号与批次", expected_revision=note["revision"])
page = store.read_memory_detail(scope, changed["detail_ref"], offset=0, max_chars=200)
store.change_memory_lifecycle(scope, note["id"], "archive", expected_revision=changed["revision"])
revisions = store.memory_audit(scope, note["id"])
```

`activate`、`archive`、`expire`、`set_expiry` 和 `refute` 可管理记忆状态；定时到期使用带时区的 `expires_at`。审计记录保留动作、版本、时间和摘要。物理删除会一并清除这条记忆的审计记录。只读应用也可按需使用输出预算、上下文投影及底层 Hermes 端口。

## PostgreSQL 与旧版本

`AssistantStore` 接受 `postgresql://` 或 `postgresql+psycopg://` 连接串，使用 psycopg。首次打开时创建助手管理的表，可与业务表共存。0.1 会话与记忆继续可读，旧记忆按初始版本参与修订。本地测试也支持 SQLite。

数据库层保存已验收的回复与工具协议记录，连接账号应按业务范围管理。传给模型的历史使用摘要和预算，界面展示的工具回执只包含标识和校验摘要。模型网关和任何外部工具都由宿主配置。

## 上游源码与宿主扩展

Hermes Core 取自 smart-desktop 的 `codex/memory-evidence-20261031` 分支，固定提交 `6f1383cc88b1789897797cc9579d4caabf863b39`。wheel 包含原始 Hermes Core Python 源码和它的 MIT 许可证。[上游提交](https://gitee.com/simoncat001/smart-desktop/commit/6f1383cc88b1789897797cc9579d4caabf863b39)

单独的上游源码包保留完整的 `agent/conversation`、`agent/memory`、`agent/hermes` 目录，以及相关的工具治理、会话服务、数据模型和迁移源码。随包清单列出 Git 源路径与每个文件的 SHA-256。桌面项目专用的附件服务、多模态向量索引、Pixeltable/KASSE 和 MCP 服务生命周期依赖上游宿主。调度平台默认使用本地文本记忆及其已绑定的工作流工具。

如果已有 smart-desktop 的运行环境，可复用它已经建立的两种连接。

- 使用 `bind_mcp_read_tools(snapshot, allowed=[...])` 绑定本轮已授权的只读 MCP 工具；使用 `bind_skill_read_tools(registered, allowed=[...])` 绑定已注册的只读 Skill。`compose_tool_registries` 可组合这些工具和本地工具。宿主负责原有服务的连接、认证和权限判定。
- 向 `AssistantModel(..., host_memory_factory=...)` 提供工厂，接收带有服务端 `scope`、`session_id` 和查询文本的 `HostMemoryRequest`，返回该用户有权读取的 Hermes `MemoryContextPort`。宿主可在自己的端口中查询索引。运行库会把可用的宿主证据作为带来源的摘要与本地记忆一起交给模型。

## 从源码重建

在调度项目根目录执行。第一条构建命令生成 wheel 和可由 pip 安装的源码发行包。后两条命令从已包含指定提交的 Git 仓库生成、核验原版源码对照包。

```sh
python -m pip install 'setuptools>=77' wheel
python packages/assistant-runtime/build_wheel.py /path/to/artifacts --sdist
python packages/assistant-runtime/archive_upstream.py /path/to/smart-desktop /path/to/artifacts
python packages/assistant-runtime/archive_upstream.py /path/to/smart-desktop /path/to/artifacts --verify
```

在安装好发行包的环境中运行 `python packages/assistant-runtime/verify_install.py`，即可使用模拟模型验证一轮工具调用、请求重放及记忆撤回。默认使用内存 SQLite。设置 `SMART_SCHEDULER_TEST_ASSISTANT_PG_URL` 可对专用测试 PostgreSQL 数据库执行同一验证。
