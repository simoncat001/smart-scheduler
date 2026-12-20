# Smart Scheduler

## 项目目录

- [backend/README.md](backend/README.md)：FastAPI 后端与测试
- `ui/`：Vite + Vue 前端工程
- `四元数据/`：本地 XRD 数据目录（不随仓库分发）

## 运行诊断、自然语言编排与 PostgreSQL

会话主页可新建实验流程，或继续编辑最近的草稿。在运行实例详情页可以查看带证据链接的诊断。「助手配置」用于设置模型网关和 PostgreSQL。运行时可将调度、工作流、推理记录与助手会话存放在同一个 PostgreSQL 数据库。现有 MySQL 数据可通过逐表校验的迁移工具导入。[后端配置与迁移步骤](backend/README.md#postgresql-与模型助手) · [可复用模型运行库](packages/assistant-runtime/README.md)

## 本地开发

各组命令从仓库根目录分别执行。示例使用本机的 Python 环境，其他环境请替换为已安装项目依赖的 Python 3.12 或更高版本。

后端：

```bash
cd backend
export PYTHONPYCACHEPREFIX="$HOME/.local/share/smart_scheduler/cache/python"
export MPLCONFIGDIR="$HOME/.local/share/smart_scheduler/cache/matplotlib"
/opt/anaconda3/envs/dev/bin/python main.py
```

前端：

```bash
cd ui
npm install
npm run dev
```

开发访问地址：

- 后端 API：[http://127.0.0.1:8001](http://127.0.0.1:8001)
- 前端 Vite：[http://127.0.0.1:5174](http://127.0.0.1:5174)

## 构建前端

```bash
cd ui
npm run build
```

构建完成后，FastAPI 会直接托管 `ui/dist`，访问：

- [http://127.0.0.1:8001](http://127.0.0.1:8001)

## 流程编排与监控

在高级调度监控页可按名称、派发目标和间隔新建周期调度。首轮计划在一个间隔后派发。需要绑定已发布流程时，在编排页选中对应调度。

在会话主页填写实验需求并点击「新建会话」，即可进入草稿工作区。「生成预览」基于当前画布给出修改建议，包含已手动编辑的节点。检查画布上标出的增删和修改后，点击「应用到草稿」，再点击「保存」写入当前修订。

从「最近编辑」可以回到已有草稿。「流程目录」保留全部流程、运行记录和手动编排入口。[流程目录](http://127.0.0.1:5174/?view=workflows)

支持节点增删复制、拖拽、控制流与数据端口连接、网关/适配器配置、重试与超时、草稿保存、校验、版本发布和调度绑定。
发布版本只读；编辑草稿不会改动运行中的流程。保存冲突时保留本地编辑，可以导出 JSON 或复制为新草稿。

新增节点的输入/输出端口是 JSON 对象，例如：

```json
{"sample":{"schema":{"type":"object","minProperties":1},"required":true}}
```

材料模板依次执行制备、并行表征和结果汇合。节点回执和数据包会更新运行上下文。

绑定用于后续执行。三个表征节点并行等待上传。

含已停用模型节点的旧流程和实例可查看。需要继续调度时，在草稿里移除该节点，发布新版本，再重新绑定。已暂停的调度在绑定后可恢复。
侧栏按节点实例显示状态，节点较多时可滚动查看。未绑定流程的执行使用 D3 图。
消息状态面板展示收发计数和 Worker 心跳。`Kafka 未确认` 表示 Broker 连接尚未验证。
节点详情支持人工审批、计算重试和已派发节点的取消请求。设备任务不会自动重试。

## 智能调度中心

从会话首页、流程目录或调度监控进入「智能调度」，也可在本地服务启动后打开[示例排程](http://127.0.0.1:8001/?view=planning&mode=demo)。

1. 在流程编排页点「排程预演」，查看未保存的画布若现在启动，预计何时完成、哪些节点要等设备、哪些已有任务会受影响。预演不启动实验。
2. 在「实时队列 → 设备资源」点「从流程登记」，核对网关、适配器、仪器编码和容量。只有显式启用托管的设备才会限制派发。已有数据库请先检查[初始化和启用步骤](docs/workflow-scheduling.md#智能调度中心)。
3. 「当前队列」展示现有派发顺序。「对比策略」可同时查看综合、保交期、少等待三种方案的完成数量、等待时间和对已有任务的影响。点风险提示可定位任务或试排，确认应用后才会修改托管队列。
4. 在「任务清单」中搜索和多选任务，批量调整优先级或北京时间截止时刻。切换日周视图时会保留调整。示例、回放和模拟插单仅供比较。
5. 在「实验决策」中导入历史观测，设置目标和各参数范围。候选参数经核对后只写入选定草稿。发布和运行仍是独立操作。

在前端目录执行测试和构建。浏览器测试还需要 Playwright、Chrome 和独立运行的预览服务。

```bash
cd ui
npm test
npm run build
# 在另一个终端运行 npm run dev:workflow-preview
export WORKFLOW_PREVIEW_URL=http://127.0.0.1:5175/
node tests/browser-workflow.mjs
node tests/browser-preflight.mjs
node tests/browser-planning.mjs
node tests/browser-planning-decisions.mjs
```

如需保存截图，在运行浏览器测试前设置 `export WORKFLOW_BROWSER_OUTPUT="$HOME/.local/share/smart_scheduler/cache/browser"`。未设置时不写入截图。

浏览器测试拦截全部 `/api/` 请求，用隔离数据验证编辑、发布、绑定和运行状态。MySQL、Kafka 和设备连接需单独联调。

没有后端时可以运行独立模拟预览：

```bash
npm run dev:workflow-preview
```

[http://127.0.0.1:5175/?view=workflow-builder](http://127.0.0.1:5175/?view=workflow-builder)
使用标注“隔离预览”的测试数据；全部 API 被本地测试服务拦截，保存仅存在内存中，重启即重置。
连接实际后端时使用 5174 端口。新流程在移动端以单列显示。

## 本地依赖与产物

本机依赖、缓存、构建产物和模型运行结果实际存放在
`$HOME/.local/share/smart_scheduler/`，项目中通过符号链接保持原路径可用。
`ui/node_modules`、`ui/dist`、`runtime` 和模型输出目录的链接应保留；
`npm run build` 会继续写入项目外的构建目录。

旧 `backend/.venv` 来自 Linux，解释器链接在本机失效，已归档。
本机使用已有的 `/opt/anaconda3/envs/dev/bin/python` 环境。
需要新的独立环境时，在项目外创建：

```bash
python3 -m venv "$HOME/.local/share/smart_scheduler/venv"
source "$HOME/.local/share/smart_scheduler/venv/bin/activate"
cd backend
python -m pip install -e ".[test]"
```

清理归档和迁移清单见外部目录的 `archives/` 与 `latest-cleanup.json`。
XRD 原始数据、模型配置和数据库文件保留在本机，不随仓库分发。
`.ignore` 控制日常搜索范围，Serena 仅索引后端 Python 工作区。
