# 手动测试精简调度流程

本文使用本机模拟执行端。另一台服务器真实执行节点时，按[局域网真实执行端联调](lan-executor-test.md)配置，不运行下面的模拟脚本。

当前测试服务：[http://127.0.0.1:8002](http://127.0.0.1:8002)。使用已有隔离 MySQL 库 smart_scheduler_kafka_test、真实本地 Kafka 127.0.0.1:9092 和 Topic 前缀 scheduler-test。API 内置命令发布和状态接收，自动调度关闭；每次由页面显式启动单次运行。

## 页面和终端逐步测试

1. 在仓库根目录打开终端，启动模拟执行端：

   ```bash
   PYTHONPYCACHEPREFIX=$HOME/.local/share/smart_scheduler/cache/python \
   MPLCONFIGDIR=$HOME/.local/share/smart_scheduler/cache/matplotlib \
   /opt/anaconda3/envs/dev/bin/python \
   backend/scripts/manual_compact_flow.py
   ```

   看到“等待页面启动测试”后，保持终端运行。此脚本只生成模拟数据，不调用仪器，也不调用真实解析算法。

2. 打开8002页面，进入“流程编排”，选择“椭偏仪测试流程”。

3. 分别选中两个节点，在右侧“网关 / Worker ID”填写：

   | 节点 | 测试执行端 ID |
   | --- | --- |
   | 椭偏仪实验执行 | ellipsometer-manual-01 |
   | 椭偏仪数据解析 | ellipsometer-parser-manual-01 |

   保持类型、适配器、端口和处理配置不变。这两个 ID 专门用于模拟测试。

4. 点击播放按钮“启动椭偏仪单次测试”。页面进入本次运行的监控；终端打印 experiment.execute、run_id 和 command_id。

5. 在终端每按一次回车，观察页面状态更新：

   | 次序 | 上报状态 | 页面应显示 |
   | --- | --- | --- |
   | 第1次 | accepted | 实验节点已接收，解析等待 |
   | 第2次 | started | 实验进行中，解析等待 |
   | 第3次 | collecting | 实验数据采集中，解析等待 |
   | 第4次 | completed | 实验已完成，终端收到 data.parse 命令 |
   | 第5次 | accepted | 解析节点已接收 |
   | 第6次 | started | 数据解析中 |
   | 第7次 | collecting | 解析数据采集中 |
   | 第8次 | completed | 两个节点已完成，整个运行 completed |

   每一步等页面刷新后再继续。接单与开始之间不要停留超过2分钟；过期或超时后重新启动一次新测试。实验 completed 前不应收到解析命令。

6. 最后点击节点查看 outputs。实验返回 package，其中 artifact_ref.artifact_id 是模拟制品 ID；解析返回 result，其中 source_artifact_id 对应前述制品，metadata.simulated=true。本轮结束后不自动开始下一轮。

## 只用终端测试

在同一命令末尾加 `--start-run`，脚本会使用相同 manual 执行端 ID 创建单次运行，随后仍按8次回车。终端输出本次 run_id 和最终状态接口 URL，可直接在浏览器打开查看。

加 `--start-run --auto` 可自动发送八个模拟阶段，快速检查链路。

## 测试失败路径

重新启动一次测试，在实验阶段的终端提示中输入 `f`，脚本上报 failed。实验节点应失败，解析不启动。输入 `q` 或 Ctrl+C 仅退出模拟执行端，不等于向调度器报告任务取消。

此工具验证正常链路及模拟失败；真实设备取消、文件制品可读性和真实解析由外部执行端按[精简协议](compact-executor-protocol.md)接入并验证。

## 查看服务和排错

- [API 健康](http://127.0.0.1:8002/health)：status=ok。
- [消息健康](http://127.0.0.1:8002/api/v1/messaging/health)：embedded.state=running、broker.status=online；正常结束时 outbox pending/publishing 为0。
- [API 文档](http://127.0.0.1:8002/docs)：可查看单次启动和运行状态接口。
- 服务日志：`$HOME/.local/share/smart_scheduler/services/compact-manual/api.log`。
- 模拟命令和稳定事件记录：`$HOME/.local/share/smart_scheduler/manual-compact-flow/`。

终端一直等待时，先核对页面两个 gateway ID 与上述 manual ID 是否一致。消息健康降级时查看本地 Kafka 是否在线。回执被隔离时检查 DLQ 和真实 command_id，不要复制旧示例中的固定身份和时间。

## 已验证的链路

2026-10-14 已执行真实 API → MySQL outbox → Kafka 命令 → 模拟执行端 → Kafka 回执 → MySQL 状态机的完整两节点验证。实验和解析各完成四个阶段，最终运行 completed，发送命令2条，pending/publishing/quarantined均为0。

## 重启测试服务

以下是原联调环境的重启示例，启动文件由本机单独配置。重启前先确认 api.pid 记录的测试 API 进程已退出，避免重复占用 8002 端口。

```bash
PYTHONPYCACHEPREFIX=$HOME/.local/share/smart_scheduler/cache/python \
MPLCONFIGDIR=$HOME/.local/share/smart_scheduler/cache/matplotlib \
/opt/anaconda3/envs/dev/bin/python \
$HOME/.local/share/smart_scheduler/services/compact-manual/start_api.py
```

该文件从现有本地配置读取数据库凭据，仅在进程内改用 smart_scheduler_kafka_test，不改写 .env，不自动建表，也不启动周期调度。
