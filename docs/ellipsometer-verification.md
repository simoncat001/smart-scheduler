# 椭偏仪测试验收记录

日期：2026-10-13。已实现两个节点的固定单次流程、Kafka 状态处理和前端入口。
真实仪器、真实解析算法以及实际 Kafka/MySQL 联调未执行。

## 验证结果

- 相关后端测试：335 passed，19.57秒。
- 最终全量后端：365 passed / 10 failed，126.76秒；十项均为已有 scheduler-feedback 失败。
- 前端单测：33 passed。
- 前端构建成功；保留原有 ECharts bundle-size warning。
- 椭偏仪浏览器回归通过：两个节点、显式启动、响应丢失后刷新及自定义网关重试、
  采集完成门控、结束后暂停、浅深主题及手机尺寸；所有 API 被 fixture 拦截。
- 原主页布局回归通过：精确边界、桌面/手机、主题、节点操作和数据展示。
- 独立审查发现的乱序开始时间问题已修复，回归测试在修复前失败、修复后通过。
- 补充非法消息类型隔离和并发同请求启动检查。并发检查仅为临时 SQLite 验证，
  不替代真实 MySQL/Kafka 故障测试。

完整全量输出：
`$HOME/.local/share/smart_scheduler/cache/ellipsometer-suite-final-verified.log`。

## 已有失败名称

这十项失败均来自 `backend/tests/test_scheduler_feedback.py`。

- test_recommendation_engine_suggests_higher_temperature_when_metric_below_target
- test_recommendation_api_and_patch_update_schedule
- test_tizrnbv_recommendation_prefers_sputter_calibration_when_eds_drifts
- test_tizrnbv_recommendation_uses_mat_model_first_batch_candidate
- test_tizrnbv_feedback_enriches_workflow_progress
- test_instrument_upload_service_auto_completes_round_when_all_data_ready
- test_instrument_upload_api_auto_completes_round
- test_edge_context_and_data_package_api
- test_data_package_ingest_reads_live_manage_db_payload
- test_build_run_view_refreshes_manage_db_snapshot

## 实现决策与边界

采集状态之后迟到的首次真实 started 回执仍记录时间，并取更早的执行期限，
不将状态降回 running。执行端时钟偏差可能更早进入 needs_attention，但不会
自动重复启动设备。重复回执、失败请求重试不能生成重复解析命令或运行。

原服务、环境文件、凭据和实际数据库未改动，也未触发设备。代码使用前须
升级测试后端并接入外部实验/解析执行端。新增5176仅是内存 API 隔离预览，
不连接 MySQL/Kafka，不代表真实端到端运行完成。

验收时工作区尚无 Git 仓库，开发记录保存在外部存储中。
