# 调度业务数据迁移到 PostgreSQL

迁移程序复制当前后端 ORM 映射的业务表，包括流程版本、运行、节点、尝试、消息、数据包和资源记录。助手自己的会话与记忆表属于独立存储，可与调度表共用 PostgreSQL 数据库。

读取 MySQL 的迁移环境需额外安装 PyMySQL。在后端目录可执行 `python -m pip install 'PyMySQL>=1.1,<2.0'`。PostgreSQL 服务进程使用 psycopg。

1. 为目标数据库创建用户并授予建表及写入权限。先在本机助手配置页保存目标 PostgreSQL 连接。预检时，原业务连接取自 `SMART_CHEDULER_DATABASE_URL`。也可由部署环境分别注入 `SMART_CHEDULER_MIGRATION_SOURCE_URL` 和 `SMART_CHEDULER_MIGRATION_TARGET_URL`。命令行参数 `--source-env`、`--target-env` 接受环境变量名。
2. 使用装有后端依赖的 Python，在 `backend` 目录运行只读预检。确认输出中每张表的行数，并核对 `absent_source_tables` 和 `unmapped_source_tables`。前者是当前模型中有定义、原库中未创建的表，目标将建空表。后者须按业务用途单独处置。源业务表有未映射列时程序会中止。
3. 安排切换窗口，备份原库。暂停设备侧新派发，让在途业务按实际状态收敛，再停止所有写源数据库的 API、worker 和回调入口。保留 Kafka 原有 topic 与消费组。应用启动时如会自动写入、派发或回放，请在核验前保持这些活动暂停。
4. 使用下列命令迁移并复核。首次写入要求目标业务表为空。程序在单个目标事务内按依赖复制、校验并提交，在表锁保护下逐表比较行数和全列内容摘要。重复执行时，如果目标已有数据且逐表一致，返回 `already_verified`。部分已有数据、内容不同或约束失败时会中止。大记录或内存有限时可用 `--batch-size` 减少每批行数。
5. 逐表校验通过后，为所有服务进程设置 `SMART_CHEDULER_USE_CONFIGURED_POSTGRES=true` 并重启，使 API 和各 worker 同时使用配置页里的目标。在恢复派发前核对流程版本、近期执行和消息状态。切换后原 `SMART_CHEDULER_DATABASE_URL` 可以保留，用于复核旧库。若 PostgreSQL 尚未接收业务写入，取消切换标志并重启即可回到原库。如果 PostgreSQL 已产生新业务写入，需要先对账和回迁这些增量。

```sh
python -m app.migrate_postgres --dry-run
python -m app.migrate_postgres --apply
python -m app.migrate_postgres --dry-run
```

`ready_to_copy` 表示目标业务表为空，预检已生成源数据清单。`copied_and_verified` 表示写入及校验成功。`already_verified` 表示目标已有的业务数据与本轮源快照一致。预检与迁移均只读访问原库。生产环境应使用具有只读权限的来源账号，并保证源表采用支持一致快照的 InnoDB。
