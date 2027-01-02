# 0371 默认连接配置不下发 PgBouncer 不支持的超时启动参数

| 项目 | 内容 |
|---|---|
| 编号 | 0371 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [PostgreSQL 规范](standards/database-postgresql.md) PG-05、PG-42、PG-67，[0351](0351-open-issues.md) |

## 一、计划

### 1.1 背景与目标

`pkg/db.DefaultConfig` 原本默认设置 `StatementTimeout: 5s`、`LockTimeout: 2s`、`IdleInTxTimeout: 30s`，并在建连时通过 PostgreSQL 启动参数下发。生产环境按 PG-05 经 PgBouncer 事务池接入时，PgBouncer 默认拒绝未在 `track_extra_parameters` 中登记的启动参数，导致所有使用 `DefaultConfig` 的服务连接失败（`FATAL: unsupported startup parameter: lock_timeout (SQLSTATE 08P01)`）。同时，这也会把 `platform`、`pki_importer` 等角色的 `ALTER ROLE … SET` 超时（`60s/5s/60s`）覆盖为 `5s/2s/30s`。

目标是让运行时默认连接配置直接兼容 PgBouncer 事务池、沿用 PG-42 的账号级超时，并用真实的 PgBouncer 1.24.1 事务池集成测试回归保护。

### 1.2 范围

- 做：
  - 将 `pkg/db.DefaultConfig` 中的三类超时默认值置 `0`，建连时只下发 `application_name` 与显式配置的非零超时。
  - 更新 `pkg/db`、`services/device/conf` 单测和 `docs/standards/database-postgresql.md`（PG-67）。
  - 在 `pkg/testutil` 中引入测试容器镜像常量并支持附加 Docker 网络，在 `pkg/db` 新增真实 PgBouncer 事务池集成测试 `TestPgBouncerTransactionPool`。
  - 从 `docs/open-issues.md` §1.1 移除该已解决问题。
- 不做：
  - 不修改直连主库的 `DefaultMigrateConfig`（保持 `15m/5s/1m`）和查询池事务内 `set_config('statement_timeout', ?, true)`。
  - 不增加 `pooled` 开关，不改动 Helm / Compose 部署配置。

### 1.3 方案要点

- **默认置零而非新增 `pooled` 布尔项**：若增加 `pooled` 开关，要么需要所有外部 ConfigMap / Helm / iotctl 显式开启（漏配仍会在生产建连失败），要么会在直连场景静默忽略显式超时。`apps/iotctl/internal/pginit/init.go` 与 `deploy/postgres/initdb/10-iot-databases.sh`（及各初始化脚本）已按 PG-42 为全部运行账号（`app`、`ro`、`platform`、`migrator`、`pki_importer`、`rule_sink_*`、`data_writer_app`）配置了 `ALTER ROLE … SET` 超时。`DefaultConfig` 将三类超时置 `0` 后，经 PgBouncer 连接直接沿用账号级超时，同时修复了 `DBPlatform` / `pki_importer` 角色超时被默认值覆盖的问题；直连主库显式设置非零超时时照常下发。
- **测试镜像依赖**：新增 `pkg/testutil.PgBouncerImage = "edoburu/pgbouncer:v1.24.1-p1"`，仅用于 `//go:build integration` 集成测试。按 DEP-40 固定补丁标签；PgBouncer 上游为 ISC 许可证，镜像构建仓库 `edoburu/docker-pgbouncer` 为 MIT 许可证，均符合依赖管理规范许可范围。用于真实复现 PgBouncer 1.24.1 事务池（满足 PG-67 不低于 1.21 的要求）对未登记启动参数的拒绝行为，以及 `pool_mode = transaction`、`default_pool_size = 1` 下的 RLS 复用、`SET LOCAL` 隔离、管道化事务与 `QueryExecModeSimpleProtocol` 回退。
- **TLA+ 说明**：仅涉及数据库连接启动参数默认值调整与集成测试，不涉及状态机、并发协议或跨服务流程，不需要新建 TLA+ 模型。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 所有使用 `pkg/db.DefaultConfig` 的服务运行时连接不再下发三类超时启动参数，沿用 PG-42 账号级 `ALTER ROLE … SET`；`platform`/`pki_importer` 不再被降为 `5s/2s/30s` |
| API / proto | 无 |
| 数据库 / 迁移 | 直连迁移的 `DefaultMigrateConfig` 维持 `15m/5s/1m` 不变；无 schema 迁移 |
| 事件契约 | 无 |
| 配置 / 部署 | 配置字段不变；生产经 PgBouncer 事务池（无需配置 `track_extra_parameters`）可直接建连 |

### 1.5 风险与回滚

- **风险**：若某些未走 `iotctl pg init` 或初始化脚本的手工直连环境未配置角色级超时，运行时连接将回退到 PostgreSQL 实例默认值。所有正式与本地部署均已由初始化流程设置 `ALTER ROLE … SET`，必要时仍可在配置文件中显式指定非零超时。
- **回滚**：还原 `pkg/db/config.go` 默认值与对应测试即可回滚。

### 1.6 验证方式

- 修复前在未改动 `pkg/db/config.go` 上运行 `TestPgBouncerTransactionPool`，确认触发 `FATAL: unsupported startup parameter: lock_timeout`。
- 修复后执行 `pkg/db` 单测、`TestPgBouncerTransactionPool` 集成测试及 `services/device/conf` 单测，检查通过。
- 本次属于多修复批次的中间提交，按 `AGENTS.md` §2.4 约定在最终批次汇总轮次执行完整 `make test-integration` 与完整 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/db/pgbouncer_integration_test.go` | 真实 PgBouncer 1.24.1 事务池集成测试，覆盖默认建连、`ALTER ROLE` 超时继承、RLS 复用与 fail closed、`SET LOCAL` 与 `plan_cache_mode` 不泄漏、显式超时参数拒绝反向验证、无预备语句时 `QueryExecModeSimpleProtocol` 回退 |
| 新增 | `docs/0371-pgbouncer-startup-params.md` | 本次改动记录 |
| 修改 | `pkg/db/config.go` | `DefaultConfig` 将 `StatementTimeout`、`LockTimeout`、`IdleInTxTimeout` 默认置 `0`，更新注释说明 PG-05 / PG-42 |
| 修改 | `pkg/db/doc.go` | 更新包注释，说明默认仅下发 `application_name` 与显式配置的超时 |
| 修改 | `pkg/db/config_test.go` | 断言 `DefaultConfig` 仅下发 `application_name`，显式超时仍下发，`DefaultMigrateConfig` 保持三类超时 |
| 修改 | `pkg/db/db_integration_test.go` | `TestMain` 创建共享 Docker 网络供 Postgres 与 PgBouncer 互联，退出时清理网络 |
| 修改 | `pkg/testutil/images.go` | 新增 `PgBouncerImage = "edoburu/pgbouncer:v1.24.1-p1"` |
| 修改 | `pkg/testutil/postgres.go` | 新增 `StartPostgresWithOptions`，保留 `StartPostgres` 原签名 |
| 修改 | `services/device/conf/conf_test.go` | 更新默认超时断言为零值，并在 `TestDerivedPools` 中显式赋值以继续覆盖派生池透传 |
| 修改 | `apps/iotctl/internal/pginit/config.go`、`config_test.go` | `iotctl pg init` 直连主库且使用没有账号级超时的管理账号，由连接显式设置 5 秒、2 秒、30 秒，保持原来遇到锁冲突时的快速失败 |
| 修改 | `pkg/testutil/postgres.go`、`pkg/db/db_integration_test.go` | 测试库的账号按 PG-42 设置超时，死锁用例显式设置更长的锁超时 |
| 修改 | `services/scheduler/internal/data/due.go`、`docs/design/scheduler.md` | 读取到期定时器时在事务内把锁等待限制为 2 秒 |
| 修改 | `docs/standards/database-postgresql.md` | PG-67 补充 `pkg/db.DefaultConfig` 不下发三类启动参数与直连覆盖约定 |
| 修改 | `docs/open-issues.md` | 从 §1.1 移除已解决的 PgBouncer 启动参数问题 |

### 2.2 与计划的偏差

计划没有列出管理账号。`iotctl pg init` 也使用 `DefaultConfig`，默认值置 `0` 后会变成不限时，只剩一分钟的整体时限，因此改为显式设置，并在 `TestPGConfig` 中断言。去掉设置时该断言失败，实际值为三个 `0`。

最后一轮全仓集成中，scheduler 的 `TestDueWaitTimeout` 失败，查出两处遗漏：

- **测试库的账号没有设置超时。** `pkg/testutil` 只建账号，运行时连接不再下发超时后，全部集成用例的锁等待和语句都没有期限，与部署环境不符。`NewDatabase` 改为按 PG-42 设置四类账号，`TestPgBouncerTransactionPool` 不再自行设置。`TestInTxDeadlockRetry` 需要死锁检测先于锁超时触发，改为显式设置 30 秒。
- **到期扫描的锁等待超过了自身的时限。** 平台账号的 `lock_timeout` 由 2 秒变为 5 秒，长于 scheduler `ListDue` 每页的 3 秒时限，等不到锁时先由客户端取消，连接随之关闭，数据库没有报告锁超时。到期的定时器不会丢失，下一轮重新读取。`ListDue` 改为在事务内把锁等待设为 2 秒，与原有的规划器设置合并成一条语句，不增加往返。补上账号超时后用例仍然失败，加上这项设置后通过。

### 2.3 验证结果

- **修复前复现失败**（`AGENTS.md` §2.6）：在未修改 `pkg/db/config.go` 时运行 `TestPgBouncerTransactionPool` 连接真实 PgBouncer 1.24.1（`pool_mode=transaction`，未配置 `ignore_startup_parameters` / `track_extra_parameters`），`app.Ping(ctx)` 报错 `FATAL: unsupported startup parameter: lock_timeout (SQLSTATE 08P01)`。
- **独立审查**：由未参与实现的审查代理完成第 1 轮独立审查，结论 **APPROVED（0 阻断项）**。核对全部运行角色（`app`、`ro`、`platform`、`migrator`、`pki_importer`、`rule_sink_*`、`data_writer_app`）均配置 `ALTER ROLE … SET`、核对 `DefaultMigrateConfig` 与查询池行为一致，并独立跑通 `pkg/db` / `pkg/db/dbtest` / `pkg/testutil` 单元与集成测试、`services/device` `TestPoolsWiring`、10 个 `services/*/conf`、`apps/iotctl/internal/...`、`gofumpt`、`golangci-lint`、`testcheck`、`archcheck`、`make docs-lint`。
- **集成工作树定向验证**：
  - `(cd pkg && go test -race -count=1 ./db/...)`：PASS（`pkg/db` 1.057s、`pkg/db/dbtest` 1.012s）。
  - `(cd pkg && go test -v -tags=integration -race -count=1 -run TestPgBouncerTransactionPool ./db)`：PASS（7.14s，4/4 子用例通过：`rls_and_local_timeout`、`pipeline_and_read_row`、`explicit_startup_timeout_rejected`、`simple_protocol_without_prepared_statements`）。
  - `(cd services/device && go test -race -count=1 ./conf)`：PASS（1.079s）。
  - 提交钩子（`gofumpt`、`lint-staged`、`gitleaks`、`change-record`、`tla-staged`、`commit-message`）全部通过。

### 2.4 遗留问题与后续事项

本次属于多修复批次的中间提交，按 `AGENTS.md` §2.4 约定，完整无分片 `make test-integration` 与完整 `make ci` 留待本批次所有修复合入后的最后一轮统一执行。
