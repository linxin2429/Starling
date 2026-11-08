# 0007 数据访问基础库：pkg/db、pkg/cache、pkg/pagination

| 项目 | 内容 |
|---|---|
| 编号 | 0007 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 0004 §3.5.1 B；设计文档 §3、§5.5；ADR-0006（PostgreSQL 按服务分库 + RLS）、ADR-0017（Valkey）；规范 database-postgresql.md、api-design.md §7、observability.md、testing.md |

## 一、计划

### 1.1 背景与目标

后续 19 个服务都要访问 PostgreSQL、Valkey，并实现 AIP-158 分页。若各服务各写一套，租户上下文、RLS、事务重试、错误翻译、指标与追踪会不一致，租户隔离也难以统一兜底。本次在 `pkg` 模块中交付三个基础库，作为各服务 `internal/data` 层的统一底座：

1. `pkg/db`：pgx v5 连接池、事务入口（租户上下文 / 平台模式 / 序列化冲突重试）、错误映射、RLS 策略 SQL 生成、goose 迁移器、月分区维护（partman）、连接池指标、OTel 追踪、健康检查。
2. `pkg/cache`：Valkey 客户端（go-redis v9 UniversalClient）与泛型进程内缓存 `Local[K, V]`。
3. `pkg/pagination`：page_size / skip / offset 规范化与 HMAC 签名的 page token。

### 1.2 范围

- **做**：
  - 上述三个包的完整实现、单元测试（覆盖率 ≥ 80%）。
  - `pkg/testutil`：集中定义测试镜像版本（postgres:17.11、valkey/valkey:8.1.11），提供基于 testcontainers 的 PostgreSQL / Valkey 启动辅助（`integration` 构建标签）。
  - 集成测试：序列化冲突重试、RLS 真实隔离（非 owner 角色）与平台模式 bypass、迁移、分区、唯一约束等错误映射、连接池指标与追踪、Valkey 读写与健康检查。
- **不做**：
  - 各服务的迁移文件、sqlc 配置与仓储实现（随各服务落地）。
  - 数据库、角色、默认权限的初始化（PG-04，属于 `iotctl`，见 0004 §3.5.1 G）。
  - outbox / inbox（属于 `pkg/mq`，0004 §3.5.1 D）；选主实现（`pkg/leader`），本次只提供 partman 的 leader 钩子。
  - 分区导出到 S3（PG-60 的「按需导出」），本次只提供删除前回调钩子。

### 1.3 方案要点

**pkg/db 组成**

```mermaid
flowchart LR
  cfg["Config<br/>DSN + 口令 + 池参数<br/>三类超时 / QueryExecMode"] --> open["Open"]
  open --> pool["pgxpool.Pool"]
  open --> tracer["OTel QueryTracer<br/>Query / Batch / CopyFrom / Connect"]
  open --> col["连接池指标<br/>iot_db_pool_*"]
  pool --> dbx["DB<br/>InTx / DBTX / Checker"]
  dbx --> tx["事务：WithTenant / AsPlatform<br/>40001 / 40P01 退避重试"]
  mig["Migrator<br/>goose v3 Provider + PostgresSessionLocker"] --> cli["cli.Spec.Migrate"]
  pm["Partman<br/>按月预建 / DETACH → DROP"] --> comp["维护组件（leader 钩子）"]
  err["MapError → errorx"]
  rls["RLS 策略 SQL 生成<br/>ENABLE + FORCE"]
```

- **连接**：`Config` 包含 DSN（不含口令）、`password`（经 `*_FILE` 注入）、池参数、`statement_timeout` / `lock_timeout` / `idle_in_transaction_session_timeout`（经 RuntimeParams 下发，置 0 表示不下发、沿用 `ALTER ROLE` 设置）、`application_name`、`query_exec_mode`（经 PgBouncer 且未开启 `max_prepared_statements` 时用 `simple_protocol`，PG-67）。
- **事务入口 `InTx`**：
  - 事务放入 ctx，DB 实现 sqlc 所需的 DBTX 接口（Exec / Query / QueryRow / CopyFrom / SendBatch），仓储在 ctx 中有事务时自动加入。嵌套调用加入外层事务，不单独重试。
  - 租户解析顺序：`db.WithTenant(ctx, id)` 显式指定 → `principal.From(ctx).TenantID`。事务开始后执行 `SELECT set_config('app.tenant_id', $1, true), set_config('app.bypass_rls', $2, true)`（PG-24）；未解析出租户时不设置，由 RLS fail closed。
  - `db.AsPlatform(ctx)`：平台模式，设置 `app.bypass_rls = on`。只有 `allow_platform = true` 的 DB（以 `<svc>_platform` 账号连接）才接受平台模式，否则返回 `PERMISSION_DENIED`。
  - 遇到 40001 / 40P01（包括提交时）按指数退避 + 抖动重试，次数与延迟可配置，等待使用注入的 `clock.Clock`。
- **RLS 策略 SQL 生成**：`EnableRLS(table, RLSOptions)` 生成 `ENABLE` + `FORCE` + 租户策略 `rls_<表>_tenant`（`current_setting('app.tenant_id')` 不带 missing_ok，fail closed，PG-23）。配置 `PlatformRole` 时额外生成只对该角色生效的 `rls_<表>_platform` 策略：`current_setting('app.bypass_rls', true) = 'on'`。这样平台账号即使没有 `BYPASSRLS` 属性，也必须显式进入平台模式才能跨租户；应用账号设置该变量无效。平台模式下若未指定租户，`app.tenant_id` 设为全零 UUID，避免租户策略求值报错。
- **MapError**：ErrNoRows → NotFound；23505 → AlreadyExists（metadata 带约束名）；23514 / 23502 / 22xxx → InvalidArgument；40001 / 40P01 → Aborted（CONFLICT）；57014、55P03 → DeadlineExceeded（TIMEOUT）；42501 → PermissionDenied；连接类（08xxx、53xxx、57P0x、网络错误、连接池关闭）→ Unavailable；其余 → Internal。
- **Migrator**：`goose.NewProvider` + `lock.NewPostgresSessionLocker`，迁移 FS 由服务 `embed` 传入；支持 `up / up-to / down / down-to / redo / reset / status / version`；生产模式拒绝 `down / down-to / redo / reset`（PG-50）；可附加 Go 迁移；`MigrateFunc` 直接返回 `cli.Spec.Migrate` 所需的函数。
- **partman**：按月 RANGE 分区 `<表>_pYYYYMM`（UTC 月初边界），预建当前月及未来 N 个月（默认 3，PG-59）；上界早于「当前时间 − 保留期」的分区先 `DETACH … CONCURRENTLY`（中断时 `FINALIZE`）再 `DROP`，删除前可回调；不建 DEFAULT 分区；可为新分区同步启用 RLS；指标 `iot_db_partman_*`（含未来分区数，用于 PG-59 告警）。维护组件实现 `app.Component`，按周期运行，可注入 leader 判断。
- **可观测性**：自写 `pgx.QueryTracer` 等追踪器（span 名优先取 sqlc 的 `-- name:`，否则取 SQL 动词；属性遵循 OTel 数据库语义约定；NotFound 等预期结果不标记为错误）；连接池指标通过自定义 Collector 在抓取时读取 `pgxpool.Stat`；事务提交 / 回滚 / 重试计数。

**pkg/cache**

- `Open` 按 `mode`（standalone / cluster / sentinel）构造 `redis.UniversalClient`，支持 ACL 用户名口令、Sentinel 口令、TLS（CA / 客户端证书，最低 TLS 1.2）；`redisotel` 追踪（不记录命令参数，防止泄露）；连接池指标 `iot_cache_pool_*`；`Checker()`。
- `Local[K, V]`：基于 otter v2（Apache-2.0，2026-10 仍有发布、未归档），容量上限 + 写后 TTL；`GetOrLoad` 由 otter 内置的去重加载实现 singleflight；NotFound 结果按独立的较短 TTL 负缓存；命中、未命中、加载、淘汰、条目数与命中率指标 `iot_cache_local_*`；时钟可注入。

**pkg/pagination**

- `NormalizePageSize`：0 → 20，> 500 → 500，负数 → INVALID_ARGUMENT；`skip` 取值 0～10000（API-52）。
- page token：`base64url(版本 ‖ JSON 载荷 ‖ HMAC-SHA256)`，载荷包含 offset 或 keyset、过滤条件哈希；支持密钥轮换（新密钥签名、新旧密钥都可验证）；过滤条件变化、篡改、版本未知时返回 INVALID_ARGUMENT，metadata 为 `field.page_token`（API-50）。

```mermaid
sequenceDiagram
  participant S as service 层
  participant P as pagination.Codec
  participant R as data 仓储
  S->>P: Resolve(page_size, page_token, skip, 过滤条件哈希)
  P-->>S: Position{PageSize, Offset 或 Keyset}
  S->>R: 查询 LIMIT PageSize+1
  R-->>S: 结果（多取 1 条判断是否还有下一页）
  S->>P: NextOffset / NextKeyset
  P-->>S: next_page_token（无更多数据时为空）
```

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无现有服务；后续服务的 data 层统一使用这三个包 |
| API / proto | 无 |
| 数据库 / 迁移 | 无现有迁移；约定迁移执行方式、RLS 策略形态、平台模式与分区命名 |
| 事件契约 | 无 |
| 配置 / 部署 | 新增配置结构 `db.Config`、`cache.Config`；经 PgBouncer 时需在 `track_extra_parameters` 中登记超时参数，或将超时置 0 改由 `ALTER ROLE` 设置 |
| 依赖 | `pkg/go.mod` 新增 pgx v5、goose v3、go-redis v9 + redisotel、otter v2、testcontainers-go（仅测试） |

### 1.5 风险与回滚

- **并行开发冲突**：其他 P0 任务也会修改 `pkg/go.mod` / `go.sum` / `CHANGELOG.md`，合并时按「取并集 → `GOWORK=off go mod tidy`」处理。
- **平台模式语义**：规范表格中 `<svc>_platform` 账号带 `BYPASSRLS`；本库的平台策略与之兼容（有 `BYPASSRLS` 时策略不参与判断），并提供更严格的「NOBYPASSRLS + 平台策略」用法。最终选哪种由仓库所有者确认，写入遗留问题。
- **回滚**：本次只新增包，无调用方，回滚即还原提交。

### 1.6 验证方式

- `make ci`（lint、docs-lint、`-race` 单测、覆盖率门禁、gitleaks）全绿，新增包单测覆盖率 ≥ 80%。
- `GOWORK=off go test -race -count=1 -tags integration ./db/... ./cache/...`（pkg 模块内）实际运行通过，容器使用 testcontainers 随机端口。
- `scripts/check-change-record.sh --staged`、commitlint 通过。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0007-pkg-data-access.md` | 本改动记录 |
| 新增 | `pkg/db/doc.go` | 包文档与典型用法 |
| 新增 | `pkg/db/config.go` | `Config`（DSN / 口令 / 池参数 / 三类超时 / ApplicationName / QueryExecMode / 事务重试 / AllowPlatform）、`DefaultConfig`、`Validate`（不回显 DSN，防止口令进日志） |
| 新增 | `pkg/db/db.go` | `Open`（惰性建连）、`DB`（实现 sqlc DBTX：`Querier`）、`Checker`、`Ping`、`(*DB).Tx`（按库取 ctx 中的事务，供 outbox 使用）、`TxFromContext`（只取最内层事务，注释提示多 DB 风险）、选项 `WithName` / `WithRegisterer` / `WithTracerProvider` / `WithClock` |
| 新增 | `pkg/db/tx.go` | `InTx`（缺租户返回 `ErrTenantRequired`、租户 / 平台模式设置、嵌套加入及选项强弱校验 `ErrNestedTxOptions`、跨 DB 事务并存、40001 / 40P01 指数退避重试、panic 回滚）、`WithTenant` / `TenantFrom` / `AsPlatform` / `IsPlatform`、`WithIsolation` / `ReadOnly` / `WithMaxRetries` / `TenantOptional`、`IsTenantRequired` / `IsNestedTxOptions` |
| 新增 | `pkg/db/errors.go` | `MapError`、`SQLState`、`IsRetryable`、`IsUniqueViolation`、SQLSTATE 常量 |
| 新增 | `pkg/db/rls.go` | `EnableRLS` / `DisableRLS`（ENABLE + FORCE + 租户策略 + 可选平台策略）、`ValidateIdentifier` |
| 新增 | `pkg/db/migrate.go` | `Migrator`（goose v3 Provider + `lock.NewPostgresSessionLocker`，禁用全局注册表）、`OpenMigrator` / `NewMigrator`、`DefaultMigrateConfig`、`MigrateFunc`（直接赋给 `cli.Spec.Migrate`）、生产模式拒绝回退 |
| 新增 | `pkg/db/partman.go` | `Partman`（按月预建、DETACH CONCURRENTLY / FINALIZE → 回调 → DROP、新分区同步 RLS、指标）、`Maintainer` 组件（leader 钩子）、`PartitionName` |
| 新增 | `pkg/db/metrics.go` | 事务指标 `iot_db_tx_total` / `iot_db_tx_duration_seconds` / `iot_db_tx_retries_total` / `iot_db_platform_tx_total`；连接池 Collector `iot_db_pool_*`（13 项）；`registerAll` 失败时注销已注册的部分（DB 与 Partman 共用） |
| 新增 | `pkg/db/tracer.go` | 自写 pgx Query / Batch / CopyFrom / Connect 追踪器（OTel 数据库语义约定，span 名取 sqlc 查询名或 SQL 动词，不记录参数值） |
| 新增 | `pkg/db/*_test.go`、`pkg/db/testdata/migrations/*.sql` | 单元测试（假连接池 / 假事务 / 假 goose Provider / 假系统目录）与集成测试（`db_integration_test.go`）及其迁移 |
| 新增 | `pkg/cache/doc.go`、`pkg/cache/valkey.go` | `Config`（standalone / cluster / sentinel、ACL、Sentinel 口令、TLS、池参数）、`Open`、`Client`（内嵌 UniversalClient）、`Checker`、`MapError` / `IsNil`、`iot_cache_pool_*` Collector、redisotel 追踪（不记录命令参数） |
| 新增 | `pkg/cache/local.go` | `Local[K, V]`（otter v2：容量 + 写后 TTL、`GetOrLoad` 去重加载并在注释中写明 ctx 语义、NotFound 负缓存、可注入时钟）与 `iot_cache_local_*` 指标（含命中率） |
| 新增 | `pkg/cache/*_test.go` | 单元测试与 Valkey 集成测试（`valkey_integration_test.go`） |
| 新增 | `pkg/pagination/pagination.go` | `NormalizePageSize`、`ValidateSkip`、`FilterHash`、`Codec`（HMAC-SHA256 签名、密钥轮换、`Resolve`（偏移超限时 metadata 按来源区分 `field.page_token` / `field.skip`）/ `NextOffset`（下一页超过 max_offset 时报错而不签发必被拒绝的令牌）/ `NextKeyset`）、`Position` / `Trim` |
| 新增 | `pkg/pagination/*_test.go` | 单元测试与 `FuzzDecode` |
| 新增 / 修改 | `pkg/testutil/images.go`、`postgres.go`、`valkey.go`、`doc.go` | 测试镜像版本常量；testcontainers 启动 PostgreSQL / Valkey，`NewDatabase` 建独立库与 migrator / app / platform 三类账号（`integration` 标签） |
| 修改 | `pkg/go.mod`、`pkg/go.sum`、`go.work.sum` | 新增依赖（见 2.5） |
| 修改 | `pkg/ratelimit/valkey_integration_test.go` | 合入 main 时适配统一后的 `testutil.Valkey` API（见 2.2 第 7 条） |
| 修改 | `README.md` | 「当前阶段」表格登记 0007 |
| 修改 | `CHANGELOG.md` | `[Unreleased]` 追加条目 |

### 2.2 与计划的偏差

1. **page token 校验失败的 reason**：0004 §3.5.1 B 写的是返回 `INVALID_PAGE_TOKEN`，但 `api-design.md` API-50 与 `error-codes.md` §4.1 规定 page_token 非法时使用公共 reason `INVALID_ARGUMENT` 并附 metadata `field.page_token`，且 ERR-02 要求 reason 必须在 proto 枚举中定义。按 AGENTS.md「规范 > 其他文档」的优先级，实现采用 `INVALID_ARGUMENT` + `field.page_token`（哨兵 `pagination.ErrInvalidPageToken`）。如确需独立 reason，应在 `CommonErrorReason` 中新增枚举并同步修订规范。
2. **平台模式的实现方式**：规范表格中 `<svc>_platform` 带 `BYPASSRLS`，0004 要求 `AsPlatform` 设置 `app.bypass_rls`。本库两者兼容：`EnableRLS` 可额外生成只授予平台角色的 `rls_<表>_platform` 策略，平台账号无需 `BYPASSRLS` 也能在 `AsPlatform` 下跨租户，且必须显式进入平台模式（纵深防御）；应用账号即使设置该变量也无效（集成测试已验证）。另增 `allow_platform` 配置，只有平台连接池接受平台模式。
3. **Open 不 ping**：计划未明确；实现为惰性建连，数据库可用性由 `Checker` 反映到 `/readyz`，避免启动顺序耦合。
4. **sqlc DBTX 接口命名为 `db.Querier`**：revive 不允许 `db.DBTX` 这种与包名重复的命名；sqlc 生成代码只要求方法集一致，不受影响。
5. **额外交付**：`Migrator` 支持附加 Go 迁移（集成测试用 `EnableRLS` 生成策略）；partman 为新分区同步启用 RLS（直接访问分区同样受租户隔离）、处理中断的 `DETACH … CONCURRENTLY`（FINALIZE）与已分离的残留分区；死锁（40P01）重试也做了集成测试；`pagination` 增加 fuzz 测试。

6. **代码审查后的修订**（覆盖 1.3「事务入口 InTx」中「未解析出租户时不设置，由 RLS fail closed」的方案）：
   - **缺租户显式报错**：原方案把缺租户交给 RLS 兜底，但同一缺陷在新连接上报 42704（映射为 INTERNAL），在复用连接上因之前事务的 `SET LOCAL` 已把占位变量留成空串而报 22P02（映射为 INVALID_ARGUMENT，对外 400，追踪也不标记 Error），会绕过 5xx 告警，消费者还可能把它当作不可重试错误丢弃消息。现在 `InTx` 默认要求租户，缺失时在开事务前返回 `ErrTenantRequired`（INTERNAL，不带 metadata，避免经 ErrorInfo 暴露内部信息，ERR-31）；只访问平台级表的事务用 `TenantOptional()` 豁免，此时 `app.tenant_id` 设为全零 UUID，租户表读取为空、写入被 WITH CHECK 拒绝（42501 → PERMISSION_DENIED），新连接与复用连接表现一致。代价是每个事务固定执行一次 `set_config`（原来无租户时不执行）。
   - **嵌套事务选项**：嵌套 `InTx` 仍加入外层事务，但内层要求的隔离级别高于外层、或要求只读而外层可写时返回 `ErrNestedTxOptions`（INTERNAL），不再静默忽略；内层的 `WithMaxRetries` 不生效、内层可写而外层只读时照常加入（写语句由数据库拒绝），均写入注释。
   - **按库取事务**：新增 `(*DB).Tx(ctx)`，outbox 等需要与业务数据同事务提交的组件必须用它（PG-43）；`TxFromContext` 保留，注释说明多 DB 并存时只返回最内层事务。
   - **指标注册原子化**：`DB.register` 与 `Partman.Register` 改用 `registerAll`，中途失败时注销已注册的 Collector，修正后可用同一名称重试。
   - **分页偏移上限**：`NextOffset` 在下一页偏移超过 max_offset 时返回 INVALID_ARGUMENT（metadata `field.page_token`），不再签发必然被 `Resolve` 拒绝的令牌；`Resolve` 拒绝时按来源区分 metadata：令牌自身超限为 `field.page_token`，加上 skip 后超限为 `field.skip`。
   - **本地缓存回源的 ctx 语义**：审查担心发起回源的调用方 ctx 取消会让同 key 的全部等待者失败。核实 otter v2.4.0 源码（`cache.loadOrJoin`、`call.failedForOwner`）后确认不成立：等待者只受自己 ctx 约束，发起者 ctx 结束导致回源失败时，ctx 仍有效的等待者会重新回源。因此不改实现（不使用 `context.WithoutCancel`，以免回源脱离调用方的取消与超时），只在 `GetOrLoad` 注释中写明语义，并新增 `TestLocalGetOrLoadOwnerCanceled` / `TestLocalGetOrLoadWaiterCanceled` 固化该行为。
   - **singleflight 测试屏障**：`TestLocalGetOrLoadSingleflight` 改为等 otter 统计到全部 8 个调用方都已未命中后再放行回源，确保断言 `loads == 1` 证明的是并发去重而不是回源完成后的普通命中。

7. **合入 main 时与 0011 的 `pkg/testutil` 冲突**：0011（authz / egress / ratelimit）已先合入 main，也新增了 `pkg/testutil/doc.go`（含 `ValkeyImage`）与 `valkey.go`（`StartValkey` 返回 URL + 清理函数、`NewValkeyClient`）。rebase 时做最小合并：镜像常量统一放在 `images.go`，`doc.go` 只保留包文档；`StartValkey` 采用本任务的 `*testutil.Valkey`（随机口令 requirepass），并新增 `(*Valkey).NewClient(tb)` 替代 `NewValkeyClient`；`pkg/ratelimit/valkey_integration_test.go` 改用新 API。`pkg/go.mod` 取依赖并集与较高版本（go-winio v0.6.3、logrus v1.10.2，`prometheus/client_model` 转为直接依赖）后执行 `make tidy`；CHANGELOG 保留双方条目。合并后 `make ci` 通过，`go test -race -tags integration ./db/... ./cache/... ./pagination/... ./ratelimit/...` 通过，integration 标签下 golangci-lint 0 告警。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make -C .worktree/pkg-data-access ci` | 通过：golangci-lint 0 告警（含 integration 标签文件）、buf / api-linter、archcheck、docs-lint、`-race -shuffle` 单测、覆盖率门禁、gitleaks 无泄露 |
| 覆盖率（单元测试） | `pkg/db` 98.5%、`pkg/cache` 97.5%、`pkg/pagination` 98.9%；`pkg/` 合计 96.18%（门禁 ≥ 80%） |
| `cd pkg && GOWORK=off go test -race -count=3 -tags integration ./db/` | 通过，连续 3 轮稳定（单轮约 22s）。覆盖：迁移全生命周期（up / version / status / down / down-to / redo / up-to / reset、生产拒绝回退、注释完整性、4 个实例并发 up）、`MigrateFunc`、RLS 隔离（app 非 owner 账号；跨租户读不到、写被 WITH CHECK 拒绝、更新 0 行；未设租户 fail closed；owner 在 FORCE 下同样受限）、平台模式 bypass（platform 账号跨租户读写；未进入平台模式仍隔离；app 账号请求平台模式被拒；误配置 allow_platform 的 app 账号仍看不到跨租户数据；app 自设 `app.bypass_rls` 无效）、simple_protocol 下的租户设置、SERIALIZABLE 写偏斜 40001 重试、死锁 40P01 重试、唯一约束 / CHECK / NotFound / 语句超时 / 数据异常映射、partman 预建 / 幂等 / 分区 RLS / 无 DEFAULT 分区 / 无分区数据被拒 / 过期分离删除、连接池指标、追踪 span、Checker |
| 审查修订后 `cd pkg && GOWORK=off go test -race -count=1 -tags integration ./db/ ./cache/` | 通过（db 约 22s）。新增 `TestTenantRequiredOnReusedConnection`：单连接连接池上先执行带租户事务使会话留下空串占位变量，再验证缺租户在新连接与复用连接上都返回 `ErrTenantRequired`（INTERNAL）、`TenantOptional` 下租户表读取为空、写入为 PERMISSION_DENIED；RLS 测试改为断言错误码 |
| 审查修订后 `go test -race -count=100 -run GetOrLoad ./cache/`、`go test -race -count=20 -run 'InTx\|Nested\|DBTx\|Register' ./db/` | 通过，新增的并发测试稳定 |
| `cd pkg && GOWORK=off go test -race -count=1 -tags integration ./cache/` | 通过：读写、`redis.Nil` 映射、连接池指标、追踪不含命令参数、按 key 前缀授权的 ACL 用户（越权 NOPERM）、错误口令时 Checker 失败 |
| `cd pkg/pagination && go test -fuzz=FuzzDecode -fuzztime=30s` | 约 116 万次执行，无失败 |
| `go-licenses check ./...`（pkg 模块） | 通过，无 forbidden / restricted 许可证 |
| `govulncheck` | 未完成：本机访问 vuln.go.dev 返回 EOF（网络问题），该检查不在 `make ci` 中，留待 CI |

### 2.4 遗留问题与后续事项

1. **平台账号属性待确认**：推荐 `<svc>_platform` 改为 `NOBYPASSRLS` + 平台策略（见 2.2 第 2 项），若所有者同意，需修订 `database-postgresql.md` PG-03 表格，并由 `iotctl`（0004 §3.5.1 G）按此建角色。
2. **PgBouncer 超时参数**：经 PgBouncer 时需在 `track_extra_parameters` 中登记 `statement_timeout`、`lock_timeout`、`idle_in_transaction_session_timeout`，或将三项置 0 改由 `ALTER ROLE` 设置；任务 A 的 compose / 后续 Helm 配置需落实。
3. **partman 的 leader**：`Maintainer` 已提供 `WithLeaderCheck` 钩子，`pkg/leader`（任务 D）完成后在服务装配中接入；分区归档到 S3 通过 `BeforeDrop` 回调由使用方实现。
4. **未分区的空白月份**：partman 只预建「当前月 + 未来 N 月」，若维护长期中断导致中间月份缺失，落在缺失月份的写入会被拒绝（23514）；依赖 `iot_db_partman_future_partitions < 2` 告警（规则随首个使用分区表的服务落地）。
5. **测试辅助代码**：`pkg/testutil` 为本任务新建，其他并行任务（消息、安全库）若也新增同名包，合并时需按文件合并。

### 2.5 新增依赖

| 依赖 | 版本 | 许可证 | 用途与理由 | 维护状态（2026-11-08 核实） |
|---|---|---|---|---|
| `github.com/jackc/pgx/v5` | v5.12.0 | MIT | PostgreSQL 驱动与连接池（ADR-0006 选型） | 2026-10-31 发布，仓库活跃，未归档 |
| `github.com/jackc/puddle/v2` | v2.2.3 | MIT | 原为 pgxpool 的间接依赖；`MapError` 识别 `ErrClosedPool` 需直接引用 | 2026-10-05 发布，未归档 |
| `github.com/pressly/goose/v3` | v3.29.0 | MIT | 迁移（Provider API + 会话级 advisory lock，PG-48） | 2026-10-11 发布，仓库活跃，未归档 |
| `github.com/redis/go-redis/v9` | v9.23.0 | BSD-2-Clause | Valkey 客户端（ADR-0017） | 2026-10-05 发布，仓库活跃，未归档 |
| `github.com/redis/go-redis/extra/redisotel/v9` | v9.23.0 | BSD-2-Clause | go-redis 官方 OTel 追踪插件 | 随 go-redis 同步发布 |
| `github.com/maypok86/otter/v2` | v2.4.0 | Apache-2.0 | 进程内缓存（W-TinyLFU、去重加载、统计；ADR-0017 指定），已按要求核实维护状态 | 2026-10-19 发布，最近提交 2026-11-04，未归档 |
| `github.com/testcontainers/testcontainers-go`（及 `modules/postgres`、`modules/valkey`） | v0.45.0 | MIT | 集成测试启动真实依赖（TEST-25），只在 `integration` 标签的测试代码中引用，不进入生产二进制 | 2026-11-05 发布，仓库活跃，未归档 |

pgx 的 OTel 追踪曾考虑 `github.com/exaring/otelpgx`（Apache-2.0，仍在维护），但自写追踪器只有约 200 行，可以按平台规范控制 span 命名（sqlc 查询名）、预期错误不标记为 Error、不记录参数值，因此不引入。
