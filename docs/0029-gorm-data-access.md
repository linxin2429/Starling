# 0029 PostgreSQL 数据访问改用 GORM（pkg/db、outbox / inbox / 审计、iam 数据层）

| 项目 | 内容 |
|---|---|
| 编号 | 0029 |
| 日期 | 2026-11-09 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [ADR-0029](adr/0029-gorm-data-access.md)（部分取代 ADR-0006）；[database-postgresql.md](standards/database-postgresql.md)；[0028 iam T1](0028-iam-skeleton-schema-shared-ports.md) |

## 一、计划

### 1.1 背景与目标

仓库所有者决定把 PostgreSQL 的数据访问从「pgx v5 + sqlc + squirrel」改为 GORM（ADR-0029）。目前只有 iam 使用 `pkg/db`，在 iam T2 开工前完成切换成本最低。

目标：`pkg/db` 以 `*gorm.DB` 为事务载体（底层仍是 pgxpool），RLS、事务重试、可观测性语义不变；outbox / inbox / 审计改用 GORM 事务；iam 数据层全部改写为 GORM，移除 sqlc 与 squirrel；规范与设计文档同步修订。

### 1.2 范围

- **做**：
  - `pkg/db`：`Open` 在 pgxpool 之上打开 GORM；`Conn` / `Tx` / `TxFromContext` 返回 `*gorm.DB`；`InTx` 改用 GORM 事务（`sql.TxOptions`）；`MapError` 补充 GORM 与 `database/sql` 错误；`Array` 数组参数；`FromSQLDB`（基于已有 `*sql.DB` 构造，供测试替身）；`Partman` 改为基于 `*DB`；追踪器去掉 sqlc 查询名解析；删除 `Querier` 与 `Pool()`；单元测试改用新增的 `pkg/db/dbtest` 假驱动，集成测试改写。
  - `pkg/db/dbtest`：基于 `database/sql/driver` 的脚本化假驱动（按正则返回结果或错误、记录调用与事务）。
  - `pkg/mq/outbox`：`Writer.Add`、`Requeue` 与 `Relay` 改用 `*gorm.DB`；`pkg/mq/inbox.MarkTx`、`pkg/audit`（`EventWriter`、`Recorder.Record`）改用 `*gorm.DB`；对应单元 / 集成测试。
  - iam：`internal/data` 新增 GORM 模型，改写全部仓储（tenant / tenant_setting / role / role_permission / tenant_data_key / session / app / app_access_key / iam_user 的查询），`listing.go` 的过滤 / 排序 / 分页改为 GORM；删除 `queries/`、`sqlcgen/`、`sqlc.yaml`；装配（Relay、partman）与测试工具、集成测试随之调整；go.mod 移除 squirrel、引入 gorm。
  - 工具与门禁：Makefile 删除 `sqlc` 目标与工具，`tools` 模块移除 sqlc；`.golangci.yml` 在 biz 层 depguard 中禁止 `gorm.io`，forbidigo 禁止 `AutoMigrate` / `Migrator()`。
  - 文档：ADR-0029 与 ADR 索引；`database-postgresql.md`（查询写法、PG-38/39/47、§12.4 改为 GORM 约定）、`layering.md`、`go-coding.md`、`security.md`、`messaging-nats.md`、`testing.md`、`definition-of-done.md`、`git-workflow.md`、`standards/README.md`、设计文档 §2 / §7.8 / 目录说明、iam 设计文档中 sqlc 相关表述、`AGENTS.md`、`README.md`、`CONTRIBUTING.md`。
- **不做**：
  - 迁移方式（继续 goose SQL，不使用 AutoMigrate）、表结构与 RLS 策略；
  - `pkg/testutil` 的测试库准备代码（以超级用户建库建角色，仍直接用 pgx）；
  - 历史改动记录与 CHANGELOG 中对 sqlc 的描述（历史事实，不改写）。

### 1.3 方案要点

```mermaid
flowchart LR
  subgraph data["services/*/internal/data"]
    REPO["仓储<br/>d.db.Conn(ctx) → *gorm.DB"]
    OUT["outbox / audit / inbox<br/>d.db.Tx(ctx) → *gorm.DB"]
  end
  subgraph pkgdb["pkg/db"]
    INTX["InTx<br/>Begin(sql.TxOptions) · set_config · 重试"]
    GORM["*gorm.DB<br/>QueryFields · SkipDefaultTransaction"]
    STD["database/sql<br/>stdlib.OpenDBFromPool"]
    POOL["pgxpool<br/>追踪器 · 池指标 · 超时参数"]
  end
  REPO --> INTX
  OUT --> INTX
  INTX --> GORM --> STD --> POOL --> PG[("PostgreSQL / PgBouncer")]
```

- 事务放入 ctx 的结构不变（`txState` 链表），载体由 `pgx.Tx` 改为 `*gorm.DB`；`Conn(ctx)` 在有本库事务时返回事务句柄，否则返回根连接，均已绑定 ctx。
- 租户上下文仍由 `SELECT set_config('app.tenant_id', ?, true), set_config('app.bypass_rls', ?, true)` 在事务首条语句设置。
- 隔离级别常量改为 `sql.IsolationLevel`，`ReadOnly` 对应 `sql.TxOptions.ReadOnly`。
- 回滚：`database/sql` 在 ctx 取消时自动回滚事务，`sql.ErrTxDone` 视为已结束。
- Spike（`tmp/` 下的临时程序，已删除）已验证：GORM 经 `stdlib.OpenDBFromPool` 使用 pgxpool；隔离级别生效；`?` 占位符与 `set_config`；`pgtype.Array` 作为 `ANY(?)` 参数；`Model(&切片).Clauses(clause.Returning…).Updates` 回填；`ErrRecordNotFound`；`*pgconn.PgError` 原样透传；jsonb 与 `[]byte`。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam 数据层与装配；行为不变 |
| API / proto | 无 |
| 数据库 / 迁移 | 无（迁移文件不变） |
| 事件契约 | 无（outbox 写入的列与消息头不变） |
| 配置 / 部署 | 无（`db.Config` 不变） |
| 依赖 | 新增 `gorm.io/gorm` v1.31.2（MIT）、`gorm.io/driver/postgres` v1.6.3（MIT，依赖 pgx v5）；iam 移除 `github.com/Masterminds/squirrel`；tools 移除 sqlc |
| 公共库 API | `pkg/db`、`pkg/mq/outbox`、`pkg/mq/inbox`、`pkg/audit` 的事务参数类型由 `pgx.Tx` 改为 `*gorm.DB`（只有 iam 使用） |

### 1.5 风险与回滚

- 风险：GORM 隐式行为（零值跳过、自动时间、切片展开）产生非预期 SQL。应对：固定 GORM 配置与写法（ADR-0029 落地约定），iam 每个仓储方法有集成测试。
- 风险：`database/sql` 扫描不支持 pgx 专有类型。应对：当前查询只涉及 uuid / text / int / bool / timestamptz / jsonb / bytea，集成测试覆盖。
- 回滚：单个提交，`git revert` 即可恢复 sqlc 方案。

### 1.6 验证方式

- `make lint`、`make docs-lint`、`make test`（含 `pkg/db/dbtest` 与 pkg 覆盖率门禁）、`make test-integration`（pkg/db、outbox、inbox、iam data / server）、`make cover-diff`，最终 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/adr/0029-gorm-data-access.md` | ADR-0029（已接受，部分取代 ADR-0006 中 sqlc vet / squirrel 相关约定） |
| 新增 | `pkg/db/dbtest/dbtest.go`、`dbtest_test.go` | 脚本化假驱动（`database/sql/driver`）：按正则返回行 / 影响行数 / 错误，队列式注入开启 / 提交 / 回滚错误，记录语句、参数与所属事务 |
| 新增 | `pkg/db/helpers_test.go` | 单测公共辅助（假驱动构造 DB、`pgErr`），取代 `fakes_test.go` |
| 新增 | `services/iam/internal/data/models.go` | GORM 模型：tenant、tenant_setting、tenant_data_key、role、role_permission；session / app / app_access_key / iam_user 的部分投影；`returning` 辅助 |
| 新增 | `services/iam/internal/data/repo_unit_test.go` | 假驱动覆盖各仓储的驱动错误翻译、行数校验与非法行 |
| 修改 | `pkg/db/db.go` | `Open` 在 pgxpool 上经 `stdlib.OpenDBFromPool` 打开 GORM（平台约定配置）；`Conn` / `Tx` / `TxFromContext` 返回 `*gorm.DB`；新增 `Gorm`、`FromSQLDB`、`Array`；删除 `Querier`、`Exec` 等 pgx 方法与 `Pool` |
| 修改 | `pkg/db/tx.go` | 事务载体改为 `*gorm.DB`，隔离级别为 `sql.IsolationLevel`；`set_config` 用 `?` 占位符；ctx 取消后的 `sql.ErrTxDone` 处理 |
| 修改 | `pkg/db/errors.go` | `gorm.ErrRecordNotFound`、`sql.ErrNoRows` → NOT_FOUND；`driver.ErrBadConn`、`sql.ErrConnDone` → UNAVAILABLE |
| 修改 | `pkg/db/partman.go` | 基于 `*DB`（`Conn(ctx)`），目录查询改为 `?` 占位符与 `CAST(? AS regclass)` |
| 修改 | `pkg/db/tracer.go`、`metrics.go`、`doc.go` | 去掉 sqlc 查询名解析（span 名取 SQL 动词）；无连接池时不注册池指标；包文档 |
| 修改 | `pkg/db/*_test.go`、`db_integration_test.go` | 单测改用 `dbtest`；集成测试改用 GORM API，新增模型写入、`ANY(db.Array)`、空数组、`UPDATE … RETURNING`、`QueryFields` 显式列名的用例 |
| 修改 | `pkg/mq/outbox/{outbox,store,relay}.go` 与测试 | `Writer.Add`、`Requeue`、`NewRelay` 改用 `*gorm.DB`；数组参数经 `db.Array` |
| 修改 | `pkg/mq/inbox/inbox.go` 与测试、`pkg/audit/audit.go` 与测试 | `MarkTx`、`EventWriter.Add`、`Recorder.Record` 改用 `*gorm.DB` |
| 修改 | `services/iam/internal/data/{data,catalog_sync,dek,listing,policy_read,revoker,tenant_read,versions}.go` | 全部仓储改写为 GORM；`listing.go` 的过滤 / 排序 / 分页改为作用于 `*gorm.DB` |
| 修改 | `services/iam/internal/data/{listing_test,data_integration_test}.go`、`internal/testutil/testutil.go`、`server/{components.go,server_integration_test.go}` | 测试与装配随 API 调整；新增内置角色仓储集成测试 |
| 修改 | `test/e2e/smoke_test.go` | 冒烟查询改用 `Conn(ctx).Raw` |
| 修改 | `pkg/go.mod`、`services/iam/go.mod`、`apps/iotctl/go.mod`、`test/go.mod`（及 go.sum、`go.work.sum`） | 引入 gorm / driver-postgres；iam 移除 squirrel |
| 修改 | `tools/go.mod`、`tools/go.sum`、`Makefile` | 移除 sqlc 工具与 `make sqlc`，`make generate` 只含 proto 与 go generate |
| 修改 | `.golangci.yml` | depguard：biz 禁止 `gorm.io`、`database/sql`；forbidigo：禁止 `gorm.DB.AutoMigrate` / `Migrator` |
| 删除 | `pkg/db/fakes_test.go` | pgx 假实现，由 `dbtest` 取代 |
| 删除 | `services/iam/internal/data/{sqlc.yaml,queries/,sqlcgen/}` | sqlc 配置、查询与生成代码 |

#### 2.1.1 文档

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0029-gorm-data-access.md` | 本改动记录 |
| 修改 | `docs/adr/README.md` | 登记 ADR-0029（部分取代 ADR-0006），下一个可用编号 0030 |
| 修改 | `docs/standards/database-postgresql.md` | 门禁表；PG-25/38/39/41/42/45/46/47/57 改为 GORM 写法；新增 PG-71～PG-76（模型、写法、`Raw` / `Exec` 占位符与命名参数、数组参数、data 层测试、禁止自动迁移）；§12.4 改为「GORM 模型与查询约定」；§13 评审清单 |
| 修改 | `docs/standards/{layering,go-coding,security,messaging-nats,error-codes,testing,README,dependency-management,git-workflow,definition-of-done}.md` | 目录结构、示例代码、依赖禁令、测试替身（TEST-20 `dbtest`）、工具与生成代码清单中去掉 sqlc / squirrel |
| 修改 | `docs/architecture/platform-design.md` | §2「数据」行、data / biz 目录说明、§7.5 查询与迁移要点 |
| 修改 | `docs/design/iam.md` | 组件图与组件表、D14、目录结构与查询约定、T1 文件归属；T2～T7 改动记录编号顺延为 0030～0035，各任务的 `queries/*.sql` 改为 `models_<领域>.go`；Q10 |
| 修改 | `docs/templates/design-doc.md` | biz 不依赖 GORM、data 行改为 GORM 模型 |
| 修改 | `AGENTS.md`、`README.md`、`CONTRIBUTING.md` | `make generate` 不再含 sqlc；工具清单；biz 禁止引用 GORM 与 `database/sql` |

### 2.2 与计划的偏差

- 新增 `(*DB).Gorm()`：outbox Relay 需要不加入 ctx 事务、自行开启短事务的根连接（原先使用 `Pool()`）。
- 实施中发现并写入规范的 GORM / pgx 细节：
  - 没有维度的 `pgtype.Array` 会被 pgx 编码为 `NULL`（`Requeue` 不带 ID 时因此放回 0 条），`db.Array` 始终给出维度，并补充集成断言；
  - GORM 的命名参数只在空格、逗号、右括号、引号、分号、换行处结束，`@x::regclass` 会被整体当作参数名，改用 `CAST(? AS regclass)`；
  - 空的 `clause.Returning{}` 生成 `RETURNING *`，因此统一经 `returning(列…)` 显式列出列名。
- 规范修订比计划更广：除 PG-38/39/47 与 §12.4 外，还修订了 PG-25/41/42/45/46/57，并新增 PG-71～PG-76，把实施中确认的 GORM 写法固定为规则；`AGENTS.md` §5 与设计文档模板同步了 biz 层的依赖禁令。
- iam 设计文档第 19 节的任务编号因本记录占用 0029 顺延一位（T2～T7 = 0030～0035）。
- 依赖：gorm 间接引入 `github.com/jinzhu/inflection` v1.0.0（MIT）与 `github.com/jinzhu/now` v1.1.5（MIT），二者长期稳定未更新，是 GORM 的固定依赖；`go-sqlmock` 因维护状态未引入（改为自研 `dbtest`）。

### 2.3 验证结果

- `make lint`：0 issues（golangci-lint 逐模块、buf lint、archcheck、actionlint、lint-tidy）；forbidigo 规则用临时探针文件验证可拦截 `AutoMigrate` / `Migrator()`（探针已删除）。
- `make test`：全部通过；`make cover-check`：pkg 96.24%、iam biz 94.75%；`pkg/db` 97.6%、`pkg/db/dbtest` 99.1%、`pkg/mq/outbox` 98.9%、`pkg/mq/inbox` 100%、`pkg/audit` 97.5%。
- `make test-integration`：全部通过（`pkg/db`：RLS 隔离、平台模式、simple protocol、40001 / 40P01 重试、partman 多语句 DDL、追踪与指标、GORM 模型与数组参数；outbox / inbox；iam data 与 server）。
- `make cover-diff`：变更行覆盖率 97.93%（473/483）。
- `make docs-lint`：markdownlint 0 问题、Mermaid 全部渲染通过、改动记录与 ADR 命名检查通过。
- `make ci`：通过（退出码 0；含 lint、docs-lint、`-race` 单测、覆盖率门禁、变更行覆盖率 97.93%、gitleaks 无泄露）。

### 2.4 遗留问题与后续事项

- iam T2～T7 的任务编号顺延一位（T2 = 0030 … T7 = 0035），各任务按本次的模型与查询约定（`database-postgresql.md`）编写数据层，新表的模型放在各自领域文件或 `models.go`。
- 失去 sqlc 的编译期 SQL 校验后，数据层集成测试是查询正确性的唯一保障：评审时确认每个新增仓储方法都有集成用例。
