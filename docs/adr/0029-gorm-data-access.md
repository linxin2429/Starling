---
status: 已接受
date: 2026-11-09
decision-makers: 仓库所有者
---

# ADR-0029 PostgreSQL 数据访问改用 GORM（底层仍为 pgx 连接池），取代 sqlc + squirrel，迁移继续使用 goose SQL

## 背景与问题

ADR-0006 与设计文档 §7.8 规定 PostgreSQL 的数据访问为「pgx v5 + sqlc（含 vet）+ squirrel」：静态查询写在 `internal/data/queries/*.sql` 由 sqlc 生成代码，动态过滤用 squirrel 构造，`pkg/db` 以 `pgx.Tx` 为事务载体并实现 sqlc 的 `DBTX` 接口。P1 落地 iam T1（改动记录 0028）后，仓库所有者决定改用 GORM 作为统一的数据访问层：

- 后续 18 个服务的数据层以 CRUD、按条件过滤与分页为主，sqlc 需要为每个查询维护 SQL 文件、生成代码与 vet 规则，squirrel 再负责动态部分，同一仓储混用两套写法；
- GORM 在 Go 社区使用最广，团队熟悉度高，链式 API 可以统一静态与动态查询，模型结构体集中描述表与列的映射。

目前只有 iam 一个服务使用 `pkg/db`，切换成本最低。

**本 ADR 部分取代 ADR-0006**：只替换「落地约定」第 5 条中「sqlc vet 检查查询」与「确认方式」中「sqlc vet 检查查询」两处对 sqlc 的约定，以及设计文档 §2「数据」行的「sqlc（含 vet）+ squirrel」。ADR-0006 的其余决策（按服务分库、三类账号、RLS 与 `app.tenant_id`、goose 迁移、PgBouncer、分区等）不变，ADR-0006 仍为「已接受」。

问题：PostgreSQL 的数据访问层用什么实现，如何保持 RLS、事务重试、可观测性等既有保证？

## 决策驱动因素

- 安全不退化：RLS 租户上下文（`SET LOCAL app.tenant_id`）、平台模式、缺租户 fail closed、参数化查询必须保持。
- 事务语义不变：嵌套加入、40001 / 40P01 整体重试、outbox / inbox / 审计与业务数据同事务提交。
- 可观测性不退化：连接池 USE 指标、每条语句的 OTel span、事务指标。
- 迁移可控：RLS 策略、COMMENT、分区、`CONCURRENTLY` 建索引与 expand / contract 需要精确的 SQL。
- 开发效率与团队熟悉度；依赖维护状态与许可证。

## 备选方案

- GORM 全量改造：`pkg/db` 以 GORM 为事务载体（底层驱动仍是 pgx），数据层全部使用 GORM；迁移继续使用 goose SQL
- 只在数据层用 GORM 替换 sqlc / squirrel，`pkg/db` 保留 pgx 事务
- GORM 与 sqlc 共存（简单 CRUD 用 GORM，复杂查询用 sqlc）
- 维持 pgx + sqlc + squirrel

## 决策结果

选择：「GORM 全量改造」。另外两种 GORM 方案都会让 `pgx.Tx` 与 `database/sql` 的事务并存：同一业务事务内的语句必须走同一条连接，两套事务体系只能靠取出底层连接桥接，复杂且容易绕过租户上下文。全量改造后只有一个事务载体（`*gorm.DB`），RLS 与重试逻辑仍集中在 `pkg/db.InTx`。

落地约定：

1. **驱动与连接池**：`pkg/db.Open` 仍按 `Config` 创建 pgxpool（超时启动参数、`query_exec_mode`、pgx 追踪器、`iot_db_pool_*` 指标不变），再经 `stdlib.OpenDBFromPool` 得到 `*sql.DB`，由 `gorm.io/driver/postgres` 打开 `*gorm.DB`。GORM 配置固定为：`SkipDefaultTransaction`（事务只由 `InTx` 开启）、`QueryFields`（`SELECT` 显式列出列名，PG-38）、`DisableAutomaticPing`（连接按需建立）、单数表名、`TranslateError` 关闭（保留 `*pgconn.PgError`，由 `MapError` 映射）、日志丢弃（语句由 pgx 追踪器记录 span，避免 GORM 默认日志写标准输出）、`NowFunc` 取注入时钟的 UTC 时间、`CreateBatchSize` 1000（PG-41）。
2. **事务载体**：`DB.InTx` 用 `*gorm.DB` 开启事务并在事务内设置 `app.tenant_id` / `app.bypass_rls`，事务放入 ctx；嵌套、范围校验、隔离级别、重试与指标语义不变。数据层一律通过 `DB.Conn(ctx)` 取得已绑定 ctx 的 `*gorm.DB`（ctx 中有本库事务时返回事务句柄）；需要显式事务的组件（outbox、inbox、审计）用 `DB.Tx(ctx)` 取出 `*gorm.DB`。`pkg/db` 不再导出 sqlc 的 `Querier` 接口与 `Pool()`。
3. **模型**：数据层在 `internal/data` 中手写模型结构体，每个字段写明 `gorm:"column:…"`，实现 `TableName()`；`created_at` / `updated_at` 关闭 GORM 的自动时间（`autoCreateTime:false`、`autoUpdateTime:false`），时间由注入的时钟显式写入（GO-80）；软删除列使用 `*time.Time` 并在查询中显式过滤，不使用 `gorm.DeletedAt` 的隐式作用域。模型只是数据层的持久化表示，biz 不感知（depguard 禁止 biz 引用 `gorm.io`）。
4. **查询写法**：常规 CRUD 与过滤、排序、分页用链式 API（`Where`、`Order`、`Limit`、`Clauses(clause.Locking{…})`、`clause.Returning`）；写入用 `Select(列…).Create` 显式列出列名，更新用 `Updates(map[string]any{…})`（避免结构体零值被跳过）；`UPDATE … FROM unnest(…)`、`INSERT … ON CONFLICT` 等复杂语句可用 `Raw` / `Exec`，但只能使用 `?` 占位符传参。
5. **数组参数**：GORM 会把切片参数展开为 `(?, ?, …)`，适用于 `IN ?`；需要作为 PostgreSQL 数组传入（`= ANY(?)`、`unnest(?)`）时用 `db.Array(切片)` 包装。
6. **迁移**：继续使用 goose SQL 迁移与 `pkg/db.Migrator`（ADR-0006 第 5 条），禁止 GORM 的 `AutoMigrate` / `Migrator()`（forbidigo 拦截）。
7. **错误**：`MapError` 增加 `gorm.ErrRecordNotFound` 与 `sql.ErrNoRows` → NOT_FOUND、`database/sql` 连接类错误 → UNAVAILABLE；其余按 SQLSTATE 映射不变。
8. **工具链**：移除 sqlc 工具、`make sqlc` 与 `sqlc.yaml` / `queries/` / `sqlcgen/`；squirrel 不再使用。查询的 `SELECT *` 禁令由 `QueryFields` 与评审保证，查询正确性由 data 层集成测试覆盖（DoD 已要求）。
9. **单元测试替身**：新增 `pkg/db/dbtest`（基于 `database/sql/driver` 的脚本化假驱动），供 `pkg` 与各服务 data 层的单元测试使用；不引入 go-sqlmock（最近一次发布在 2024-01，不满足依赖维护要求）。

### 影响

**正面**

- 静态与动态查询统一为一种写法，不再维护 SQL 查询文件、生成代码与 sqlc 配置；新服务的数据层上手成本更低。
- RLS、重试、可观测性仍集中在 `pkg/db`，各服务无感知差异。

**负面**

- 失去 sqlc 的编译期 SQL 校验与生成类型：列名拼写、类型不匹配要到运行时才暴露。缓解：模型显式声明列名；data 层集成测试为 DoD 必备项，覆盖每个仓储方法；`make cover-diff` 合并集成测试覆盖率。
- GORM 的隐式行为（零值跳过、自动时间、软删除作用域、默认事务、切片展开）可能产生非预期 SQL。缓解：第 1、3、4、5 条固定配置与写法，并写入 `database-postgresql.md`。
- 经 `database/sql` 增加一层抽象，有少量性能开销；扫描不支持的类型（如 `inet` → `netip.Addr`）需要实现 `sql.Scanner` 的包装类型。缓解：热点写入路径（时序数据）不经 PostgreSQL；需要时由 data 层定义包装类型。
- 新增依赖 `gorm.io/gorm`（MIT）与 `gorm.io/driver/postgres`（MIT），二者均持续维护（最近发布分别为 2026-06、2026-09）。

### 确认方式

- `pkg/db` 单元测试（`dbtest` 假驱动）覆盖事务范围、嵌套、重试与错误映射；`pkg/db` 集成测试验证 RLS 隔离、平台模式、并发冲突重试、数组参数与 partman。
- `make lint`：depguard 禁止 biz 引用 `gorm.io`，forbidigo 禁止 `AutoMigrate` / `Migrator()`。
- iam data 层集成测试覆盖全部仓储方法。

### 复审条件

- GORM 停止维护或许可证变化。
- 压测显示 `database/sql` + GORM 的开销成为 PostgreSQL 访问路径的瓶颈。

## 各方案优缺点

### GORM 全量改造

- 好，因为只有一个事务载体，RLS、重试与同事务提交的保证集中在 `pkg/db`。
- 好，因为数据层只有一种写法。
- 差，因为失去编译期 SQL 校验，依赖集成测试。

### 只在数据层用 GORM，`pkg/db` 保留 pgx 事务

- 好，因为 `pkg/db` 改动小。
- 差，因为 `pgx.Tx` 与 GORM 的 `*sql.Tx` 无法共享，业务语句与 outbox 无法同事务提交，除非取出底层连接桥接。

### GORM 与 sqlc 共存

- 好，因为复杂查询保留编译期校验。
- 差，因为同样存在两套事务体系，并且两种写法并存，评审与规范成本更高。

### 维持 pgx + sqlc + squirrel

- 好，因为零迁移成本，编译期校验完整。
- 差，因为不符合仓库所有者的选型决定；静态、动态查询两套写法的维护成本随服务数量增长。
