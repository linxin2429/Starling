# PostgreSQL 数据库规范

本规范约束平台对 PostgreSQL 的全部使用方式，适用于各服务的 `internal/data` 层、`pkg/db`、迁移脚本以及数据库相关的运维脚本。

- 上位约定：[AGENTS.md](../../AGENTS.md) §6；与本规范冲突时以 AGENTS.md 为准。
- 相关决策：[ADR-0006 PostgreSQL 按服务分库并启用 RLS](../adr/0006-postgresql-per-service-with-rls.md)、[ADR-0010 UUIDv7 标识符](../adr/0010-uuidv7-identifiers.md)、[ADR-0008 存储提交点与幂等](../adr/0008-storage-commit-points-and-idempotency.md)。
- 设计依据：[总体设计](../architecture/platform-design.md) §3、§5.5、§5.10、§5.11、§7.5、§9。
- 相关规范：[分层规范](layering.md)、[错误码规范](error-codes.md)、[安全规范](security.md)、[配置规范](configuration.md)、[NATS 消息规范](messaging-nats.md)（outbox / inbox）、[测试规范](testing.md)。

## 1. 约定与门禁

- **必须** / **禁止**：违反即阻断合并；**推荐**：默认遵守，偏离时在改动记录中写明理由。
- 每条规则带编号 `PG-NN`，评审意见直接引用编号（例如「违反 PG-38」）。编号只增不改，废弃的规则保留编号并标注「已废弃」。
- 本文中 `pkg/db` 的函数名与签名均为示意，以其 godoc 为准。

| 检查项 | 工具 / 门禁 | 当前状态 |
|---|---|---|
| SQL 拼接与注入风险 | gosec G201 / G202（`make lint`） | 已启用 |
| 结果集关闭、`rows.Err()` 检查 | sqlclosecheck、rowserrcheck（`make lint`） | 已启用 |
| 禁止 `SELECT *` / `RETURNING *` | sqlc vet 自定义规则（第 12 节 `sqlc.yaml` 示例） | 本地可在 `sqlc.yaml` 所在目录执行 `sqlc vet`（`make tools` 已提供 sqlc）；CI 接入待 CI 改动记录 |
| sqlc 生成代码与查询一致 | `make sqlc` 后工作区无 diff（生成代码漂移检查） | CI 规划 |
| 迁移安全（锁表、重写、改名、删列） | squawk | CI 规划，工具版本在 CI 改动记录中固定 |
| COMMENT 齐全、RLS 生效 | 集成测试：迁移后执行注释检查 SQL、跨租户隔离用例（`make test-integration`） | 随各服务落地 |
| 命名、必备列、分区、账号权限 | 代码评审（[评审清单](code-review-checklist.md)） | 已执行 |

## 2. 部署与隔离

- **PG-01 必须**：每个服务使用独立的 database（命名 `iot_<svc>`，如 `iot_device`）和独立的数据库账号；一个 database 只被一个服务读写。
- **PG-02 禁止**：跨 database 访问（`dblink`、`postgres_fdw`、共享账号）以及直连其他服务的数据库。需要其他服务的数据时，通过 gRPC 生成客户端调用，或订阅领域事件维护本地读模型（见 [分层规范](layering.md)）。
- **PG-03 必须**：账号按用途分离、最小权限，见下表。
- **PG-04 必须**：database、角色、默认权限（`ALTER DEFAULT PRIVILEGES`）由 `iotctl` 初始化；凭据经 Secret 文件注入（`*_FILE` 约定，见 [配置规范](configuration.md)）。禁止在代码、迁移文件、配置默认值中出现口令。
- **PG-05 必须**：运行时连接经 PgBouncer（事务池模式）；迁移直连 PostgreSQL 主库（goose 使用会话级 advisory lock，见 PG-49）。两者使用不同的连接配置与凭据。
- **PG-06 推荐**：可以容忍复制延迟的只读查询（列表、统计）走只读副本（CloudNativePG 的 `-ro` 服务）；写后立即读、带 etag 校验的读取必须走主库。
- **PG-07 禁止**：在 PostgreSQL 中存储设备时序数据（属性、事件、上下线、指令流水走 TDengine，见 [TDengine 规范](database-tdengine.md)）；禁止存放大对象，超过 1MB 的文件、导出结果放 S3，表中只存 object key。

| 账号 | 属性 | 权限 | 使用方 |
|---|---|---|---|
| `<svc>_migrator` | 全部对象的 owner，`NOBYPASSRLS` | DDL | 仅 `<svc> migrate` 子命令（K8s Job / Helm hook） |
| `<svc>_app` | 非 owner，`NOBYPASSRLS` | 业务表 `SELECT`、`INSERT`、`UPDATE`、`DELETE` | 服务运行时 |
| `<svc>_platform` | `BYPASSRLS` | 指定表的 DML | 设计文档登记过的跨租户平台任务：巡检、数据回填、计量汇总、租户注销清理 |
| `<svc>_ro`（可选） | 非 owner，`NOBYPASSRLS` | `SELECT` | 排障、报表；同样受 RLS 约束 |

## 3. 命名

- **PG-08 必须**：标识符一律小写 snake_case，不加双引号；长度不超过 63 字节（超出部分会被 PostgreSQL 静默截断）。
- **PG-09 必须**：表名用单数名词，按「领域_实体」组织（`device`、`device_group`、`product_tsl_version`）；避开 SQL 保留字，`user`、`order`、`group` 这类词改为 `iam_user`、`work_order`、`device_group`。
- **PG-10 必须**：主键、唯一索引、普通索引、检查约束、RLS 策略全部显式命名（见下表），禁止依赖自动生成的名字。
- **PG-11 推荐**：用列名后缀表达语义：时间 `_at`、日期 `_date`、时长 `_ms` / `_seconds`、计数 `_count`、引用 `<实体>_id`；布尔列用 `is_` / `has_` 前缀。同一概念全库使用同一列名（租户一律 `tenant_id`）。

| 对象 | 规则 | 示例 |
|---|---|---|
| database | `iot_<svc>` | `iot_device` |
| 表 | 单数名词 | `device`、`device_group_member` |
| 主键约束 | `pk_<表>` | `pk_device` |
| 唯一索引 | `uk_<表>_<列>[_<列>…]` | `uk_device_product_id_name` |
| 普通索引 | `idx_<表>_<列>[_<列>…]` | `idx_device_tenant_id_status` |
| 检查约束 | `ck_<表>_<列>` | `ck_device_status` |
| RLS 策略 | `rls_<表>_tenant` | `rls_device_tenant` |
| 月分区 | `<表>_pYYYYMM` | `audit_log_p202611` |
| 迁移文件 | `YYYYMMDDHHMMSS_<desc>.sql`，desc 为英文 snake_case | `20261107120000_create_device.sql` |

## 4. 表结构与字段类型

- **PG-12 必须**：每张业务表包含下表全部必备列；`deleted_at`、`revision` 按需增加。平台级表（PG-27）不属于任何租户，不含 `tenant_id` 列，其余必备列照常保留。

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `id` | `uuid` | `NOT NULL`，主键 | UUIDv7，由应用经 `pkg/idgen` 生成 |
| `tenant_id` | `uuid` | `NOT NULL` | 所属租户；RLS 策略与索引前缀 |
| `created_at` | `timestamptz` | `NOT NULL DEFAULT now()` | 创建时间（UTC） |
| `updated_at` | `timestamptz` | `NOT NULL DEFAULT now()` | 最后修改时间（UTC） |
| `created_by` | `text` | `NOT NULL` | 创建主体，如 `user:<uuid>`、`app:<uuid>`、`system:<svc>` |
| `updated_by` | `text` | `NOT NULL` | 最后修改主体，格式同上 |
| `deleted_at` | `timestamptz` | 可空 | 软删除时间（按需） |
| `revision` | `bigint` | `NOT NULL DEFAULT 1` | 乐观锁版本号（按需），每次更新加 1；API 的 etag 由它编码生成（见 [API 设计规范](api-design.md)） |

- **PG-13 必须**：`id` 由应用生成 UUIDv7 后写入。禁止 `serial` / `identity` 自增主键，禁止用 `gen_random_uuid()` 作默认值（它生成 v4，破坏索引局部性）。PostgreSQL 17 没有内置的 v7 生成函数（`uuidv7()` 自 18 起提供），升级前不得依赖。
- **PG-14 必须**：`created_at` / `updated_at` 的写入值取自 `pkg/clock`（测试可控），列默认值 `now()` 只作兜底；每条 UPDATE 显式设置 `updated_at`、`updated_by`。禁止用触发器维护。
- **PG-15 必须**：`created_by` / `updated_by` 取自 context 中的认证主体（`pkg/principal`，格式化为 `<类型>:<ID>`，如 `user:<用户 ID>`、`app:<应用 ID>`、`system:<svc>`；应用主体取应用的 UUID 而不是 AK，服务主体一律为 `system:<服务名>`），禁止取自客户端请求体。
- **PG-16 必须**：字段类型按下列约定选择：
  - 时间一律 `timestamptz`（存 UTC），禁止 `timestamp without time zone`；
  - 文本用 `text` 加 `CHECK (char_length(col) <= N)`，不用 `varchar(n)` / `char(n)`；
  - 计数、序号用 `bigint`；金额用 `numeric(19,4)`，Go 侧使用十进制类型，禁止 `real`、`double precision`、`money` 和 `float64` 表示金额；
  - 状态与枚举用 `text` 加 `CHECK` 约束，取值为小写 snake_case 短名（如 `online`）；禁止 PostgreSQL `ENUM` 类型（取值无法删除，变更需要改类型）；
  - IP 用 `inet`，网段用 `cidr`，二进制用 `bytea`；
  - 列默认 `NOT NULL`；允许为空的列必须在 COMMENT 中写明空值的含义。
- **PG-17 必须**：JSON 数据只用 `jsonb`（不用 `json`），且只存放「结构由上层 schema 管理、不参与关联和唯一约束」的数据，如物模型定义快照、规则 DSL、扩展属性。需要过滤、排序、唯一约束的字段必须建成普通列；对 jsonb 内的键做查询时必须有表达式索引或 `GIN (col jsonb_path_ops)` 索引；写入前由应用校验结构与大小（单值推荐不超过 64KB）。
- **PG-18 禁止**：物理外键（`REFERENCES`）与级联（`ON DELETE CASCADE` 等）。引用关系用逻辑外键列 `<实体>_id uuid NOT NULL` 加索引表达；一致性由应用在同一事务内保证，并由 scheduler 驱动的巡检任务发现孤儿记录、输出指标并告警。
- **PG-19 必须**：每张表、每个列都写中文 `COMMENT`，说明含义、单位、取值范围、可空原因；新增表或列与其 `COMMENT` 写在同一个迁移文件中。
- **PG-20 禁止**：用触发器、存储过程、`RULE` 承载业务逻辑。
- **PG-21 必须**：基础设施表例外清单固定为 `goose_db_version`（goose 维护）、`mq_outbox`、`mq_inbox`（`pkg/mq` 维护，见 [NATS 消息规范](messaging-nats.md)）。它们不受 PG-12、PG-22 约束，结构以对应组件为准；`mq_*` 表仍须写 COMMENT。新增例外须经 ADR。

## 5. 多租户与 RLS

RLS 是租户隔离的**兜底**：应用层仍然显式按 `tenant_id` 过滤，RLS 保证即使应用漏写条件也读不到、写不进其他租户的数据。

- **PG-22 必须**：带 `tenant_id` 的表一律同时执行 `ENABLE` 和 `FORCE ROW LEVEL SECURITY`，并创建租户策略。`FORCE` 使表 owner（迁移账号）同样受策略约束。

```sql
ALTER TABLE device ENABLE ROW LEVEL SECURITY;
ALTER TABLE device FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_tenant ON device
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);
```

- **PG-23 必须**：策略使用不带 `missing_ok` 参数的 `current_setting('app.tenant_id')`。未设置租户时查询直接报错，空串转换为 uuid 时同样报错，即 fail closed。禁止写成 `current_setting('app.tenant_id', true)` 或对空值放行的条件。
- **PG-24 必须**：租户上下文只由 `pkg/db` 在事务内设置，语句为 `SELECT set_config('app.tenant_id', $1, true)`（第三个参数 `true` 等价于 `SET LOCAL`，且可以绑定参数；`SET` 语句不能绑定参数，禁止拼接）。租户取自 context 中的认证主体，禁止取自请求参数。
- **PG-25 必须**：租户表的所有读写（包括只读查询）都在 `pkg/db` 提供的事务入口内执行；禁止绕过事务直接用连接池对租户表执行语句。biz 只通过自己定义的 `Transactor` 接口声明事务边界（见 [分层规范](layering.md)）。
- **PG-26 必须**：查询仍然显式带 `tenant_id = $1` 条件：既让索引生效，也让意图可审查。
- **PG-27 必须**：平台级表（如 iam 的 `tenant`、全局字典、标准品类模板）不启用 RLS、不含 `tenant_id` 列（PG-12），须在表 COMMENT 中注明「平台级」，清单写入服务设计文档并经评审；只允许平台级接口写入。
- **PG-28 必须**：跨租户访问只能由 `<svc>_platform` 账号执行，且只限设计文档登记过的平台任务；代码中通过 `pkg/db` 的平台模式显式获取连接；每次执行写业务审计（执行主体、时间、范围、结果）。
- **PG-29 必须**：每张租户表至少有一条集成测试验证隔离：以 `<svc>_app` 身份在租户 A 的上下文中读写不到租户 B 的数据；未设置租户时语句报错（见 [测试规范](testing.md)）。
- **PG-30 必须**：对象级权限（BOLA）与数据范围（本部门、本人等）在 biz 层校验，RLS 不能替代它（见 [安全规范](security.md)）。

```mermaid
sequenceDiagram
  participant B as biz 用例
  participant R as data 仓储
  participant D as pkg/db
  participant G as PgBouncer（事务池）
  participant P as PostgreSQL
  B->>R: Transactor.InTx(ctx, fn)
  R->>D: InTx（租户取自 ctx 中的认证主体）
  D->>G: BEGIN
  D->>G: SELECT set_config('app.tenant_id', $1, true)
  R->>G: sqlc 查询（显式 tenant_id 条件）
  G->>P: 执行，RLS 策略兜底过滤
  D->>G: COMMIT（app.tenant_id 随事务结束失效）
```

data 层的写法（示意，`pkg/db` 把事务放进 ctx，仓储从 ctx 取出当前事务）：

```go
// Rename 修改设备昵称；revision 不匹配时返回 CONFLICT。
func (r *deviceRepo) Rename(ctx context.Context, d *biz.Device) error {
    return r.db.InTx(ctx, func(ctx context.Context) error {
        n, err := r.queries(ctx).UpdateDeviceNickname(ctx, sqlcgen.UpdateDeviceNicknameParams{
            TenantID:  d.TenantID,
            ID:        d.ID,
            Revision:  d.Revision,
            Nickname:  d.Nickname,
            UpdatedAt: r.clock.Now(),
            UpdatedBy: actorOf(ctx), // 由 principal.From(ctx) 格式化，如 user:<uuid>
        })
        if err != nil {
            return fmt.Errorf("update device nickname: %w", err)
        }
        if n == 0 {
            return r.notFoundOrConflict(ctx, d.TenantID, d.ID) // 不存在：DEVICE_NOT_FOUND；版本冲突：CONFLICT
        }
        return nil
    })
}
```

## 6. 索引与约束

- **PG-31 必须**：主键 `pk_<表>` 建在 `id` 上；分区表的主键为 `(id, <分区键>)`（见 PG-58）。
- **PG-32 必须**：租户内的列表、检索索引以 `tenant_id` 打头（如 `idx_device_tenant_id_status`）；业务唯一键按真实的唯一范围建唯一索引。
- **PG-33 必须**：支持软删除的表，业务唯一约束用部分唯一索引；`ON CONFLICT` 使用该索引时必须带上相同的谓词，否则无法匹配。

```sql
CREATE UNIQUE INDEX uk_device_product_id_name ON device (product_id, name) WHERE deleted_at IS NULL;

INSERT INTO device (id, tenant_id, product_id, name /* … */)
VALUES ($1, $2, $3, $4 /* … */)
ON CONFLICT (product_id, name) WHERE deleted_at IS NULL DO NOTHING;
```

- **PG-34 必须**：每个逻辑外键列都有索引（关联查询与巡检都需要）。
- **PG-35 推荐**：单表索引不超过 6 个，超过时在改动记录中说明；复合索引按「等值列在前、范围与排序列在后」排列，可用 `INCLUDE` 做覆盖索引；不在低区分度列（布尔、状态）上单独建索引，改用部分索引。
- **PG-36 禁止**：在大表上执行前置通配的 `LIKE '%xxx%'`；确需模糊检索时使用 `pg_trgm` 的 GIN 索引并经评审。
- **PG-37 必须**：在大表上新增的查询，在改动记录中附 `EXPLAIN (ANALYZE, BUFFERS)` 结果（使用接近生产规模的数据）。

## 7. 查询与事务

- **PG-38 禁止**：`SELECT *` 与 `RETURNING *`，一律显式列出列名。表结构演进时查询结果不变，sqlc 生成的类型也保持稳定。
- **PG-39 必须**：全部使用参数化查询。静态查询用 sqlc（`internal/data/queries/*.sql`），动态条件用 squirrel（占位符格式 `sq.Dollar`）；动态排序列和表名只能来自代码内的白名单映射。禁止 `fmt.Sprintf` 或字符串拼接 SQL。

反例（gosec G201 / G202 会报告）：

```go
// 反例：拼接 SQL，存在注入风险；排序列直接来自用户输入
query := fmt.Sprintf("SELECT * FROM device WHERE tenant_id = '%s' ORDER BY %s", tenantID, req.OrderBy)
```

正例：

```go
// sortColumns 是 API 排序字段到列名的白名单映射。
var sortColumns = map[string]string{"createTime": "created_at", "name": "name"}

func buildListDevices(f biz.DeviceFilter) (string, []any, error) {
    q := sq.StatementBuilder.PlaceholderFormat(sq.Dollar).
        Select("id", "product_id", "name", "status", "created_at").
        From("device").
        Where(sq.Eq{"tenant_id": f.TenantID}).
        Where("deleted_at IS NULL")
    if f.Status != "" {
        q = q.Where(sq.Eq{"status": f.Status})
    }
    col, ok := sortColumns[f.OrderBy]
    if !ok {
        col = "created_at"
    }
    // f.PageSize 已在 service 层归一化（默认 20，超过 500 按 500 处理）
    return q.OrderBy(col+" DESC", "id DESC").Limit(f.PageSize).ToSql()
}
```

- **PG-40 必须**：分页与 [API 设计规范](api-design.md) 一致：`page_size` 不超过 500；管理列表除 `page_token` 外还支持 `skip` 跳页并返回 `total_size`（对应 `OFFSET` 与同条件的 `count`）；日志、流水、审计等大表只用键集游标（`page_token`）。禁止深分页：`OFFSET` 超过 10 000 行时改用游标或要求调用方增加过滤条件。

```sql
-- name: ListLoginLogs :many
-- 键集游标：(created_at, id) 严格递减；created_at 下界用于分区裁剪
SELECT id, user_id, ip, result, created_at
FROM login_log
WHERE tenant_id = sqlc.arg(tenant_id)
  AND created_at >= sqlc.arg(since)
  AND (created_at, id) < (sqlc.arg(cursor_at)::timestamptz, sqlc.arg(cursor_id)::uuid)
ORDER BY created_at DESC, id DESC
LIMIT sqlc.arg(page_size);
```

- **PG-41 禁止**：N+1 查询。批量读取用 `WHERE id = ANY($1::uuid[])`；批量写入用多值 INSERT 或 `pgx.CopyFrom`，单批不超过 1000 行。
- **PG-42 必须**：设置超时。账号级默认值用 `ALTER ROLE … SET` 配置（事务池模式下不能使用会话级 `SET`），建议值见下表；个别长查询在事务内用 `SET LOCAL statement_timeout` 放宽。同时 pgx 调用使用带截止时间的 ctx（gRPC deadline 全链路传递），二者取先到者。

| 账号 | `statement_timeout` | `lock_timeout` | `idle_in_transaction_session_timeout` |
|---|---|---|---|
| `<svc>_app` | 5s | 2s | 30s |
| `<svc>_ro` | 30s | 2s | 30s |
| `<svc>_platform` | 60s | 5s | 60s |
| `<svc>_migrator` | 15min | 5s | 60s |

- **PG-43 必须**：事务尽量短，事务内禁止调用外部服务（gRPC、HTTP、发布 NATS、写 Valkey、访问 S3）；需要对外发事件时写 outbox，与业务数据同事务提交（见 [NATS 消息规范](messaging-nats.md)）。
- **PG-44 必须**：默认隔离级别 READ COMMITTED，并发更新用 `revision` 乐观锁；确需 SERIALIZABLE 的场景，必须对 `40001`（serialization_failure）和 `40P01`（deadlock_detected）做有限次重试（由 `pkg/db` 提供）。多行加锁按主键顺序进行；任务认领用 `FOR UPDATE SKIP LOCKED`。
- **PG-45 必须**：带 etag 的更新用 `revision` 条件；影响行数为 0 时区分「不存在」（`NOT_FOUND`）与「版本冲突」（`ABORTED` / `CONFLICT`，见 [错误码规范](error-codes.md)）。

```sql
-- name: UpdateDeviceNickname :execrows
UPDATE device
SET nickname   = sqlc.arg(nickname),
    revision   = revision + 1,
    updated_at = sqlc.arg(updated_at),
    updated_by = sqlc.arg(updated_by)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND id = sqlc.arg(id)
  AND revision = sqlc.arg(revision)
  AND deleted_at IS NULL;
```

- **PG-46 必须**：配额、库存类计数用条件 UPDATE 原子扣减，禁止「先查后改」。没有返回行即表示配额不足，映射为 `QUOTA_EXCEEDED`。

```sql
-- name: ConsumeQuota :one
UPDATE tenant_quota
SET used       = used + sqlc.arg(amount),
    revision   = revision + 1,
    updated_at = sqlc.arg(updated_at),
    updated_by = sqlc.arg(updated_by)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND quota_type = sqlc.arg(quota_type)
  AND used + sqlc.arg(amount) <= limit_value
RETURNING used, limit_value;
```

- **PG-47 必须**：手写的 pgx 查询要 `defer rows.Close()` 并检查 `rows.Err()`；驱动错误在 data 层用 `%w` 包装后翻译为领域错误（如 `pgx.ErrNoRows` 翻译为 `biz.ErrDeviceNotFound`），不得把驱动错误透传给上层。

## 8. 迁移

- **PG-48 必须**：迁移用 goose v3 管理，文件放在 `services/<svc>/internal/data/migrations/`，命名 `YYYYMMDDHHMMSS_<desc>.sql`（UTC 时间戳），通过 `embed.FS` 编进二进制，由 `<svc> migrate` 子命令执行。
- **PG-49 必须**：迁移在 K8s Job / Helm hook 中先于应用发布执行，直连主库；goose 使用会话级 advisory lock 防止并发执行，因此不能经过 PgBouncer 事务池。
- **PG-50 必须**：生产只前滚。`-- +goose Down` 段只用于本地和测试环境回退；`<svc> migrate down` 在生产模式下拒绝执行；线上回滚通过新的前滚迁移完成。
- **PG-51 必须**：采用 expand/contract，保证每个迁移执行后新旧两个版本的应用都能运行（滚动升级期间二者并存，即兼容 N-1）。破坏性变更拆到多个发布版本完成，流程见下图。
- **PG-52 必须**：已合入主干的迁移文件禁止修改或删除；写错了用新的迁移修正。
- **PG-53 必须**：新建表与它的 COMMENT、RLS 策略、索引写在同一个迁移文件中；空表上建索引不需要 `CONCURRENTLY`。
- **PG-54 必须**：对已有数据的表执行变更时遵循下表的安全做法。有锁表风险的语句依赖迁移账号的 `lock_timeout`（5s）快速失败；失败后在低峰期重试，禁止调大 `lock_timeout` 硬等。
- **PG-55 必须**：`CREATE INDEX CONCURRENTLY`、`DROP INDEX CONCURRENTLY`、`DETACH PARTITION … CONCURRENTLY` 不能在事务块内执行：单独成文件，加 `-- +goose NO TRANSACTION`，一个文件只放一条语句；失败后先删除残留的 INVALID 索引再重试。
- **PG-56 禁止**：在迁移文件中对租户表执行 DML。`FORCE ROW LEVEL SECURITY` 下迁移账号同样受策略约束，会因为没有设置 `app.tenant_id` 而报错。数据回填写成由 `<svc>_platform` 执行的平台任务：分批（每批不超过 5000 行）、幂等、可断点续跑、记审计。平台级表的种子数据可以写在迁移中。
- **PG-57 必须**：迁移脚本通过 squawk 检查（CI 规划），确需豁免的规则在迁移文件中用注释写明理由并在评审中确认；sqlc 查询通过 `sqlc vet`。

| 变更 | 风险 | 安全做法 |
|---|---|---|
| 加列 | 带易变默认值（`now()`、`gen_random_uuid()`）会重写全表 | 加可空列，或带常量默认值的列（PostgreSQL 11 起只改元数据） |
| 已有列加 NOT NULL | 全表扫描期间持有 `ACCESS EXCLUSIVE` 锁 | ① `ADD CONSTRAINT ck_x CHECK (col IS NOT NULL) NOT VALID`；② 下一个迁移 `VALIDATE CONSTRAINT`（只持有 `SHARE UPDATE EXCLUSIVE` 锁）；③ `SET NOT NULL`（PostgreSQL 12 起利用已验证的约束跳过扫描）；④ 删除 `ck_x` |
| 加 CHECK 约束 | 全表校验期间锁表 | `NOT VALID` 加约束，后续迁移 `VALIDATE CONSTRAINT` |
| 建索引 | 阻塞写入 | `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，配合 `NO TRANSACTION` |
| 改列类型 | 重写全表，N-1 版本不兼容 | 只允许无需重写的变更（如 `varchar(n)` 改 `text`、放宽 `CHECK` 长度上限）；其余按 expand/contract 新增列 |
| 列或表改名 | N-1 版本立即失败 | 新增列 → 双写 → 回填 → 切读 → 停写旧列 → 删除旧列 |
| 删列、删表 | N-1 版本仍在使用 | 只在 contract 阶段执行，代码和 sqlc 查询已不再引用，且至少间隔一个发布版本 |
| 分区表加索引 | 父表不支持 `CONCURRENTLY` | `CREATE INDEX … ON ONLY 父表` → 各分区 `CONCURRENTLY` 建索引 → `ALTER INDEX … ATTACH PARTITION` |

```mermaid
flowchart LR
  A["版本 N 迁移（expand）<br/>新增可空列 display_name"] --> B["版本 N 应用<br/>双写 nickname 与 display_name<br/>仍读旧列"]
  B --> C["平台任务回填<br/>分批、幂等、记审计"]
  C --> D["版本 N+1 应用<br/>读新列，继续双写"]
  D --> E["版本 N+2 应用<br/>停止写旧列"]
  E --> F["之后的迁移（contract）<br/>删除 nickname"]
```

## 9. 分区与高频流水

- **PG-58 必须**：高频流水表（审计日志、登录日志、通知记录、告警流水等）按月 RANGE 分区：分区键为时间列（通常是 `created_at`），分区名 `<表>_pYYYYMM`，边界取 UTC 月初。分区表的主键与唯一约束必须包含分区键（PostgreSQL 的限制），例如 `PRIMARY KEY (id, created_at)`。
- **PG-59 必须**：分区由 `pkg/db` 的 partman 维护：至少预建未来 3 个月的分区；未来分区少于 2 个时告警；不建 DEFAULT 分区（数据误入 DEFAULT 分区后会阻塞新分区的创建）。
- **PG-60 必须**：只有当分区上界早于「当前时间减保留期」时才能删除该分区；审计日志、登录日志的保留期不少于 180 天。删除步骤：`DETACH PARTITION … CONCURRENTLY` → 按需导出到 S3 `iot-archive` → `DROP TABLE`。
- **PG-61 必须**：查询分区表时带分区键的时间范围条件，保证分区裁剪生效。
- **PG-62 禁止**：把 last_seen、心跳时间、计数器这类高频写字段放在主表上频繁 UPDATE（会造成表膨胀和锁竞争）。实时值放 Valkey 或 TDengine，PostgreSQL 只记录低频的状态变化（例如设备状态由 device 服务防抖后批量落库）。

```sql
-- +goose Up
CREATE TABLE audit_log (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    action      text        NOT NULL,
    resource    text        NOT NULL,
    before_data jsonb,
    after_data  jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    created_by  text        NOT NULL,
    updated_by  text        NOT NULL,
    CONSTRAINT pk_audit_log PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

-- 分区由 partman 预建，形如：
-- CREATE TABLE audit_log_p202611 PARTITION OF audit_log
--     FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');
```

## 10. 敏感数据

- **PG-63 必须**：敏感字段（设备密钥、AK secret、渠道凭据、CA 私钥等）经 `pkg/crypto` 信封加密后存入 `<名>_cipher bytea`，同一行记录 `key_version integer`（加密所用 DEK 的版本；同一行的密文列共用一个版本，需要独立轮换时改用 `<名>_key_version`）。禁止明文落库，禁止出现在日志和默认的 API 返回中。
- **PG-64 必须**：口令只存 argon2id 哈希（`password_hash text`）；refresh token、一次性令牌只存哈希。
- **PG-65 推荐**：手机号、邮箱等个人信息加密存储；需要等值检索时另存 HMAC 盲索引列（`<名>_hmac bytea`）并对其建索引，满足 PIPL 的最小化要求。
- **PG-66 必须**：KEK / DEK 轮换后，由 `iotctl` 的重加密任务分批把旧 `key_version` 的数据重新加密；完成之前新旧 DEK 都必须可用于解密。

## 11. 连接、PgBouncer 与高可用

- **PG-67 必须**：运行时连接 PgBouncer（不低于 1.21），`pool_mode = transaction`。事务池模式带来以下限制：
  - 只能用 `SET LOCAL` 或 `set_config(…, true)`，禁止会话级 `SET`；
  - 禁止会话级 advisory lock（`pg_advisory_lock`），改用 `pg_advisory_xact_lock` 或 NATS KV 租约（`pkg/leader`）；
  - 禁止 `LISTEN` / `NOTIFY`、跨事务的临时表、`WITH HOLD` 游标、SQL 级 `PREPARE`；
  - pgx 默认的语句缓存依赖命名预备语句，PgBouncer 必须显式配置 `max_prepared_statements` 大于 0（不依赖版本默认值）；无法开启时，`pkg/db` 必须切换到不使用命名预备语句的查询执行模式。
- **PG-68 必须**：连接数自下而上规划，并写入服务设计文档的容量评估：「实例数 × 每实例 `max_conns`」不超过 PgBouncer 的客户端上限；各 PgBouncer 连接池的 `default_pool_size` 之和不超过 PostgreSQL `max_connections` 的 80%。
- **PG-69 必须**：生产使用 CloudNativePG，1 主 2 从，WAL 持续归档到 S3，支持 PITR；PgBouncer 用 CloudNativePG 的 Pooler 资源部署；每季度做一次恢复演练，结果写入运维文档。
- **PG-70 推荐**：核心服务（iam、device、pki）开启 quorum 同步复制（至少 1 个同步副本），用写延迟换取故障切换时零数据丢失。

```ini
; PgBouncer 关键参数（示意，实际值见部署配置）
[pgbouncer]
pool_mode = transaction
max_prepared_statements = 200
default_pool_size = 20
max_client_conn = 2000
```

## 12. 完整示例

### 12.1 数据模型

```mermaid
erDiagram
  device ||--o{ device_group_member : "逻辑关联 device_id"
  device_group ||--o{ device_group_member : "逻辑关联 group_id"
  device {
    uuid id PK "UUIDv7，应用生成"
    uuid tenant_id "租户，RLS 与索引前缀"
    uuid product_id "product 服务的产品 ID，只存 ID"
    text name "deviceName，产品内唯一"
    text status "inactive、online、offline、sleeping、disabled"
    bytea secret_cipher "设备密钥密文"
    integer key_version "DEK 版本"
    bigint revision "乐观锁，etag 来源"
    timestamptz created_at "创建时间 UTC"
    timestamptz updated_at "更新时间 UTC"
    text created_by "创建主体"
    text updated_by "更新主体"
    timestamptz deleted_at "软删除时间，可空"
  }
  device_group {
    uuid id PK "UUIDv7"
    uuid tenant_id "租户"
    text name "租户内唯一"
    text kind "static 或 dynamic"
    text dsl "动态分组的检索 DSL"
    bigint revision "乐观锁"
    timestamptz created_at "创建时间"
    timestamptz updated_at "更新时间"
    text created_by "创建主体"
    text updated_by "更新主体"
    timestamptz deleted_at "软删除时间"
  }
  device_group_member {
    uuid id PK "UUIDv7"
    uuid tenant_id "租户"
    uuid group_id "逻辑关联 device_group.id，无物理外键"
    uuid device_id "逻辑关联 device.id，无物理外键"
    timestamptz created_at "创建时间"
    timestamptz updated_at "更新时间"
    text created_by "创建主体"
    text updated_by "更新主体"
  }
```

### 12.2 建表迁移

```sql
-- 文件：services/device/internal/data/migrations/20261107120000_create_device.sql
-- +goose Up
CREATE TABLE device (
    id            uuid        NOT NULL,
    tenant_id     uuid        NOT NULL,
    product_id    uuid        NOT NULL,
    name          text        NOT NULL,
    nickname      text        NOT NULL DEFAULT '',
    status        text        NOT NULL DEFAULT 'inactive',
    secret_cipher bytea       NOT NULL,
    key_version   integer     NOT NULL,
    revision      bigint      NOT NULL DEFAULT 1,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    deleted_at    timestamptz,
    CONSTRAINT pk_device PRIMARY KEY (id),
    CONSTRAINT ck_device_status CHECK (status IN ('inactive', 'online', 'offline', 'sleeping', 'disabled')),
    CONSTRAINT ck_device_name CHECK (char_length(name) BETWEEN 1 AND 64 AND strpos(name, '.') = 0),
    CONSTRAINT ck_device_nickname CHECK (char_length(nickname) <= 64)
);

CREATE UNIQUE INDEX uk_device_product_id_name ON device (product_id, name) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tenant_id_product_id ON device (tenant_id, product_id) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tenant_id_status ON device (tenant_id, status) WHERE deleted_at IS NULL;

COMMENT ON TABLE device IS '设备：注册信息、凭证与生命周期状态（租户级，启用 RLS）';
COMMENT ON COLUMN device.id IS '设备 ID（UUIDv7，应用生成）';
COMMENT ON COLUMN device.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device.product_id IS '所属产品 ID（product 服务，逻辑引用，无外键）';
COMMENT ON COLUMN device.name IS 'deviceName：产品内唯一，1 到 64 个字符，不含点号';
COMMENT ON COLUMN device.nickname IS '设备昵称，空串表示未设置';
COMMENT ON COLUMN device.status IS '生命周期状态：inactive 未激活、online 在线、offline 离线、sleeping 休眠、disabled 禁用';
COMMENT ON COLUMN device.secret_cipher IS '设备密钥密文（pkg/crypto 信封加密）';
COMMENT ON COLUMN device.key_version IS '加密 secret_cipher 所用的 DEK 版本';
COMMENT ON COLUMN device.revision IS '乐观锁版本号，每次更新加 1，API etag 由其生成';
COMMENT ON COLUMN device.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device.created_by IS '创建主体（user:、app:、system: 前缀）';
COMMENT ON COLUMN device.updated_by IS '最后更新主体';
COMMENT ON COLUMN device.deleted_at IS '软删除时间；为空表示未删除';

ALTER TABLE device ENABLE ROW LEVEL SECURITY;
ALTER TABLE device FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_tenant ON device
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device;
```

### 12.3 注释完整性检查

集成测试在执行完全部迁移后运行以下两条查询，结果必须为空（PG-19）：

```sql
-- 缺少注释的表
SELECT c.relname AS table_name
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relkind IN ('r', 'p')
  AND NOT c.relispartition
  AND c.relname <> 'goose_db_version'
  AND obj_description(c.oid, 'pg_class') IS NULL;

-- 缺少注释的列
SELECT c.relname AS table_name, a.attname AS column_name
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = 'public'
  AND c.relkind IN ('r', 'p')
  AND NOT c.relispartition
  AND c.relname <> 'goose_db_version'
  AND col_description(c.oid, a.attnum) IS NULL;
```

### 12.4 sqlc 配置

```yaml
# services/<svc>/internal/data/sqlc.yaml（示意）
version: "2"
sql:
  - engine: postgresql
    schema: migrations          # goose 迁移目录，sqlc 会忽略 Down 段
    queries: queries
    rules:
      - no-select-star
      - no-returning-star
    gen:
      go:
        package: sqlcgen
        out: sqlcgen
        sql_package: pgx/v5
        overrides:
          - db_type: uuid
            go_type: github.com/google/uuid.UUID
          - db_type: timestamptz
            go_type: time.Time
rules:
  - name: no-select-star
    message: 禁止 SELECT *，请显式列出列名（PG-38）
    rule: query.sql.matches("(?i)select\\s+(\\w+\\.)?\\*")
  - name: no-returning-star
    message: 禁止 RETURNING *，请显式列出列名（PG-38）
    rule: query.sql.matches("(?i)returning\\s+\\*")
```

## 13. 评审速查

| 检查点 | 规则 |
|---|---|
| 新表有全部必备列、单数表名、显式命名的约束与索引 | PG-08 至 PG-12 |
| 每个表和列都有 COMMENT，可空列写明含义 | PG-16、PG-19 |
| 租户表 `ENABLE` + `FORCE` RLS，策略 fail closed，有隔离测试 | PG-22 至 PG-29 |
| 没有物理外键、触发器和存储过程 | PG-18、PG-20 |
| 软删表用部分唯一索引，`ON CONFLICT` 带谓词 | PG-33 |
| 没有 `SELECT *`、字符串拼接 SQL、N+1 查询、深 `OFFSET` | PG-38 至 PG-41 |
| 事务内没有外部调用，事件经 outbox 发出 | PG-43 |
| 迁移只前滚、兼容 N-1，大表变更按安全做法执行，迁移中没有租户表 DML | PG-50 至 PG-57 |
| 高频流水表按月分区，保留期与删除条件正确 | PG-58 至 PG-62 |
| 敏感字段为 `_cipher` + `key_version`，口令和令牌只存哈希 | PG-63、PG-64 |
| 没有会话级 `SET`、会话级 advisory lock、`LISTEN` / `NOTIFY` | PG-67 |
