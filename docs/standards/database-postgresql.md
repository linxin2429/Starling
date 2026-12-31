# PostgreSQL 数据库规范

本规范约束平台对 PostgreSQL 的全部使用方式，适用于各服务的 `internal/data` 层、`pkg/db`、迁移脚本以及数据库相关的运维脚本。

- 上位约定：[AGENTS.md](../../AGENTS.md) §6；与本规范冲突时以 AGENTS.md 为准。
- 相关决策：[ADR-0006 PostgreSQL 按服务分库并启用 RLS](../adr/0006-postgresql-per-service-with-rls.md)、[ADR-0029 数据访问改用 GORM](../adr/0029-gorm-data-access.md)、[ADR-0010 UUIDv7 标识符](../adr/0010-uuidv7-identifiers.md)、[ADR-0008 存储提交点与幂等](../adr/0008-storage-commit-points-and-idempotency.md)、[ADR-0038 RLS 表上不为内置函数加 LEAKPROOF](../adr/0038-no-leakproof-on-builtin-functions-under-rls.md)。
- 设计依据：[总体设计](../architecture/platform-design.md) §3、§5.5、§5.10、§5.11、§7.5、§9。
- 相关规范：[分层规范](layering.md)、[错误码规范](error-codes.md)、[安全规范](security.md)、[配置规范](configuration.md)、[NATS 消息规范](messaging-nats.md)（outbox / inbox）、[测试规范](testing.md)。

## 1. 约定与门禁

- **必须** / **禁止**：违反即阻断合并；**推荐**：默认遵守，偏离时在改动记录中写明理由。
- 每条规则带编号 `PG-NN`，评审意见直接引用编号（例如「违反 PG-38」）。编号只增不改，废弃的规则保留编号并标注「已废弃」。
- 本文中 `pkg/db` 的函数名与签名均为示意，以其 godoc 为准。

| 检查项 | 工具 / 门禁 | 当前状态 |
|---|---|---|
| SQL 拼接与注入风险 | gosec G201 / G202（`make lint`） | 已启用 |
| 结果集关闭、`rows.Err()` 检查（`Raw(…).Rows()` 返回的 `*sql.Rows`） | sqlclosecheck、rowserrcheck（`make lint`） | 已启用 |
| 禁止 `SELECT *` / `RETURNING *` | GORM `QueryFields`（`pkg/db.Open` 固定开启）、显式的 `clause.Returning` 列、代码评审、data 层集成测试（PG-38） | 已执行 |
| 禁止 GORM 自动迁移（`AutoMigrate` / `Migrator()`） | forbidigo（`make lint`，PG-76） | 已启用 |
| biz 层不依赖 GORM、`database/sql`、pgx | depguard（`make lint`，PG-71） | 已启用 |
| 迁移安全（锁表、重写、改名、删列） | Squawk | [`make lint-sql`](../ops/deployment-lint.md)，本地与 CI 均执行 |
| COMMENT 齐全、RLS 生效 | 集成测试：迁移后执行注释检查 SQL、跨租户隔离用例（`make test-integration`） | 随各服务落地 |
| 命名、必备列、分区、账号权限 | 代码评审（[评审清单](code-review-checklist.md)） | 已执行 |

## 2. 部署与隔离

- **PG-01 必须**：每个服务使用独立的 database（命名 `iot_<svc>`，如 `iot_device`）和独立的数据库账号；一个 database 只被一个服务读写。
- **PG-02 禁止**：跨 database 访问（`dblink`、`postgres_fdw`、共享账号）以及直连其他服务的数据库。需要其他服务的数据时，通过 gRPC 生成客户端调用，或订阅领域事件维护本地读模型（见 [分层规范](layering.md)）。
- **PG-03 必须**：账号按用途分离、最小权限，见下表。
- **PG-04 必须**：database、角色、默认权限（`ALTER DEFAULT PRIVILEGES`）由 [`iotctl pg init`](../ops/iotctl.md#13-postgresql-分库初始化) 初始化；凭据经 Secret 文件注入（`*_FILE` 约定，见 [配置规范](configuration.md)）。禁止在代码、迁移文件、配置默认值中出现口令。
- **PG-05 必须**：运行时连接经 PgBouncer（事务池模式）；迁移直连 PostgreSQL 主库（goose 使用会话级 advisory lock，见 PG-49）。两者使用不同的连接配置与凭据。
- **PG-06 推荐**：可以容忍复制延迟的只读查询（列表、统计）走只读副本（CloudNativePG 的 `-ro` 服务）；写后立即读、带 etag 校验的读取必须走主库。
- **PG-07 禁止**：在 PostgreSQL 中存储设备时序数据（属性、事件、上下线、指令流水走 TDengine，见 [TDengine 规范](database-tdengine.md)）；禁止存放大对象，超过 1MB 的文件、导出结果放 S3，表中只存 object key。
  - P3 持久化影响业务结果的活动窗口、状态修订、定时意图、限时诊断和待核销的执行摘要，逐类规定数量、保留和清理上限。禁止据此复制全量遥测、建立另一套属性历史或长期存储导出正文。

| 账号 | 属性 | 权限 | 使用方 |
|---|---|---|---|
| `<svc>_migrator` | 全部对象的 owner，`NOBYPASSRLS` | DDL | 仅 `<svc> migrate` 子命令（K8s Job / Helm hook） |
| `<svc>_purge`（P4） | 独立 LOGIN，`NOBYPASSRLS`、`NOINHERIT`，无角色成员关系 | 初始化仅授本库 CONNECT 和 public USAGE。迁移按清单授予 DELETE 与租户、主键和筛选列 SELECT | 清理参与方与 PKI 保留期任务，经 PgBouncer 保留登录名，见 [ADR-0067](../adr/0067-cascading-purge.md) |
| `<svc>_app` | 非 owner，`NOBYPASSRLS` | 业务表 `SELECT`、`INSERT`、`UPDATE`、`DELETE` | 服务运行时 |
| `data_writer_app`（P3） | 独立 LOGIN，非 owner、`NOBYPASSRLS`，与 `data_app` 无相互角色成员关系 | 按列访问写入、合并进度与退役表，不授平台连接、导出或任意读取 | 仅 data-writer，PgBouncer 保留登录名。data-api 沿用 `data_app` 和已登记平台任务 |
| `rule_sink_app` 与 `rule_sink_<组>`（P3） | 组角色 NOLOGIN，每组独立 LOGIN。全部非 owner、`NOBYPASSRLS` | 仅本组必要的投递、接管、尝试和结果列。RLS 同时检查租户和 `session_user`，禁止切换至其他组或 `rule_app` | 每个 rule-sink 分组，PgBouncer 后端保留登录名。组名禁用 app、confirmed，见[隔离设计](../design/rule-sink.md) §8.3 |
| `<svc>_platform` | `BYPASSRLS` | 指定表的 DML | 设计文档登记过的跨租户平台任务：巡检、数据回填、计量汇总、租户注销清理 |
| `pki_importer` | 非 owner，`NOBYPASSRLS` | `pki_ca` 列级导入与 `mq_outbox` 追加，不能写 CRL 编号 | [PKI 离线导入作业](../design/pki.md) `pki import-ca` |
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
- **PG-17 必须**：JSON 数据只用 `jsonb`（不用 `json`），且只存放「结构由上层 schema 管理、不参与关联和唯一约束」的数据，如物模型定义快照、规则 DSL、扩展属性。需要过滤、排序、唯一约束的字段必须建成普通列；对 jsonb 内的键做查询时必须有表达式索引或 GIN 索引（优先 `GIN (col jsonb_path_ops)`；需要 `?` 键存在判断时用默认的 `jsonb_ops`，`jsonb_path_ops` 不支持该运算符）。例外：带 RLS 的表上 jsonb 的 `@>`、`?` 不是 LEAKPROOF，GIN 索引用不上，按 PG-77 不建，条件在租户内过滤（如设备标签，`docs/design/device.md` §8.2、ADR-0038）；写入前由应用校验结构与大小（单值推荐不超过 64KB）。
  - 受控例外：需要按字节数设上限并原样归档、且库内不按其中的键查询的 JSON 文本可以用 `text` 加 `CHECK (octet_length(col) <= N)`，因为 `jsonb` 会改写空白、键序与数值。清单：command 的 `params_json`、`output_json`、`content_json`（与 `cmd_log` 的 `VARCHAR(16000)` 逐字节一致，[command 设计](../design/command.md) 第 8.2 节）。
  - [批量任务](../design/p4-jobs.md#63-job_execution)的 `job.operation_json` 和 `job_execution.status_details_json` 同样按原始 JSON 对象保存，额外检查 `IS JSON OBJECT`，字节上限分别为 65536 和 4096。
- **PG-18 禁止**：物理外键（`REFERENCES`）与级联（`ON DELETE CASCADE` 等）。引用关系用逻辑外键列 `<实体>_id uuid NOT NULL` 加索引表达；一致性由应用在同一事务内保证，并由 scheduler 驱动的巡检任务发现孤儿记录、输出指标并告警。
  - P3 的 `orphan_check` 使用预置平台计划。UTC 每天 02:00、02:05、02:10、02:15 分别唤醒 rule、alarm、data、notify。scheduler 在本服务按分片巡检。按服务与计划日去重，漏日合并，记录未覆盖区间。权限不足和无法确认归属时只报告，不级联删除。详见[调度设计](../design/p3-scheduler.md)。
- **PG-19 必须**：每张表、每个列都写中文 `COMMENT`，说明含义、单位、取值范围、可空原因；新增表或列与其 `COMMENT` 写在同一个迁移文件中。
- **PG-20 禁止**：用触发器、存储过程、`RULE` 承载业务逻辑。
- **PG-21 必须**：基础设施表例外包括 `goose_db_version`（goose 维护）、`mq_outbox`、`mq_inbox`（`pkg/mq` 维护，见 [NATS 消息规范](messaging-nats.md)）与 `purge_job`、`purge_run`、`purge_receipt`（`pkg/purge` 维护，见 [ADR-0067](../adr/0067-cascading-purge.md)）。它们不受 PG-12、PG-22 约束，结构以对应组件为准。`mq_*` 与 `purge_*` 表仍须写 COMMENT。新增例外须经 ADR。
  - P3 在 `iot_rule` 库只为支持分组访问加固 `mq_inbox`，不改共享表字段与主键。按 [ADR-0052](../adr/0052-p3-access-and-isolation.md) 启用并强制 RLS，明确 `rule_app` 的正常写入与清理策略。sink 只获 `consumer,mid` 所需列的 INSERT 与 SELECT，读写均校验本组、原 dispatch 归属与允许的接管或外发确认阶段。禁止 DELETE、清理及其他消费者代写。
  - 遥测日志的读者位置表 `telemetry_reader`、`telemetry_open`、`telemetry_member`（`pkg/mq/telemetry` 维护）按 [ADR-0080](../adr/0080-telemetry-log.md) 列为例外。一行描述整个分区或副本，不属于某个租户，读者必须跨租户推进位置。`telemetry_open.tenants` 只列出未决记录涉及的租户。三张表只授权给对应的读者账号，API、只读与平台账号均无权限。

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
- **PG-24 必须**：租户上下文只由 `pkg/db` 在事务内设置，语句为 `SELECT set_config('app.tenant_id', $1, true)`（第三个参数 `true` 等价于 `SET LOCAL`，且可以绑定参数；`SET` 语句不能绑定参数，禁止拼接）。租户取自 context 中的认证主体，禁止取自请求参数。服务主体令牌不带租户，因此内部方法（`internal: true`、只接受 SERVICE 主体、调用方白名单由配置强制）的租户由请求参数给出：调用方服务按上游消息的 ce-tenant 或已认证主体填写，被调方以 `db.WithTenant` 进入该租户的事务，只用它做 RLS 作用域与配额，授权仍按调用方服务身份与白名单（如 product、device 的内部方法与 scheduler 的 `ScheduleTimers`）。
- **PG-25 必须**：租户表的所有读写（包括只读查询）都在 `pkg/db` 提供的事务入口内执行；禁止绕过事务直接用连接池对租户表执行语句（`Conn(ctx)` 在事务外返回连接池，`DB.Gorm()` 不设置租户上下文）。biz 只通过自己定义的 `Transactor` 接口声明事务边界（见 [分层规范](layering.md)）。每个请求或每条消息都要执行、且语句全部按主键或唯一键定位的短事务，用 `DB.InPipeline` 与 `DB.ReadRow` 合并网络往返；它们在事务内固定使用通用计划，不得用于范围查询与列表。写入排队后没有影响行数，需要判断时先用 `QueryRow` 锁定目标行，唯一性冲突由约束报告。
- **PG-26 必须**：查询仍然显式带 `tenant_id = $1` 条件：既让索引生效，也让意图可审查。
- **PG-27 必须**：平台级表（如 iam 的 `tenant`、全局字典、标准品类模板）不启用 RLS、不含 `tenant_id` 列（PG-12），须在表 COMMENT 中注明「平台级」，清单写入服务设计文档并经评审；只允许平台级接口写入。受控例外（ADR-0034）：「平台级路由表」（`<领域>_<键名>_route`，如 product 的 `product_key_route`）只保存全平台唯一的设备侧业务键、所属租户、资源 ID 与删除墓碑，由租户接口在创建 / 删除业务对象的同一租户事务内写入，只供服务自身的内部接口按业务键定位租户。路由表启用只约束写入的 RLS（读取 `USING (true)`；插入要求所属租户等于 `app.tenant_id`；更新只允许所属租户对尚无墓碑的行写墓碑，墓碑写入后不能清除或改写），应用账号只授予 `SELECT`、`INSERT` 与 `UPDATE (deleted_at, updated_at, updated_by)`，不授予 `DELETE`、`TRUNCATE`。
  - P3 在 `iot_data` 登记 `ingest_health`、`ingest_progress`、`ingest_bitmap`、`ingest_checkpoint`、`ingest_plan_gc`。只存健康、序号、位图、截点和关闭意图，禁止存上行原文或设备明细。`ingest_health.recovery_tenant` 仅在恢复期间临时记录 `tenant_storage` 按主键分页的 UUID 游标，恢复结束清空，不进入退役快照。日常只允许 writer 内部平台组件经 `data_writer_app` 写入。双签离线恢复作业可按核准动作更新接入进度和冻结状态。api 按[数据设计](../design/p3-data.md)只读所需列。跨租户的业务扫描仍受 PG-28 限制。
  - P4 在 `iot_iam` 登记 `seal_manifest` 和 `platform_stat`（[IAM 设计](../design/p4-iam.md)第 7 节）。前者保存平台小时清单的摘要链与复核信息，应用账号不能删除清单或修改摘要。后者只记录逐租户汇总后的用户数、应用数与统计时间。
  - `iot_data` 另有两张无设备明细的[离线恢复](../design/p3-ingest-recovery.md)平台表。`ingest_recovery_audit` 保存双人审批动作、代次、摘要、时间线和 WAL 水位。`ingest_retired_epoch` 保存封存代、分区健康快照和下一代。仅离线作业可写。运行中的 `data_writer_app` 只可从后一张表读取 `source_epoch` 来拒绝已退役来源。离线凭据不得挂载到常驻进程。
- **PG-28 必须**：跨租户访问只能由 `<svc>_platform` 账号执行，且只限设计文档登记过的平台任务；代码中通过 `pkg/db` 的平台模式显式获取连接；每次执行写业务审计（执行主体、时间、范围、结果）。
  - 受控例外：持续运行的平台任务按执行周期汇总审计，不逐次扫描审计。清单：
    - ota 的回报、占用释放、对象与任务清理候选、定期采样按选主租约汇总，取得和释放租约时分别记录实例、任务和处理结果。仅允许读取 [OTA 设计第 8.5 节](../design/ota.md#85-其他表与平台任务) 登记的列，写入回到单租户事务。按请求读取用量单独审计。
    - scheduler 的分片任务（ADR-0040 约定 4），包括到期扫描与标记、只读列出超过保留期的已结束定时器和登记回执（回执仅授权 id、tenant_id、shard、expires_at，删除由应用账号在租户事务内执行）、分片内未到期定时器的只读计数，按分片租约周期审计，即获得租约时写一条（执行主体、分片、开始时间），释放或失去租约时写一条（结束时间、投递条数、失败条数、清理条数）。Valkey 索引丢失后由到期扫描重新得到近端定时器，没有单独的重建任务。
    - command 的终结扫描、重新投递、广播收尾、定时器登记、幂等记录清理、离线队列核对与运行统计，按选主租约周期审计，即获得与释放租约时各写一条（执行实例、处理条数、失败条数）。跨租户只读取 ID、条数与时间。规则动作复核与清理可额外按 `write_state` 筛选，`finalize.command` 租约内扫描 `command_resend_cursor` 只授予 `command_platform` 对 `tenant_id, id, next_at` 的 SELECT。除定时器意图与幂等记录两张表外，写入都在租户事务内执行（[command 设计](../design/command.md) 第 8.4 节）。
    - command 的[执行分区维护](../design/p4-jobs.md#67-角色分区与保留)按 `finalize.command` 租约周期审计，只检查 `job.id` 的月份范围。批量任务 `jobs.command` 按租约周期审计，平台账号仅可读 `job` 的 `id,tenant_id,state,next_run_at,finished_at,created_at,selection` 与 `job_target_upload` 的 `id,tenant_id,expire_at`。
    - P3 的 [scheduler](../design/p3-scheduler.md) 周期候选、[rule](../design/rule.md) 目录、等待、派发与归档对账候选、[alarm](../design/alarm.md) 托管同步、升级与导出候选、[notify](../design/notify.md) 路由、发送与回证候选、[data](../design/p3-data.md) 降采样计划可按租约开始、结束或失去租约汇总。只允许各服务明确登记的列和任务。无租约的单次巡检、采样、清理仍逐次审计。
    - `rule` 的目录刷新、工作流派发、订阅维护与归档容量核对，`alarm` 的到期、租户、待办与分区检查，`notify` 的解析、发送与提示接续在每个副本独立轮询。按入口每 15 秒为一个执行周期，轮内首次读取须先持久化开始审计，记录实例、范围和唯一轮次，按同一轮次结算页数、空页、命中数和失败。记录取消与停机，前轮未结算不得开始新轮。只读一次的完整快照、独立巡检仍逐次记录。
  - P3 追加的跨租户扫描限本库候选租户、键、时间和必要的状态或计数。按表与列收紧 GRANT。既有服务的增量清单见[接入设计](../design/p3-integration.md) §9。切回应用池后逐租户重查、锁定和写入。禁止从平台连接读脚本、凭据、设备明细、联系方式、整条任务载荷或投递正文。iam 的普通账号只从平台级 tenant 表枚举租户，其余查询仍进租户事务。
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
  R->>G: GORM 语句（Conn(ctx) 加入事务，显式 tenant_id 条件）
  G->>P: 执行，RLS 策略兜底过滤
  D->>G: COMMIT（app.tenant_id 随事务结束失效）
```

data 层的写法（示意，`pkg/db` 把事务放进 ctx，仓储经 `Conn(ctx)` 取得已加入该事务的 `*gorm.DB`）：

```go
// Rename 修改设备昵称；revision 不匹配时返回 CONFLICT。
func (r *deviceRepo) Rename(ctx context.Context, d *biz.Device) error {
    return r.db.InTx(ctx, func(ctx context.Context) error {
        res := r.db.Conn(ctx).Model(&deviceModel{}).
            Where("tenant_id = ? AND id = ? AND revision = ? AND deleted_at IS NULL", d.TenantID, d.ID, d.Revision).
            Updates(map[string]any{ // 用 map 更新，结构体会跳过零值（PG-72）
                "nickname":   d.Nickname,
                "revision":   gorm.Expr("revision + 1"),
                "updated_at": r.clock.Now().UTC(),
                "updated_by": actorOf(ctx), // 由 principal.From(ctx) 格式化，如 user:<uuid>
            })
        if res.Error != nil {
            return fmt.Errorf("update device nickname: %w", db.MapError(res.Error))
        }
        if res.RowsAffected == 0 {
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
- **PG-36 禁止**：在大表上执行前置通配的 `LIKE '%xxx%'`；确需模糊检索时使用 `pg_trgm` 的 GIN 索引并经评审（`pg_trgm` 的运算符不是 LEAKPROOF，带 RLS 的表上该索引用不上，见 PG-77）。
- **PG-37 必须**：在大表上新增的查询，在改动记录中附 `EXPLAIN (ANALYZE, BUFFERS)` 结果（使用接近生产规模的数据）；租户表的查询以应用账号在 RLS 下执行，超级用户或关闭 RLS 后的计划不能作为依据。
- **PG-77 必须**：带 RLS 的表上，只为 LEAKPROOF 运算符可用的查询形式建索引（ADR-0038）。应用账号查询时 RLS 策略是安全屏障，用户条件中只有 LEAKPROOF 的运算符能作为索引条件，其余条件在策略之后逐行过滤；是否 LEAKPROOF 以 `pg_proc.proleakproof` 为准：先由运算符查 `pg_operator.oprcode` 得到实现函数，再查该函数的 `proleakproof`。PostgreSQL 17 中，`text`、`uuid`、整数、`bool`、`date`、`timestamptz`、`bytea`、`inet` 的 `=` 与大小比较以及 `text_pattern_ops` 的 `~>=~` / `~<~` 是；`LIKE`、jsonb 的 `@>`、`?` 与 `=`、`numeric` 与数组的比较、`pg_trgm` 的运算符不是（如 `numeric(19,4)` 金额列上的等值或范围条件在 RLS 表上用不上 B-tree）。能等价改写的条件改写为 LEAKPROOF 运算符（如 ASCII 字符集的前缀匹配改写为 `text_pattern_ops` 的范围比较，`docs/design/device.md` §5.5.2）；不能改写的不建对应索引，条件在 `tenant_id` 打头的索引范围内过滤。禁止对内置函数或扩展函数执行 `ALTER FUNCTION … LEAKPROOF`。

## 7. 查询与事务

- **PG-38 禁止**：`SELECT *` 与 `RETURNING *`，一律显式列出列名，表结构演进时查询结果不变。GORM 链式查询由 `QueryFields`（`pkg/db.Open` 固定开启）按模型字段或 `Select(列…)` 生成列名；`RETURNING` 用 `Clauses(clause.Returning{Columns: …})` 显式列出列名，空的 `clause.Returning{}` 会生成 `RETURNING *`；`Raw` 手写的语句同样显式列出列名。
- **PG-39 必须**：全部使用参数化查询。常规查询用 GORM 链式 API（`Where("tenant_id = ? AND …", …)`），复杂语句用 `Raw` / `Exec`（PG-73）；动态过滤列、排序列和表名只能来自代码内的白名单映射（使用 `pkg/db` 的 `FilterColumn` 白名单与 `ApplyFilter` / `ApplyOrder` / `ApplyPage`），`Where`、`Order` 的字符串中只允许拼接白名单内的列名。禁止 `fmt.Sprintf` 或字符串拼接 SQL。

反例（gosec G201 / G202 会报告）：

```go
// 反例：拼接 SQL，存在注入风险；排序列直接来自用户输入
query := fmt.Sprintf("SELECT * FROM device WHERE tenant_id = '%s' ORDER BY %s", tenantID, req.OrderBy)
// 反例：GORM 同样会原样执行拼进 Where / Order 的字符串
r.db.Conn(ctx).Where("name = '" + req.Name + "'").Order(req.OrderBy).Find(&rows)
```

正例：

```go
// sortColumns 是 API 排序字段到列名的白名单映射。
var sortColumns = map[string]string{"createTime": "created_at", "name": "name"}

func (r *deviceRepo) listDevices(ctx context.Context, f biz.DeviceFilter) ([]deviceModel, error) {
    q := r.db.Conn(ctx).
        Select("id", "product_id", "name", "status", "created_at").
        Where("tenant_id = ? AND deleted_at IS NULL", f.TenantID)
    if f.Status != "" {
        q = q.Where("status = ?", f.Status)
    }
    col, ok := sortColumns[f.OrderBy]
    if !ok {
        col = "created_at"
    }
    // f.PageSize 已在 service 层归一化（默认 20，超过 500 按 500 处理）
    var rows []deviceModel
    err := q.Order(col + " DESC").Order("id DESC").Limit(f.PageSize).Find(&rows).Error
    return rows, err
}
```

- **PG-40 必须**：分页与 [API 设计规范](api-design.md) 一致：`page_size` 不超过 500；管理列表除 `page_token` 外还支持 `skip` 跳页并返回 `total_size`（对应 `OFFSET` 与同条件的 `count`）；日志、流水、审计等大表只用键集游标（`page_token`）。禁止深分页：`OFFSET` 超过 10 000 行时改用游标或要求调用方增加过滤条件。

```go
// 键集游标：(created_at, id) 严格递减；created_at 下界用于分区裁剪（PG-61）
var rows []loginLogModel
err := r.db.Conn(ctx).
    Select("id", "user_id", "result", "created_at").
    Where("tenant_id = ? AND created_at >= ?", tenantID, since).
    Where("(created_at, id) < (?, ?)", cursor.At, cursor.ID).
    Order("created_at DESC, id DESC").
    Limit(pageSize).
    Find(&rows).Error
```

- **PG-41 禁止**：N+1 查询。批量读取用 `Where("id IN ?", ids)` 或 `Where("id = ANY(?)", db.Array(ids))`（PG-74）；批量写入用 `Select(列…).Create(&切片)` 生成的多值 INSERT（`pkg/db` 固定 `CreateBatchSize` 为 1000，超出时按 1000 行一批拆分）或 `INSERT … SELECT … FROM unnest(?)`，单批不超过 1000 行。启用 RLS 的表不支持 `COPY FROM`。
- **PG-42 必须**：设置超时。账号级默认值用 `ALTER ROLE … SET` 配置（事务池模式下不能使用会话级 `SET`），建议值见下表；个别长查询在事务内用 `SET LOCAL statement_timeout` 放宽。同时数据库调用使用带截止时间的 ctx（`Conn(ctx)` 已绑定 ctx，gRPC deadline 全链路传递），二者取先到者。

| 账号 | `statement_timeout` | `lock_timeout` | `idle_in_transaction_session_timeout` |
|---|---|---|---|
| `<svc>_app` | 5s | 2s | 30s |
| `<svc>_ro` | 30s | 2s | 30s |
| `<svc>_platform` | 60s | 5s | 60s |
| `<svc>_migrator` | 15min | 5s | 60s |
| `<svc>_purge` | 10min | 5s | 60s |

- **PG-43 必须**：事务尽量短，事务内禁止调用外部服务（gRPC、HTTP、发布 NATS、写 Valkey、访问 S3）；需要对外发事件时写 outbox，与业务数据同事务提交（见 [NATS 消息规范](messaging-nats.md)）。
- **PG-44 必须**：默认隔离级别 READ COMMITTED，并发更新用 `revision` 乐观锁；确需 SERIALIZABLE 的场景，必须对 `40001`（serialization_failure）和 `40P01`（deadlock_detected）做有限次重试（由 `pkg/db` 提供）。多行加锁按主键顺序进行；任务认领用 `FOR UPDATE SKIP LOCKED`。
- **PG-45 必须**：带 etag 的更新用 `revision` 条件；影响行数为 0 时区分「不存在」（`NOT_FOUND`）与「版本冲突」（`ABORTED` / `CONFLICT`，见 [错误码规范](error-codes.md)）。

写法见第 5 节的 `Rename` 示例：`revision` 写进 `Where` 条件，`Updates` 中用 `gorm.Expr("revision + 1")` 递增，依据 `RowsAffected` 判断。

- **PG-46 必须**：配额、库存类计数用条件 UPDATE 原子扣减，禁止「先查后改」。没有返回行即表示配额不足，映射为 `QUOTA_EXCEEDED`。
  - [ADR-0055](../adr/0055-gateway-topology-and-sub-sessions.md) 受控例外。单网关最多挂载 1500 台子设备。增加挂载数的事务按设备 ID 升序锁定网关与子设备行，取得全部锁后另起语句按 `(tenant_id, gateway_id)` 索引计数，在同一事务中检查限额并变更归属。
  - 受控例外（ADR-0044）：只用于保护共享容量、不涉及计费与用户可见余量，且单行计数会成为热点的配额，可以按实际行数的缓存计数判定。必须同时满足：设计文档给出单行计数不满足吞吐要求的实测数据；计数有明确的最长有效期，过期后立即重新计数，只允许在这一次计数进行期间沿用原计数；写明由此产生的最大超出量及其成立的负载前提、额度释放后误拒的最长时间，并有测试覆盖。当前登记一项：scheduler 每个（owner, 租户）未结束定时器的上限（默认 1,000,000；计数有效期约 3.2 秒，超出量不大于这段时间加一次计数耗时内的登记量，1700 条/秒时约 0.6%，误拒不超过一个有效期）。

```go
// UPDATE tenant_quota SET used = used + $1, … WHERE … AND used + $n <= limit_value RETURNING used, limit_value
var q tenantQuotaModel
res := r.db.Conn(ctx).Model(&q).
    Clauses(clause.Returning{Columns: []clause.Column{{Name: "used"}, {Name: "limit_value"}}}).
    Where("tenant_id = ? AND quota_type = ? AND used + ? <= limit_value", tenantID, quotaType, amount).
    Updates(map[string]any{
        "used":       gorm.Expr("used + ?", amount),
        "revision":   gorm.Expr("revision + 1"),
        "updated_at": now,
        "updated_by": actor,
    })
if res.Error != nil {
    return fmt.Errorf("consume quota: %w", db.MapError(res.Error))
}
if res.RowsAffected == 0 {
    return biz.ErrQuotaExceeded.WithMetadata("quota_type", quotaType)
}
```

- **PG-47 必须**：优先用 `Take` / `Find` / `Scan` 由 GORM 管理结果集；确需 `Raw(…).Rows()` 时要 `defer rows.Close()` 并检查 `rows.Err()`。驱动错误在 data 层用 `%w` 包装后翻译为领域错误（如 `Take` 返回的 `gorm.ErrRecordNotFound` 翻译为 `biz.ErrDeviceNotFound`，唯一约束冲突用 `db.IsUniqueViolation` 按约束名识别），其余经 `db.MapError` 映射为 errorx 错误，不得把驱动错误透传给上层。
- **PG-71 必须**：GORM 模型在 `internal/data` 中手写（如 `models.go`），只作为持久化表示，biz 不感知（depguard 禁止 biz 引用 `gorm.io`、`database/sql`、pgx）。模型约定（示例见 12.4 节）：
  - 每个字段写明 `gorm:"column:…"`，类型实现 `TableName()`；
  - `created_at` / `updated_at` 标注 `autoCreateTime:false` / `autoUpdateTime:false`，由注入的时钟显式写入（PG-14）；
  - 软删除列用 `*time.Time`，查询中显式写 `deleted_at IS NULL`；禁止 `gorm.DeletedAt`（隐式作用域会改写查询与删除语义）；
  - 含 `database/sql` 不能直接扫描的列（`text[]`、`inet`、`cidr[]` 等）的表，使用只含所需列的部分投影结构体（如 iam 的 `sessionRef`、`appRef`），或为该列定义实现 `sql.Scanner` 的类型。
- **PG-72 必须**：GORM 写法规避隐式行为：
  - 插入用 `Select(列…).Create(&模型)` 显式列出写入的列，否则零值会覆盖列默认值；`Create(&切片)` 生成一条多值 INSERT（PG-41）；
  - 更新用 `Model(&m).Where(…).Updates(map[string]any{…})`，禁止以结构体调用 `Updates`（零值字段被静默跳过）；计数与 `revision` 用 `gorm.Expr("revision + 1")`；依据 `RowsAffected` 判断「不存在」或「版本冲突」（PG-45）；
  - 单行读取用 `Take`，不用 `First` / `Last`（会追加按主键的 `ORDER BY`）；未找到时返回 `gorm.ErrRecordNotFound`（PG-47）；
  - 行锁用 `Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate})`，任务认领再加 `Options: clause.LockingOptionsSkipLocked`（PG-44）。
- **PG-73 必须**：链式 API 难以表达的语句（`UPDATE … FROM unnest(…)`、`INSERT … ON CONFLICT`、系统目录查询等）可以用 `Raw` / `Exec`，但只能用 `?` 占位符（GORM 改写为 `$n`），禁止手写 `$1`。命名参数 `@name`（配合 `sql.Named`）可以使用，但 GORM 只在空格、`,`、`)`、引号、`;`、换行处结束参数名，`@x::uuid` 会被错误解析，改写为 `CAST(@x AS uuid)` 或位置参数 `?::uuid`。
- **PG-74 必须**：GORM 会把切片参数展开为 `(?, ?, …)`，只适用于 `col IN ?`；需要作为 PostgreSQL 数组传入（`= ANY(?)`、`unnest(?)`）时必须用 `db.Array(切片)` 包装。`db.Array` 总是设置数组维度，不带维度的数组会被编码为 NULL。
- **PG-75 必须**：data 层单元测试只用 `pkg/db/dbtest` 的脚本化假驱动配合 `db.FromSQLDB`，覆盖错误翻译等分支；SQL 本身的正确性（列名、类型、RLS、锁、`RETURNING` 回填）必须由集成测试（testcontainers）在真实库上验证，每个仓储方法都要覆盖。不使用 go-sqlmock（已停止维护），详见 [测试规范](testing.md) TEST-20。

## 8. 迁移

- **PG-48 必须**：迁移用 goose v3 管理，文件放在 `services/<svc>/internal/data/migrations/`，命名 `YYYYMMDDHHMMSS_<desc>.sql`（UTC 时间戳），通过 `embed.FS` 编进二进制，由 `<svc> migrate` 子命令执行。受控例外有两类，改用 goose Go 迁移（`goose.NewGoMigration`，经 `db.WithGoMigrations` 登记），由 `services/<svc>/internal/data/migrations/` 注册、版本号取服务自己的版本段。
  1. 引用部署角色名的语句（平台策略、`GRANT` / `REVOKE`，角色名经 `db.ValidateIdentifier` 校验，PG-03）。
  2. 由 `pkg` 提供结构的共享表，包括 `pkg/mq/outbox` 的 `mq_outbox` / `mq_inbox`、`pkg/dekstore.Migration` 的 `tenant_data_key`、`pkg/lro.Migration` 的 `<svc>_task`（ADR-0036）与 `pkg/purge` 的三张模板表（ADR-0067）。两类 Go 迁移同样遵守 PG-19、PG-50 至 PG-53。
- **PG-49 必须**：迁移在 K8s Job / Helm hook 中先于应用发布执行，直连主库；goose 使用会话级 advisory lock 防止并发执行，因此不能经过 PgBouncer 事务池。
- **PG-50 必须**：生产只前滚。`-- +goose Down` 段只用于本地和测试环境回退；`<svc> migrate down` 在生产模式下拒绝执行；线上回滚通过新的前滚迁移完成。
- **PG-51 必须**：采用 expand/contract，保证每个迁移执行后新旧两个版本的应用都能运行（滚动升级期间二者并存，即兼容 N-1）。破坏性变更拆到多个发布版本完成，流程见下图。
- **PG-52 必须**：已合入主干的迁移文件禁止修改或删除；写错了用新的迁移修正。
- **PG-53 必须**：新建表与它的 COMMENT、RLS 策略、索引写在同一个迁移文件中；空表上建索引不需要 `CONCURRENTLY`。
- **PG-54 必须**：对已有数据的表执行变更时遵循下表的安全做法。有锁表风险的语句依赖迁移账号的 `lock_timeout`（5s）快速失败；失败后在低峰期重试，禁止调大 `lock_timeout` 硬等。
- **PG-55 必须**：`CREATE INDEX CONCURRENTLY`、`DROP INDEX CONCURRENTLY`、`DETACH PARTITION … CONCURRENTLY` 不能在事务块内执行：单独成文件，加 `-- +goose NO TRANSACTION`，一个文件只放一条语句；失败后先删除残留的 INVALID 索引再重试。
- **PG-56 禁止**：在迁移文件中对租户表执行 DML。`FORCE ROW LEVEL SECURITY` 下迁移账号同样受策略约束，会因为没有设置 `app.tenant_id` 而报错。数据回填写成由 `<svc>_platform` 执行的平台任务：分批（每批不超过 5000 行）、幂等、可断点续跑、记审计。平台级表的种子数据可以写在迁移中。
- **PG-57 必须**：SQL 迁移的 goose Up 通过 [Squawk 检查](../ops/deployment-lint.md)。确需豁免的规则限单条语句，在迁移文件中用注释写明规则名和理由并在评审中确认。
- **PG-76 禁止**：用 GORM 的 `AutoMigrate` / `Migrator()` 创建或修改表结构（forbidigo 拦截）；表结构、COMMENT、RLS 策略、索引一律写 goose 迁移（SQL 文件，或 PG-48 受控例外中的 Go 迁移），模型只描述已有的列。

| 变更 | 风险 | 安全做法 |
|---|---|---|
| 加列 | 带易变默认值（`now()`、`gen_random_uuid()`）会重写全表 | 加可空列，或带常量默认值的列（PostgreSQL 11 起只改元数据） |
| 已有列加 NOT NULL | 全表扫描期间持有 `ACCESS EXCLUSIVE` 锁 | ① `ADD CONSTRAINT ck_x CHECK (col IS NOT NULL) NOT VALID`；② 下一个迁移 `VALIDATE CONSTRAINT`（只持有 `SHARE UPDATE EXCLUSIVE` 锁）；③ `SET NOT NULL`（PostgreSQL 12 起利用已验证的约束跳过扫描）；④ 删除 `ck_x` |
| 加 CHECK 约束 | 全表校验期间锁表 | `NOT VALID` 加约束，后续迁移 `VALIDATE CONSTRAINT` |
| 建索引 | 阻塞写入 | `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，配合 `NO TRANSACTION` |
| 改列类型 | 重写全表，N-1 版本不兼容 | 只允许无需重写的变更（如 `varchar(n)` 改 `text`、放宽 `CHECK` 长度上限）；其余按 expand/contract 新增列 |
| 列或表改名 | N-1 版本立即失败 | 新增列 → 双写 → 回填 → 切读 → 停写旧列 → 删除旧列 |
| 删列、删表 | N-1 版本仍在使用 | 只在 contract 阶段执行，代码与 GORM 模型已不再引用，且至少间隔一个发布版本 |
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
- **PG-62 禁止**：把 last_seen、心跳时间、计数器这类高频写字段放在主表上频繁 UPDATE（会造成表膨胀和锁竞争）。实时值放 Valkey 或 TDengine，PostgreSQL 只记录低频的状态变化（例如设备连接状态由 processor 防抖，device 按会话 epoch 合并后写入独立的窄表 `device_connectivity`，不更新设备主表，`docs/design/device.md` §5.3）。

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
  - PgBouncer 默认拒绝未在 `track_extra_parameters` 中登记的启动参数，`pkg/db.DefaultConfig` 不下发 `statement_timeout`、`lock_timeout`、`idle_in_transaction_session_timeout`，由账号级 `ALTER ROLE … SET` 生效（PG-42）；直连主库的连接（如 `DefaultMigrateConfig`）按需显式设置；
  - 禁止会话级 advisory lock（`pg_advisory_lock`），改用 `pg_advisory_xact_lock` 或 NATS KV 租约（`pkg/leader`）；
  - 禁止 `LISTEN` / `NOTIFY`、跨事务的临时表、`WITH HOLD` 游标、SQL 级 `PREPARE`；
  - pgx 默认的语句缓存依赖命名预备语句（GORM 经 `database/sql` 使用 pgx 驱动，同样适用），PgBouncer 必须显式配置 `max_prepared_statements` 大于 0（不依赖版本默认值）；无法开启时，`pkg/db` 必须切换到不使用命名预备语句的查询执行模式。
- **PG-68 必须**：连接数自下而上规划，并写入服务设计文档的容量评估：「实例数 × 每实例 `max_conns`」不超过 PgBouncer 的客户端上限；各 PgBouncer 连接池的 `default_pool_size` 之和不超过 PostgreSQL `max_connections` 的 80%。
- **PG-69 必须**：生产使用 CloudNativePG，1 主 2 从，WAL 持续归档到 S3，支持 PITR；PgBouncer 用 CloudNativePG 的 Pooler 资源部署；每季度做一次恢复演练，结果写入运维文档。
- **PG-70 推荐**。核心服务 iam、device、pki、scheduler 开启 quorum 同步复制，至少 1 个同步副本。P3 生产的 rule、alarm、notify 同样以此为基线，须验证切换后可从已确认的提交恢复工作。主库失效且无法证明提交点时暂停受影响的派发，禁止以异步落后的副本恢复投递。
- **PG-78 必须**：检查点在峰值写入下仍由 `checkpoint_timeout` 触发，不由 WAL 用量触发。`max_wal_size` 至少取峰值 WAL 速率乘以 `checkpoint_timeout` 的 2 倍，开启 `wal_compression`，并确认日志中没有 `checkpoints are occurring too frequently`。每次检查点之后，页面的首次修改都要写入整页镜像；检查点过于频繁会成倍放大 WAL，并使提交停顿数百毫秒。`fsync`、`synchronous_commit`、`full_page_writes` 保持开启。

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
  device ||--o| device_connectivity : "逻辑关联 device_id"
  device_group ||--o{ device_group_member : "逻辑关联 group_id"
  device {
    uuid id PK "UUIDv7，应用生成"
    uuid tenant_id "租户，RLS 与索引前缀"
    uuid product_id "product 服务的产品 ID，只存 ID"
    text name "deviceName，产品内未删除设备中唯一"
    boolean enabled "管理状态：启用或禁用"
    timestamptz activate_time "最早的状态事件时间，可空"
    uuid org_id "所属部门，数据范围，可空"
    bytea secret_cipher "设备密钥密文，删除时清空"
    integer key_version "DEK 版本，删除时清空"
    bigint revision "乐观锁，etag 来源"
    timestamptz created_at "创建时间 UTC"
    timestamptz updated_at "更新时间 UTC"
    text created_by "创建主体"
    text updated_by "更新主体"
    timestamptz deleted_at "软删除时间，可空"
  }
  device_connectivity {
    uuid id PK "UUIDv7"
    uuid tenant_id "租户"
    uuid device_id "每设备一行"
    text state "online、offline、sleeping"
    bigint epoch "会话 epoch，按它合并乱序事件"
    timestamptz change_time "状态变化时间"
  }
  device_group {
    uuid id PK "UUIDv7"
    uuid tenant_id "租户"
    text display_name "租户内唯一"
    text type "static 或 dynamic"
    text filter "动态分组的检索 DSL"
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
    display_name  text        NOT NULL DEFAULT '',
    enabled       boolean     NOT NULL DEFAULT true,
    activate_time timestamptz,
    org_id        uuid,
    secret_cipher bytea,
    key_version   integer,
    revision      bigint      NOT NULL DEFAULT 1,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    deleted_at    timestamptz,
    CONSTRAINT pk_device PRIMARY KEY (id),
    CONSTRAINT ck_device_name CHECK (name ~ '^[A-Za-z0-9_@:-]{4,64}$'),
    CONSTRAINT ck_device_display_name CHECK (char_length(display_name) <= 64),
    -- 未删除的设备必须有密文；删除时清空（已删除设备的密钥没有用途）
    CONSTRAINT ck_device_secret CHECK (deleted_at IS NOT NULL OR (secret_cipher IS NOT NULL AND key_version IS NOT NULL))
);

-- 名称只在未删除的设备中唯一，删除后可复用；ON CONFLICT 须重复同一谓词（PG-33）
CREATE UNIQUE INDEX uk_device_tenant_id_product_id_name ON device (tenant_id, product_id, name) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tenant_id_org_id ON device (tenant_id, org_id) WHERE deleted_at IS NULL;

COMMENT ON TABLE device IS '设备：注册信息、凭证与管理状态（租户级，启用 RLS）；连接状态在 device_connectivity';
COMMENT ON COLUMN device.id IS '设备 ID（UUIDv7，应用生成）';
COMMENT ON COLUMN device.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device.product_id IS '所属产品 ID（product 服务，逻辑引用，无外键）';
COMMENT ON COLUMN device.name IS 'deviceName：4 到 64 个字符 [A-Za-z0-9_@:-]，产品内未删除的设备中唯一';
COMMENT ON COLUMN device.display_name IS '设备昵称，空串表示未设置';
COMMENT ON COLUMN device.enabled IS '管理状态：true 启用，false 禁用（与连接状态正交）';
COMMENT ON COLUMN device.activate_time IS '激活时间：已处理的状态事件中最早的事件时间，只会提前、不会推后或清空；为空表示未激活';
COMMENT ON COLUMN device.org_id IS '所属部门 ID（iam，数据范围归属）；为空表示只有全部数据范围与本人范围的创建者可见';
COMMENT ON COLUMN device.secret_cipher IS '设备密钥密文（pkg/crypto 信封加密）；删除设备时清空';
COMMENT ON COLUMN device.key_version IS '加密 secret_cipher 所用的 DEK 版本；删除设备时清空';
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

### 12.4 GORM 模型与查询约定

`pkg/db` 的数据访问入口（ADR-0029，签名以 godoc 为准）：

| 入口 | 用途 |
|---|---|
| `DB.Conn(ctx) *gorm.DB` | 仓储的唯一入口：已绑定 ctx，ctx 中有本库事务时自动加入该事务 |
| `DB.InTx(ctx, fn, opts…)` | 事务入口：设置 `app.tenant_id`（PG-24）、嵌套加入外层事务、`40001` / `40P01` 重试（PG-44）；隔离级别为 `sql.IsolationLevel` |
| `DB.InPipeline(ctx, fn)` | 合并网络往返的事务入口（PG-25）：`Pipeline.QueryRow` 与 `Pipeline.Query` 锁定并读取，`Pipeline.Writes(ctx)` 的写入排队到下一次查询或 COMMIT 一起发送，`Pipeline.Keep` 在失败时只丢弃一组排队的写入；租户规则同 `InTx`，不嵌套、不自动重试；提交结果未知用 `db.IsCommitUnknown` 判断 |
| `DB.ReadRow(ctx, scan, sql, args…)` | 一次往返内以只读事务读取一行 |
| `DB.Tx(ctx) (*gorm.DB, bool)` | 取出 ctx 中本库的事务，供 outbox、inbox、审计与业务数据同事务写入（PG-43） |
| `DB.Gorm() *gorm.DB` | 根句柄，不绑定 ctx、不加入事务、不设置租户上下文；只供自行管理事务的基础组件（如 outbox Relay），业务代码禁止使用 |
| `db.Array(切片)` | 把切片包装为单个数组参数（PG-74） |
| `db.MapError(err)` | GORM / `database/sql` / pgx / SQLSTATE 错误 → errorx 领域错误（PG-47） |
| `db.FromSQLDB(sqlDB, cfg)` | 基于已有 `*sql.DB`（如 `pkg/db/dbtest` 假驱动）构造 DB，供单元测试（PG-75） |

模型（PG-71）：

```go
// 文件：services/device/internal/data/models.go

// deviceModel 对应 device（租户级，启用 RLS）。
type deviceModel struct {
    ID           uuid.UUID  `gorm:"column:id;primaryKey"`
    TenantID     uuid.UUID  `gorm:"column:tenant_id"`
    ProductID    uuid.UUID  `gorm:"column:product_id"`
    Name         string     `gorm:"column:name"`
    Nickname     string     `gorm:"column:nickname"`
    Status       string     `gorm:"column:status"`
    SecretCipher []byte     `gorm:"column:secret_cipher"`
    KeyVersion   int32      `gorm:"column:key_version"`
    Revision     int64      `gorm:"column:revision"`
    CreatedAt    time.Time  `gorm:"column:created_at;autoCreateTime:false"`
    UpdatedAt    time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
    CreatedBy    string     `gorm:"column:created_by"`
    UpdatedBy    string     `gorm:"column:updated_by"`
    DeletedAt    *time.Time `gorm:"column:deleted_at"` // 查询显式过滤，不用 gorm.DeletedAt
}

// TableName 实现 GORM 的 Tabler。
func (deviceModel) TableName() string { return "device" }
```

仓储（PG-72 至 PG-74）：

```go
// deviceInsertColumns 是创建设备时写入的列；不显式 Select 时零值会覆盖列默认值。
var deviceInsertColumns = []string{"id", "tenant_id", "product_id", "name", "nickname", "status",
    "secret_cipher", "key_version", "created_at", "updated_at", "created_by", "updated_by"}

// Create 创建设备；同一产品下名称重复时返回 DEVICE_NAME_DUPLICATED。
func (r *deviceRepo) Create(ctx context.Context, d *biz.Device) error {
    now, actor := r.clock.Now().UTC(), actorOf(ctx)
    m := toDeviceModel(d, now, actor)
    err := r.db.Conn(ctx).Select(deviceInsertColumns).Create(&m).Error
    if db.IsUniqueViolation(err, "uk_device_product_id_name") {
        return biz.ErrDeviceNameDuplicated.WithMetadata("name", d.Name)
    }
    if err != nil {
        return fmt.Errorf("create device: %w", db.MapError(err))
    }
    return nil
}

// Get 读取未删除的设备。
func (r *deviceRepo) Get(ctx context.Context, tenantID, id uuid.UUID) (*biz.Device, error) {
    var m deviceModel
    err := r.db.Conn(ctx).Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).Take(&m).Error
    if errors.Is(err, gorm.ErrRecordNotFound) {
        return nil, biz.ErrDeviceNotFound.WithMetadata("device_id", id.String())
    }
    if err != nil {
        return nil, fmt.Errorf("get device: %w", db.MapError(err))
    }
    return toDevice(&m), nil
}

// AddMembers 把设备加入静态分组，已是成员的忽略；ids 与 deviceIDs 一一对应。
// ON CONFLICT 用 Exec：只用 ? 占位符，数组参数用 db.Array 包装。
func (r *groupRepo) AddMembers(ctx context.Context, tenantID, groupID uuid.UUID, ids, deviceIDs []uuid.UUID) error {
    now, actor := r.clock.Now().UTC(), actorOf(ctx)
    err := r.db.Conn(ctx).Exec(`INSERT INTO device_group_member
            (id, tenant_id, group_id, device_id, created_at, updated_at, created_by, updated_by)
        SELECT m.id, ?, ?, m.device_id, ?, ?, ?, ?
        FROM unnest(?::uuid[], ?::uuid[]) AS m (id, device_id)
        ON CONFLICT (group_id, device_id) DO NOTHING`,
        tenantID, groupID, now, now, actor, actor, db.Array(ids), db.Array(deviceIDs)).Error
    if err != nil {
        return fmt.Errorf("add group members: %w", db.MapError(err))
    }
    return nil
}
```

## 13. 评审速查

| 检查点 | 规则 |
|---|---|
| 新表有全部必备列、单数表名、显式命名的约束与索引 | PG-08 至 PG-12 |
| 每个表和列都有 COMMENT，可空列写明含义 | PG-16、PG-19 |
| 租户表 `ENABLE` + `FORCE` RLS，策略 fail closed，有隔离测试 | PG-22 至 PG-29 |
| 没有物理外键、触发器和存储过程 | PG-18、PG-20 |
| 软删表用部分唯一索引，`ON CONFLICT` 带谓词 | PG-33 |
| RLS 表上的索引只服务 LEAKPROOF 运算符的条件，大表查询的 EXPLAIN 以应用账号在 RLS 下执行，没有 `ALTER FUNCTION … LEAKPROOF` | PG-37、PG-77 |
| 没有 `SELECT *`、字符串拼接 SQL、N+1 查询、深 `OFFSET` | PG-38 至 PG-41 |
| GORM 模型显式列名、关闭自动时间、不用 `gorm.DeletedAt`；插入 `Select` 列、更新用 map、`RETURNING` 列出列名；`Raw` / `Exec` 只用 `?`，数组参数用 `db.Array` | PG-71 至 PG-74 |
| data 层 SQL 有集成测试，单元测试只用 `dbtest` 假驱动 | PG-75 |
| 事务内没有外部调用，事件经 outbox 发出 | PG-43 |
| 迁移只前滚、兼容 N-1，大表变更按安全做法执行，迁移中没有租户表 DML，不用 GORM 自动迁移 | PG-50 至 PG-57、PG-76 |
| 高频流水表按月分区，保留期与删除条件正确 | PG-58 至 PG-62 |
| 敏感字段为 `_cipher` + `key_version`，口令和令牌只存哈希 | PG-63、PG-64 |
| 没有会话级 `SET`、会话级 advisory lock、`LISTEN` / `NOTIFY` | PG-67 |
