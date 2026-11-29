# 0034 P1 iam T6：审计落库与查询、DEK 重新包装

| 项目 | 内容 |
|---|---|
| 编号 | 0034 |
| 日期 | 2026-11-29 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [iam 设计文档](design/iam.md) §6.6、§6.7、§8.2、§8.3、§9.1、§10、§11、§13、§15、§17、§19（T6）；ADR-0025、ADR-0028；[0027 pkg/audit](0027-pkg-audit-and-partition-grants.md)；[0028 iam T1](0028-iam-skeleton-schema-shared-ports.md)；[0031 iam T3](0031-iam-tenant-policy-bootstrap.md)；[0032 iam T4](0032-iam-auth-session-token.md) |

## 一、计划

### 1.1 背景与目标

T1（0028）建好了 `audit_log`、`login_log` 分区表、partman 装配、审计指标与 `AuditService`、`dek` 子命令的桩；P-A2（0027）提供了 `pkg/audit` 与副本 ID 派生；T4（0032）开始写 `login_log`。各服务（含 iam 自身）的审计已经经 outbox 发布到 AUDIT 流，但还没有消费者落库，也查不到。T6 补齐：

- `iam-audit` 消费者：校验、落库、平台租户副本、重复与租户冲突判定，满足 ADR-0028 的确认方式；
- `AuditService` 4 个方法为真实实现：审计日志与登录日志的详情与键集游标列表；
- `iam dek rewrap`：KEK 轮换后重新包装全部过期 DEK，并清理建租户失败留下的孤儿 DEK；每次执行写平台级审计；
- 验证保留期配置生效、分区不足时指标可触发告警；
- biz 单测、data 集成测试、模块内装配集成测试齐全，`make ci` 通过。

### 1.2 范围

- 做：
  - 消费者 durable `iam-audit`（stream `AUDIT`，参数取 `audit.consumer`），装配在 `registerAudit` 的返回组件中，所有副本共同消费，不需要 leader。
  - `AuditService`：`GetAuditLog`、`ListAuditLogs`、`GetLoginLog`、`ListLoginLogs`。
  - `iam dek rewrap` 子命令（平台任务）。
  - 归属之外的最小改动（见 1.3 第 9 条）。
- 不做：
  - 告警规则、看板、runbook、compose 中 DLQ stream 的初始化、observability.md 的 iam 指标段（T7）。
  - 审计导出、哈希链、`BeforeDrop` 归档（P4）；字段重加密（P4，L-25）。
  - 新增迁移、配置键与第三方依赖；修改 `conf`。

### 1.3 方案要点

```mermaid
sequenceDiagram
  autonumber
  participant N as NATS AUDIT
  participant S as service 消费者
  participant B as biz AuditIngest
  participant P as PostgreSQL
  N->>S: 拉取（BatchSize 64，并发 4）
  S->>S: ce-type 不是审计记录 → 跳过（MQ-51）；解码失败 → 拒绝
  S->>B: 记录 + 消息头（ce-id、ce-tenant、主题各段）
  B->>B: 校验（第 2 条）；失败 → 拒绝（rejected，DLQ）
  B->>P: WithTenant(tenant_id)：INSERT … ON CONFLICT DO NOTHING
  alt 未插入
    B->>P: 同事务按 (id, created_at) 回查：可见 → duplicate；不可见 → duplicate_tenant_mismatch（ack，不写副本）
  end
  opt actor_tenant_id = 平台租户 且 tenant_id ≠ 平台租户（原记录 inserted 或 duplicate）
    B->>P: WithTenant(平台租户)：INSERT 副本 … ON CONFLICT DO NOTHING（同样判定 mismatch）
  end
  S-->>N: ack；拒绝 → mq.Permanent 进 dlq.iam.iam-audit；暂时性错误 → 退避 Nak
```

1. **分层**：service 负责解码与读取消息头（biz 不得依赖 mq / proto），把记录转成 `biz.AuditRecord`（前后值为 JSON 字节）连同 `ce-id`、`ce-tenant`、主题段交给 biz；biz 完成全部校验、落库编排与指标；biz 返回的拒绝错误（哨兵 `ErrAuditRejected` 包装原因）由 service 包装为 `mq.Permanent`。副本 ID 函数 `audit.MirrorID` 由 server 注入 biz。
2. **校验**（任一失败即拒绝，计 `rejected` 一次）：
   - 主题为 `audit.{svc}.{entity}.{action}` 四段；`source` = 第 2 段，`action` = 第 4 段（AuditRecord 注释要求）。
   - `id` 为 UUIDv7 且等于 `ce-id`；ID 时间与 `occur_time` 相差不超过 1 天（否则 `GetAuditLog` 的 ±1 天窗口找不到它）。
   - `tenant_id` 非空且等于 `ce-tenant`；`actor_tenant_id ∈ {空, tenant_id, 平台租户}`。
   - `occur_time ∈ [接收时间 − audit.max_age, 接收时间 + audit.max_future_skew]`，接收时间取注入的时钟。
   - 按表的 CHECK 约束预先校验（source / action 正则、actor_type 映射、各长度、`client_ip` 可解析）；`old_value` / `new_value` 单值超过 32 KiB 拒绝。
   - 落库时数据库报 23514（发生时间不在任何已建分区内，或未预见的约束）同样拒绝，进 DLQ（设计 §6.7），分区补齐后可由 DLQ 重放。
   - `RESULT_UNSPECIFIED` 按成功处理；`created_by` / `updated_by` 为 `system:iam`。
3. **重复与副本**：原记录为 duplicate 时仍写副本（两个事务之间崩溃后重投可补齐副本，副本本身幂等）；原记录为 mismatch 时不写副本并 ack。副本冲突同样在平台租户事务内回查判定。计数：`inserted`、`duplicate`、`duplicate_tenant_mismatch` 只按原记录计；副本写入成功计 `iot_iam_audit_mirrors_total`。
4. **查询**：
   - 租户取自调用方（代租户为目标租户），`InSnapshot` 只读事务；不施加数据范围（两张表没有组织列，按租户全量，审计员只读）。
   - 键集游标 `(created_at, id)` 严格递减，`ORDER BY created_at DESC, id DESC LIMIT n+1`，必须带时间范围（分区裁剪，PG-40、PG-61）。
   - 时间窗：只接受 `occur_time >= a`、`occur_time < b` 各至多一个；都缺省为 `[now − 24h, now)`；只给 `>=` 时上界为 now；只给 `<` 时下界为 `b − 24h`；下界须早于上界，跨度不超过 31 天，否则 `INVALID_ARGUMENT`（`field.filter`）。首页解析出的绝对窗口写入游标，翻页沿用，不随 now 漂移；条件摘要包含资源集合、租户与规范化过滤。
   - `tenant` 过滤与输出字段一致（输出 = 副本的 `origin_tenant_id`，否则本租户）：值为本租户时匹配 `origin_tenant_id IS NULL`，其他租户时匹配 `origin_tenant_id = 该租户`。
   - 枚举过滤（`result`、`event`）同时接受短名与完整枚举名（`SUCCEEDED` / `RESULT_SUCCEEDED`），沿用 `ListSessions` 的先例。
   - `GetAuditLog` / `GetLoginLog`：ID 必须是 UUIDv7，按 ID 时间 ±1 天查询；非 v7、不存在或不可见一律 `NOT_FOUND`（通用 reason，proto 没有专用 reason）。
5. **登录日志输出**：`failure_reason` 原样返回落库的小写代码（如 `bad_credentials`、`locked`），`username` 上限 128；修订 `audit_service.proto` 注释使契约与实际一致（只改注释）。`session` 输出 `users/{user}/sessions/{session}`。
6. **`iam dek rewrap`**：
   - 要求配置 `db_platform`，否则立即失败。
   - 先清理孤儿 DEK：平台池 + `AsPlatform` 列出「`tenant` 中不存在且创建超过 1 小时」的 DEK（不限 KEK 版本），再用 `db_dek` 池逐租户 `WithTenant` 删除（删除条件同样带 1 小时），计 `iot_iam_orphan_deks_deleted_total`；之后调用 `Envelope.RewrapDEKs`，孤儿因此不会被重新包装，KEK 已是最新版本的孤儿也能清理。
   - 编排放在 biz（`DEKMaintenance`，端口：孤儿 DEK 的列出与删除、重新包装函数、Auditor、Transactor），便于单测。
   - 执行结束写一条平台级审计：租户 = 平台租户，操作者 `system:iam-cli`，实体 `tenant_data_key`，动作 `rewrapped`，新值含 KEK 版本、重新包装数、删除的孤儿数与是否失败；执行失败时仍尽力写审计并返回原错误（`pkg/audit` 没有失败结果字段，失败写在新值中）。审计经 outbox，由运行中的 `iam serve` 发布。
   - 结果输出到 stdout（一次性进程的指标采不到，输出与审计是主要记录）。
7. **保留期与分区不足**：集成测试断言 `PartitionSpecs` 使用配置的保留期并删除过期分区；以无 DDL 权限的连接池与推进的时钟运行 partman，断言 `iot_db_partman_future_partitions{table} < 2`（`IotIamPartitionShortage` 的触发条件）。告警规则由 T7 写。
8. **追踪**：若 `pkg/mq` 已为每条消息建立带上游 link 的 span，消费者不再重复建；否则在 handler 内建 `iam.AuditIngest` span 并 link `traceparent`。
9. **归属之外的最小改动**：
   - `internal/biz/generate.go`：增加 mockgen 行。
   - `internal/data/dek_orphan.go`（新文件，`DEKStore` 的孤儿列出与删除方法）、`internal/biz/dek*.go`（DEK 维护编排）：设计 §19 的 T6 文件清单没有 DEK 的 biz / data 落点。
   - `server/cmd_bootstrap.go`：删除 `notImplemented` 桩辅助函数；`openToolInfra` 按需打开 `db_platform`。
   - `server/infra.go`：启动时同时校验 DLQ stream（缺失时永久错误无法进入死信，只能反复重投，按 fail-fast 在启动时报错）；`server/testenv_integration_test.go` 的共享 NATS 同时创建 DLQ stream。
   - `api/proto/iot/iam/v1/audit_service.proto` 只改注释并重新生成。
   - 设计文档 §6.6、§6.7、§8.3、§9、§10、§19 与 `CHANGELOG.md` 同步。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam：`AuditService` 由 UNIMPLEMENTED 变为真实实现；新增后台组件 `mq-consumer-iam-audit`；`iam dek rewrap` 子命令可用；启动时多校验 DLQ stream |
| API / proto | 只修订 `audit_service.proto` 注释（时间窗规则、游标绑定窗口、`GetLoginLog` 定位、`failure_reason` 取值、`username` 上限、`tenant` 过滤语义）并重新生成；`buf breaking` 通过 |
| 数据库 / 迁移 | 无新迁移；开始写 `audit_log`，开始删除孤儿 `tenant_data_key` |
| 事件契约 | 开始消费 AUDIT；新增审计实体 `tenant_data_key`（`audit.iam.tenant_data_key.rewrapped`），登记到设计 §10 |
| 配置 / 部署 | 使用 T1 已有的 `audit.*`、`login_log.*`、`db_platform`；部署须预先创建 DLQ stream（T7 的 NATS 初始化） |

### 1.5 风险与回滚

| 风险 | 应对 |
|---|---|
| 集成测试共用一个 NATS，所有 `startServer` 实例挂在同一个 WorkQueue durable 上，互相消费对方的审计 | 审计相关测试为自己单独启动 NATS 容器；共享 NATS 上的串扰只会给别的测试库多写审计行，既有测试不断言 `audit_log` |
| 部署缺 DLQ stream 时 iam 启动失败 | 属于有意的 fail-fast；T7 的 NATS 初始化创建 DLQ，记入 2.4 |
| 约束或分区错误被当成暂时性错误重试 | 预校验覆盖全部 CHECK；23514 映射为拒绝；单测与集成测试覆盖 |
| 删除仍在建的租户的 DEK | 只删除创建超过 1 小时、且租户行不存在的 DEK（建租户是秒级单事务）；删除语句同样带时间条件 |
| 默认时间窗翻页漂移 | 绝对窗口写进游标 |

回滚：iam 尚未发布，回退本提交即可；无迁移。

### 1.6 验证方式

- biz 单测（表驱动 + mockgen + 可控时钟）：每条校验分支、inserted / duplicate / mismatch / 副本各路径与计数、时间窗解析、Get 的 ID 规则、DEK 维护的顺序、计数与审计（含失败路径）。
- service 单测：过滤解析（含 fuzz）、游标绑定、转换、消费者的 ce-type 跳过、解码失败与错误到 `mq.Permanent` 的映射。
- data 集成测试：每个新仓储方法；RLS 隔离（省略租户条件仍隔离）；跨租户主键冲突；超出分区；键集翻页边界（同一时间戳多行）；孤儿 DEK 的列出与删除。
- 模块内装配集成测试（独立 NATS）：重复投递只落一行；五类非法记录进 `dlq.iam.iam-audit`；副本只写平台租户且幂等；跨租户冲突计 `duplicate_tenant_mismatch`；29 天前的重放正常落库；iam 自身业务操作的审计端到端可查；`AuditService` 鉴权矩阵（审计员、无权限用户、APP、SERVICE、未认证、padm 代租户、平台审计员按 `tenant` 过滤副本）；`iam dek rewrap` 真实执行（KEK 轮换后全部重新包装、孤儿被删、平台审计写入 outbox、未配置平台池时失败）；保留期与分区不足指标。
- 收尾：`make test-integration` → `make cover-diff`（变更行 ≥ 80%）→ `make ci`。

## 二、实际改动

### 2.1 变更文件

路径除另有说明外都在 `services/iam/` 下。

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `internal/biz/audit_ports.go` | 审计记录与登录日志读取模型、落库与查询端口、时间窗与游标、过滤结构、指标端口、`ErrAuditRejected`、结果常量、副本 ID 函数类型 |
| 新增 | `internal/biz/audit_ingest.go`、`audit_ingest_test.go` | 审计落库用例：全部校验、原记录与副本写入、duplicate / mismatch 判定、计数 |
| 新增 | `internal/biz/audit_query.go`、`loginlog_query.go` 及 `_test.go` | 查询用例：时间窗解析（含微秒取整）、Get 的 UUIDv7 与 ±1 天、键集分页 |
| 新增 | `internal/biz/dek_ports.go`、`dek_maintenance.go`、`dek_maintenance_test.go` | DEK 维护编排：清理孤儿 → 读取 KEK 版本 → 重新包装 → 平台审计（失败时仍写） |
| 新增 | `internal/biz/mock/mock_audit.go`、`mock_dek.go` | mockgen 生成 |
| 新增 | `internal/data/models_audit.go`、`models_audit_test.go` | `audit_log` 模型、列清单与转换，登录日志读取转换；单测核对模型覆盖迁移的全部列 |
| 新增 | `internal/data/audit_write.go`、`audit_write_integration_test.go` | 落库端口（`ON CONFLICT DO NOTHING`、可见性回查、23514 与 22 类映射为拒绝） |
| 新增 | `internal/data/audit_query.go`、`loginlog_query.go` 及集成测试 | 键集查询（分区键时间范围 + `tenant_id` + `(created_at, id)` 游标）与 Get |
| 新增 | `internal/data/dek_orphan.go`、`dek_orphan_integration_test.go` | 孤儿 DEK 所属租户的列出（平台池 + `AsPlatform`）与删除（`db_dek` 池 `WithTenant`） |
| 新增 | `internal/data/partman_retention_integration_test.go` | 保留期删除过期分区；应用账号无 DDL 权限时 `iot_db_partman_future_partitions` 低于 2 |
| 新增 | `internal/service/audit_consumer.go`、`audit_consumer_test.go` | `mq.Handler`：ce-type 跳过、解码、proto → biz 转换、拒绝映射为 `mq.Permanent` |
| 新增 | `internal/service/audit_service.go`、`audit_convert.go`、`audit_filter.go`、`audit_paging.go` 及 `_test.go`（含 fuzz） | `AuditService` 传输层、输出转换、过滤解析、键集游标与时间窗绑定 |
| 新增 | `internal/service/dek_audit.go`、`dek_audit_test.go` | DEK 维护结果的审计值编码 |
| 新增 | `server/register_audit_consumer.go`、`register_audit_query.go` | 消费者组件与 `AuditService` 装配（`register_audit.go` 只汇总两者） |
| 新增 | `server/cmd_dek_integration_test.go` | `iam dek rewrap` 真实执行（KEK 轮换、孤儿、平台审计、未配置平台池、失败路径） |
| 新增 | `server/register_audit_consumer_integration_test.go`、`register_audit_query_integration_test.go`、`register_audit_integration_test.go` | 消费者（独立 NATS）、查询鉴权矩阵与分页、业务操作到查询的端到端与平台副本 |
| 修改 | `server/register_audit.go`、`server/cmd_dek.go` | 替换 T1 桩 |
| 修改 | `server/cmd_bootstrap.go` | `openToolInfra` 按需打开 `db_platform`（`runToolWith`）；`opsCommands` 包含 dek；删除桩辅助 `notImplemented` 与 `bootstrapCommands` |
| 修改 | `server/infra.go`、`server/testenv_integration_test.go` | 启动时校验 DLQ stream；共享测试 NATS 创建 DLQ stream |
| 修改 | `conf/conf.go`、`conf/conf_test.go` | `audit.consumer.handle_timeout` 校验改为不超过 `ack_wait` 的 80%（与 `pkg/mq` 一致），注释改为单条消息超时 |
| 修改 | `internal/biz/generate.go`、`internal/biz/helpers_test.go` | mockgen 行；测试审计替身在 ctx 已取消时失败（与真实实现一致） |
| 修改 | `internal/data/metrics.go` | 孤儿 DEK 指标的 help 注明只在 CLI 进程内计数 |
| 修改 | `api/proto/iot/iam/v1/audit_service.proto` 与 `api/gen/go/iot/iam/v1/audit_service*.pb.go`、`api/gen/openapi/iot/iam/v1/audit_service.swagger.json` | 只改注释（时间窗、游标绑定、`tenant` 过滤、Get 定位与 NOT_FOUND、`failure_reason` 取值、`username` 上限）并重新生成 |
| 修改 | `docs/design/iam.md` | §4、§6.6、§6.7、§8.3、§9.1、§10、§15、§18、§19 按实现修订 |
| 修改 | `CHANGELOG.md` | Added 条目 |

### 2.2 与计划的偏差

1. **计数口径**：`iot_iam_audit_records_total` 按处理次数计（两次写入都完成后计一次），至少一次投递下重投会再计一次；副本主键被其他租户占用同样计 `duplicate_tenant_mismatch`。进入 DLQ 的消息数以 `iot_mq_dlq_messages_total{consumer="iam-audit"}` 为准。
2. **额外校验**：拒绝没有操作者的记录；32 KiB 上限按 protobuf 大小计（与发布侧截断口径一致，按 JSON 计会误拒合法记录）；22 类数据异常（如 jsonb 中的 `\u0000`）与 23514 一样映射为拒绝。
3. **时间窗取整**：上下界向上取整到微秒（`created_at` 精度），避免驱动截断造成包含判断出错；取整后上下界相等时报 `field.filter`。
4. **追踪**：`pkg/mq` 的消费 span 已以生产方 `traceparent` 为父，未另建 span。
5. **DEK 维护**：孤儿端口返回租户 ID（按游标分页）而不是 DEK 行；删除语句再次确认租户不存在；新增 `KEKVersionFunc` 端口供审计记录 KEK 版本，读取失败按失败处理。审计实体 `tenant_data_key`、动作 `rewrapped`、资源类型 `iam.iot/TenantDataKey`、资源名为空；编码器只在 dek 命令中注册。
6. **conf 修改**：计划不改 `conf`；评审发现 `handle_timeout` 的配置校验比 `pkg/mq` 宽，25s / 30s 这类配置能通过加载却让 `iam serve` 装配消费者时失败，改为一致的规则（默认值不受影响）。
7. **共享测试 NATS 的串扰**：消费者合入后，共享 NATS 上的各测试实例会互相消费审计，`TestAuditQueryWiring` 因此只断言本测试的记录被包含；消费者与端到端用例使用独立 NATS。
8. **过程说明**：DEK 实现线用 `sed` 改了 `cmd_dek_integration_test.go` 中的一处常量，违反「不用脚本改写代码」的约定，结果已经评审与测试确认。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make proto`、`make lint-proto`、`make lint-breaking` | 通过；reason 全局唯一，`docs/api/error-codes.md` 无变化；`buf breaking` 相对 main 兼容 |
| `cd services/iam && go test -race ./...` | 全部通过 |
| `make test-integration` | 全仓 53 个包通过；iam 的 server 包约 270 秒，覆盖消费者（重复投递、五类非法记录进 DLQ、副本幂等、跨租户冲突、29 天前的重放、未知 ce-type）、查询鉴权矩阵与分页、端到端与平台副本、`iam dek rewrap`、保留期与分区不足 |
| `make cover-diff` | 变更行覆盖率 97.08%（964/993，要求 ≥ 80%） |
| `make docs-lint` | 通过（171 个 Mermaid 图） |
| `make ci` | 通过（lint、docs-lint、`-race` 单测、覆盖率门禁：`services/iam/internal/biz` 98.26%、pkg 96.26%；gitleaks 无泄露） |

评审：5 个维度独立评审、每条发现经 2 名怀疑者对抗验证，确认 8 条并已修复（DLQ 重投时的计数口径说明、时间窗亚微秒边界、孤儿 DEK 指标说明、`handle_timeout` 配置校验、29 天重放用例的日期依赖、`WithoutCancel` 用例未生效、无用分支、注释与实现不符），驳回 8 条。

### 2.4 遗留问题与后续事项

| 对象 | 事项 |
|---|---|
| T7 | 部署（compose / iotctl 的 NATS 初始化）须创建 DLQ stream，否则 iam 启动失败 |
| T7 | 告警 `IotIamAuditDLQ` 以 `iot_mq_dlq_messages_total{consumer="iam-audit"}` 为准；`IotIamAuditConsumerLagHigh`、`IotIamPartitionShortage`（`iot_db_partman_future_partitions < 2`）、`IotIamAuditTenantMismatch` 的规则、看板与 runbook（被拒审计按安全事件处置）；observability.md 登记 iam 指标（含孤儿 DEK 指标不被采集的说明） |
| 运维 | DLQ 重放早于最早已建分区的记录会再次被拒（23514），需先确认分区仍在保留期内 |
| proto | `ListLoginLogs` 不支持按 `attempted_tenant_code` 过滤，平台审计员只能逐页查看探测记录 |
| P4 | 审计导出、哈希链、`BeforeDrop` 归档；字段重加密（L-25） |
