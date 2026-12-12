# 0062 pkg/lro 长任务框架与 outbox 优先发布

| 项目 | 内容 |
|---|---|
| 编号 | 0062 |
| 日期 | 2026-12-12 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [device 设计](design/device.md) §6.8～6.10、§7.2、§8.3、§10「总量」、§13、§16、§17、§19 P-D5；[ADR-0036](adr/0036-long-running-task-framework.md)；[0057](0057-device-design-and-contracts.md)（`iot.event.v1.TaskStep`） |

## 一、计划

### 1.1 背景与目标

device 的导入导出（T5）以及之后 iam、data、ota 的长任务都依赖 ADR-0036 的「服务库任务表 + TASKS 流分步消息」，但 `pkg` 中还没有这套框架；device 设计第 10 节「总量」还要求 outbox relay 先发布吊销类记录，避免批量创建与导入的 outbox 高峰推迟 `access_revoked`。

目标：

1. 新增 `pkg/lro`，按设计第 16 节的接口形态实现任务表 DDL、`Store`（终态钩子）、事务步骤、收尾步骤、`Runner`、`Cleaner` 与 `iot_lro_*` 指标。
2. `pkg/mq/outbox` 增加 `RelayConfig.PrioritySubjects`、部分索引 `idx_mq_outbox_subject_id` 与指标 `iot_mq_outbox_priority_lag_seconds`，未配置时行为不变。

### 1.2 范围

- 做：
  - `pkg/lro`：`SchemaUp` / `SchemaDown` / `Migration`（goose Go 迁移，参照 `pkg/dekstore`）、`Store`、`Step` / `StepContext`、`Runner`、`Cleaner`、`Transactor` 与平台只读列出的适配、指标。
  - `pkg/mq/outbox`：`mq_outbox` 的部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL`（只加索引、不改列，`SchemaUp` 幂等）、优先 subject 的批次锁定与积压延迟指标；`pkg/mq/metrics.go` 增加对应的 gauge。
  - 文档：设计第 16 节、第 19 节勘误与 ADR-0036 中的接口形态按实际 API 修订；`docs/standards/messaging-nats.md` MQ-40 登记配置项。
  - 单元测试（表驱动、可控时钟、无 sleep）与集成测试（testcontainers PostgreSQL + NATS），覆盖 P-D5 验收的每一项。
- 不做：
  - device 的任务表迁移、导入导出步骤、清理组件的装配（T1、T5）。
  - 任务状态推送（ADR-0036 约定 10，P2 push 落地时提供）。
  - 任务列表查询（由服务的 data 层按 DDL 固定的列直接查询，ADR-0036 约定 1）。

### 1.3 方案要点

**任务表**（`SchemaUp(table, Roles)`）：列与 ADR-0036 约定 1 一致；`state`、`pending_state`（只在 `running` 时非空）、`progress_percent`、`step`、`end_time` 与终态的一致性用 CHECK 约束；`params` ≤ 8 KiB、`checkpoint` ≤ 256 KiB 由 Go 校验并以 CHECK 兜底。索引：`(tenant_id, kind, created_at)`、`(tenant_id, created_by, created_at)`、清理用的 `(state, progress_time) WHERE state IN ('queued','running')` 与 `(end_time) WHERE state IN ('succeeded','failed','canceled')`。启用 RLS（租户策略 + 平台策略），平台账号先 `REVOKE ALL` 再只授予 `SELECT`。

**步骤执行**（一条 `TaskStep` 消息一步）：

```mermaid
sequenceDiagram
  autonumber
  participant Q as TASKS（durable svc-task-kind）
  participant R as lro.Runner
  participant S as 服务步骤
  participant D as PostgreSQL
  Q->>R: TaskStep(tenant, task, kind, step)
  R->>D: 短事务读取任务行（不加锁）
  alt 行不存在、已终态或 step 不一致
    R-->>Q: ack（跳过）
  else 运行中且已请求取消
    R->>R: 跳过 Prepare
  else
    R->>S: Prepare（事务外，可重做）
  end
  R->>D: InTx：SELECT … FOR UPDATE，复核状态与 step
  alt 已请求取消（未在收尾）
    R->>D: 有收尾步骤：pending_state=canceled，outbox 写收尾消息；否则 canceled + OnTerminal
  else
    R->>S: Apply(tx, task, prepared, sc)
    S->>R: Advance / Succeed / Fail / Finish
    R->>D: 更新任务行；Advance 与 Finish 经 outbox 写下一步消息；终态时 OnTerminal
  end
  R->>D: COMMIT
  R->>S: 提交后 AfterTerminal（仅刚进入终态时）
  R-->>Q: ack
```

- 失败：`Prepare` / `Apply` / 提交返回错误时按 `pkg/mq` 退避重投；错误带 `mq.Permanent` 或是最后一次投递（`NumDelivered ≥ MaxDeliver`）时，先在新事务内把任务置为 `failed`（不经收尾，经终态钩子），再返回原错误让消息进入 DLQ。步骤超过 `HandlerTimeout` 时 ctx 到期，按同一规则处理。
- 收尾：注册 `Finalizer` 时，取消与 `Finish(to, err)` 写入 `pending_state` 并排入收尾步骤；框架执行收尾步骤时只核对状态与步骤号、不检查取消标记，`Apply` 结束后（调用 `Succeed` 或不给出结果）任务一律进入 `pending_state`，收尾恰好执行一次；收尾步骤返回错误时按重投处理，最后一次投递失败直接 `failed`。
- 钩子：五条终态路径（步骤结果、排队中取消、永久错误、最后一次投递失败、清理置失败）都在同一事务内调用 `OnTerminal`；事务提交后由 `Store.Committed` 调用 `AfterTerminal`，回滚时不调用。

**清理**（`Cleaner`，leader 组件）：平台账号在只读事务中列出 `(tenant_id, id)`（结束超过保留期、排队中或运行中超过 `stuck_after` 未推进），再逐个租户在应用账号的事务中删除、置失败（经终态钩子并复核条件）；每轮调用一次平台审计回调。

**outbox 优先发布**：配置 `PrioritySubjects` 时，每批先逐个优先 subject 在部分索引 `idx_mq_outbox_subject_id` 上按 ID 锁定待发布记录，再用其他记录补满本批；积压统计另取每个优先 subject 中 ID 最小的一条（同样走该索引），刷新 `iot_mq_outbox_priority_lag_seconds{svc}`。未配置时 SQL 与原来相同。

**指标**（`iot_lro_*`，标签 `svc`、`kind` 等低基数取值）：创建数、步骤结果与耗时、进入终态的次数（按状态与路径）、`AfterTerminal` 失败数、清理数。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 无（只新增库；device T1、T5 接入） |
| API / proto | 无（使用 0057 的 `iot.event.v1.TaskStep`） |
| 数据库 / 迁移 | 新增任务表 DDL 供服务迁移复用；`mq_outbox` 新增部分索引 `idx_mq_outbox_subject_id`（列不变，`outbox.SchemaUp` 以 `CREATE INDEX IF NOT EXISTS` 幂等建立；每条 outbox 记录写入时多一次索引插入） |
| 事件契约 | `task.<svc>.<kind>`、`iot.<svc>.<kind>.step_scheduled.v1`（ADR-0036 约定 2） |
| 配置 / 部署 | `outbox.priority_subjects`（可选，默认空）；新增指标 `iot_lro_*` 与 `iot_mq_outbox_priority_lag_seconds` |

### 1.5 风险与回滚

- 优先发布改变了优先 subject 与其他记录之间的发布顺序，只对按 `revision` 合并的消费方安全，配置时须在服务设计中说明（device 第 10 节已说明）。
- 任务表结构是服务迁移的一部分，只做兼容新增；回滚应用版本不需要回滚表结构。
- 本改动只新增库与可选配置，回滚即回退代码。

### 1.6 验证方式

- `cd pkg && go build ./... && go vet ./... && go test -race ./lro/... ./mq/...`
- `go test -tags integration -race ./lro/... ./mq/outbox/...`：步骤号去重；检查点与下一步消息同事务（延迟约束触发器模拟提交失败）；任意步骤之间杀掉执行者后结果不变；取消在步骤事务内生效；收尾路径（含收尾步骤最后一次投递失败直接 FAILED）；五条终态路径的两个钩子（回滚时不调用 `AfterTerminal`）；优先 subject 先发布（未配置时顺序不变），普通积压 50 万条时优先探测与优先积压统计走 `idx_mq_outbox_subject_id`（EXPLAIN、探测耗时、优先记录发布延迟与 relay 吞吐记入本记录）；最后一次投递置 FAILED；超过 `HandlerTimeout` 按重投处理且最后一次置 FAILED；`Cleaner` 只以平台账号读取、按租户写入。
- `pkg/lro` 单元测试覆盖率 ≥ 80%；golangci-lint 0 问题。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/lro/doc.go` | 包说明与接入方式 |
| 新增 | `pkg/lro/schema.go` | `Roles`、`SchemaUp`、`SchemaDown`、`Migration`（goose Go 迁移） |
| 新增 | `pkg/lro/task.go` | `State`、`Task`、大小上限、`ErrNotFound` / `ErrFinished` / `ErrInvalidTask`、终态路径常量 |
| 新增 | `pkg/lro/store.go` | `Store`、`NewStore`、`StoreOptions`、`OnTerminal` / `AfterTerminal`、`Create` / `Get` / `RequestCancel` / `Committed`、`StepEventType` |
| 新增 | `pkg/lro/step.go` | `Step`、`StepContext`（`Advance` / `Succeed` / `Fail` / `Finish`） |
| 新增 | `pkg/lro/runner.go` | `Runner`、`RunnerOptions`、`NewRunner` |
| 新增 | `pkg/lro/cleaner.go` | `Cleaner`、`CleanerOptions`、`CleanupStats`、`Elector`、`ErrStuck` |
| 新增 | `pkg/lro/tx.go` | `Transactor`、`PlatformLister` 与基于 `pkg/db` 的 `NewTransactor`、`NewPlatformLister` |
| 新增 | `pkg/lro/repo.go` | 任务表的 SQL 读写（内部） |
| 新增 | `pkg/lro/metrics.go` | `Metrics`、`NewMetrics`（`iot_lro_*`） |
| 新增 | `pkg/lro/*_test.go` | 单元测试：内存任务表、outbox 与事务替身（回滚恢复快照）；假驱动覆盖 SQL 层的错误分支 |
| 新增 | `pkg/lro/lro_integration_test.go` | 集成测试（PostgreSQL 17 + NATS 2.15，真实 outbox relay 与 `mq.Consumer`） |
| 修改 | `pkg/mq/outbox/relay.go` | `RelayConfig.PrioritySubjects`（校验为完整 subject）；刷新与清零 `iot_mq_outbox_priority_lag_seconds` |
| 修改 | `pkg/mq/outbox/store.go` | 逐个优先 subject 锁定（`lockPriority`，走部分索引）、合并后按 ID 排序、普通记录补满；优先积压年龄单独一条语句（`priorityOldest`，同样走部分索引） |
| 修改 | `pkg/mq/outbox/schema/up.sql` | 部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL`（`IF NOT EXISTS`） |
| 修改 | `pkg/mq/metrics.go` | 新增 gauge `iot_mq_outbox_priority_lag_seconds{svc}` 与 `OutboxPriorityLag` |
| 修改 | `pkg/mq/outbox/store_test.go` | `lockBatch` 优先路径（多个优先 subject、剩余名额、排序、失败分支）与优先积压统计的表驱动用例 |
| 新增 | `pkg/mq/outbox/relay_test.go`、`relay_integration_test.go` | 优先延迟指标与配置校验；真实 PG + NATS 上「优先记录在第一批发布、未配置时按 ID 顺序」；普通积压 50 万条时的索引、EXPLAIN 与实测（`-short` 时跳过） |
| 修改 | `docs/design/device.md` | 第 16 节 `pkg/lro` 接口形态按实际 API 修订；第 19 节末尾追加勘误 |
| 修改 | `docs/adr/0036-long-running-task-framework.md` | 约定 1、4、5、6 与确认方式中的接口描述按实际 API 修订（ADR 仍为「提议」） |
| 修改 | `docs/standards/messaging-nats.md` | MQ-40 登记配置项 `outbox.priority_subjects`（默认为空、只接受完整 subject）与索引由 `outbox.SchemaUp` 建立 |
| 新增 | `docs/0062-pkg-lro-outbox-priority.md` | 本改动记录 |

**API 摘要**（device T1、T5 以此为契约）：

```go
func SchemaUp(table string, r Roles) (string, error)
func SchemaDown(table string) (string, error)
func Migration(version int64, table string, r Roles) (*goose.Migration, error)

type OnTerminal func(ctx context.Context, tx *gorm.DB, t *Task, to State) error
type AfterTerminal func(ctx context.Context, t *Task, to State) error // 错误只计数、记 WARN，不重试
type StoreOptions struct {
    Service       string // 必填：subject、ce-type、指标与 updated_by=system:<svc>
    OnTerminal    OnTerminal
    AfterTerminal AfterTerminal
    Clock         clock.Clock
    IDs           idgen.Generator
    Metrics       *Metrics
    Logger        *slog.Logger
}
func NewStore(table string, w *outbox.Writer, opts StoreOptions) (*Store, error)
func (s *Store) Create(ctx context.Context, tx *gorm.DB, t *Task) error
func (s *Store) Get(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID) (*Task, error)
// 已请求取消、已 canceled 或收尾目标为 canceled：(当前任务, false, nil)；
// 已 succeeded / failed 或收尾目标为二者之一：(当前任务, false, ErrFinished)。
func (s *Store) RequestCancel(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID, by string) (*Task, bool, error)
func (s *Store) Committed(ctx context.Context, t *Task)

type Transactor interface {
    InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context, tx *gorm.DB) error) error
}
type PlatformLister interface {
    InReadOnly(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error
}
func NewTransactor(pool *db.DB) Transactor
func NewPlatformLister(pool *db.DB) PlatformLister

func NewRunner(conn *mq.Conn, store *Store, tx Transactor, opts RunnerOptions) (*Runner, error)
func NewCleaner(store *Store, platform PlatformLister, tx Transactor, opts CleanerOptions) (*Cleaner, error)
func (c *Cleaner) RunOnce(ctx context.Context) (CleanupStats, error)
```

**指标**：`iot_lro_tasks_created_total{svc,kind}`、`iot_lro_steps_total{svc,kind,result}`（`advanced` / `finishing` / `ended` / `skipped` / `failed` / `error`）、`iot_lro_step_duration_seconds{svc,kind}`、`iot_lro_tasks_finished_total{svc,kind,state,path}`（`path` 为 `step` / `cancel` / `error` / `max_deliver` / `cleanup`，提交后计数）、`iot_lro_after_terminal_errors_total{svc,kind}`、`iot_lro_cleanup_tasks_total{svc,action}`；`iot_mq_outbox_priority_lag_seconds{svc}`（只在配置了优先 subject 时输出）。

### 2.2 与计划的偏差

计划的范围与验证项都已完成。本分支原基于 `d932fd3`，收尾时变基到第 3 轮定向复核后的 `main`（`199e539`，设计提交已修订为 `d07fdc0`），与设计终稿（第 16、19 节，ADR-0036 约定 3～5，MQ-40、MQ-43 与 mq 指标表）逐项核对。实现中确定的以下细节与第 16 节原先的接口形态有出入；第 16 节代码块与 ADR-0036 的接口描述已按实际 API 修订，并在设计第 19 节末尾登记勘误（第 1～8 条与第 12 条，已经设计负责人确认）：

1. **迁移的形态**：参照 `pkg/dekstore`，提供 `SchemaUp(table, Roles) (string, error)`、`SchemaDown` 与 `Migration(version, table, Roles)`，而不是 `SchemaUp(ctx, *sql.Tx, table, roles) error`。表名不超过 24 字节（派生的最长索引名不超过 63 字节）。除两个清理用的部分索引外，`SchemaUp` 也建立第 8.2 节为 `device_task` 列出的两个列表索引 `(tenant_id, kind, created_at)`、`(tenant_id, created_by, created_at)`，它们只用框架定义的列。
2. **大小上限**：`params` ≤ 8 KiB、`checkpoint` ≤ 256 KiB，新增 `result` ≤ 64 KiB；只由 `Store` 按输入的字节数校验。jsonb 的输出文本会插入空格，长度与输入不同，在库内用 `octet_length(x::text)` 判定会误拒合规的输入，所以库内 CHECK 只保证状态、收尾目标、结束时间的一致性，以及 `params` 是 JSON 对象。
3. **`NewRunner` 增加 `conn *mq.Conn` 参数**：Runner 内部要创建 `mq.Consumer`，需要连接。`RunnerOptions.Consumer` 的 `Service`、`FilterSubjects`、`Handler` 由框架确定；`MaxDeliver`、`AckWait`、`HandlerTimeout` 的默认值在构造时写入 spec，判定「最后一次投递」时使用的值因此与消费者一致。
4. **`RequestCancel` 增加 `by string`**：写入 `updated_by`，记录请求取消的人。
5. **`AfterTerminal` 返回 `error`**：ADR 约定它「失败只计数」，由框架计入 `iot_lro_after_terminal_errors_total` 并记 WARN 日志，服务不用自己计数。
6. **`NewCleaner` 返回 `(*Cleaner, error)`**：`CleanerOptions` 增加 `Interval`（默认 1 小时）、`BatchSize`（默认 500，每轮至多 20 批）、`Elector`（必填）与 `Logger`，`Audit` 改为必填。每次运行都调用一次 `Audit`（PG-28），删除数与置失败数为 0 时也调用。卡住的任务以 `ErrStuck`（`DEADLINE_EXCEEDED` / `TIMEOUT`）置为失败。
7. **`StoreOptions` 增加 `Service`（必填）、`Clock`、`IDs`、`Metrics`、`Logger`**。服务名同时是 ce-type 的一段，要求为 `^[a-z][a-z0-9_]{0,31}$`，任务种类同样。
8. **步骤结果的语义**：
   - 普通步骤中 `Succeed` 与 `Fail` 直接进入终态。
   - 收尾步骤按终稿（ADR-0036 约定 5）执行：框架只核对状态与步骤号、不检查取消标记，`Apply` 结束后（调用 `Succeed` 写入最终结果，或不给出结果）任务一律进入 `pending_state`；收尾步骤中调用 `Advance`、`Fail`、`Finish` 返回 `ErrInvalidTask`（`pending_state` 写入后不再改变，收尾只执行一次）。此前的实现允许收尾步骤 `Advance` 分多步、`Fail` 改为失败，核对终稿后去掉。
   - `Fail` 是步骤的正常结果：提交 `failed` 后 ack，消息不进入 DLQ。只有返回的错误（`mq.Permanent`、包装 `ErrInvalidTask` 的错误、最后一次投递仍失败）才先置 `failed` 再进入 DLQ。永久错误发生后如果置失败也没有成功，框架去掉永久标记，下次投递再试，任务不会停在运行中。
9. **取消时不调用 Apply**：普通步骤看到取消标记时，框架不执行 `Prepare` / `Apply`，直接进入收尾或 `canceled`；剩余 pending 行由导入的收尾步骤计为 `NOT_PROCESSED`，与终稿第 6.8 节一致。
10. **`Error` 的映射**：用 `grpcx.ToStatus(err, "<svc>.iot", …)` 生成，与 gRPC 错误一致：带 `ErrorInfo`，内部错误不暴露原始消息。
11. **文件归属**：`iot_mq_outbox_priority_lag_seconds` 在 `pkg/mq/metrics.go` 的 `mq.Metrics` 中注册（终稿已把该文件列入归属），只新增字段与方法。新增的 outbox 测试放在 `relay_test.go` 与 `relay_integration_test.go`（归属 `{relay,store}*.go`），没有修改 `outbox_integration_test.go`：它的 `newITEnv` 已连续执行两次 `SchemaUp`，覆盖了加索引后的幂等性，索引定义由 `TestIntegrationRelayPriorityBacklog` 断言。`PrioritySubjects` 只接受完整 subject，不接受通配符。另按收尾要求修改了归属之外的设计第 16、19 节、ADR-0036 与 `messaging-nats.md`（第 19 节勘误已登记）。
12. **`RequestCancel` 对收尾中任务的返回值**：终稿要求收尾中再取消时，目标为取消返回当前任务、目标为成功或失败返回「任务已结束」。实现为：目标为 `canceled` 返回 `(当前任务, false, nil)`；目标为 `succeeded` / `failed` 与已是二者之一的终态一样返回 `(当前任务, false, ErrFinished)`，服务映射为 `DEVICE_TASK_FINISHED`（metadata `state` 取 `State` 或 `PendingState`）。两种情况都不修改任务，服务据 `changed=false` 不写审计。评审第 1 条修复时收尾中一律返回 `nil` 错误，核对终稿后改为此形态。
13. **outbox 优先探测的写法**（终稿第 19 节 P-D5 新增）：`up.sql` 增加部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL`（`CREATE INDEX IF NOT EXISTS`，不改列）。原实现用一条 `subject = ANY(?) ORDER BY id` 锁定全部优先记录，改为逐个优先 subject 锁定剩余名额，合并后按 ID 排序；年龄统计原来与积压计数在同一次扫描中取得，改为单独一条语句，经 `LATERAL` 取每个优先 subject 中 ID 最小的一条。实测发现两条语句写成等值条件 `subject = ?` 时不稳定：规划器把 subject 视为常量，认为 `idx_mq_outbox_id` 已满足 `ORDER BY id`，在 `LATERAL` 参数或通用计划（`pkg/db` 默认缓存预编译语句，执行 5 次后可能改用通用计划）下按平均选择度估算优先记录很多，于是沿 `idx_mq_outbox_id` 扫过整个普通积压（50 万条时统计语句 128～165 ms，`Rows Removed by Filter: 500001`）。改为上下界相同的范围条件 `subject >= ? AND subject <= ?` 并按 `(subject, id)` 排序：只有 `idx_mq_outbox_subject_id` 能免排序地给出这个顺序，其他路径都要读完全部积压再排序，实际取值计划与 `EXPLAIN (GENERIC_PLAN)` 都走该索引（第 2.3 节）。
14. **用脚本改动代码**（违反「不用脚本改写代码」的约定，如实登记）：`pkg/lro/schema.go` 有一次用 Python 脚本修改，结果已人工逐行审阅；收尾时 `pkg/mq/outbox/relay_integration_test.go` 用 `sed` 删除了一行未使用的 import，结果已审阅。其余改动都是直接编辑。

没有新增第三方依赖，`pkg/go.mod` 不变。

**评审意见的处理**（11 条全部成立并已处理；第 1 条与第 10 条在收尾时按终稿再次调整，见第 12 条与下表）：

| 评审意见 | 结论 | 处理 |
|---|---|---|
| `RequestCancel` 对 `Finish` 进入的收尾中的任务设置取消标记并返回 `changed=true`，但收尾后仍进入原目标终态 | 成立 | 任务已在收尾中（`pending_state` 非空）时不修改任务、返回 `changed=false`；按终稿，目标为 `canceled` 时错误为空，目标为 `succeeded` / `failed` 时返回 `ErrFinished`（第 12 条）。单测覆盖三种收尾目标；集成测试在「配额失败收尾期间再次取消」中断言 `ErrFinished`、`changed=false`、任务行的 `updated_by` 未变、终态仍为 `failed`，在「由取消触发的收尾」中断言收尾期间再取消错误为空、`changed=false` |
| `Prepare` / `Apply` panic 时越过 `Runner`，最后一次投递进入 DLQ 而任务停在运行中 | 成立 | `process` 在解码后 `recover`：`pkg/db` 已回滚事务并重新 panic，这里转为错误交给 `fail` 判定（未到最后一次投递时重投，最后一次先置 `failed` 再进入 DLQ）；内存事务替身同样回滚后重新 panic，`TestRunnerPanic` 覆盖两种投递次数 |
| `fail` 的过期分支（任务已终态或步骤号已前进）仍返回错误，消息进入 DLQ | 成立 | 改为 `resultSkipped`（ack 跳过），与 `run` 中其他过期判定一致；单测「Prepare 期间任务被其他副本推进时跳过」改为断言最后一次投递返回 `mq.ErrSkip` |
| `AfterTerminal` 使用带 `HandlerTimeout` 截止时间的 ctx，时限偏紧时基本不会成功 | 成立 | Runner 在提交后以 `context.WithoutCancel` 加独立时限调用 `Store.Committed`。原 `failTimeout` 改为 `settleTimeout = max((AckWait − HandlerTimeout) / 3, 1s)`，置失败的事务与 `AfterTerminal` 各用一个，两者加上 `HandlerTimeout` 不超过 `AckWait`（默认 30s / 15s 时各 5s）。`Store.Committed` 仍使用调用方的 ctx（服务在 `RequestCancel` 后调用），不在库内固定时限 |
| 「超过 HandlerTimeout」只测了 `Prepare` 超时，没有测持有行锁时 `Apply` 超时 | 成立 | 新增集成子用例「Apply 在事务内超过 HandlerTimeout 时回滚并重投，最后一次置 FAILED」：业务行写入后执行 `pg_sleep(30)`；超时一次后重投成功；每次都超时时最后一次投递置 `failed`（`DEADLINE_EXCEEDED`，`attempt = 3`），业务行没有残留，`OnTerminal` 与 `AfterTerminal` 各一次。测试配置 `AckWait 2s`、`HandlerTimeout 1s`，`settleTimeout` 取下限 1s，置失败的事务能重新锁住同一行 |
| 「杀掉执行者」用例实际是优雅停止与注入错误，范围比描述大 | 成立 | 原用例改名为「停掉执行者（优雅停止与注入错误）」；新增「执行者崩溃（断开连接、不 ack）后由新执行者在 AckWait 到期后接手」：直接关闭执行者的 NATS 连接模拟进程崩溃，覆盖「Prepare 中崩溃、消息不 ack，AckWait 到期后由新执行者执行」与「业务写入后断开连接、事务提交成功但 ack 丢失，重投被跳过」两种情况，每步业务行恰好一行，第 3 步只执行一次 Apply |
| 任务表 `created_at` / `updated_at` 没有 `DEFAULT now()`；`kind` 没有库内约束 | 成立 | 两列改为 `NOT NULL DEFAULT now()`（PG-12；写入值仍取自 `pkg/clock`）；新增 `ck_<表>_kind CHECK (kind ~ '^[a-z][a-z0-9_]{0,31}$')`，与 Go 侧 `validKind` 相同；`TestSchema` 断言，集成测试断言不合规的种类违反 CHECK（23514） |
| 缺少 PG-29 的隔离测试；平台账号权限检查漏了 `INSERT`、`TRUNCATE` | 成立 | 新增集成子用例「租户隔离」：租户 A 的事务只看到本租户、`Get` 租户 B 的任务返回 `ErrNotFound`、改写租户 B 的任务影响 0 行；向租户 B 插入、把本租户任务改到租户 B 都返回 42501；未设置租户时 `InTx` 返回 `ErrTenantRequired`、连接池直连报错。迁移子用例的 `has_table_privilege` 增加 `INSERT`、`TRUNCATE` |
| `iot_lro_step_duration_seconds`、`steps_total`、`tasks_finished_total` 没有经 `metrics.ObserveCtx` / `AddCtx` 记录（OBS-20） | 成立 | 三者与 `tasks_created_total`、`after_terminal_errors_total` 改用 `metrics.ObserveCtx` / `metrics.AddCtx` |
| `iot_mq_outbox_priority_lag_seconds` 与 `outbox.priority_subjects` 没有登记到 `messaging-nats.md` | 成立 | 第 3 轮复核（`d07fdc0`）已在指标表登记 `iot_mq_outbox_priority_lag_seconds`、在 MQ-40 写明 `RelayConfig.PrioritySubjects`；收尾时在 MQ-40 补登配置项 `outbox.priority_subjects`（默认为空、只接受完整 subject）与索引由 `outbox.SchemaUp` 建立 |
| `repo.go` 注释把禁止 `SELECT *` 的规则写成 PG-31 | 成立 | 改为 PG-38 |

### 2.3 验证结果

以下为变基到 `199e539` 并完成终稿核对后的结果。提交后又移到 main 的 `1281e64`（0060 P-D3、0061 P-D4 已合入）之上：只有设计第 19 节末尾的勘误段与 P-D3、P-D4 的勘误冲突，三段都保留；随后在 `1281e64` 上重跑 `make ci`，通过（退出码 0）。

| 命令 | 结果 |
|---|---|
| `cd pkg && go test -race -count=1 -cover ./lro/ ./mq/outbox/` | 通过；`pkg/lro` 95.2%、`pkg/mq/outbox` 99.0% |
| `cd pkg && go test -tags integration -race -count=1 -run TestIntegrationLRO ./lro/` | 通过（15 个子用例） |
| `cd pkg && go test -tags integration -count=1 -run TestIntegrationRelayPriority -v ./mq/outbox/` | 通过；积压 50 万条的实测见下文 |
| `cd pkg && go test -race -count=1 -tags integration -covermode=atomic -coverpkg=./... -coverprofile=../.cache/cover-integration/pkg.out ./...`（`make test-integration` 对 pkg 模块执行的命令；本次只改动 pkg，其他模块未执行） | 全部通过（35 个包） |
| `golangci-lint run --build-tags integration ./lro/... ./mq/...`（pkg 模块） | 0 issues |
| `make ci BASE=main` | 通过（exit 0）：golangci-lint 各模块 0 issues、错误码一致性、archcheck、actionlint、`lint-tidy`、markdownlint 0 issues、Mermaid 290 个图校验通过、改动记录命名检查、单元测试全部通过、脚本自测通过；`covercheck` pkg 96.33%、protocol 98.49%、apigw / iam / product biz 98.99% / 98.26% / 95.40%；变更行覆盖率 95.60%（825/863，合并 pkg 集成覆盖率）；gitleaks 无泄漏 |

**outbox 优先探测实测**（`TestIntegrationRelayPriorityBacklog`，WSL2 本机 testcontainers，postgres:17.11、nats:2.15.2；普通积压 500000 条 + 1 条优先记录，`ANALYZE` 后测量；relay 批量 500）：

| 指标 | 结果 |
|---|---|
| 单次优先探测（`lockPriority`，连续 20 次，超过计划缓存改用通用计划的 5 次）最长耗时 | 1.33 ms（EXPLAIN ANALYZE 执行 0.023 ms，读 5 个缓冲块） |
| 整批锁定（1 条优先 + 499 条普通）最长耗时 | 3.88 ms |
| 优先积压年龄统计（`priorityOldest`）执行耗时 | 0.027 ms；同一语句写成等值条件时沿 `idx_mq_outbox_id` 扫过全部积压，128～165 ms |
| 积压统计（含全量计数，每 `stats_interval` 一次）| 35 ms |
| 优先记录的发布延迟 | 自 relay 启动 56 ms（第一批第一条，DOMAIN 序号 1）；自写入 189 ms（含测量前的 EXPLAIN 与 40 次锁定） |
| relay 吞吐 | 前 50000 条用时 1.01 s，约 4.9 万条/秒 |

优先探测的执行计划（实际取值）：

```text
Limit  (cost=0.42..8.46 rows=1 width=472) (actual time=0.012..0.013 rows=1 loops=1)
  Buffers: shared hit=5
  ->  LockRows  (cost=0.42..8.46 rows=1 width=472) (actual time=0.012..0.013 rows=1 loops=1)
        ->  Index Scan using idx_mq_outbox_subject_id on mq_outbox  (cost=0.42..8.45 rows=1 width=472) (actual time=0.008..0.009 rows=1 loops=1)
              Index Cond: ((subject >= 'dom.device.device.access_revoked'::text) AND (subject <= 'dom.device.device.access_revoked'::text))
              Filter: ((published_at IS NULL) AND (dead_at IS NULL) AND ((next_attempt_at IS NULL) OR (next_attempt_at <= now())))
Execution Time: 0.023 ms
```

优先探测的通用计划（`EXPLAIN (GENERIC_PLAN)`）：

```text
Limit  (cost=0.42..449.99 rows=250 width=472)
  ->  LockRows  (cost=0.42..4496.05 rows=2500 width=472)
        ->  Index Scan using idx_mq_outbox_subject_id on mq_outbox  (cost=0.42..4471.05 rows=2500 width=472)
              Index Cond: ((subject >= $2) AND (subject <= $3))
              Filter: ((published_at IS NULL) AND (dead_at IS NULL) AND ((next_attempt_at IS NULL) OR (next_attempt_at <= $1)))
```

优先积压年龄统计的执行计划（实际取值；通用计划同样是 `Index Scan using idx_mq_outbox_subject_id`）：

```text
Aggregate  (cost=2.24..2.25 rows=1 width=8) (actual time=0.014..0.014 rows=1 loops=1)
  ->  Nested Loop  (cost=0.42..2.24 rows=1 width=8) (actual time=0.011..0.011 rows=1 loops=1)
        ->  Function Scan on unnest p  (cost=0.00..0.01 rows=1 width=32) (actual time=0.002..0.003 rows=1 loops=1)
        ->  Limit  (cost=0.42..2.21 rows=1 width=50) (actual time=0.007..0.007 rows=1 loops=1)
              ->  Index Scan using idx_mq_outbox_subject_id on mq_outbox  (cost=0.42..4464.80 rows=2500 width=50) (actual time=0.006..0.006 rows=1 loops=1)
                    Index Cond: ((subject >= p.subject) AND (subject <= p.subject))
Execution Time: 0.027 ms
```

集成用例与 P-D5 验收项的对应：

| 验收项 | 用例 |
|---|---|
| 步骤号去重 | 「步骤推进、步骤号去重与终态钩子」：任务完成后重发第 0、2、4 步的消息，全部跳过，业务行不重复 |
| 检查点与下一步消息同事务（模拟提交失败） | 「检查点与下一步消息同事务」：用延迟约束触发器让推进到第 2 步的事务在 COMMIT 时失败，检查点、下一步的 outbox 记录与业务行都没有留下；去掉触发条件后任务完成，每步恰好一条消息 |
| 任意步骤之间杀掉执行者后结果不变 | 「停掉执行者」：每一步优雅停止旧执行者、换一个新的，并以返回错误注入「事务之前崩溃」与「业务写入之后、提交之前崩溃」（消息 NAK 后重投）；「执行者崩溃」：直接关闭执行者的 NATS 连接，覆盖 Prepare 中崩溃（不 ack，AckWait 到期后由新执行者执行）与提交成功、ack 丢失（重投被跳过）。两者每步业务行都恰好一行 |
| 取消在步骤事务内生效（取消提交后不再调用普通步骤的 `Apply`） | 「由取消触发的收尾」：第 2 步 Prepare 期间取消，第 2 步的 Apply 不执行；「争用任务行」：取消请求等待第 3 步事务释放行锁（`pg_stat_activity` 可见等待），之后没有第 4 步的业务写入 |
| 由取消触发的收尾恰好执行一次后到达 CANCELED | 「由取消触发的收尾恰好执行一次后到达 CANCELED」：收尾期间任务为 `running`、`pending_state = canceled`、取消标记为真，这时再取消返回当前任务、`changed=false`；收尾 `Apply` 恰好 1 次，终态 `canceled`，钩子各一次 |
| 收尾中（目标 FAILED）再次取消 | 「配额失败收尾期间再次取消，终态仍为 FAILED」：`RequestCancel` 返回 `ErrFinished` 与 `changed=false`（服务不写第二条审计），`pending_state = failed`，任务行的 `updated_by` 未变；收尾步骤不给出结果，照样进入 `failed` 并保留配额原因，收尾 `Apply` 1 次 |
| 收尾步骤最后一次投递仍失败时直接 FAILED | 「收尾步骤最后一次投递仍失败时直接 FAILED」，消息进入 DLQ |
| 五条终态路径与两个钩子 | 成功、排队中取消、永久错误、最后一次投递失败、清理置失败，`it_terminal`（OnTerminal 同事务写入）与 AfterTerminal 各恰好一次；OnTerminal 第一次失败时事务回滚，没有残留，也不调用 AfterTerminal |
| 优先 subject 先发布 | `TestIntegrationRelayPriority`：50 条普通记录积压时，优先记录在第一批（10 条）内发布；未配置时排在第 51 位。`TestIntegrationRelayPriorityBacklog`：普通积压 50 万条时探测与统计走 `idx_mq_outbox_subject_id`（实际取值与通用计划），优先记录是 DOMAIN 的第 1 条消息 |
| 最后一次投递置 FAILED | `attempt = 3`（MaxDeliver = 3），消息进入 DLQ |
| 超过 HandlerTimeout | `Prepare` 超时：超时一次后重投成功；每次都超时（含忽略 ctx 的步骤）时最后一次置 FAILED（`DEADLINE_EXCEEDED`），不进入事务。`Apply` 在事务内超时（持有任务行锁）：事务回滚、重投成功；每次都超时时最后一次置 FAILED，业务行没有残留，两个钩子各一次 |
| 租户隔离（PG-29） | 「租户隔离」：跨租户读、改写不到，跨租户插入与改租户返回 42501，未设置租户时报错；平台账号只有 `SELECT` |
| Cleaner 只以平台账号读取、按租户写入 | 平台账号可以跨租户读取，`DELETE` 被拒（42501）；应用账号只看到本租户；清理删除两个过期任务，把排队中与运行中的卡住任务置为失败（经两个钩子），`updated_by = system:<svc>`，审计回调一次 |

### 2.4 遗留问题与后续事项

- T5：导入的收尾步骤在一次 `Apply` 中把剩余的 pending 行计为 `NOT_PROCESSED` 并写出结果（收尾步骤不能分多步）；取消返回值按第 2.2 节第 12 条映射 `DEVICE_TASK_FINISHED`；导出不注册收尾步骤，在 `AfterTerminal` 中中止分片上传。
- T1：迁移登记 `lro.Migration(…, "device_task", lro.Roles{Platform: "device_platform"})`；`components.go` 的 relay 配置 `outbox.priority_subjects: [dom.device.device.access_revoked]`；device 的 outbox 迁移首次执行 `outbox.SchemaUp`，自然带上 `idx_mq_outbox_subject_id`。
- 已上线的 iam、product 的 outbox 迁移已执行过，不会自动得到新索引；它们目前不配置优先 subject，不需要该索引。日后要配置时须新增一个重新执行 `outbox.SchemaUp` 的迁移（大表上建索引会阻塞写入，届时按 PG 规范评估 `CONCURRENTLY`）。
- 任务状态推送（ADR-0036 约定 10）在 P2 push 落地时由 `pkg/lro` 提供。
- T2、T5 按设计第 10 节实测「批量创建打满限流 / 导入期间」`access_revoked` 的发布延迟（本记录只测了 relay 侧的探测与发布）。
