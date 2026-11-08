# 0009 消息基础库：pkg/mq（连接、stream、发布、消费、DLQ、outbox、inbox）与 pkg/leader

| 项目 | 内容 |
|---|---|
| 编号 | 0009 |
| 日期 | 2026-11-08 |
| 阶段 | P0 工程基座 |
| 状态 | 已完成 |
| 关联 | 设计文档 §5.4、§5.6、§5.8；ADR-0004（NATS JetStream）、ADR-0008（提交点与幂等）、ADR-0010（UUIDv7）；`docs/standards/messaging-nats.md`；0004 §3.5.1 D |

## 一、计划

### 1.1 背景与目标

平台的设备数据总线、领域事件、业务审计、内部任务都经 NATS JetStream 传递（ADR-0004）。按 MQ-02，各服务只能经 `pkg/mq` 收发消息，不得直接调用 nats.go 拼装发布与消费逻辑。本次实现交接文档 0004 §3.5.1 D 规定的消息基础库，使 P1 起的服务可以直接复用：

1. 统一的连接、stream 定义、subject 构造与分区算法；
2. 带 CloudEvents 头、`Nats-Msg-Id`、`traceparent` 的发布器；
3. 实现结果语义表、DLQ、追踪、指标与优雅 drain 的消费者组件；
4. 与业务事务一致的 outbox（写入器 + 选主 relay）与消费端 inbox 去重；
5. 基于 NATS KV 的选主库 `pkg/leader`（续约、fencing、让出）。

### 1.2 范围

- **做**（`pkg` 模块）：

  | 包 | 职责 |
  |---|---|
  | `pkg/mq` | `Config` / `Connect` / `Conn`（重连指标、`Checker`、关闭时 drain）；`EnsureStreams` / `VerifyStreams` 与 §5.4 全部标准 stream 的构造函数；subject 构造函数与校验；fnv-1a 分区；`Publisher`（JetStream 同步、异步批量、core 发布、Request/Reply）；`Consumer`（`app.Component`，多分区 stream、结果语义表、DLQ、MAX_DELIVERIES 通告补转、追踪续接、指标、drain、可选 inbox 去重）；core 订阅 |
  | `pkg/mq/outbox` | 嵌入的 `mq_outbox` / `mq_inbox` DDL；`Writer.Add(ctx, pgx.Tx, mq.Event)`；`Relay`（经 `pkg/leader` 选主、`FOR UPDATE SKIP LOCKED`、以记录 ID 作 `Nats-Msg-Id` 发布、标记已发布、定期清理 outbox 与 inbox、积压与延迟指标） |
  | `pkg/mq/inbox` | `Store`（`Acquire` / `Complete` / `Release`，区分「处理中」与「已完成」）：Valkey（Lua 脚本原子登记）与内存实现；PostgreSQL `mq_inbox` 的事务内去重 `MarkTx` |
  | `pkg/leader` | NATS KV 选主：`Create` 竞选、每 TTL/3 `Update(last revision)` 续约、续约失败即失主并取消 `onElected` 的 ctx、watch + 定时兜底等待下一次竞选、`FencingToken(ctx)` 返回并校验 revision、退出时按 revision 让出 |
  | `pkg/testutil/mqtest` | 测试辅助：进程内 NATS（单元测试）、testcontainers 启动 NATS / PostgreSQL / Valkey（集成测试，镜像版本集中定义）、可切断的 TCP 代理（模拟断网） |

- **不做**：
  - `deploy/nats/` 的 stream 与账号授权配置（任务 A / 后续记录）；
  - `pkg/downlink`（P2 随 connector 落地）；
  - DLQ 的查看与重放 API（data-api，P2）；
  - 依赖 `pkg/db`、`pkg/cache`（由并行任务开发）：outbox 直接用 pgx v5，Valkey 只依赖 go-redis v9 的 `redis.UniversalClient` 接口。

### 1.3 方案要点

**包结构与依赖**

```mermaid
flowchart LR
  subgraph pkg["pkg 模块"]
    MQ["mq<br/>Conn · Streams · Subjects · Publisher · Consumer"]
    OB["mq/outbox<br/>Writer · Relay · DDL"]
    IB["mq/inbox<br/>Valkey · Memory · PG"]
    LD["leader<br/>NATS KV 选主"]
    APP["app / clock / idgen / log / metrics / otelx / principal / health"]
  end
  OB --> MQ
  OB --> LD
  MQ --> APP
  LD --> APP
  MQ -.->|"Deduper 接口"| IB
  MQ --> NATS["nats.go jetstream"]
  LD --> NATS
  OB --> PGX["pgx v5"]
  IB --> RDS["go-redis v9 UniversalClient"]
  IB --> PGX
```

**消费结果语义**

| 处理结果 | 动作 | `result` 指标 |
|---|---|---|
| `nil` | Ack | `ack` |
| `mq.ErrSkip`（如未知 ce-type）或 inbox 判定已处理完成 | Ack | `skipped` |
| inbox 判定同一消息正在别处处理（租约未到期） | 按剩余租期（以 HandlerTimeout 为上限）`NakWithDelay`；最后一次投递时先在本地等待租约结束再判定一次 | `nak` |
| inbox 存储不可用 | 退避后 Nak；最后一次投递（或 `DedupFailOpen`）跳过去重直接处理，不进 DLQ | `nak` / 处理结果 |
| `mq.Retry(err, delay)` | `NakWithDelay(delay)` | `nak` |
| `mq.Permanent(err)` | 发布 DLQ（收到 PubAck）后 Term | `dlq` |
| 其他错误 | 按投递次数指数退避（带抖动，上限 5 分钟）后 Nak | `nak` |
| 已达 MaxDeliver 且仍失败 | 发布 DLQ 后 Term | `dlq` |
| DLQ 发布失败 | 退避后 Nak，不丢消息 | `nak` |
| 进程崩溃、超过 AckWait 导致的 MAX_DELIVERIES 通告 | 按序号取回原消息补转 DLQ | `dlq` |
| 转入 DLQ 时命中去重窗口（此前已由通告补转） | Term，不重复计入 DLQ 指标 | `term` |

```mermaid
stateDiagram-v2
  [*] --> 拉取
  拉取 --> 排队: 每批至多 BatchSize 条（排队期间定期 InProgress）
  排队 --> 处理: 有空闲处理协程（续接 traceparent，注入租户与系统主体）
  处理 --> 确认: nil / ErrSkip / 已处理完成
  处理 --> 延迟重投: Retry、普通错误（未达 MaxDeliver）或同一消息处理中
  处理 --> 死信: Permanent 或已达 MaxDeliver
  死信 --> 终止: DLQ PubAck 后 Term
  死信 --> 延迟重投: DLQ 发布失败
  延迟重投 --> 拉取
  确认 --> [*]
  终止 --> [*]
```

**outbox 与选主**

```mermaid
sequenceDiagram
  autonumber
  participant B as 业务事务
  participant PG as PostgreSQL mq_outbox
  participant R as Relay（leader）
  participant KV as NATS KV 租约
  participant JS as JetStream
  B->>PG: 同一事务 Writer.Add（头部含 traceparent）
  R->>KV: Create 竞选 / 每 TTL/3 Update(last revision) 续约
  loop 每 200ms（空闲退避）
    R->>KV: FencingToken：校验 revision 仍为本实例持有
    R->>PG: BEGIN；SELECT … 未隔离且已到重试时间 ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED
    R->>JS: 异步批量发布，Nats-Msg-Id = 记录 ID
    JS-->>R: PubAck（重复时 duplicate=true）
    R->>PG: 标记 published_at；暂时性失败 next_attempt_at 退避；永久失败 dead_at 隔离；COMMIT
  end
  R->>PG: 定期分批清理已发布 7 天的 outbox 与 30 天的 inbox
```

**选主状态**

```mermaid
stateDiagram-v2
  [*] --> 竞选
  竞选 --> 领导: Create 成功（revision 即 fencing token）
  竞选 --> 等待: 键已存在 / 连接异常
  等待 --> 竞选: watch 到删除或过期标记 / 定时兜底
  领导 --> 领导: 每 TTL/3 Update(last revision) 成功
  领导 --> 竞选: 续约失败（取消 onElected ctx 并等待其返回）
  领导 --> [*]: 退出（按 revision Delete 让出）
```

- 租约 bucket 的 `TTL` 即租约时长，并开启 `LimitMarkerTTL`：租约过期时服务端写入删除标记，watch 立刻感知，接任延迟约为 TTL。
- 旧 leader 在最后一次成功续约后最多 TTL/3 + TTL/3（续约超时）即判定失主，早于租约过期，避免双主。
- revision 是 bucket 底层 stream 的序号，全局单调递增，作为 fencing token。

**其他约定**

- 指标按 `docs/standards/messaging-nats.md` §15 命名；同一 Registry 重复注册时复用已有收集器，便于 allinone。
- 发布前校验 subject（MQ-13）、ce-type（MQ-29）与必填头（MQ-26），不合规拒绝发布。
- DLQ 消息保留原消息体与原始头，追加 `Iot-Dlq-*` 头；`Nats-Msg-Id` 改为 `dlq-<stream>-<seq>-<consumer>`，避免不同消费者的死信被去重窗口误判为重复。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | 后续所有使用 NATS 的服务经本库收发消息 |
| API / proto | 无 |
| 数据库 / 迁移 | 提供 `mq_outbox`、`mq_inbox` 的嵌入 DDL，供各服务迁移引用（本身不执行迁移） |
| 事件契约 | 落实 MQ-26 消息头、§4 subject 表与 §5.4 stream 参数；无契约变更 |
| 配置 / 部署 | 新增 `mq.Config`（servers、凭据、TLS、重连、分区数等）、`leader.Config`、`outbox.RelayConfig` |

**新增第三方依赖**

| 依赖 | 版本 | 许可证 | 理由 |
|---|---|---|---|
| github.com/nats-io/nats.go | v1.55.0 | Apache-2.0 | 官方 NATS 客户端（含 jetstream 新 API） |
| github.com/jackc/pgx/v5 | v5.12.0 | MIT | outbox / inbox 的 PostgreSQL 访问 |
| github.com/redis/go-redis/v9 | v9.23.0 | BSD-2-Clause | Valkey inbox（`UniversalClient`） |
| github.com/nats-io/nats-server/v2 | v2.15.2 | Apache-2.0 | 仅测试：进程内 JetStream 服务器，使单元测试无需 Docker |
| github.com/alicebob/miniredis/v2 | v2.40.0 | MIT | 仅测试：Valkey inbox 单元测试 |
| github.com/testcontainers/testcontainers-go 及 nats / postgres / valkey 模块 | v0.45.0 | MIT | 仅集成测试：真实依赖容器 |

### 1.5 风险与回滚

- **风险**：消费者语义（退避、DLQ、drain）一旦被服务大量依赖，再改代价高。**应对**：语义与规范 MQ-47～MQ-63 一一对应，集成测试逐项覆盖。
- **风险**：选主依赖 NATS 服务端 2.11+ 的 `LimitMarkerTTL`。**应对**：版本固定为 2.15.2；不支持时在启动阶段报错。
- **回滚**：本次只新增包，无调用方；回滚即删除新增目录并还原 `pkg/go.mod`、`pkg/go.sum`。

### 1.6 验证方式

- `make ci`：lint、docs-lint、`-race` 单测、覆盖率（pkg ≥ 80%）、gitleaks 全部通过。
- `go test -race -tags integration`（pkg 下 mq、mq/outbox、mq/inbox、leader）：nats:2.15.2 `-js`、postgres:17.11、valkey/valkey:8.1.11，覆盖：
  - 消息去重（`Nats-Msg-Id` 去重窗口 + inbox）；
  - 追踪上下文传播（发布 → 消费、outbox → 消费）；
  - 各错误语义与 DLQ（含 MaxDeliver 与 DLQ 头）；
  - outbox 事务一致性（回滚不发布）与重发去重；
  - 选主互斥、接任、fencing 单调递增、断网失主。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `pkg/mq/doc.go`、`config.go`、`conn.go` | `Config`（servers、user/password、token、nkey_seed、creds_path、TLS `*_path`、重连 / 心跳 / drain / 发布超时、异步未确认上限、分区数）与 `Validate`；`Connect` 返回 `*Conn`：连接事件计数与连接状态指标、`Checker`（已连接 + JetStream 可用）、`Close(ctx)` 以 drain 方式关闭 |
| 新增 | `pkg/mq/subject.go` | 全部 subject 构造函数（UPLINK / EVENTS / TRACE / DOMAIN / TASKS / NOTIFY / AUDIT / SINK / SUB / DLQ 与 core 的 down / node ctl / rpc reply / rt）、`EventTypeFilter`、`ValidateSubject` / `ValidateFilter`（MQ-13）、事件类型常量与 `req.<name>`、fnv-1a 分区 `Partition` |
| 新增 | `pkg/mq/stream.go` | §5.4 / MQ-06 全部标准 stream 构造函数与 `StandardStreams`；`EnsureStreams`（幂等）与 `VerifyStreams`（只校验关键参数，MQ-11） |
| 新增 | `pkg/mq/event.go`、`publisher.go` | `Event`、`Builder`、`Message`；`Publisher`：同步 `Publish` / `PublishMsg`、异步批量 `PublishBatch` / `PublishMsgs`、`PublishCore`、`Request` / `Reply`；统一注入 `Nats-Msg-Id`、CloudEvents 头、`ce-datacontenttype` 与 traceparent，缺少必填头时拒绝发布；producer span 与发布耗时 / 错误指标 |
| 新增 | `pkg/mq/errors.go`、`consumer.go`、`subscribe.go` | `Permanent` / `Retry` / `ErrSkip` / `Backoff`；`Consumer`（app.Component）：多分区 stream、durable 幂等创建、按批 `Fetch` + 并发处理（排队消息定期 `InProgress`）、结果语义表、DLQ（`Iot-Dlq-*` 头）、MAX_DELIVERIES 通告补转、可选 inbox 去重、追踪续接、租户与系统主体注入、积压指标、drain；`Route` 按 ce-type 分发；core `Subscribe`（待处理上限） |
| 新增 | `pkg/mq/metrics.go` | MQ-72 全部消费 / 发布 / outbox 指标及连接指标；同一 Registry 重复创建时复用收集器 |
| 新增 | `pkg/mq/inbox/inbox.go` | `Store`（`Acquire` / `Complete` / `Release`）：键值区分「处理中」（`p`，带租期）与「已完成」（`d`），Valkey（`GET` / `SET NX PX` / `PTTL` 在一个 Lua 脚本中原子执行，`redis.UniversalClient`）与内存实现；PostgreSQL 事务内去重 `MarkTx` |
| 新增 | `pkg/mq/outbox/outbox.go`、`relay.go`、`store.go`、`schema/up.sql`、`schema/down.sql` | 嵌入的 `mq_outbox` / `mq_inbox` DDL（带全部 COMMENT，可重复执行）；`Writer.Add(ctx, pgx.Tx, mq.Event)`；`Relay`：选主、每批前校验 fencing、`FOR UPDATE SKIP LOCKED`、记录 ID 作 `Nats-Msg-Id`、失败记录按次数指数退避（`next_attempt_at`）、永久错误或达到 `max_attempts` 时隔离（`dead_at`）与 `Requeue` 放回、整批失败时轮询退避、分批清理 outbox 与 inbox、积压 / 延迟 / 隔离指标 |
| 新增 | `pkg/leader/leader.go` | NATS KV 选主：bucket TTL + `LimitMarkerTTL`、`Create` 竞选、TTL/3 续约、续约失败失主、watch + 定时兜底、`FencingToken`（服务端校验）、`Leader`、按 revision 让出、选主指标 |
| 新增 | `pkg/testutil/mqtest/mqtest.go`、`containers.go` | 进程内 JetStream 服务器、可切断 TCP 代理；集成测试容器（nats:2.15.2 `-js`、postgres:17.11、valkey/valkey:8.1.11，镜像版本集中定义） |
| 新增 | `pkg/mq/*_test.go`、`pkg/mq/inbox/*_test.go`、`pkg/mq/outbox/*_test.go`、`pkg/leader/*_test.go` | 单元测试（进程内 NATS、miniredis、fake pgx）与 4 个 `*_integration_test.go` |
| 修改 | `pkg/go.mod`、`pkg/go.sum`、`go.work.sum` | 新增依赖（见 1.4） |
| 修改 | `docs/standards/messaging-nats.md` | MQ-58 补充 `Iot-Dlq-Subject` / `Iot-Dlq-Sequence` 与 DLQ 的 `Nats-Msg-Id` 规则；MQ-06 表 DLQ 去重窗口改为 2m；MQ-48 补充排队消息续期与「处理超时不超过 AckWait 的 80%」；MQ-42 补充 outbox 失败退避与隔离；MQ-73 增加「outbox 有被隔离的记录」告警；指标表补充连接、relay（含 `dead` 结果与 `iot_mq_outbox_dead_records`）与选主指标，`handler_duration` 更正为单条消息处理耗时 |
| 修改 | `CHANGELOG.md` | 追加本次条目 |
| 新增 | `pkg/mq/secret_test.go` | 合入 main 时补充：校验 `mq.Config` 凭据字段的 `secret` 标签（见 2.2 第 13 条） |
| 修改 | `pkg/testutil/images.go`、`test/go.mod`、`test/go.sum` | 合入 main 时补充：新增 `NATSImage`；`test` 模块随 `go work sync` 将间接依赖 klauspost/compress 升到 v1.20.3（见 2.2 第 13 条） |

**新增依赖的核实结果**（`go list -m -versions` 与上游仓库，均为最新稳定版、仍在活跃维护）

| 依赖 | 版本（发布时间） | 许可证 | 用途 |
|---|---|---|---|
| github.com/nats-io/nats.go | v1.55.0（2026-10-23） | Apache-2.0 | 生产 |
| github.com/nats-io/nkeys | v0.4.16（2026-06-02） | Apache-2.0 | 生产：NKey 认证 |
| github.com/jackc/pgx/v5 | v5.12.0（2026-10-31） | MIT | 生产：outbox / inbox |
| github.com/redis/go-redis/v9 | v9.23.0（2026-10-05） | BSD-2-Clause | 生产：Valkey inbox |
| github.com/nats-io/nats-server/v2 | v2.15.2（2026-10-26） | Apache-2.0 | 仅测试 |
| github.com/alicebob/miniredis/v2 | v2.40.0（2026-10-10） | MIT | 仅测试 |
| github.com/testcontainers/testcontainers-go 及 modules/nats、postgres、valkey | v0.45.0（2026-11-05） | MIT | 仅集成测试 |

### 2.2 与计划的偏差

1. **inbox 接口改为 `Acquire` / `Complete` / `Release`，区分「处理中」与「已完成」**：规格只要求 `Seen(ctx, key, ttl)`。若「先 `Seen` 登记、再处理」，进程在处理中崩溃会使重投被误判为重复而丢消息；若只用一个标记表示「处理中或已处理」，处理失败且释放登记也失败（Valkey 抖动）时，重投会被当作重复直接 Ack 而丢消息（评审发现）。实现为：`Acquire` 以 HandlerTimeout 为租期原子登记「处理中」（Lua 脚本，见第 11 条）（租期短于 AckWait，崩溃后重投时已过期）；处理成功后 `Complete` 写入「已完成」并续期到 DedupTTL，失败时 `Release`。消费者命中「已完成」才 Ack（`skipped`），命中「处理中」按剩余租期 `NakWithDelay`，租约到期后再次处理，不会丢消息。
2. **inbox 存储故障不消耗 DLQ**：存储不可用时，默认先按退避重投等待恢复，最后一次投递（`NumDelivered` 达到 MaxDeliver）跳过去重直接处理（依赖下游幂等，MQ-34）；`ConsumerSpec.DedupFailOpen` 为 true 时立即跳过去重。一次 Valkey 抖动不会把大量消息送进 DLQ。
3. **消费者拉取改为按批 `Fetch` + 排队消息续期**（评审发现的阻断问题）：原实现用 `Messages(PullMaxMessages(BatchSize))` 预取，排在本地缓冲后部的消息在开始处理前就可能超过 AckWait，被重投到其他实例，`NumDelivered` 累积到 MaxDeliver 后健康消息被补转 DLQ。现改为：每次 `Fetch(BatchSize)`，消息到达即放入本地队列，上一批全部开始处理后才发起下一次拉取（本地排队不超过 BatchSize 条）；队列中尚未开始处理的消息每隔 (AckWait − HandlerTimeout) / 2 调用一次 `InProgress`，排队时间不计入 AckWait。`validate` 相应要求 HandlerTimeout 不超过 AckWait 的 80%（为续期与确认留余量），已同步规范 MQ-48。durable 被删除时拉取得到 409 或无应答方，经 `Info` 确认后 `Run` 返回错误。
4. **新增 PostgreSQL inbox（`MarkTx` + `mq_inbox` DDL + Relay 清理）**：规格只列了 Valkey 与内存实现；MQ-34、MQ-35 要求有副作用的消费者在业务事务中写 `mq_inbox` 并定期清理，一并实现，清理复用 outbox relay 的 leader 循环。
5. **`mq_outbox` 增加 `attempts`、`last_error`、`next_attempt_at`、`dead_at` 列与 `idx_mq_outbox_published_at` 索引**（评审发现的队头阻塞问题）：原实现固定 `ORDER BY id LIMIT n` 拉取，失败记录只累加 `attempts`，队头积累一批永久失败的记录后后续事件全部停发，且任一失败都使整轮退避到 2s。现改为：失败记录按失败次数指数退避（`retry_base` 1s、`retry_max` 30s，写入 `next_attempt_at`，退避期内不参与拉取）；永久错误（`mq.ErrInvalidEvent`、`nats.ErrMaxPayload`、stream 消息大小超限、消息头 JSON 损坏）立即隔离（`dead_at`），`max_attempts` 大于 0 时失败次数达到上限也隔离（默认 0：暂时性错误无限重试，避免 NATS 长时间故障后需要人工恢复）；被隔离的记录不计入积压与延迟，单独输出 `iot_mq_outbox_dead_records` 与 `iot_mq_outbox_relayed_total{result="dead"}`，排查后用 `outbox.Requeue` 放回；只有整批（不含被隔离的记录）都失败时轮询才退避。顺带修复 `last_error` 按字节截断可能切断 UTF-8 字符、导致更新失败的问题。表尚未发布，直接修改嵌入 DDL。
6. **DLQ 的 `Nats-Msg-Id` 改写为 `dlq-<stream>-<seq>-<consumer>`**：MQ-58 要求保留全部原始头；保留原 `Nats-Msg-Id` 会让多个消费者对同一消息的死信在 DLQ 去重窗口内被误判为重复。已同步修订规范 MQ-58。DLQ stream 的去重窗口设为 2m，用于吸收「已转 DLQ、Term 失败」或「通告补转后处理协程再次转入」造成的重复死信，已同步规范 MQ-06 表。转入时 PubAck 为 duplicate 的消息只 Term（`result="term"`），不重复计入 `iot_mq_dlq_messages_total` 与 `result="dlq"`。
7. **重复消息的指标结果计为 `skipped`**：沿用 MQ-72 的 result 取值，不新增 `duplicate`。
8. **测试辅助放在 `pkg/testutil/mqtest` 子包**：与并行开发的数据访问库可能新增的 `pkg/testutil` 避免符号冲突；路径含 `/testutil/`，仍按 TEST-06 / TEST-53 不计入覆盖率。
9. **新增 4 个指标（`iot_mq_connection_events_total`、`iot_mq_connected`、`iot_mq_outbox_relayed_total`、`iot_mq_outbox_dead_records`）与 2 个选主指标**，已登记到规范指标表；`iot_mq_handler_duration_seconds` 的含义在规范中更正为单条消息处理耗时（与实现一致）。`iot_mq_stream_buffer_seconds` 未在本库实现（见 2.4）。
10. **消费者退出时同步感知取消**（评审发现的阻断问题，`TestConsumerGracefulDrain` 不稳定）：原实现只靠 `context.AfterFunc(ctx, q.close)` 关闭本地队列，而 AfterFunc 在另一个协程中异步执行；ctx 取消到队列真正关闭之间，处理协程仍能弹出并处理、Ack 排队消息，与「ctx 取消后已拉取未处理的消息立即 Nak 交还」的语义不符（复测：不加 `-race` 的 `-count=100` 失败 66 次）。现 `msgQueue.pop(ctx)` 在锁内同步检查 `ctx.Err()`，取消后不再弹出消息，AfterFunc 只负责唤醒阻塞的等待者，剩余消息由 `drain` 全部交还；新增 `TestMsgQueuePopAfterCancel` 回归测试。同时修正测试本身的另一处竞态：`Ack` / `Term` 不等待服务端应答，WorkQueue 流删除已确认消息是异步的，确认后立即读取 stream 计数可能是旧值（`-race -count=200` 中偶发「期望 4 条、实际 5 条」），相关断言改用 `eventuallyStreamCount`（`EventuallyWithT`，不在条件函数中调用 `require(t)`）。
11. **inbox 处理中判定的原子性与最后一次投递**（评审 minor）：原 `Valkey.Acquire` 的 `SET NX GET` 与随后的 `PTTL` 不是原子操作，两条命令之间另一处理方 `Complete` 时会把约 24h 的「已完成」保留期当作剩余租期返回，消息随后被延迟约 24h 并占用在途名额。现改为一个 Lua 脚本原子执行 `GET` → 不存在则 `SET p PX lease` / 是 `p` 则返回 `PTTL` / 否则视为已完成，返回独立的状态码（不依赖 `PTTL` 取值区分状态），不再依赖 `SET … GET`（Valkey 7.0+）。消费者把「处理中」的重投延迟上限设为 HandlerTimeout（租约本身不会更长）。最后一次投递命中「处理中」时不再直接按 MaxDeliver 转 DLQ（那条消息可能已由别处处理成功），而是在本地等待剩余租期（至多 HandlerTimeout）后调用 `InProgress` 重置 AckWait 再登记一次：已完成则按重复确认、取得租约则正常处理，仍在处理中才转 DLQ。新增 `TestConsumerDedupBusy`（表驱动，覆盖延迟上限与三种等待结果）、`TestValkeyAcquireAtomic`、`TestValkeyScriptResult`。
12. **`PublishMsgs` 在 ctx 已结束时不再发布**（修复中发现的测试不稳定）：原实现对已过期的 ctx 仍异步发布，随后 `select` 在「PubAck 已到达」与「ctx.Done」两者同时就绪时随机选择，`TestPublishBatch` 在 `-shuffle` 多轮中偶发失败。现逐条发布前检查 `ctx.Err()`，已结束则直接返回 ctx 错误、不发布，结果确定。

13. **rebase 到 main（合入 0007 / 0010 / 0011 / 0012 / 0013 / 0014 / 0015 之后）时的整合**：
    - `pkg/go.mod` / `pkg/go.sum` / `go.work.sum` 冲突按「依赖取并集、版本取较高者」解决（以 main 为基础 `go get` 本任务新增的 nats-server / nats.go / nkeys / testcontainers nats 模块与 klauspost/compress v1.20.3，其余如 go-winio v0.6.3、logrus v1.10.2 保留 main 的较高版本），再执行 `make tidy`；`go.work.sum` 合并后按字典序重排。`CHANGELOG.md` 保留双方条目。
    - 0013 的密钥检查（`pkg/conf` 的 `secret` 标签，CFG-50～CFG-53）要求凭据字段标注：`mq.Config` 的 `Password`、`Token`、`NKeySeed` 补充 `secret:"optional"`（认证方式按部署选择，均可为空；非空时生产环境拒绝默认值、开发口令与弱值），新增 `TestConfigSecrets`。
    - 0007 已新增 `pkg/testutil` 并集中定义镜像版本（2.4 第 4 条预案）：`testutil/images.go` 新增 `NATSImage`，`mqtest` 的镜像常量改为引用 `testutil` 的常量，不再重复定义版本。

### 2.3 验证结果

- `TMPDIR=<worktree>/tmp make ci`：通过。lint（golangci-lint 各模块 0 issues、buf、archcheck）、docs-lint、`-race -shuffle=on` 单测、覆盖率门禁（pkg 汇总 95.18%，2606/2738）、gitleaks（no leaks found）。新增包单测覆盖率：

  | 包 | 覆盖率 |
  |---|---|
  | mq | 95.5% |
  | mq/inbox | 100% |
  | mq/outbox | 98.9% |
  | leader | 91.6% |

- 稳定性（评审指出原结论无法复现，以下为修复第 10～12 条后的实际结果）：
  - `go test -count=200 -run TestConsumerGracefulDrain ./mq/`：通过（修复前同命令 `-count=100` 失败 66 次）；
  - `go test -race -count=200 -run TestConsumerGracefulDrain ./mq/`：修复队列竞态后首轮 200 次中失败 1 次（「期望 TASKS 剩 4 条、实际 5 条」，即 Ack 异步删除的测试竞态），改用 `eventuallyStreamCount` 后连续 3 轮 × 200 次全部通过；
  - `go test -race -shuffle=on -count=5 ./mq/... ./leader/`：首轮暴露 `TestPublishBatch` 的 ctx 竞态（第 12 条）与新增测试的抖动上限断言，修复后连续 4 轮（共 20 次）全部通过；
  - `go test -shuffle=on -count=10 ./mq/... ./leader/`（不加 `-race`）：通过。
- 评审问题的回归测试：
  - `TestConsumerSlowHandlerNoRedelivery`：复现评审实验配置（AckWait 1s、HandlerTimeout 500ms、BatchSize 16、MaxDeliver 2、每条 300ms、12 条），handler 恰好调用 12 次、重投 0、DLQ 0（评审实验中原实现为 21 次调用、9 次重投、1 条进 DLQ）；
  - `TestConsumerDedupLeaseNotLost`（Release 失败不丢消息）、`TestConsumerDedupInProgressElsewhere`（处理中不得直接 Ack）、`TestConsumerDedupStoreFailure`（存储故障不进 DLQ，含 fail-open）；
  - `TestMsgQueuePopAfterCancel`（ctx 取消后不再弹出排队消息）、`TestConsumerGracefulDrain`（取消后只确认在途的 1 条，其余 4 条交还）；
  - `TestConsumerDedupBusy`（处理中延迟以 HandlerTimeout 为上限；最后一次投递等待租约后按已完成 / 取得租约 / 仍处理中分别确认 / 处理 / 转 DLQ）、`TestValkeyAcquireAtomic`、`TestValkeyScriptResult`；
  - `TestConsumerMaxDeliveriesAdvisory`：通告补转后处理协程再次转入与重复通告均不重复计数（`dlq`=1、`term`=1）；
  - `TestRelayPoisonRecordsDoNotBlock`、`TestRelayQuarantine`、`TestRelayStepResult`：队头毒记录不阻塞、永久错误与 `max_attempts` 隔离、部分失败不退避轮询。
- 集成测试：`go test -race -count=1 -tags integration ./mq/... ./leader/` 与 `go test -race -count=3 -shuffle=on -tags integration ./mq/... ./leader/` 均通过（真实容器 nats:2.15.2 `-js`、postgres:17.11、valkey/valkey:8.1.11）：
  - `mq`：`Nats-Msg-Id` 去重窗口与 Valkey inbox 去重；发布 → 消费的追踪续接；ack / skip / Retry / Permanent → DLQ（`permanent:BAD_PAYLOAD`）/ MaxDeliver → DLQ；排队超过 AckWait 的慢消息不重投、不进 DLQ，首次失败的消息释放 Valkey 租约后重投成功（不被当作重复）；标准 stream 幂等创建与校验；
  - `mq/outbox`：回滚不留记录、提交后发布且消费端续接业务请求的追踪；模拟旧 leader「已发布未标记」后新 leader 重发全部被去重（stream 中只有 5 条、`duplicate`=5）；3 个 relay 实例只有 leader 发布、每条恰好一次；清理过期 outbox 与 inbox；发布失败记录 `attempts` / `last_error` / `next_attempt_at`，退避期内不被拉取；队头 3 条暂时性失败与 2 条永久失败记录不阻塞后续 4 条发布，永久失败被隔离、`Requeue` 放回；
  - `mq/inbox`：Valkey Lua 原子登记脚本的处理中 / 已完成语义、`Complete` 后 `Acquire` 不改变保留期且不返回剩余租期、16 路并发登记只有 1 方取得租约、剩余租期、续期与过期；`mq_inbox` 事务回滚不留登记、重复登记返回 false；
  - `leader`：3 实例互斥、续约后 token 递增、经 TCP 代理断网后旧 leader 在租约内失主、租约过期后接任、leader 退出让出后立即接任，fencing token 全程单调递增。
- 许可证：`go-licenses check ./...`（pkg 模块，disallowed forbidden/restricted）通过；本次评审修复未新增依赖。`govulncheck` 因访问 vuln.go.dev 失败（网络 EOF）未能执行。
- 测试容器由 testcontainers（ryuk）自动清理，未残留。
- rebase 到 main 后复跑（2.2 第 13 条）：
  - `TMPDIR=<worktree>/tmp GIT_CEILING_DIRECTORIES=<worktree>/tmp make ci`：通过（lint 各模块 0 issues、docs-lint、`-race -shuffle=on` 单测、覆盖率门禁 pkg 96.53%、变更行覆盖率 95.62%（1942/2031，基线 main）、脚本自测 17 项、gitleaks no leaks found）。说明：临时目录放在 worktree 内时，main 的 `tools/cmd/diffcover` 用例「不是 git 仓库」会在临时目录向上找到本仓库而失败，需用 `GIT_CEILING_DIRECTORIES` 截断向上查找；用例与代码本身无问题。
  - `go test -race -count=1 -tags integration ./...`（pkg 模块，含 db / cache / authn / crypto / ratelimit 等其他任务的集成测试）：全部通过。

### 2.4 遗留问题与后续事项

1. `iot_mq_stream_buffer_seconds`（MQ-10 有效缓冲时长）未在 `pkg/mq` 实现：需要入流字节速率，建议由 nats-exporter 指标在 Prometheus 中用 recording rule 计算，随任务 A / P5 的告警规则落地。
2. `deploy/nats/` 的 stream 定义与账号授权（MQ-11、MQ-64），以及使用 `EnsureStreams` 的 `iotctl` 子命令，随任务 A / G 实现；消费者订阅 MAX_DELIVERIES 通告需要在账号授权中放行 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>`。
3. Valkey inbox 键前缀默认 `iot:ib:`，需要在任务 A 的 Valkey ACL 中按服务授权（或由各服务配置自己的前缀）；需放行 `EVALSHA`、`EVAL`（`Acquire` 的 Lua 脚本，内部调用 `GET` / `SET` / `PTTL`）、`SET`、`DEL`。
4. ~~与并行任务合并时：`pkg/go.mod` / `go.sum` 按「取并集 → `GOWORK=off go mod tidy`」处理；若数据访问库新增 `pkg/testutil` 并集中定义镜像版本，应把 `mqtest` 的镜像常量合并过去。~~ 已在合入 main 时处理（见 2.2 第 13 条）。
5. `govulncheck` 待网络恢复后补跑（任务 F 将其纳入 CI）。
6. 告警规则（MQ-73，含新增的「outbox 有被隔离的记录」）与 `outbox.Requeue` 的运维入口（`iotctl` 子命令、runbook）随可观测性与 iotctl 任务落地。
7. 0004 §3.5.1 中 inbox 的 `Store.Seen(ctx, key, ttl)` 描述已被本记录 2.2 第 1 条取代，后续文档以本记录与 `pkg/mq/inbox` 的 godoc 为准。
