# NATS 消息规范

本规范约束平台基于 NATS 2.15（JetStream）的全部异步通信：设备数据总线、领域事件、业务审计、内部任务、下行请求-应答与实时推送。适用于 `pkg/mq`、`pkg/leader`（KV 租约）、`pkg/downlink`，以及各服务的 `internal/service`（消费者）与 `internal/data`（发布、outbox）。

- 上位约定：[AGENTS.md](../../AGENTS.md) §6；与本规范冲突时以 AGENTS.md 为准。
- 相关决策：[ADR-0004 NATS JetStream 作为事件总线](../adr/0004-nats-jetstream-event-bus.md)、[ADR-0008 存储提交点与幂等](../adr/0008-storage-commit-points-and-idempotency.md)、[ADR-0010 UUIDv7 标识符](../adr/0010-uuidv7-identifiers.md)、[ADR-0040 定时器经 scheduler 登记、到期经 TIMERS 流投递](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041 状态机消费者以状态条件更新实现幂等](../adr/0041-state-conditional-update-idempotency.md)（部分取代 ADR-0008「幂等」第 3 条）。
- P2 数据面的 subject、ce-type、消费者与授权的完整清单见 [P2 数据面共享契约](../design/data-plane.md) 第 6、11 节，本规范登记其中的规则性内容。
- P3 增量随 [ADR-0049](../adr/0049-p3-rule-execution.md)～[ADR-0053](../adr/0053-p3-ingest-evidence.md) 实施。[共享契约](../design/p3-contracts.md) 详列字段、确认点、参数和权限，[运行设计](../design/p3-operations.md) 给出容量与告警。登记不代表服务和凭据已经部署。
- P4 数据面按 [P4 共享契约](../design/p4-contracts.md) 第 3、7 节区分设备请求与归档，按[数据面增量](../design/p4-dataplane.md)第 8 节登记处理序号。
- 设计依据：[总体设计](../architecture/platform-design.md) §1、§5.4、§5.6、§5.8、§5.10、§5.12、§9。
- 相关规范：[分层规范](layering.md)、[PostgreSQL 规范](database-postgresql.md)（outbox / inbox 表）、[TDengine 规范](database-tdengine.md)、[可观测性规范](observability.md)、[安全规范](security.md)、[测试规范](testing.md)。

## 1. 约定与门禁

- **必须** / **禁止**：违反即阻断合并；**推荐**：默认遵守，偏离时在改动记录中写明理由。
- 每条规则带编号 `MQ-NN`，评审意见直接引用编号。`pkg/mq` 的类型与函数名均为示意，以其 godoc 为准。
- 文中 ID 示例里的 `…` 表示省略中段。

| 检查项 | 工具 / 门禁 |
|---|---|
| subject 与消息头格式 | `pkg/mq` 的 subject 构造函数与发布器统一生成，缺少必填头时拒绝发布；单元测试覆盖 |
| 事件契约兼容 | `make lint-proto`（buf lint、buf format）、`make lint-breaking`（buf breaking，对比 main 分支） |
| stream、consumer、账号授权配置 | stream 与 leader 租约 bucket 的定义在 `pkg/mq`、`pkg/leader`（单元测试 + `iotctl nats init` / `status`）；账号授权在 `deploy/nats/`（本地 `make smoke` 验证越权被拒）+ 代码评审 |
| 幂等、重投、DLQ、drain | 集成测试（NATS testcontainer，`make test-integration`）+ 混沌测试（kill 节点、网络分区） |
| 消费者登记、幂等手段 | 服务设计文档 + 代码评审（第 16 节速查表） |

## 2. 总体原则

- **MQ-01 必须**：投递语义为「至少一次 + 幂等」：生产者收到持久化确认（PubAck）之后才认为发送成功；每个消费者都必须能安全地处理重复消息（第 7 节）。
- **MQ-02 必须**：服务经 `pkg/mq`（JetStream 发布、消费、outbox、inbox、DLQ）和 `pkg/downlink`（下行请求-应答与系统应答，由 T2-4 提供，接口见 [P2 数据面共享契约](../design/data-plane.md) §16.4）使用 NATS；业务代码不得直接调用 nats.go 的 API 拼装发布与消费逻辑。biz 层禁止依赖 `github.com/nats-io`（depguard）。
- **MQ-03 必须**：热路径上的跨服务协作走事件，不做同步跨服务调用；确需请求-应答的场景（下行指令、同步调用的回复）使用 core NATS 的 request-reply，由上层负责超时、重试与回执。[LAY-43](layering.md#7-跨服务交互) 登记的受控例外（script-runner 的批量脚本调用（processor；command 只调 `EncodeRaw`）；scheduler 的定时器登记与取消，ADR-0040）经内部 gRPC，不受「使用 core NATS」一句约束，约束条件见 LAY-43。
- **MQ-04 必须**：消息体一律为 protobuf；禁止在 JetStream 中传输 JSON 或其他编码。
- **MQ-05 禁止**：subject 中出现设备级 token（deviceId、deviceName、productKey 与 deviceName 的组合等）。设备级 subject 会让 subject 数量随设备数膨胀到百万级，拖垮服务端的兴趣图与 consumer 过滤，也会暴露标识符。设备维度的路由用分区号，设备 ID 放在消息体中。

## 3. Stream

- **MQ-06 必须**：stream 清单与参数见下表（来自设计文档 §5.4；标注「建议」的参数设计文档未规定）。新增或修改 stream 须写改动记录并经评审，影响跨服务契约时写 ADR。
- **MQ-07 必须**：生产环境的 stream 一律使用文件存储、3 副本（R3）；开发环境单副本。
- **MQ-08 必须**：承载「尚未处理的数据」的 stream（UPLINK、EVENTS、TIMERS、SCRIPT_RETRY、TASKS、NOTIFY、RULE_EXEC、INGEST_RECEIPTS、AUDIT、SINK，以及启用遥测日志后的 TELEMETRY_RAW、TELEMETRY、TELEMETRY_RETRY）在容量满时拒绝新消息（`Discard: new`），由发布失败把背压传回上游，禁止静默丢弃最旧的未处理消息。TRACE 是辅助数据，满时丢弃最旧消息，发布失败只计指标、不阻塞主链路。
- **MQ-09 必须**。SINK 以 `MaxMsgsPerSubject=2048` 和 `DiscardNewPerSubject=true` 限制单个租户目标。确证单目标已满时，仅把这一目标记为转发失败、告警并继续其他投递。整流容量不足或原因未知时保留该组待发记录，独立退避并限制新负载。P3 锁定版本下两类拒绝共用 `503/10077`，分类必须核实具体原因，升级前执行[对照试验](../design/p3-contracts.md#11-锁定版本的-jetstream-行为核验)。
- **MQ-10 必须**：MaxBytes 按容量评估设置并写入服务设计文档；「有效缓冲时长 = 剩余容量 ÷ 当前入流字节速率」作为指标持续监控，低于 TDengine 维护窗口等运维窗口时告警。P1 的流量假设、单副本预算与估算边界见 [JetStream 容量设计](../design/jetstream.md)。
- **MQ-11 必须**：stream 定义的唯一来源是 `pkg/mq`（`DomainStream`、`AuditStream`、`DLQStream` 等构造函数），`pkg/leader` 的租约 KV bucket（默认 `iot_leader`）同理；部署流程用 `iotctl nats init` 按这些定义幂等创建（本地为 compose 的一次性服务 `nats-init`），只允许按环境调整副本数，不得改动服务启动校验的参数（subject、保留策略、Discard、存储、MaxAge、去重窗口）；`iotctl nats status` 只校验。服务启动时只校验 stream 存在且关键参数正确，不得自行创建或修改 stream，NATS 账号也不授予服务建流权限。durable consumer 由所属服务在启动时幂等地创建或更新。
- **MQ-12 必须**：分区数 P 在每个环境内固定（生产为 8）。变更 P 需要 ADR 与迁移方案（新建分区流、双消费、排空旧流）。

| Stream | Subject | 保留策略 | MaxAge | Discard | 去重窗口 | 生产者 → 消费者 |
|---|---|---|---|---|---|---|
| `UPLINK_{p}` | `iot.up.{p}`、`iot.up.{p}.sim`（在线调试注入，P2） | WorkQueue | 24h + MaxBytes | new | 2m | connector、video、device（调试注入，只发布 `.sim`）、data-api（重放）→ processor |
| `EVENTS_{p}` | `iot.evt.{p}.>` | Interest | 24h + MaxBytes | new | 2m | processor、command（outbox，`cmd`、`job`）、ota（outbox，`ota`）等 → data-writer（每个存储一个 consumer）、rule-eval、command、ota、device、asset、edge、video |
| `TRACE_{p}` | `iot.trace.{p}` | WorkQueue | 24h（建议） | old | 2m | connector、processor → data-writer。规则摘要见 RULE_EXEC |
| `TIMERS` | `timer.>`（`timer.{svc}.{kind}`） | WorkQueue | 7d | new | 10m | scheduler → processor、command 与 P3 的 rule、alarm、data、notify。data-api 重放限已登记业务种类，禁止重放巡检 |
| `SCRIPT_RETRY` | `iot.scriptretry.>`（`iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim`） | WorkQueue | 24h + MaxBytes | new | 2m | processor（script-runner 池不可用或租户过载时转存上行信封）、data-api（重放）→ processor（每池一个 durable `processor-script-{pool}`，P2 数据面共享契约 §5.9） |
| `DOMAIN` | `dom.>` | Limits | 7d | old | 10m（建议） | 各服务 outbox relay → 缓存失效、saga、联动 |
| `TASKS` | `task.>` | WorkQueue | 7d（建议） | new | 10m（建议） | 服务内部任务 |
| `NOTIFY` | `notify.>` | WorkQueue | 24h + MaxBytes | new | 10m | rule、alarm → notify-api，按逻辑请求接管 |
| `RULE_EXEC` | `rule.exec.*` | WorkQueue | 24h + MaxBytes | new | 10m | rule-eval → data-writer。开发 1 GiB，生产 8 GiB |
| `INGEST_RECEIPTS` | `ingest.receipt.*` | WorkQueue | 24h + MaxBytes | new | 10m | processor → data-writer。开发 1 GiB，生产 8 GiB |
| `PROC_PLAN_{p}` | `ingest.plan.<e>.<p>.block.>` | Limits | MaxAge=0 + MaxBytes | new | 不带去重 ID | processor 临时存储。每 subject 限 1 条，拒绝覆盖，关闭后按范围清理 |
| `PROC_GUARD` | `ingest.control.<e>.*.guard`、`ingest.control.<e>.*.verify.*` | Limits | MaxAge=0 + 16 MiB | new | 不带去重 ID | 控制记录每 subject 保留最新 1 条，禁止删除与 Purge |
| `AUDIT` | `audit.>` | WorkQueue | 7d（建议） | new | 10m（建议） | 各服务 outbox relay、LOG-01 登记的例外（同步发布） → iam（审计落库） |
| `SINK_{分组}` | 枚举本组租户的 `sink.{tenant}.>` | WorkQueue | 72h + MaxBytes | new（按 subject） | 2m | rule-eval → 对应组 rule-sink |
| `SUB` | `sub.>` | Limits | 72h + MaxBytes | old | 2m | 每订阅最多 100 万条。rule-eval 登记索引并按消费组提供 HTTP / WebSocket 接口 |
| `DLQ` | `dlq.>` | Limits | 14d | old | 2m（吸收同一消费者对同一消息的重复转入，见 MQ-58） | `pkg/mq` → data-api（查看、重放、丢弃） |
| `TELEMETRY_RAW_{p}`（可选） | `iot.telraw.{p}` | Limits | 无，MaxBytes，按处理器位置裁剪 | new | 2m | connector → processor |
| `TELEMETRY_{p}`（可选） | `iot.telstd.{p}` | Limits | 无，MaxBytes，按最慢的读者裁剪并保留末帧 | new | 2m | processor → data-writer、rule-eval |
| `TELEMETRY_RETRY`（可选） | `iot.telretry.{reader}.{p}` | WorkQueue | 无，MaxBytes | new | 2m | data-writer、data-api（重放）→ 原读者 |

SINK 分组与租户的映射由 rule 管理。大租户可以独占一组。一个租户同一时间只能由一条流覆盖，空组不得展开为通配。SUB 的业务确认不能延长物理保留。EVENTS 使用 Interest，必须先建立所有分区的 durable，记录可保证处理的起始位置，再允许首次正式发布。

后三行是[遥测日志](../design/telemetry-log.md)（[ADR-0081](../adr/0081-telemetry-default.md)），标准部署默认启用，由 `iotctl nats init` 按部署配置建立。两级日志没有时间上限，因为按时间淘汰会删除停机期间尚未处理的数据，写满后把背压传回设备。读者名单、位置、分区归属和开关保存在内部 KV 流 `KV_iot_telemetry`，每个键只留最新值，`AllowDirect=false`，不进入 DLQ。流名 `TELEMETRY_{p}` 是 `TELEMETRY_RAW_{p}` 的前缀，按名称区分时使用 `mq.ParseTelemetryStream`。

[ADR-0053](../adr/0053-p3-ingest-evidence.md) 的临时存储固定在同一代 `e`，用紧凑 UUIDv7。两类 PROC 流均 `AllowDirect=false,DenyDelete=true`，仅计划流启用 `DiscardNewPerSubject`。存储和维护均使用 `pkg/mq` 的专用接口。无普通订阅、业务重放和 DLQ。启用 P3 时先封上行、核实旧尾并登记基线，未经核实不得重建流、删除保护记录或重用旧代。详见[选择、校验与清理协议](../design/p3-ingest.md)。

```mermaid
flowchart LR
  subgraph prod["生产者"]
    CONN["connector"]
    VID["video-sip"]
    DEVI["device（调试注入）"]
    SCHD["scheduler"]
    RELAY["各服务 outbox relay"]
  end
  subgraph js["NATS JetStream（R3）"]
    UP[["UPLINK_p · WorkQueue"]]
    EVT[["EVENTS_p · Interest"]]
    TRC[["TRACE_p · WorkQueue"]]
    TMR[["TIMERS · WorkQueue"]]
    SRT[["SCRIPT_RETRY · WorkQueue"]]
    DOM[["DOMAIN · Limits 7d"]]
    AUD[["AUDIT · WorkQueue"]]
    SNK[["SINK_分组 · WorkQueue"]]
    ARC[["RULE_EXEC · WorkQueue"]]
    NFT[["NOTIFY · WorkQueue"]]
    SUB[["SUB · Limits"]]
    DLQ[["DLQ · Limits 14d"]]
  end
  CONN --> UP
  VID --> UP
  DEVI --> UP
  UP --> PROC["processor"]
  PROC -->|"脚本池不可用或租户过载时转存"| SRT
  SRT --> PROC
  PROC --> EVT
  PROC --> TRC
  CONN --> TRC
  SCHD --> TMR
  TMR --> PROC
  TMR --> CMDT["command"]
  EVT --> WR["data-writer<br/>tdengine · cmdlog · latest · trace"]
  TRC --> WR
  EVT --> EVAL["rule-eval"]
  EVT --> OTH["command · ota · device<br/>asset · edge · video"]
  EVAL --> ARC --> WR
  EVAL --> SUB --> IDX["rule-eval 订阅索引"]
  EVAL --> NFT
  EVAL -->|"托管信号"| ALM["alarm"] --> NFT
  NFT --> NTF["notify-api"]
  TMR --> P3T["rule · alarm · data · notify"]
  EVAL --> SNK
  SNK --> SINK["rule-sink（egress）"]
  RELAY --> DOM
  RELAY --> AUD
  DOM --> CONS["缓存失效 · saga · 联动"]
  AUD --> IAM["iam 审计落库"]
  WR -.->|"超过 MaxDeliver"| DLQ
  SINK -.->|"超过 MaxDeliver"| DLQ
```

## 4. Subject

- **MQ-13 必须**：subject 全部小写，token 以 `.` 分隔，token 只含小写字母、数字、`_`、`-`；token 中禁止出现 `.`、`*`、`>` 和空白。
- **MQ-14 必须**：subject 一律由 `pkg/mq` 的构造函数生成（如 `mq.EventSubject(p, typ, tenantID, productID)`），禁止在业务代码中手写或拼接 subject 字符串。
- **MQ-15 必须**：ID 类 token 使用 32 位小写十六进制的紧凑形式（由 `pkg/idgen` 提供，与 TDengine 一致）；服务名 token 使用服务清单中的名字（如 `device`、`rule`）。
- **MQ-16 必须**：分区号 `p = hash(deviceId) % P`。哈希函数由 `pkg/mq` 统一实现，所有生产者（connector、video、device）调用同一实现；算法上线后不得更改。
- **MQ-17 必须**：租户数据的 subject 带租户段（`iot.evt` 的 `{tenant}`、`sink`、`sub`、`rt`），用于 consumer 过滤与账号授权。
  - 例外：遥测帧含多个租户，`iot.telraw`、`iot.telstd`、`iot.telretry` 不带租户段。只有 connector、processor、data-writer、rule-eval 和负责重放的 data-api 取得授权，它们本来就处理全部租户的数据。
- **MQ-18 必须**：只向具体的 subject 发布；通配符只用于订阅和 consumer 过滤。
- **MQ-19 必须**：core NATS（非 JetStream）subject 只用于下行请求-应答、节点控制、同步调用应答和实时推送（下表中类型为 core 的行）。它们是「至多一次」语义，可靠性由上层的超时、重试与回执保证。
  - 受控例外（ADR-0026）：「缓存失效广播」可以对 JetStream subject 建立不带队列组的 core 订阅，让每个副本都收到同一条消息。只限幂等、可丢失、仅用于清除进程内缓存或撤销进程内已授予的推送授权（ADR-0045）的信号，丢失须有缓存 TTL 或令牌到期兜底；P2 共六项，登记在第 9 节：`dom.iam.permission.changed`（ADR-0026；使用 `pkg/authz` 的各服务副本经 `Authorizer.ObserveVersionBounded` 提升版本并清除部门展开缓存，TTL 5 分钟兜底；apigw 不订阅，ADR-0031）、`dom.iam.app.changed`（ADR-0026；apigw 各副本清除进程内 AK 缓存，TTL 60 秒兜底）、`dom.product.product.changed`（ADR-0033；使用产品缓存的各服务副本按产品 `revision` 失效产品配置缓存，TTL 5 分钟兜底）与 `dom.device.device.changed`（ADR-0035；connector 各副本经 `pkg/deviceclient` 按 `(device_id, revision)` 失效认证上下文缓存，TTL 5 分钟兜底，P2 起订阅），以及 `dom.iam.token.revoked` 与 `dom.iam.tenant.disabled`（ADR-0045；push 各副本据此关闭连接或要求换令牌，并在内存中保留吊销记录 20 分钟，以访问令牌到期兜底，P2 起订阅）。新增须经 ADR 并登记到第 9 节。
  - P3 按 [ADR-0052](../adr/0052-p3-access-and-isolation.md) 增加 `dom.device.device.updated`、`dom.device.group.members_changed` 两项。rule-eval 每个就绪副本只据此失效，另每 2 秒核对连续修订，超过 10 秒或缺段即暂停相应判断。断线、丢广播和慢消费者按变化日志恢复，无法追赶时重建基线并隔离缺口。IAM 失效广播不能授予权限或代替派发前的强校验。
  - P4 按 [ADR-0066](../adr/0066-tenant-quota-and-usage.md) 增加第九项 `dom.iam.tenant.updated`。只在变更包含 `plan` 或 `quota_overrides` 时使限额缓存失效。原有 `data-dom-tenant` 可重放，重放只会触发复核，不能写入缓存值。
  - 使用该广播的组件必须在连接重连与发生 slow consumer 丢消息时处理断线期间可能丢失的消息：`dom.iam.permission.changed` 与 `dom.iam.app.changed` 清空全部相关缓存（`Authorizer.Purge()`、部门展开缓存、AK 缓存），订阅端对单次版本跳变设上限，没有已观测的基准或超出上限时只清缓存、不提升版本（`pkg/iamclient` 统一实现）；订阅、计数与重连 / slow consumer 时的重置由通用组件 `pkg/mq/broadcast` 完成，各客户端库只实现按 subject 的处理器；产品缓存由 `pkg/productclient` 实现，按键记录已观测的最大 `revision`（广播只提升不降低；回源结果小于它时不写入缓存并重新回源，只有重新回源的结果仍小于该次回源开始时的已观测值，才以权威结果为准并重置已观测值、计数告警，使权威库回退或伪造的超大 revision 不会造成持续不可用；回源期间到达更大的广播属于正常竞态，一次读取最多回源 3 次，第 3 次仍被超过时返回结果但不写缓存）；订阅确认、重连与 slow consumer 时把条目标记为待复核、在 TTL 内继续使用并限速回源（不清除已观测 `revision`），避免全部副本同时回源；没有重连信号的静默丢失由调用方按失败触发的限速复核补救（ADR-0033）；设备认证上下文缓存由 `pkg/deviceclient` 按同一协议实现（按 `(productKey, deviceName)` 记录已观测的 `(device_id, revision)`，`device_id` 不同即视为同名重建的另一台设备、直接替换且不计回退告警；正缓存、负缓存与已观测表都是有界 LRU；广播丢失不影响吊销，吊销由 connector 的吊销水位与在线会话按 TTL 的主动复核保证，ADR-0035）；push 的两项（ADR-0045）保存的是吊销记录而不是缓存，重置时**不得清空**，只计数并记录日志，丢失的消息以令牌到期兜底。
  - 发布方必须是 subject 的唯一属主：`dom.iam.>` 只允许 iam 的 NATS 用户发布，`dom.product.>` 只允许 product 的 NATS 用户发布，`dom.device.>` 只允许 device 的 NATS 用户发布（第 13 节），防止伪造的广播造成大面积令牌失效或缓存抖动。唯一例外是 data-api 的 DLQ 重放（第 13 节 MQ-65 的补充），它被显式拒绝发布前四项广播 subject；`dom.iam.token.revoked` 与 `dom.iam.tenant.disabled` 另有 apigw 的 durable 消费者、会进入 DLQ，因此仍可重放。
- **MQ-20 必须**：新增 subject 前先在本节表格中登记，并同步更新账号授权（第 13 节）。

| Subject | 示例 | 类型 | 用途 |
|---|---|---|---|
| `iot.up.{p}` | `iot.up.3` | JetStream | 上行原始消息（`UplinkEnvelope`） |
| `iot.up.{p}.sim` | `iot.up.3.sim` | JetStream | 在线调试注入的模拟上行（`UplinkEnvelope`，`mq.UplinkSimSubject`）；只有 device 发布（data-api 只为重放），processor 按 subject 一律按模拟信封处理（P2 数据面共享契约 §5.13） |
| `iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim` | `iot.scriptretry.p0` | JetStream | script-runner 池不可用或租户过载时 processor 转存的上行信封（`UplinkEnvelope`，头与消息体不变，`mq.ScriptRetrySubject`）；`{pool}` 为池名，满足 `^[a-z0-9][a-z0-9-]{0,31}$`；`.sim` 承载模拟信封；只有 processor 发布（data-api 只为重放），每池一个 durable 按池隔离重试（P2 数据面共享契约 §5.9） |
| `iot.evt.{p}.{type}.{tenant}.{pid}` | `iot.evt.3.prop.0190f3c2…b9c0.0190f3c3…3d4e` | JetStream | 标准化事件 |
| `iot.trace.{p}` | `iot.trace.3` | JetStream | 报文与连接追踪 |
| `iot.telraw.{p}` | `iot.telraw.3` | JetStream | 遥测原始帧（`UplinkFrame`），一帧含多个租户，只有 connector 发布 |
| `iot.telstd.{p}` | `iot.telstd.3` | JetStream | 遥测标准化帧（`TelemetryFrame`），只有 processor 发布，写入时比较末尾序号 |
| `iot.telretry.{reader}.{p}` | `iot.telretry.rule-eval.3` | JetStream | 处理失败的记录（`TelemetryRetry`），`{reader}` 为读者名。data-writer 的两个读者发布并消费自己的记录。data-api 为死信重放发布给三个读者 |
| `dom.{svc}.{entity}.{action}` | `dom.device.device.deleted` | JetStream | 领域事件（经 outbox） |
| `task.{svc}.{task}` | `task.data.export` | JetStream | 服务内部任务 |
| `notify.{tenant}.request` | `notify.0190f3c2…b9c0.request` | JetStream | 一次逻辑通知请求，渠道与接收人由 notify 解析 |
| `rule.exec.{tenant}` | `rule.exec.0190f3c2…b9c0` | JetStream | 不可变的规则执行修订 |
| `ingest.receipt.{p}`、`ingest.receipt.script` | `ingest.receipt.0` | JetStream | UPLINK 分区或 SCRIPT_RETRY 已处理序号 |
| `ingest.plan.<e>.<p>.block.<b>.<s>.<phase>` 下的 `head` 和 `part.<attempt32>.<index>` | 见[上行设计 §3.2](../design/p3-ingest.md) | 内部存储 | 不含设备标识，按原分区和首次实际序号定位 |
| `ingest.control.<e>.<p>.guard` 和 `ingest.control.<e>.<p>.verify.<slot>` | 校验槽 0～63 | 内部存储 | guard 是同分区条件校验的参照 |
| `audit.{svc}.{entity}.{action}` | `audit.iam.user.updated` | JetStream | 业务审计（含变更前后值） |
| `sink.{tenant}.{target}` | `sink.0190f3c2…b9c0.0190f3d1…77aa` | JetStream | 转发队列，按「租户 × 目标」隔离 |
| `sub.{tenant}.{subscriptionId}` | `sub.0190f3c2…b9c0.0190f3e5…12cd` | JetStream | 托管订阅队列 |
| `dlq.{svc}.{consumer}` | `dlq.data.data-writer-tdengine` | JetStream | 死信 |
| `timer.{svc}.{kind}` | `timer.processor.debounce` | JetStream | 定时器到期（`TimerFired`），由 `mq.TimerSubject` 构造；`{svc}` 为登记定时器的服务（owner，由 scheduler 从调用方身份取得），`{kind}` 满足 `^[a-z][a-z0-9_]{0,31}$`（ADR-0040） |
| `iot.down.{node}` | `iot.down.mqtt-7` | core | 下行请求-应答，回执为 WRITTEN、NOT_SUBSCRIBED、NO_SESSION、RATE_LIMITED、EXPIRED、ERROR；系统应答只发布、不设 reply subject |
| `iot.node.{node}.ctl` | `iot.node.mqtt-7.ctl` | core | 节点控制（踢线、摘流） |
| `iot.rpc.reply.{mid}` | `iot.rpc.reply.0190f3f0…a1b2` | core | 同步调用应答，由 command 的 `command-reply` 在记录结果后发布 |
| `rt.{tenant}.{type}` | `rt.0190f3c2…b9c0.prop` | core | 实时推送：`prop`、`status`（processor 发布）、`cmd`（command 发布）、`task`（`pkg/lro` 发布），P3 增加 `alarm`（alarm 发布）、`inbox`（notify 发布）。push 按有活动连接的租户订阅 `rt.{tenant}.>`，在进程内按设备与权限过滤 |

`iot.evt` 的 `{type}` 取值：`prop`、`event`、`status`、`reply`、`delivery`、`log`、`ota`、`job`、`shadow`、`topo`、`loc`、`raw`、`cmd`、`alarm`、`geofence`、`req.<name>`。`shadow`、`topo` 保留，P4 不发布。`req.<name>` 占两个 token，P4 登记 `shadow`、`config`、`tag`、`topo`、`file`、`firmware`、`ota`、`job`、`cert` 九种请求。按租户过滤时用 `>` 通配，接收端用 `mq.ParseEventSubject` 从尾部取租户和产品，核对分区、类型、消息头与消息体。

## 5. 消息体与契约

- **MQ-21 必须**：消息体使用 `api/proto/iot/event/v1` 中定义的统一信封，按流选择：
  - UPLINK：`UplinkEnvelope`（connector 归一后的上行消息）；下行请求-应答：`DownlinkMessage` 与回执 `DeliveryAck`；
  - EVENTS：`DeviceEvent`，由 `type`（`DeviceEventType`，与 subject 的 `{type}` 段一一对应）和 `oneof payload`（`PropertyReport`、`EventReport`、`ConnectivityChange`、`CommandReply` 等）组成；新增设备事件类型时同时扩展 `DeviceEventType` 与 `payload`；
  - DOMAIN：`DomainEvent`，公共字段（`id`、`type`、`source`、`tenant_id`、聚合类型 / ID / 版本、`occur_time`、`actor`）加 `google.protobuf.Any` 类型的 `payload`，具体载荷消息由各服务在自己的 proto 包中定义；
  - P3 的跨域安全采样共用 `iot.event.v1.SecuritySample`，三个来源仍以各自的 DomainEvent 封装并校验 `Any` 类型。转发、托管订阅、逻辑通知和归档使用第 6 节登记的单一强类型消息。
  - INGEST_RECEIPTS 使用 `iot.event.v1.IngestReceiptBatch`。每批登记 1～64 个已处理实序号和下游确认上界，平台级，不传业务载荷。PROC 存储采用版本化确定性 protobuf，禁止存令牌与认证材料。
  - AUDIT 等其他流的消息类型随对应服务落地时定义，并登记到本节的 ce-type 表。
- **MQ-22 必须**：消息中的时间字段用 `google.protobuf.Timestamp`；ID 字段用 string（RFC 9562 标准形式）；枚举首值为 `*_UNSPECIFIED = 0`。
- **MQ-23 必须**：消息体携带业务所需的全部标识（tenantId、deviceId、productId、事件时间），不依赖解析 subject 获取业务字段；subject 只用于路由和授权。
- **MQ-24 必须**：单条消息不超过 1MB（NATS 默认 `max_payload`），业务上建议不超过 64KB；更大的数据（文件、导出结果、批量明细）放 S3，消息中只带 object key（claim check 模式）。
  - 例外：遥测帧由多条上报合成，不受 64 KB 的建议限制，压缩后仍不超过 1 MB，解压后不超过 4 MiB。
- **MQ-25 禁止**：消息中携带密钥、口令、令牌；含个人信息的字段按 [安全规范](security.md) 脱敏或加密。

## 6. 消息头

- **MQ-26 必须**。每条 JetStream 业务消息和处理凭证都带下表中的必填头，由 `pkg/mq` 发布器统一注入，缺少必填头拒绝发布。
  - 受控例外只限 [ADR-0053](../adr/0053-p3-ingest-evidence.md) 两类 PROC 内部存储记录。禁止注入 `Nats-Msg-Id`，必须带 `Nats-Expected-Stream` 和 `Nats-Expected-Last-Subject-Sequence`。校验槽另须 `Nats-Expected-Last-Subject-Sequence-Subject` 明确指向本分区 guard。禁自动重试，校验不接受 Duplicate 或不明结果。完整选择后才允许验证，验证后只能发布同批原字节。
  - 遥测帧同样带必填头。`ce-id` 是帧编号，只用于传输去重，不带 `ce-tenant`，另带 `Iot-Codec`（`zstd`）与 `Iot-Size`（解压后字节数），标准化帧再带 `Iot-Through`（来源终点）。帧内每条记录保留自己的 mid、租户、事件时间和 `traceparent`。

| 头 | 必填 | 取值 | 说明 |
|---|---|---|---|
| `Nats-Msg-Id` | 是 | 通常等于 mid | JetStream 去重；DLQ 重放时例外（MQ-60） |
| `ce-specversion` | 是 | `1.0` | CloudEvents 版本 |
| `ce-id` | 是 | mid（UUIDv7 标准形式） | 消息唯一 ID，消费端的幂等键 |
| `ce-type` | 是 | `iot.<domain>.<entity>.<action>.v<N>` | 事件类型，命名见 MQ-29 |
| `ce-source` | 是 | `/iot/<svc>` | 产生消息的服务 |
| `ce-time` | 是 | RFC 3339，UTC，毫秒精度 | **事件时间**：事件发生的时刻，不是发布时刻 |
| `ce-tenant` | 租户数据必填 | 租户 ID（标准形式） | CloudEvents 扩展属性；平台级事件省略 |
| `ce-datacontenttype` | 是 | `application/protobuf` | 消息体编码 |
| `traceparent` | 是 | W3C Trace Context | 由 OTel 传播器注入，消费端据此续接追踪 |
| `tracestate` | 否 | W3C Trace Context | 有则透传 |

P3 上行转存与受控恢复保留 `Iot-Source-Epoch`、`Iot-Source-Partition`、`Iot-Source-Sequence`。转存另带 `Iot-Plan-Phase` 和 `Iot-Plan-Digest`。来源、阶段和校验按[共享契约 §4.1](../design/p3-contracts.md)。由 processor 按首次处理或获准的 data-api 依据原始 DLQ 追加。设备提供的内部头一律不可信。

- **MQ-27 必须**：mid 只在消息的源头生成一次（上行消息由 connector 生成，outbox 事件由写 outbox 的服务生成），之后的重试、重投、补发都沿用同一个 mid。
- **MQ-28 必须**：派生消息的 mid 必须可重复推导：一条消息只派生一条时沿用源 mid；拆分为多条时（网关打包上报、批量上报）使用 `pkg/idgen` 的确定性派生函数（以源 mid 与序号为输入，保留源 mid 的时间前缀）。多条合并为一条时，以第一条的 mid 与全部 mid 按次序计算的 CRC-32 派生（ADR-0047）。禁止重新随机生成，否则 processor 重新处理同一条上行消息时，派生的事件无法去重。
  - P4 请求和整批日志沿用信封 mid。日志落库逐条按 `Derive(事件 mid, 序号)` 派生行主键。任务尝试归档的 mid 为 `Derive(execution_id, attempt)`，模块归档的 mid 为 ota outbox 记录 ID。
  - P3 独立业务事实在持久事务中分配自己的 UUIDv7。例如一个执行决定包含多个动作，每个动作可以产生多次结果修订。通过输入消费键、业务唯一键和不可变 outbox 记录复用同一结果的 ID 与内容。`root_mid`、`causation_mid`、`action_id` 分别保留根因、直接前因和动作身份。禁止把所有派生业务事实复用为一个流内去重 ID。
- **MQ-29 必须**：`ce-type` 命名为 `iot.<domain>.<entity>.<action>.v<N>`：全小写；`<domain>` 为事件所属的业务领域（与 proto 包 `iot.<domain>.v1` 对应，不一定是发布者，例如属性上报由 processor 发布，领域为 device）；`<action>` 用过去式动词（`created`、`updated`、`deleted`、`reported`、`changed`、`published`）；`v<N>` 为消息体的主版本。DOMAIN 事件的 subject、ce-type 与 `DomainEvent.type` 使用相同的 token：`dom.{svc}.{entity}.{action}` 对应 ce-type `iot.{svc}.{entity}.{action}.v{N}` 与 `type` 字段 `{svc}.{entity}.{action}`。
- **MQ-30 必须**：自定义头使用 `Iot-` 前缀和连字符分隔的首字母大写风格，例如 `Iot-Replay`（重放次数）、`Iot-Dlq-*`（死信元数据）。头名区分大小写，按本文的写法使用。业务语义放在消息体而不是头里，例如规则链路跳数（防止循环触发）使用 `DeviceEvent.hop` 字段。
- **MQ-31 必须**：消费端忽略不认识的消息头。

| 场景 | Subject | ce-type | 消息体 |
|---|---|---|---|
| 上行原始消息 | `iot.up.{p}`、`iot.up.{p}.sim`；转存时为 `iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim` | `iot.connector.uplink.received.v1` | `UplinkEnvelope` |
| 遥测原始帧 | `iot.telraw.{p}` | `iot.connector.uplink.framed.v1` | `UplinkFrame`（zstd 压缩） |
| 遥测标准化帧 | `iot.telstd.{p}` | `iot.device.telemetry.framed.v1` | `TelemetryFrame`（zstd 压缩） |
| 遥测转存 | `iot.telretry.{reader}.{p}` | `iot.device.telemetry.diverted.v1` | `TelemetryRetry`（zstd 压缩） |
| 属性上报 | `iot.evt.{p}.prop.{tenant}.{pid}` | `iot.device.property.reported.v1` | `DeviceEvent`（`type = PROPERTY`，`payload.property`） |
| 事件上报 | `iot.evt.{p}.event.{tenant}.{pid}` | `iot.device.event.reported.v1` | `DeviceEvent`（`type = EVENT`，`payload.event`） |
| 上下线 | `iot.evt.{p}.status.{tenant}.{pid}` | `iot.device.status.changed.v1` | `DeviceEvent`（`type = STATUS`，`payload.connectivity`） |
| 指令应答 | `iot.evt.{p}.reply.{tenant}.{pid}`；同步调用另由 command 转发到 core `iot.rpc.reply.{mid}` | `iot.device.service.replied.v1` | `DeviceEvent`（`type = REPLY`，`payload.reply`） |
| 透传与自定义 Topic 原始报文 | `iot.evt.{p}.raw.{tenant}.{pid}` | `iot.device.raw.reported.v1` | `DeviceEvent`（`type = RAW`，`payload.raw`，`RawMessage`） |
| 指令已送达（设备对 QoS1 指令类下行的 PUBACK，广播除外） | `iot.evt.{p}.delivery.{tenant}.{pid}` | `iot.device.command.delivered.v1` | `DeviceEvent`（`type = DELIVERY`，`payload.delivery`，`CommandDelivery`） |
| 指令状态变化（指令流水，经 command outbox） | `iot.evt.{p}.cmd.{tenant}.{pid}`；同时推送 core `rt.{tenant}.cmd` | `iot.command.command.state_changed.v1` | `DeviceEvent`（`type = COMMAND`，`payload.command`，`CommandRecord`；ce-id 为 outbox 记录 ID） |
| 设备请求（processor） | `iot.evt.{p}.req.<name>.{tenant}.{pid}` | `iot.device.request.received.v1` | `DeviceEvent`（`type = REQUEST`，`payload.request`，`DeviceRequest`） |
| 设备日志（processor） | `iot.evt.{p}.log.{tenant}.{pid}` | `iot.device.log.reported.v1` | `DeviceEvent`（`type = LOG`，`payload.log`，`DeviceLogReport`） |
| 任务尝试归档（command outbox） | `iot.evt.{p}.job.{tenant}.{pid}` | `iot.command.job_execution.recorded.v1` | `DeviceEvent`（`type = JOB_EXECUTION`，`payload.job_execution`，`JobExecutionRecord`） |
| 模块归档（ota outbox） | `iot.evt.{p}.ota.{tenant}.{pid}` | `iot.ota.module.recorded.v1` | `DeviceEvent`（`type = OTA_MODULE`，`payload.ota_module`，`OtaModuleRecord`） |
| 报文追踪 | `iot.trace.{p}` | `iot.device.message.traced.v2` | `iot.event.v1.MessageTraceBatch` |
| 连接追踪 | `iot.trace.{p}` | `iot.device.connection.traced.v1` | `iot.event.v1.ConnectionTrace` |
| 定时器到期 | `timer.{svc}.{kind}` | `iot.scheduler.timer.fired.v1` | `iot.event.v1.TimerFired`（ce-id 与 `Nats-Msg-Id` 为 `fire_id`，ADR-0040） |
| 设备属性变化 | `dom.device.device.updated` | `iot.device.device.updated.v1` | `DomainEvent` + `devicev1.DeviceUpdatedPayload` |
| 分组或成员变化 | `dom.device.group.members_changed` | `iot.device.group.members_changed.v1` | `DomainEvent` + `devicev1.GroupMembersChangedPayload` |
| 安全采样 | `dom.{svc}.security.sampled` | `iot.{svc}.security.sampled.v1` | `DomainEvent` + `iot.event.v1.SecuritySample`，svc 仅 iam、device、pki、data。data 的用量采样随 QT-8 启用 |
| 告警联动 | `dom.alarm.instance.changed` | `iot.alarm.instance.changed.v1` | `DomainEvent` + `alarmv1.InstanceChanged` |
| 通知结果 | `dom.notify.delivery.changed` | `iot.notify.delivery.changed.v1` | `DomainEvent` + `notifyv1.DeliveryChanged` |
| 通知请求 | `notify.{tenant}.request` | `iot.notify.notification.requested.v1` | `iot.event.v1.NotificationRequested` |
| 外部转发 | `sink.{tenant}.{target}` | `iot.rule.sink.requested.v1` | `iot.event.v1.SinkDelivery` |
| 订阅消息 | `sub.{tenant}.{subscriptionId}` | `iot.rule.subscription.published.v1` | `iot.event.v1.SubscriptionMessage` |
| 规则归档 | `rule.exec.{tenant}` | `iot.rule.execution.recorded.v1` | `iot.event.v1.RuleExecutionRecorded` |
| 处理凭证 | `ingest.receipt.{p}` 或 `ingest.receipt.script` | `iot.processor.ingest.confirmed.v1` | `iot.event.v1.IngestReceiptBatch`，批次 UUIDv7 同 mid、ce-id |
| 发布、更正与导出 | `task.rule.publish`、`task.rule.recompute`、`task.alarm.export`、`task.data.export` | `iot.<svc>.<kind>.step_scheduled.v1` | `iot.event.v1.TaskStep`，状态提示沿用 `rt.{tenant}.task` |
| 告警提示（core） | `rt.{tenant}.alarm` | `iot.alarm.instance.updated.v1` | `AlarmUpdate`，按可见范围和显示修订合并 |
| 站内信提示（core） | `rt.{tenant}.inbox` | `iot.notify.inbox.updated.v1` | `InboxUpdate`，限收件人本人 |
| 下行请求（core） | `iot.down.{node}` | `iot.connector.downlink.requested.v1` | `DownlinkMessage` |
| 下行回执（core，请求的 reply subject） | `_INBOX.…` | `iot.connector.downlink.acknowledged.v1` | `DeliveryAck` |
| 节点控制请求（core） | `iot.node.{node}.ctl` | `iot.connector.node.control_requested.v1` | `iot.event.v1.NodeControl` |
| 节点控制结果（core，请求的 reply subject） | `_INBOX.…` | `iot.connector.node.control_completed.v1` | `iot.event.v1.NodeControlResult` |
| 长任务状态推送（core） | `rt.{tenant}.task` | `iot.<svc>.<kind>.task_updated.v1`（P2 为 `iot.device.import.task_updated.v1`、`iot.device.export.task_updated.v1`、`iot.data.dlq_replay.task_updated.v1`） | `iot.event.v1.TaskUpdate`（`pkg/lro` 发布，ADR-0036 约定 10） |
| 物模型发布 | `dom.product.tsl.published` | `iot.product.tsl.published.v1` | `DomainEvent` + `productv1.TslPublishedPayload`（累积存储 schema，ADR-0033） |
| 产品配置变化（缓存失效） | `dom.product.product.changed` | `iot.product.product.changed.v1` | `DomainEvent` + `productv1.ProductChangedPayload` |
| 产品删除 | `dom.product.product.deleted` | `iot.product.product.deleted.v1` | `DomainEvent` + `productv1.ProductDeletedPayload` |
| 设备认证状态变化（缓存失效） | `dom.device.device.changed` | `iot.device.device.changed.v1` | `DomainEvent` + `devicev1.DeviceChangedPayload`（ADR-0035） |
| 设备访问吊销（踢线） | `dom.device.device.access_revoked` | `iot.device.device.access_revoked.v1` | `DomainEvent` + `devicev1.DeviceAccessRevokedPayload`（ADR-0035） |
| 设备证书吊销 | `dom.pki.certificate.revoked` | `iot.pki.certificate.revoked.v1` | `DomainEvent` + `pkiv1.CertificateRevokedPayload`，含设备 ID、证书 ID、指纹、签发 CA ID 与吊销时间（ADR-0039） |
| 设备删除 | `dom.device.device.deleted` | `iot.device.device.deleted.v1` | `DomainEvent` + `devicev1.DeviceDeletedPayload` |
| 设备导入 / 导出任务步骤 | `task.device.import` / `task.device.export` | `iot.device.import.step_scheduled.v1` / `iot.device.export.step_scheduled.v1` | `iot.event.v1.TaskStep`（平台通用的任务步骤消息，ADR-0036） |
| DLQ 批量重放任务步骤（P2） | `task.data.dlq_replay` | `iot.data.dlq_replay.step_scheduled.v1` | `iot.event.v1.TaskStep`（由 data 的 outbox relay 发布，data-api 的 `data-task-dlq-replay` 执行） |
| 原始报文重算任务（P4） | `task.data.message_replay`、`rt.{tenant}.task` | `iot.data.message_replay.step_scheduled.v1`、`iot.data.message_replay.task_updated.v1` | `iot.event.v1.TaskStep`、`iot.event.v1.TaskUpdate`，步骤由 data-writer 的 `data-task-message-replay` 执行 |
| 业务审计 | `audit.{svc}.{entity}.{action}`，如 `audit.iam.user.updated` | `iot.audit.record.created.v1` | `iot.event.v1.AuditRecord`（所有服务共用一种类型，ADR-0028） |
| 租户创建 | `dom.iam.tenant.created` | `iot.iam.tenant.created.v1` | `DomainEvent` + `iamv1.TenantCreatedPayload` |
| 租户变更 | `dom.iam.tenant.updated` | `iot.iam.tenant.updated.v1` | `DomainEvent` + `iamv1.TenantUpdatedPayload` |
| 租户停用 / 启用 | `dom.iam.tenant.disabled` / `dom.iam.tenant.enabled` | `iot.iam.tenant.disabled.v1` / `iot.iam.tenant.enabled.v1` | `DomainEvent` + `iamv1.TenantStateChangedPayload` |
| 租户权限版本递增 | `dom.iam.permission.changed` | `iot.iam.permission.changed.v1` | `DomainEvent` + `iamv1.PermissionChangedPayload` |
| 用户令牌失效 | `dom.iam.token.revoked` | `iot.iam.token.revoked.v1` | `DomainEvent` + `iamv1.TokenRevokedPayload` |
| 用户创建 / 删除 | `dom.iam.user.created` / `dom.iam.user.deleted` | `iot.iam.user.created.v1` / `iot.iam.user.deleted.v1` | `DomainEvent` + `iamv1.UserCreatedPayload` / `UserDeletedPayload` |
| 部门删除 | `dom.iam.department.deleted` | `iot.iam.department.deleted.v1` | `DomainEvent` + `iamv1.DepartmentDeletedPayload` |
| 应用 / 访问密钥变化 | `dom.iam.app.changed` | `iot.iam.app.changed.v1` | `DomainEvent` + `iamv1.AppChangedPayload` |

core 消息同样带完整的 CloudEvents 头（`pkg/mq` 的 core 发布与请求要求合法 ce-type）；`rt.{tenant}.prop`、`rt.{tenant}.status`、`rt.{tenant}.cmd` 与 `iot.rpc.reply.{mid}` 转发 EVENTS 消息时原样保留其 ce-type、头与消息体。各 ce-type 的生产方、消费方、ce-id 与 ce-time 取值见 [P2 数据面共享契约](../design/data-plane.md) §6.3。

## 7. 幂等、顺序与时间

- **MQ-32 必须**：每个消费者在服务设计文档中声明自己的幂等手段（下表之一），评审时逐个核对。
- **MQ-33 必须**：消费端以 `ce-id`（mid）作为幂等键。JetStream 基于 `Nats-Msg-Id` 的去重只在去重窗口内有效，只能减少重复，不能替代消费端幂等。
  - 例外：遥测帧和 `TelemetryRetry` 的 `ce-id` 是帧编号，业务幂等使用帧内每条记录的 mid。
- **MQ-34 必须**：有副作用的消费者使用 inbox 去重（MQ-32 表中写明不使用 inbox 的类别除外，ADR-0041、ADR-0036 约定 3）：在处理的同一个 PostgreSQL 事务中执行 `INSERT INTO mq_inbox (consumer, mid) … ON CONFLICT DO NOTHING`，插入成功才执行副作用，否则视为已处理并直接 ack。外部效果要与接管分开记录。P3 先在本地同事务写 inbox 与持久待办，提交后才允许调用外部系统。外部成功以真实响应另记确认，rule-sink 另写 `(rule-sink-confirmed,action_id)`。按协议传稳定业务键，仅可证明未发送或接收端保证幂等时自动重发。未能判明的效果保留未知，禁止用接管记录冒充成功。
- **MQ-35 必须**：inbox 记录至少保留 30 天（覆盖 DLQ 14 天的重放窗口），由 `pkg/mq` 定期分批清理。
- **MQ-36 必须**：不假设全局顺序，也不假设同一设备的消息按序到达。最新值、影子、状态分别以事件时间、`version`、`epoch` 判断新旧。
  - P3 的通知、命令全量结果按更高修订归并。告警信号按 `signal_seq`、告警联动按 `alarm_change_seq` 连续处理。缺号先补齐，禁止以最大修订跳过开警、解除等业务边沿。迟到消息不得复活已失效授权。
- **MQ-37 必须**：`ce-time` 是事件时间。补传数据（`thing/history/post`）带补传标记，默认不触发实时规则（设计文档 §5.8）。

| 消费者类型 | 幂等手段 |
|---|---|
| TDengine 写入 | 按 `(ts)` 或 `(ts, mid)` 主键覆盖写（[TDengine 规范](database-tdengine.md) TD-24）；`cmd_log` 另按 `revision` 只写更大者（TD-25） |
| Valkey 最新值 | 以事件时间做 LWW：Lua CAS 只在新值的事件时间不早于已存值时写入，事件时间相等时覆盖，同一消息重投结果不变 |
| 影子、设备状态 | 比较 `version` / `epoch`，旧版本直接丢弃 |
| 按状态 / 版本条件更新推进的状态机（含由此触发的下行，如 command 的指令记录、device 的设备状态与产品墓碑、`pkg/lro` 的任务步骤（条件键为 `task_id` 与 `step`，ADR-0036 约定 3）、data 的租户档位路由（`data-dom-tenant`，条件键为 `aggregate_version`）；ADR-0041 第一类；设备状态按上一行比较 `epoch`） | 在同一个 PostgreSQL 事务中按当前状态（及 revision / epoch / 定时器版本）条件更新，并经 outbox 写出事件；条件不满足即视为已处理并直接 ack，不产生任何副作用；不另写 inbox。适用条件：① 副作用只在条件更新胜出后执行（`pkg/lro` 步骤的 `Prepare` 在条件判断之前执行事务外写入，按 ③ 与 ADR-0036 约定 3 必须可以安全重做）；② 条件以 `ce-id` 或可从中确定的业务键为准（如 `command_mid`、会话 epoch、定时器版本），满足 MQ-33；③ PG 之外的副作用必须可以安全重复（如 core 应答，或由此触发的下行沿用同一报文 `id`，设备按协议 §4.9 在 10 分钟内去重）；④ 不满足以上条件的状态机推进按 MQ-34 使用 `mq_inbox` |
| 下游幂等或确定 mid：不在 PostgreSQL 中推进业务状态，只调用按业务键幂等的下游，或按确定 mid 发布派生事件（ADR-0041 第二类）。processor 的派生事件部分（`processor-uplink`、`processor-script-{pool}` 按确定 mid 发布 EVENTS / TRACE，转存 SCRIPT_RETRY 沿用信封 mid）依据 ADR-0008 提交点第 2 条；定时器部分（这两个消费者的 `ScheduleTimers` / `CancelTimers` 登记按身份与版本幂等，以及整个 `processor-timer`）依据 ADR-0040，离线防抖不产生下行，到期只按确定 mid 发布 OFFLINE，不在 ADR-0008「幂等」第 3 条的范围内。派生 mid 与定时器版本已足以判重，不另写 Valkey inbox；`processor-uplink` 和 `processor-script-{pool}` 的批量模式也不能与 Dedup 同时配置。command 的 `command-status` 属于这一类 | 同时满足以下条件时不需要 inbox：① 下游调用按（身份, 版本）幂等，例如 scheduler `ScheduleTimers` 重复登记返回 `UNCHANGED`；② 发布的事件 mid 确定（沿用源 mid 或 `idgen.Derive`），`Nats-Msg-Id` 等于 mid，下游消费者自身满足 MQ-33；③ 复核只读取状态（如 Valkey 会话、离线队列），不改变状态；④ 不写 PostgreSQL 中的业务状态，下游不可用时如需留存待办，只按业务唯一键 `INSERT … ON CONFLICT DO NOTHING` 写入登记意图（如 `command-status` 的 resend 意图，唯一键（设备, epoch））。不满足时按 MQ-34 处理 |
| 按版本合并 Valkey 状态或失效缓存，并据此断开会话，不写 PostgreSQL（connector 的 `connector-dom-device`、`connector-dom-tenant`、`connector-dom-pki`） | Valkey 状态按 `revision` / `aggregate_version` 只提升；断开按会话的 `device_id` 与 `revision`、合并后仍为停用的租户、`device_id` 与证书指纹判定，重复执行结果相同。重投时完整重做断开与节点通知，不因状态已写入而跳过；不另写 inbox（ADR-0035 约定 4、ADR-0039 约定 5） |
| 有副作用的处理（发通知、扣配额（`pkg/lro` 步骤在步骤事务内扣减的除外，ADR-0036 约定 3）、创建 Job，以及无法以状态条件判断重复的状态推进） | inbox 去重（MQ-34） |
| 只追加写入（写入本身即去重标记，如 iam 的审计落库） | 以 `ce-id`（mid）为主键，同一 PostgreSQL 事务内 `INSERT … ON CONFLICT DO NOTHING`；消费端先校验消息体 ID 等于 `ce-id`；不另写 inbox（MQ-34 的特例：副作用与去重标记是同一行） |
| P3 的 `data-rule-exec` | 下游幂等。仅同记录、同字节可按 TDengine `(ts,mid)` 重写，落库后确认，按摘要核销 |
| P3 的 `data-ingest-receipt` 和 `data-writer-tdengine` 技术进度 | 按同代真实序号做位图 OR，事务合并下游上界与连续前缀后确认。TD 目的写入先完成。跨批重复不能重复推进 |
| P3 原 processor 的两类上行处理 | 沿用确定 mid 与下游幂等，首次派生前固定输出，转存或业务发布完成后还须处理凭证获 PubAck 才确认源项。每批重投复用原消息，重组批次按真实序号去重 |
| P3 的 `data-timer` 和发布、更正、导出任务 | 按发生序号、计划日或 `(task_id,step)` 条件推进，检查点和下一步同事务提交 |
| P3 其余有副作用的消费 | [共享契约 §7.2](../design/p3-contracts.md#72-幂等和确认) 逐项登记 inbox 与业务接管、确认点。确定不改变状态且无副作用的过滤才可直接确认 |
| 遥测日志的处理器 `processor-telemetry` | 写入标准化日志时要求末尾序号与读到的一致，同一段来源只有一个结果。中断后重新读取末帧，补做提交后动作，派生 mid 确定 |
| 遥测日志的读者 `data-writer-tdengine`、`data-writer-latest`、`rule-eval` 及其 `-retry` 重试消费 | 位置保存在读者自己的 PostgreSQL，业务结果先于位置提交，重读同一段日志得到相同结果。单条业务幂等沿用各自在 EVENTS 上的手段，按记录 mid 判断 |
| 外部 sink | 请求带 `X-Iot-Message-Id: <mid>`，由接收方去重 |

```sql
-- pkg/mq 管理的基础设施表（示意，以 pkg/mq 的迁移为准）；不启用 RLS（PostgreSQL 规范 PG-21）
CREATE TABLE mq_inbox (
    consumer     text        NOT NULL,
    mid          uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_mq_inbox PRIMARY KEY (consumer, mid)
);
COMMENT ON TABLE mq_inbox IS '消费去重记录：同一 consumer 对同一 mid 只处理一次';
COMMENT ON COLUMN mq_inbox.consumer IS '消费者 durable 名';
COMMENT ON COLUMN mq_inbox.mid IS '消息 ID（ce-id）';
COMMENT ON COLUMN mq_inbox.processed_at IS '处理完成时间，用于按保留期清理';
```

```go
// HandleOnce 在同一事务中写 inbox 并执行 fn；同一 mid 只会执行一次（示意）。
func (r *notifyRepo) HandleOnce(ctx context.Context, mid uuid.UUID, fn func(ctx context.Context) error) error {
    return r.db.InTx(ctx, func(ctx context.Context) error {
        tx, _ := r.db.Tx(ctx) // InTx 内必然存在本库事务（*gorm.DB）
        first, err := inbox.MarkTx(ctx, tx, "notify-send", mid) // INSERT … ON CONFLICT DO NOTHING
        if err != nil {
            return fmt.Errorf("mark inbox: %w", err)
        }
        if !first {
            return nil // 已处理过：直接 ack
        }
        return fn(ctx)
    })
}
```

## 8. Outbox

- **MQ-38 必须**：领域事件与业务审计一律经 outbox 发出：业务数据与 `mq_outbox` 记录在同一个 PostgreSQL 事务中写入。禁止在事务内直接发布 NATS，也禁止在事务提交后直接发布（两者都会导致数据与事件不一致）。业务审计的两项例外见 [日志规范](logging.md) LOG-01（ADR-0032、ADR-0043），都同步发布并等待 PubAck；领域事件没有例外。
- **MQ-39 必须**：每个服务运行一个 outbox relay：多实例经 NATS KV 租约选主（`pkg/leader`），由持有租约的实例领取新批次。每批发布前核验租约，失败则放弃该批，失去租约后不再领取。
  - 核验不等于发送瞬间独占。核验之后仍可[换主](../design/tla/messaging/README.md#m1-租约检查与发布之间可以换主)，旧主可能发完已核验的一批（[ADR-0082](../adr/0082-outbox-handover-overlap.md)）。重复由 MQ-40 的行锁、`Nats-Msg-Id` 去重和 MQ-33、MQ-34 的消费端幂等吸收，次序按 MQ-36、MQ-43。需要独占的写入不得依赖本条，由接收端以条件写入保证。
- **MQ-40 必须**：relay 按记录 ID（UUIDv7，按时间有序）批量读取未发布的记录（`FOR UPDATE SKIP LOCKED`），发布时 `Nats-Msg-Id` 取记录 ID（即 mid），收到 PubAck 后标记已发布。新 leader 接手后从未标记的记录继续，重复发布由去重窗口与消费端幂等吸收。有时效要求的事件可以配置为优先 subject（`outbox.RelayConfig.PrioritySubjects`，配置项 `outbox.priority_subjects`，默认为空；只接受完整 subject，不含通配符）：每批先逐个优先 subject 按记录 ID 取待发布记录，再用其他记录补满本批；优先记录经部分索引 `idx_mq_outbox_subject_id (subject, id) WHERE published_at IS NULL AND dead_at IS NULL`（由 `outbox.SchemaUp` 幂等建立）定位，探测与年龄统计的代价不随普通积压增长；优先积压的年龄见 `iot_mq_outbox_priority_lag_seconds`（device 设计第 10 节，ADR-0036 约定 9）。
- **MQ-41 必须**：relay 采用短间隔轮询（默认 200ms，空闲时退避），不依赖 `LISTEN` / `NOTIFY`（PgBouncer 事务池模式下不可用）。
- **MQ-42 必须**：已发布的记录保留 7 天后由 relay 分批清理；`iot_mq_outbox_lag_seconds`（最老未发布记录的年龄）超过 60 秒时告警。发布失败的记录按失败次数指数退避（`next_attempt_at`，默认 1s 起、上限 30s），退避期内不参与拉取，不得阻塞后续记录；永久错误（消息非法、超过大小上限、消息头损坏）或失败次数达到 `max_attempts` 的记录被隔离（`dead_at`），`iot_mq_outbox_dead_records` 大于 0 时告警，排查根因后用 `outbox.Requeue` 放回。
  - P3 由同一个服务 relay 在选主下按固定类别分配预算，禁止让外发阻塞审计或任务。RULE_EXEC 在清理前同事务确认独立待核销行已保存 `published_at`。归档原文保留至核销或满 30 天显式审计缺口，见[共享契约 §9.4](../design/p3-contracts.md#94-归档按条核销)。
  - 受控例外：发布量大、且内容在其他存储中有完整归档的服务，可以把已发布记录的保留期缩短到不低于 24 小时，设计文档给出容量依据。清单：command（`cmd` 事件归档在 `cmd_log`，[command 设计](../design/command.md) 第 12 节）。
- **MQ-43 推荐**：outbox 事件只保证「同一服务内按记录 ID」尽力有序；配置了优先 subject 时，优先记录会先于更早写入的其他记录发布，跨 subject 的顺序不再按记录 ID。消费者仍按 MQ-36 处理乱序，按 revision / version 合并，不得依赖跨 subject 的发布顺序。

```mermaid
sequenceDiagram
  autonumber
  participant S as 服务 data 层
  participant PG as PostgreSQL
  participant R as outbox relay（leader）
  participant KV as NATS KV 租约
  participant JS as JetStream DOMAIN
  participant C as 消费者
  participant IB as 消费方 inbox
  S->>PG: 同一事务写业务数据与 mq_outbox 记录
  R->>KV: 续租，每批发布前核验 revision
  R->>PG: 按 id 取一批未发布记录（FOR UPDATE SKIP LOCKED）
  R->>JS: 发布，Nats-Msg-Id 等于 mid
  JS-->>R: PubAck（重复发布时 duplicate 为 true）
  R->>PG: 标记已发布
  JS->>C: 投递（至少一次）
  C->>IB: INSERT consumer 与 mid，冲突则忽略
  alt 首次处理
    C->>IB: 同一事务执行副作用并提交
    C-->>JS: ack
  else 已处理过
    C-->>JS: 直接 ack
  end
```

```sql
-- pkg/mq 管理的基础设施表（示意）；COMMENT 从略，实际迁移中必须写全（PG-19）
CREATE TABLE mq_outbox (
    id           uuid        NOT NULL,
    tenant_id    uuid,
    subject      text        NOT NULL,
    ce_type      text        NOT NULL,
    headers      jsonb       NOT NULL DEFAULT '{}',
    payload      bytea       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    CONSTRAINT pk_mq_outbox PRIMARY KEY (id)
);
CREATE INDEX idx_mq_outbox_id ON mq_outbox (id) WHERE published_at IS NULL;
```

```go
// Delete 软删除设备，并在同一事务中写入领域事件（示意）。
func (r *deviceRepo) Delete(ctx context.Context, tenantID, id uuid.UUID) error {
    return r.db.InTx(ctx, func(ctx context.Context) error {
        tx, _ := r.db.Tx(ctx) // 业务语句与 outbox 写入使用同一个事务（*gorm.DB）
        now := r.clock.Now().UTC()
        err := tx.Model(&deviceModel{}).
            Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).
            Updates(map[string]any{"deleted_at": now, "updated_at": now, "updated_by": actorOf(ctx)}).Error
        if err != nil {
            return fmt.Errorf("soft delete device: %w", db.MapError(err))
        }
        payload, err := anypb.New(&devicev1.DeviceDeletedPayload{DeviceId: id.String()})
        if err != nil {
            return fmt.Errorf("marshal device deleted payload: %w", err)
        }
        return r.outbox.Add(ctx, tx, mq.Event{ // r.outbox 为 *outbox.Writer
            Subject: mq.DomainSubject("device", "device", "deleted"),
            Type:    "iot.device.device.deleted.v1",
            Tenant:  tenantID,
            Payload: &eventv1.DomainEvent{
                Id:            idgen.NewString(),
                Type:          "device.device.deleted",
                Source:        "device",
                TenantId:      tenantID.String(),
                AggregateType: "device",
                AggregateId:   id.String(),
                OccurTime:     timestamppb.New(now),
                Payload:       payload,
            },
        })
    })
}
```

## 9. 消费者

- **MQ-44 必须**：业务数据只用 pull consumer（durable、`AckExplicit`）消费，禁止使用 push consumer 或临时（ephemeral）consumer；横向扩展通过多个实例绑定同一个 durable 实现。MQ-19 的受控例外广播是 core 订阅、不创建任何 JetStream consumer，不属于本条约束的对象（ADR-0026、ADR-0045）。
  - P3 唯一的订阅正文读取例外由 rule-eval 使用 `$JS.API.STREAM.MSG.GET.SUB`，只能按已授权的消费组索引取指定序号，复核原 subject、租户、订阅、消息 ID、摘要和保留期。索引本身仍由 `rule-sub-index` 拉取并确认。严禁向客户开放 NATS 身份、任意序号或通用查询。
  - 另按 MQ-26 的专用存储约束用普通 MSG.GET 精确读取计划头、片和 guard，不向租户提供读接口。
  - 遥测日志是 ADR-0080 的例外。processor 和三个读者用临时的有序消费者（`AckNone`）按序读取，位置由程序保存，见下方「遥测日志消费登记」。同一分区同时只有一个副本读取，不靠绑定同一个 durable 扩展。data-writer 单条失败的记录和三个读者的死信重放经 `TELEMETRY_RETRY` 由 pull durable 处理，仍遵守本条。
- **MQ-45 必须**：durable 名使用 kebab-case 的 `<svc>-<用途>`，并在下表登记；同名 durable 在每个分区 stream（`EVENTS_0` … `EVENTS_7`）上各建一个。
- **MQ-46 必须**：WorkQueue 流中同一个 subject 只能被一个 consumer 消费（JetStream 要求各 consumer 的过滤 subject 互不重叠）；需要多方处理的数据放 Interest 或 Limits 流。
- **MQ-47 必须**：批量拉取（按 `BatchSize`），handler 处理后逐条 ack、nak 或 term。
  - 例外：遥测日志按帧推进位置，不逐条确认。data-writer 的个别记录失败时先转存再推进。rule-eval 把失败的记录留在内存中按设备排队重试，位置停在最早一条之前。整批依赖故障时都原地等待，位置不动。
- **MQ-48 必须**：`AckWait` 大于单批处理超时并留有余量（建议为处理超时的 2 倍）。处理超时由 handler ctx 的截止时间控制，必须小于 AckWait，否则消息会在处理过程中被重投；长耗时处理定期调用 `InProgress()` 延长确认期限。已拉取、尚未开始处理的消息由 `pkg/mq` 每隔 (AckWait − 处理超时) / 2 调用一次 `InProgress()`，排队时间不计入 AckWait；因此 `pkg/mq` 要求处理超时不超过 AckWait 的 80%。
- **MQ-49 必须**：按错误分类处理：handler 返回的普通错误视为暂时性错误，由 `pkg/mq` 按 `NumDelivered` 计算指数退避（带抖动，上限 5 分钟）后 `NakWithDelay`；用 `mq.Permanent(err)` 包装的错误（解码失败、校验失败、缺少必需字段）视为永久错误，不再重试，直接转入 DLQ 并 `Term`。不依赖 consumer 级的 `BackOff` 配置（它只作用于 ack 超时后的重投，并与 AckWait 联动，容易误用）。
- **MQ-50 必须**：显式设置 `MaxDeliver`（数据链路默认 8，有副作用的消费者默认 5）；最后一次投递仍失败时由 `pkg/mq` 转入 DLQ。`pkg/mq` 同时订阅 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>` 通告，把因进程崩溃等原因没能转入 DLQ 的消息按序号补转。
  - 例外：遥测重试 durable 的 `MaxDeliver` 为 -1。data-writer 的次数保存在数据库中，用尽 8 次后由程序转入死信并记录结论。死信重放失败时重新写入死信。服务端计数在依赖故障和进程退出时也会增加，用尽后窗口会一直等待没有结论的记录。
  - **补转边界**　除已登记的 `DisableDLQ` 例外，确认写入 DLQ 后才能发出 `Term`。写入失败发出延迟 Nak，次数耗尽后不能依赖再次投递。Core 订阅可能漏收，取回和补转也可能[失败](../design/tla/messaging/README.md#m2-最后一投和通告补转都失败)。通告没有持久重试，DLQ 为空或未触发回调均不能证明业务已接管。最后一投或通告补转未确认时记录源序号并告警。需要完整性证明的链路按[原位与业务持久记录对账](../ops/runbooks/mq/iot-mq-dlq-unconfirmed.md)，证据不足时记录缺口并按该链路的恢复流程处理。
- **MQ-51 必须**：收到不认识的 `ce-type`（例如新版本生产者先上线）时 ack 并计数（`result="skipped"`），不报错、不进 DLQ。
- **MQ-52 必须**：`pkg/mq` 根据 `ce-tenant` 把租户与系统主体（`system:<svc>`）放入处理 ctx（`pkg/db` 据此设置 `app.tenant_id`），并从 `traceparent` 续接追踪；handler 不得自行解析这些头。
  - 例外：遥测帧没有 `ce-tenant`。读者处理每条记录前，用记录自身的 `tenant_id` 建立租户上下文，不沿用帧或上一条记录的上下文，并核对记录的分区与租户格式。

| 服务（部署单元） | durable | Stream | 过滤 subject | 作用 |
|---|---|---|---|---|
| processor | `processor-uplink` | `UPLINK_{p}` | `iot.up.>`（P2 由 `iot.up.*` 放宽，覆盖 `iot.up.{p}.sim`） | 解码、校验、标准化；批量模式；EVENTS 或 SCRIPT_RETRY 发布遇到整体性故障（流写满或不可用）、processor 侧 product 熔断打开时暂停拉取，积压留在 UPLINK；script-runner 池不可用或租户过载时把信封转存 SCRIPT_RETRY 后 ack，不占用在途名额；MaxDeliver 只用于隔离毒消息（P2 数据面共享契约 §5.9、§6.4）；幂等手段为「下游幂等或确定 mid」类（派生事件 mid 确定；定时器登记按键与版本幂等，ADR-0040）加去重窗口与存储覆盖写 |
| processor（P2） | `processor-script-{pool}`（每个 script-runner 池一个） | `SCRIPT_RETRY` | `iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim` | 重新处理转存的信封，流程与 `processor-uplink` 相同；该池的调用方熔断打开、EVENTS 整体故障、processor 侧 product 熔断打开时暂停拉取，单条平台侧故障与租户过载按 MQ-49 指数退避；幂等手段同 `processor-uplink`；MaxDeliver 20、MaxAckPending 4096（MQ-50 的偏差：消息都因平台侧故障或租户过载转存，池反复崩溃时的在途中断与等不到租户名额都不是消息本身的问题，20 次投递按 MQ-49 退避约 1 小时，覆盖 SCRIPT_RETRY 目标不可用时长 30 分钟；使进程退出的输入由调用方侧租户熔断隔离，租户过载在最后一次投递时按 6801 处理、不进 DLQ，永久错误仍直接 Term，P2 数据面共享契约 §6.4） |
| processor（P2） | `processor-timer` | `TIMERS` | `timer.processor.>` | 离线防抖定时器到期：只读复核会话的 epoch 与上线时间，按计划到期时刻 `fire_time` 判定，存在 epoch 更大、且上线时间不晚于 `fire_time` 加 1 s 的会话时不产出，其余产出 OFFLINE（沿用断开信封的 mid）；读会话时 Valkey 出错或 processor 侧 Valkey 熔断打开时降级为立即产出 OFFLINE，不 NAK、不进 DLQ；OFFLINE 发布遇到 EVENTS 整体故障时与 `processor-uplink` 共用熔断并暂停拉取，积压留在 TIMERS，不因退避进入 DLQ；幂等手段为「下游幂等或确定 mid」类，不需要 inbox；MaxDeliver 8，只用于隔离毒消息（ADR-0040） |
| data（writer） | `data-writer-tdengine` | `EVENTS_{p}` | `iot.evt.*.prop.>`、`iot.evt.*.event.>`、`iot.evt.*.status.>` | 写 TDengine 的属性、事件与状态表（`cmd` 由 `data-writer-cmdlog` 写入；`raw`、`delivery` 等其他类型不落库，不拉取）；TDengine、product 或写入补偿通道的熔断打开时暂停拉取，消息在 EVENTS 中缓冲，`MaxDeliver` 只用于隔离毒消息。缓冲受 EVENTS 的 MaxBytes 与 MaxAge 24h 限制：写满后背压传到 processor 和设备侧；超过 MaxAge 的未消费消息由流删除、不进 DLQ，无法补写。可容忍的宕机时长取「MaxBytes ÷ 峰值入流速率」与 24h 中的较小者，超过时须在 MaxAge 到期前人工介入（TD-36、ADR-0019 约定 11） |
| data（writer） | `data-writer-cmdlog` | `EVENTS_{p}` | `iot.evt.*.cmd.>` | 写 `cmd_log`：先查已存 `revision`，只写更大者（TD-25）；只在选主键 `cmdlog.data` 的 leader 上运行，保证同一指令串行；与 `data-writer-tdengine` 共用 TDengine 熔断；MaxDeliver 8；幂等手段为「TDengine 写入」类 |
| data（writer） | `data-writer-latest` | `EVENTS_{p}` | `iot.evt.*.prop.>` | 写 Valkey 最新值；Valkey 不可写（含写满与只读）时熔断并暂停拉取，恢复后按采样时间合并 |
| data（writer） | `data-writer-trace` | `TRACE_{p}` | `iot.trace.*` | 写 `iot_trace`；追踪是辅助数据，`DisableDLQ`：超过 MaxDeliver（5）或永久错误时 Term、不进 DLQ；与 `data-writer-tdengine` 共用 TDengine 熔断，不可用期间暂停拉取，MaxDeliver 只用于隔离毒消息；暂停期间 TRACE 按 Discard old 丢弃较早的追踪，上限流量（每条上行都产生追踪）下保留最近约 13 分钟 |
| rule（eval） | `rule-eval` | `EVENTS_{p}` | `iot.evt.*.>` | P3 统一匹配，含托管告警。全分区先建后启。模拟只计数，实时观测逐点检查资格 |
| device | `device-status` | `EVENTS_{p}` | `iot.evt.*.status.>` | 按会话 epoch 合并已防抖的状态事件后落库（防抖由 processor 托管给 scheduler，协议 §11.4）；幂等手段为 epoch 与状态秩的条件 UPSERT，不需要 inbox；MaxDeliver 20（可容忍约 30 分钟的 PG 不可用，DLQ 由 data-api 重放（MQ-59），device 设计第 6.6、10 节） |
| device | `device-shadow` | `EVENTS_{p}` | `iot.evt.*.req.shadow.>` | 影子请求按租户合批，MaxDeliver 20，核实来源后可重放 |
| device | `device-request` | `EVENTS_{p}` | `iot.evt.*.req.config.>`、`iot.evt.*.req.tag.>`、`iot.evt.*.req.topo.>` | 配置、标签与拓扑请求，MaxDeliver 8，核实来源后可重放 |
| device | `device-file` | `EVENTS_{p}` | `iot.evt.*.req.file.>` | 设备文件上传与分片下载，MaxDeliver 10，禁止重放 |
| command | `command-reply` | `EVENTS_{p}` | `iot.evt.*.reply.>` | 指令结果：按（`tenant_id`, `device_id`, `command_mid`）定位指令记录，记录不存在或目标设备与事件不符时按不存在处理并 ack；`simulated = true` 的事件直接 ack；按指令状态条件更新 PG，胜出后发布 `iot.rpc.reply.{mid}`；幂等手段为指令状态条件更新（条件键 `command_mid` 加指令状态，MQ-32、ADR-0041），不需要 inbox；MaxDeliver 8（最短累计退避 63.5 秒、名义 127 秒，覆盖 PG 停顿与常规主从切换） |
| command（P2） | `command-delivery` | `EVENTS_{p}` | `iot.evt.*.delivery.>` | 「已送达」回执：定位与模拟事件规则同 `command-reply`；按 `command_mid` 与指令状态条件更新，没有对应单设备指令记录的 `command_mid` 记录后直接 ack；幂等手段为指令状态条件更新，不需要 inbox；MaxDeliver 8 |
| command（P2） | `command-status` | `EVENTS_{p}` | `iot.evt.*.status.>` | 只处理 ONLINE，只读离线队列，登记离线队列补发定时器；scheduler 不可用、超时、熔断打开或条目超配额时不 NAK，按唯一键（设备, epoch）写 resend 登记意图后 ack，由 command 的定时器登记者补登记（P2 数据面共享契约 §5.5）；幂等手段为「下游幂等或确定 mid」类（补发定时器按（设备, epoch）幂等，重复登记得到 `UNCHANGED`；意图按唯一键 `ON CONFLICT DO NOTHING`），不需要 inbox（ADR-0041 第二类）；MaxDeliver 8 |
| command（P2） | `command-timer` | `TIMERS` | `timer.command.>` | 同步超时、补发、重试、有效期定时器到期：按指令状态与会话 epoch 条件更新，补发沿用同一报文 `id`；幂等手段为指令状态条件更新，不需要 inbox；MaxDeliver 8（ADR-0040） |
| data-api（P2） | `data-task-dlq-replay` | `TASKS` | `task.data.dlq_replay` | DLQ 批量重放任务的分步执行（`pkg/lro`，ADR-0036）；幂等手段为按状态条件更新（MQ-32，ADR-0036 约定 3），条件键（`task_id`, `step`）：任务行的 `step` 与消息一致才执行，检查点与下一步消息同事务；重放的 `Nats-Msg-Id` 为 `<mid>-r<n>`（MQ-60）；MaxDeliver 5 |
| ota（P4） | `ota-report` | `EVENTS_{p}` | `iot.evt.*.req.ota.>` | 版本和进度按模块行的上报次序键更新，固件查询只读，模拟请求只确认 |
| ota（P4） | `ota-firmware` | `EVENTS_{p}` | `iot.evt.*.req.firmware.>` | 固件分片下载只读，模拟或过期请求只确认，禁止重放 |
| rule（sink） | `rule-sink-<group>` | `SINK_{group}` | `sink.>` | 仅所在组。持久接管与外发成功分别登记，按目标隔离 |
| notify | `notify-send` | `NOTIFY` | `notify.*.request` | notify-api 接管逻辑请求，核实来源后才产生目标工作 |
| iam | `iam-audit` | `AUDIT` | `audit.>` | 审计落库；批量模式，按租户成批写入（幂等：记录 ID 即主键，`ON CONFLICT DO NOTHING`） |
| apigw | `apigw-dom-token` | `DOMAIN` | `dom.iam.token.revoked` | 写 apigw 自有的令牌吊销表（ADR-0026）；`DeliverNew` 创建，durable 将新建或有序号缺口、消息转入 DLQ 时覆盖吊销表纪元，ack 前 `WAITAOF`（ADR-0031，apigw 设计第 9 节） |
| apigw | `apigw-dom-tenant` | `DOMAIN` | `dom.iam.tenant.created`、`dom.iam.tenant.disabled`、`dom.iam.tenant.enabled` | 租户状态（封禁）表，按 `aggregate_version` 合并；`DeliverNew` 创建，durable 将新建或有序号缺口时使表失效，启动、未同步、DLQ 与周期对账时经 `ListTenantStates` 全量重建（ADR-0031） |
| data（P2） | `data-dom-tenant` | `DOMAIN` | `dom.iam.tenant.created`、`dom.iam.tenant.updated` | 建立 TDengine 档位路由；更新事件不带档位，触发 `ListTenantStates` 对账；按 `aggregate_version` 条件更新，不使用 inbox；MaxDeliver 8 |
| rule-eval、device（P4，每个副本） | core 订阅（无 durable、无队列组） | `DOMAIN` 的 subject | `dom.iam.tenant.updated` | `pkg/iamclient.QuotaCache` 按租户版本失效，重连或慢消费者时标记全部过期，丢失时按 TTL 复核（MQ-19 第九项，ADR-0066） |
| data（P2） | `data-dom-tsl` | `DOMAIN` | `dom.product.tsl.published` | 按载荷中的累积存储 schema 幂等建超级表、加列、加宽（TD-27、TD-29；幂等手段为幂等 DDL，不需要 inbox；ADR-0033）；只在选主键 `schema.data` 的 leader 上运行；MaxDeliver 12（约 15 分钟，覆盖 PG 故障切换，TDengine 不可用由熔断处理、不计投递次数）；与 `data-writer-tdengine` 共用 TDengine 熔断，TDengine 不可用期间暂停拉取（ADR-0019 约定 11） |
| device（P1） | `device-dom-product` | `DOMAIN` | `dom.product.product.deleted` | 先绕过缓存向 product 核实产品已不存在，再在 device 库写产品墓碑（建设备事务据此串行化拒绝），清理删除前竞态窗口内创建的设备（product 设计第 6.5 节）；幂等手段为状态比较（墓碑只写一次、只删除未删除的窗口内设备），不需要 inbox；MaxDeliver 12（以状态实现幂等，覆盖 product 分钟级的不可用，device 设计第 6.5、10 节） |
| device（P1） | `device-task-import`、`device-task-export` | `TASKS` | `task.device.import`、`task.device.export` | 导入、导出任务的分步执行（`pkg/lro`，ADR-0036）；幂等手段为按状态条件更新（MQ-32，ADR-0036 约定 3），条件键（`task_id`, `step`）：任务行的 `step` 与消息一致才执行，检查点与下一步消息同事务 |
| connector（P2） | `connector-dom-device` | `DOMAIN` | `dom.device.device.access_revoked` | 以 `DeliverNew` 创建。先写该设备的吊销水位：按 `device_id` 存键，键中带租户，与会话键在同一 slot；回源的权威结果低于水位时由权威结果纠偏。`WAITAOF` 确认持久化后再按会话注册表踢线并 ack。只踢 `device_id` 与事件相同、且会话 `revision` 小于事件值的会话，同名重建的新会话与基于新状态的会话不踢。durable 新建或序号缺口时经 OnGap、进入 DLQ 时经 OnDeadLetter 覆盖代标记。MaxDeliver 20（MQ-50 的偏差：吊销依赖它送达，写水位与踢线按 revision 幂等），进入 DLQ 时发 critical 告警并立即重放。在线会话另由各节点按缓存 TTL 主动回源复核（ADR-0035 约定 4） |
| connector（P2） | `connector-dom-pki` | `DOMAIN` | `dom.pki.certificate.revoked` | 按证书 ID 与指纹失效并复核会话，按签发者重新拉取 CRL，忽略不更新的 CRL 编号（编号倒退时的处理见 ADR-0039），并经 `KICK_CERTIFICATE` 通知其余节点失效绑定缓存并断开会话。消息不能单独授权或变更绑定。MaxDeliver 20。P1 先提供契约与发布端 |
| connector（P2） | `connector-dom-tenant` | `DOMAIN` | `dom.iam.tenant.disabled`、`dom.iam.tenant.enabled` | 以 `DeliverNew` 创建。按 `(tenant, aggregate_version)` 取大写入 Valkey 租户状态，`WAITAOF` 确认后按租户踢线（`KICK_TENANT`）再 ack；版本跳变超过上限（默认 1000，与 `apigw-dom-tenant` 相同）的事件不写入。durable 新建或序号缺口时经 OnGap、进入 DLQ 时经 OnDeadLetter、版本跳变超过上限时，以 `ListTenantStates` 全量对账；各节点另按 5 分钟周期对账，事件与踢线信号都丢失时仍在 5.5 分钟内断开。MaxDeliver 20 |
| connector（P2，每个副本） | core 订阅（无 durable、无队列组） | `DOMAIN` 的 subject | `dom.device.device.changed` | `pkg/deviceclient`：按已观测的 `(device_id, revision)` 失效认证上下文缓存（正缓存、负缓存与已观测表为有界 LRU）；重连 / slow consumer 时标记待复核并限速回源；广播只加速失效，吊销由水位与主动复核保证（MQ-19 第四项受控例外，ADR-0035） |
| 使用产品缓存的服务（每个副本：device、connector、processor、command、data） | core 订阅（无 durable、无队列组） | `DOMAIN` 的 subject | `dom.product.product.changed` | `pkg/productclient`：按已观测 `revision` 失效产品配置缓存；重连 / slow consumer 时标记待复核并限速回源（MQ-19 第三项受控例外，ADR-0033） |
| 各服务（每个副本） | core 订阅（无 durable、无队列组） | `DOMAIN` 的 subject | `dom.iam.permission.changed` | `pkg/iamclient` 订阅器：`Authorizer.ObserveVersionBounded` 与清除部门展开缓存；重连 / slow consumer 时 Purge（MQ-19 受控例外，ADR-0026） |
| apigw（每个副本） | core 订阅（无 durable、无队列组） | `DOMAIN` 的 subject | `dom.iam.app.changed` | 清除进程内 AK 缓存（`app_id` 为空时清该租户全部）；重连 / slow consumer 时清空（MQ-19 第二项受控例外，ADR-0026） |
| push（P2，每个副本） | core 订阅（无 durable、无队列组） | `DOMAIN` 的 subject | `dom.iam.token.revoked`、`dom.iam.tenant.disabled` | 关闭已吊销会话与停用租户的连接，用户的角色或部门变化时暂停推送并要求换令牌；内存吊销记录保留 20 分钟，会话取并集、`min_user_version` 与 `change_time` 取最大值；重连 / slow consumer 时保留记录并计数，丢失以令牌到期兜底（MQ-19 第五、六项受控例外，ADR-0045） |
| 各服务 | `<svc>-dom-<用途>` | `DOMAIN` | 具体的 `dom.…` subject | 例：上表 data 的 `data-dom-tsl` |
| 各服务 | `<svc>-task-<用途>` | `TASKS` | `task.<svc>.>` 下的具体任务 | 内部任务 |

**P3 新增消费登记。** 上表已有 rule-eval、rule-sink 和 notify-send。下表与上表合计 18 种 P3 durable，分区和分组按实例扩展。P2 的 DLQ 白名单测试只解析原表。P3 在实现时须同时解析增量表，分别验证消费归属与是否可重放，禁止将新增权限直接推导为重放权限。[共享契约 §7](../design/p3-contracts.md#7-消费登记与背压) 给出逐项批量、超时、并发和发布前核对条件。

P3 停发、排空和核实切点后，原 `data-writer-tdengine` 扩为 `iot.evt.*.>`，与 `rule-eval` 共同建立包括 RAW 在内的兴趣。属性、事件和连接状态参与来源证明。未知类型和处理不明保留缺位。两种新增归档与设备日志的处理见下方 P4 登记。原 `processor-uplink` 和 `processor-script-{pool}` 的确认点按 MQ-32 新增凭证要求执行。

| 服务（部署单元） | durable | Stream | 过滤 subject | 处理与确认 |
|---|---|---|---|---|
| rule（eval） | `rule-timer` | `TIMERS` | `timer.rule.>` | wait、delay、cron 与巡检 |
| rule（eval） | `rule-alarm` | `DOMAIN` | `dom.alarm.instance.changed` | 按租户接管告警变化，连续追赶 |
| rule（eval） | `rule-security` | `DOMAIN` | `dom.iam.security.sampled`、`dom.device.security.sampled`、`dom.pki.security.sampled`、`dom.data.security.sampled` | 同一 durable 四项精确过滤，校验来源、主体和窗口。混跑兼容见[配额设计第 14 节](../design/p4-quota.md#14-事件) |
| rule（eval） | `rule-notify` | `DOMAIN` | `dom.notify.delivery.changed` | 仅推进 rule 已存在意图的结果 |
| rule（eval） | `rule-task-publish` | `TASKS` | `task.rule.publish` | 按发布任务和步骤推进 |
| rule（eval） | `rule-task-recompute` | `TASKS` | `task.rule.recompute` | 授权更正按检查点推进，只有结果修订 |
| rule（eval） | `rule-sub-index` | `SUB` | `sub.>` | 登记按租户和订阅隔离的索引，客户另行确认 |
| alarm | `alarm-timer` | `TIMERS` | `timer.alarm.>` | escalation、storm 与巡检 |
| alarm | `alarm-notify` | `DOMAIN` | `dom.notify.delivery.changed` | 仅推进 alarm 已存在意图的结果 |
| alarm | `alarm-task-export` | `TASKS` | `task.alarm.export` | 告警导出任务 |
| notify（api） | `notify-timer` | `TIMERS` | `timer.notify.orphan_check` | 仅平台预置巡检 |
| data-writer | `data-rule-exec` | `RULE_EXEC` | `rule.exec.*` | 执行归档按原行幂等写入 |
| data-writer | `data-ingest-receipt` | `INGEST_RECEIPTS` | `ingest.receipt.*` | 提交已核实的序号位图、连续前缀与产出上界 |
| data-api | `data-timer` | `TIMERS` | `timer.data.>` | cron 与巡检 |
| data-api | `data-task-export` | `TASKS` | `task.data.export` | 数据导出任务 |

MQ-19 增设的两项广播由每个 rule-eval 副本分别订阅 `dom.device.device.updated`、`dom.device.group.members_changed`。授权复核者、订阅和产品缓存按[权限清单](../design/p3-contracts.md#81-nats-增量清单)仅接收相应失效，禁止把可丢失广播作为唯一事实。alarm 通过托管信号接收条件结论，不建立 EVENTS durable。其余 asset、edge、video 等消费者按阶段补登。

**P4 消费登记。** `ota-report` 与 `ota-firmware` 处理设备请求。`iot.evt.*.ota.>` 仅承载模块归档，由 `device-ota` 按版本条件更新设备，`data-writer-tdengine` 按事件 mid 归档。该 writer 对 `req.*` 只登记序号，对 `log`、`job`、`ota` 分表写入。这四类均不参与 P3 来源证明，`rule-eval` 跳过。新增 durable 与重放范围按 [P4 共享契约 §7.3](../design/p4-contracts.md#73-新增-durable) 随各消费者上线，登记本身不授予重放权限。

上述四类仅在完整 subject 与 ce-type 匹配时免于证明。包括待重试和永久失败在内，均在本次处理登记物理序号，暂停时整批保留。登记序号不代替消息写入和投递确认。该 writer 的死信只允许重放通过校验的属性、事件、状态、设备日志、任务尝试与 OTA 变化。后三类不要求 UPLINK 坐标，不产生来源修复证据。设备请求及其属主 durable 只返回白名单摘要。

**遥测日志消费登记。** 读取两级日志的一方没有 durable，消费名只用于死信和指标。三个重试 durable 由 `iotctl nats init` 预建，参数以 `telemetry.RetrySpec` 为准。首次引导仍须确认所有分区就绪。

| 消费名 | 部署单元 | 读取 | 位置与归属 | 单条失败的去向 |
|---|---|---|---|---|
| `processor-telemetry` | processor | `TELEMETRY_RAW_{p}`，有序读取 | 位置由标准化日志的末帧决定，KV `source.{p}` 是副本。归属在 KV `owners` | 直接转入死信，修复后重放到 `iot.up.{p}` |
| `data-writer-tdengine` | data-writer | `TELEMETRY_{p}`，有序读取 | data 库，KV `position.data-writer-tdengine.{p}` 是供裁剪使用的副本 | `data-writer-tdengine-retry` |
| `data-writer-latest` | data-writer | `TELEMETRY_{p}`，有序读取 | data 库，KV `position.data-writer-latest.{p}` 是副本 | `data-writer-latest-retry` |
| `rule-eval` | rule（eval） | `TELEMETRY_{p}`，有序读取 | rule 库，KV `position.rule-eval.{p}` 是副本 | 留在内存中按设备排队重试，用尽后转入死信。`rule-eval-retry` 只处理死信重放 |

| 重试 durable | 部署单元 | 流与过滤 | 参数 |
|---|---|---|---|
| `data-writer-tdengine-retry` | data-writer | `TELEMETRY_RETRY`，`iot.telretry.data-writer-tdengine.*` | AckWait 60 s、MaxAckPending 取 256 与分区数的较大值、MaxDeliver -1 |
| `data-writer-latest-retry` | data-writer | `TELEMETRY_RETRY`，`iot.telretry.data-writer-latest.*` | 同上 |
| `rule-eval-retry` | rule（eval） | `TELEMETRY_RETRY`，`iot.telretry.rule-eval.*` | 同上 |

新增读者时，先加入 KV 名单再启动，登记和停用见[切换手册](../ops/telemetry-log.md)。名单中的读者停止后会阻止裁剪，必须先停止它的全部副本再移除。

```mermaid
stateDiagram-v2
  [*] --> 待投递: 发布成功（PubAck）
  待投递 --> 处理中: 拉取
  处理中 --> 已确认: Ack
  处理中 --> 待重投: NakWithDelay（暂时性错误）
  处理中 --> 待重投: 超过 AckWait 未确认
  待重投 --> 处理中: 退避到期后重新投递
  处理中 --> 死信: 永久错误或达到 MaxDeliver
  死信 --> 待投递: 经允许的重放（新的 Nats-Msg-Id）
  已确认 --> [*]
  死信 --> [*]: 14 天过期或人工丢弃
```

注册消费者与编写 handler（示意，以 `pkg/mq` godoc 为准）：

```go
// 在 server 中注册消费者。
spec := mq.ConsumerSpec{
    Durable:       "device-status",
    Stream:        "EVENTS", // pkg/mq 按分区数展开为 EVENTS_0 … EVENTS_7
    FilterSubject: "iot.evt.*.status.>",
    BatchSize:     256,
    MaxAckPending: 4096,
    AckWait:       30 * time.Second, // handler 处理超时为 15s
    MaxDeliver:    8,
    Handler:       statusHandler.Handle,
}
if err := consumers.Register(ctx, spec); err != nil {
    return fmt.Errorf("register consumer %s: %w", spec.Durable, err)
}
```

```go
// Handle 处理设备上下线事件：解码 → 转换为领域对象 → 调用用例。
func (h *StatusHandler) Handle(ctx context.Context, msg mq.Delivery) error {
    var evt eventv1.DeviceEvent
    if err := proto.Unmarshal(msg.Data(), &evt); err != nil {
        return mq.Permanent(fmt.Errorf("decode %s: %w", msg.Type(), err)) // 永久错误：不重试，转入 DLQ
    }
    conn := evt.GetConnectivity()
    if conn == nil {
        return mq.Permanent(fmt.Errorf("事件 %s 缺少 connectivity 载荷", evt.GetMid()))
    }
    change, err := toStatusChange(&evt, conn)
    if err != nil {
        return mq.Permanent(err)
    }
    return h.uc.ApplyStatus(ctx, change) // 其他错误：指数退避后重投
}
```

```go
// processor 发布标准化事件：pkg/mq 负责序列化，并注入 CloudEvents 头、traceparent 与 Nats-Msg-Id。
err := h.pub.Publish(ctx, mq.Event{
    Subject: mq.EventSubject(part, "prop", tenantID, productID),
    Type:    "iot.device.property.reported.v1",
    ID:      mid,       // 一对一派生，沿用上行消息的 mid
    Tenant:  tenantID,
    Time:    eventTime, // ce-time 为事件时间
    Payload: evt,       // proto.Message
})
```

## 10. 背压与流量控制

- **MQ-53 必须**：用 `MaxAckPending` 限制在途消息数，取值不小于「实例数 × 每实例每 stream 的在途上限」，并为单条消息的 NAK 留出余量（按「NAK 速率 × 最长停留时间」估算），计算过程写入服务设计文档。`pkg/mq` 在本地队列取空后才发起下一次拉取，因此每实例每 stream 的在途上限：逐条模式（`Handler`）约为 BatchSize + Concurrency；批量模式（`BatchHandler`）约为 BatchSize + Concurrency（并发批数）× MaxBatch。整体故障不靠这项余量吸收，而是暂停拉取（MQ-54）。下游变慢时消费者停止拉取，积压留在 stream 中，由 KEDA 按积压扩容。
- **MQ-54 必须**：发布失败（stream 已满、超时）时把背压传回上游：connector 在提交时限内以同一 `Nats-Msg-Id` 重试，仍失败时 MQTT 5 回 PUBACK / PUBREC 0x83、MQTT 3.1.1 断开连接，由设备在应用层重发（ADR-0020、协议规范 4.8 节）；processor 对单条发布失败的消息 NAK；EVENTS 写满，或一个分区持续 10 秒得不到 PubAck 时（更短的停顿，如 NATS 节点故障后的流选主，只使该分区的消息 NAK 退避），processor 的全部 EVENTS 发布方消费者（`processor-uplink`、`processor-script-{pool}` 与 TIMERS 上的 `processor-timer`）共用一个进程级熔断并暂停拉取（NAK 的消息在退避期间仍占 MaxAckPending，整体故障不靠 NAK 退避吸收；暂停期间已拉取与发布失败的消息留在本地续期、不 NAK，熔断无论开合多少次都不消耗投递次数，积压不进 DLQ）；outbox relay 保留记录稍后重试。禁止吞掉发布错误。
- **MQ-55 必须**：同步发布使用带截止时间的 ctx；批量发布使用异步发布并限制未确认数量（如每个 NATS 连接的 `AsyncMaxPending` 不超过 4096 条），全部收到 PubAck 后再确认上游。单次写套接字最多 2 秒，超时后放弃该连接并重连（`pkg/mq` 内置），避免挂起的 NATS 节点阻塞整个进程的发布。MQTT 单连接与接入节点的在途上限见 ADR-0020 落地约定 1。
  - 直接转发无本地持久接管的消息必须等上述确认。通过 inbox 和 PG 事务保存决定、后续 outbox 或可恢复工作行的消费者，在本地事务成功后确认原输入。relay 在自身获得 PubAck 后才置已发布，外部送达和归档核销另有证据。
- **MQ-56 必须**：core NATS 订阅（如 push 的 `rt.{tenant}.>`、connector 的 `iot.down.{node}`）设置待处理消息上限（`SetPendingLimits`），超限时丢弃并计数；push 按连接做慢消费者保护。
- **MQ-57 推荐**：消费处理按租户做公平调度或限流，防止单个租户的流量占满消费能力。

## 11. DLQ 与重放

- **MQ-58 必须**：死信发布到 `dlq.{svc}.{consumer}`，保留原消息体与全部原始头，并追加 `Iot-Dlq-Stream`、`Iot-Dlq-Consumer`、`Iot-Dlq-Delivered`、`Iot-Dlq-Reason`、`Iot-Dlq-Time`。`Iot-Dlq-Reason` 只写错误分类与 reason，不得包含敏感数据。`pkg/mq` 另追加 `Iot-Dlq-Subject`（原 subject，供重放）与 `Iot-Dlq-Sequence`（原 stream 序号），并把 `Nats-Msg-Id` 改为 `dlq-<stream>-<seq>-<consumer>`：同一条消息被多个消费者转入 DLQ 时不会被去重窗口误判为重复，同一消费者的重复转入则被吸收（实现见 0009）。
  - 例外：遥测日志的死信一条对应一条记录，另带 `Iot-Dlq-Index`（帧内下标），读者的死信再带 `Iot-Record`（记录在原始日志的位置，重放时据此还原来源），`Nats-Msg-Id` 为 `dlq-<stream>-<seq>-<index>-<consumer>`，重放后再次失败时追加 `-r<n>`。否则同一帧的多条死信只会保存第一条。
- **MQ-59 必须**。data-api 仅在已登记的权限内提供 DLQ 查看、重放与丢弃。每次重放和丢弃都写业务审计。P3 的七项新领域 subject、外部转发、托管订阅、通知、规则归档、任务与巡检不开放通用重放。按[处置矩阵](../design/p3-contracts.md#92-data-api-的处置矩阵)由原服务核实业务事实并补偿。
- **MQ-60 必须**：重放时把原消息重新发布到原 subject：`ce-id` 保持原 mid（消费端幂等仍然生效）；`Nats-Msg-Id` 改为 `<mid>-r<n>`（n 为重放次数），以绕过去重窗口；同时加 `Iot-Replay: <n>` 头。
  - P3 受控补偿也遵守此键约束。先在原服务事务内锁定原意图、校验已受理证据和时效、分配序号并审计。同一补偿的网络重试复用 n。禁止因未见回执就重做业务。重放设备输入保留模拟位、时间、逐点资格和因果，重新检查全部下游消费者的影响。重放业务定时还须核验真实意图、代次和发生记录。
  - 上行重放必须核实首次来源、阶段和不可变结果。禁止用后来的业务成功替代原位置的缺口。处理凭证只能审计核对，禁止裸重放。计划与控制记录不进入业务 DLQ。
  - 重放只允许发往来源 durable 所登记的过滤范围内的原 subject。data 的重放登记表（[data 设计](../design/data.md) 第 5.6 节）与本规范的消费者登记表由契约测试比对，新增 durable 时同时修改两处；`processor-script-{pool}` 按模式登记，增减脚本池不需要修改。
  - 消费者把收到的消息连同 `Iot-Replay` 头转存到其他流时（目前只有 `processor-uplink` 转存 SCRIPT_RETRY），须在 data 的重放登记表中登记转存去向的消费者，否则重放会误触发 `IotDataReplayUnaccounted`。
  - 重放与丢弃先提交审计再执行，失败或结果未知时再写一条失败审计；重放取得 PubAck 后删除死信。
- **MQ-61 必须**：DLQ 出现新消息即告警（警告级）；单位时间内进入量突增时升级为严重级。

## 12. 优雅退出

- **MQ-62 必须**：收到 SIGTERM 后依次：就绪探针置为不可用 → 停止拉取新消息 → 等待在途消息处理完成（等待上限小于 AckWait，也小于 K8s 的 `terminationGracePeriodSeconds`）→ 逐条 ack 或 nak → `Drain()` 连接 → relay 主动释放租约。由 `pkg/app` 的生命周期与 `pkg/mq` 共同实现。
- **MQ-63 禁止**：退出过程中 ack 尚未处理完成的消息。

## 13. 安全与账号

- **MQ-64 必须**：每个部署单元使用独立的 NATS 用户凭据，经 Secret 文件注入；按最小权限配置 publish / subscribe 允许列表，包括 JetStream API 与 ack 相关的 subject；禁止授予 `>` 全通配权限。
- **MQ-65 必须**：授权与 subject 设计一一对应，例如 processor 只能拉取 UPLINK、TIMERS、SCRIPT_RETRY 上自己的 durable，发布自己产出的 `iot.evt` 类型、`iot.scriptretry.>`、`iot.trace.*`、系统应答与 `rt` 推送；rule-sink 只能拉取 SINK 上自己的 durable。配置集中在 `deploy/nats/`，变更须评审。
  - P4 在生产者上线前为 data-api 拒绝六项重放发布权，分别为 `dom.pki.tenant_ca.changed`、`dom.device.device.purge_requested`、`dom.product.product.purge_requested`、`dom.iam.tenant.purge_requested`、`dom.iam.user.credential_changed` 和 `dom.data.security.sampled`。应用内重放白名单同步拒绝。
- **MQ-66 必须**：客户（托管订阅）不直接连接 NATS，只能经 HTTP / WebSocket API 拉取与 ack。
- **MQ-67 必须**：链路加密由服务网格 mTLS 或 NATS TLS 提供。
- MQ-65 的补充（领域事件与审计的发布权归属唯一）：`dom.{svc}.>` 只授予服务 `{svc}` 的 NATS 用户发布；`audit.{svc}.>` 只授予服务 `{svc}` 发布（各服务的 outbox relay 只发布自己前缀下的 subject）。消费端仍须校验消息体与 subject 一致（例如 iam-audit 校验 `source` 等于 subject 第 2 段），作为纵深防御。
  - **唯一例外：data-api 的 DLQ 重放**（MQ-59 / MQ-60）。重放必须发布回原 subject，因此 data-api 被授予 `dom.>`、`audit.>`、`iot.evt.>`（EVENTS 消费者的 DLQ）、`iot.up.*` 与 `iot.up.*.sim`（`processor-uplink` 的 DLQ）、`iot.scriptretry.>`（`processor-script-{pool}` 的 DLQ）与 `timer.>`（定时器消费者的 DLQ）的发布权，但显式拒绝 MQ-19 的前四项广播 subject（`dom.iam.permission.changed`、`dom.iam.app.changed`、`dom.product.product.changed`、`dom.device.device.changed`：它们没有 durable 消费者、不会进入 DLQ，也就无需重放）。重放保持原 `ce-id` 与消息体、带 `Iot-Replay` 头、每次写审计；消费端的校验对重放消息照常生效。这使 data-api 成为受信组件：它被攻破时可以伪造审计、吊销与租户状态事件，`dom.product.product.deleted`（device 写产品墓碑前向 product 核实产品已不存在，伪造的事件只会进入 DLQ 并告警，product 设计第 6.5 节），以及 `dom.device.device.access_revoked`（只能让 connector 踢线并抬高吊销水位，不能改变设备状态与凭证；被踢设备在一次绕过缓存的回源后，connector 以权威结果纠偏水位、放行并告警，ADR-0035 约定 4，不会永久无法上线；connector 按 `device_id` 与 `revision` 判断，不踢基于新状态建立的会话，也不踢同名重建后新设备的会话，device 设计第 14 节），以及 `dom.device.device.deleted`（P4 删除 saga 的参与方据此执行不可逆清理，执行前必须向 device 核实设备确已删除，device 设计附录 A D-N-5），以及设备状态事件 `iot.evt.*.status.*`（device-status 校验 subject、`ce-tenant` 与消息体的租户一致，按 epoch 合并，伪造的超大 epoch 由过期事件突增告警暴露），作为剩余风险登记在 iam 设计第 14 节；P2 新增的 `iot.up.*`、`iot.scriptretry.>` 与 `timer.>` 使它被攻破时还能伪造设备上行与定时器到期（processor 信任信封中的设备身份，无法识别伪造的信封；伪造的防抖到期可让在线设备被判为离线，伪造的指令定时器可让指令提前超时或过期），登记为新增剩余风险（[安全规范](security.md) 存储隔离一节）。data-api 的设计须给出相应的访问控制、重放审计与 `Iot-Replay` 告警。消费端对不可逆的副作用（如永久封禁、删除）应先向事件的权威来源核实。
  - **P3 收紧上述历史授权。** data-api 明确拒绝发布 `dom.device.device.updated`、`dom.device.group.members_changed`、`dom.iam.security.sampled`、`dom.device.security.sampled`、`dom.pki.security.sampled`、`dom.alarm.instance.changed` 和 `dom.notify.delivery.changed`，以及 `timer.*.orphan_check`、`notify.>`、`sink.>`、`sub.>`、`rule.exec.>`、`task.>`、`ingest.>`。定时器发布改为 P2 processor、command 已有业务项及 `timer.rule.wait`、`timer.rule.delay`、`timer.rule.cron`、`timer.alarm.escalation`、`timer.alarm.storm`、`timer.data.cron` 的精确白名单。data 的任务仍由 data-writer 的唯一 relay 发布。
  - device 的上行发布权（P2 在线调试注入，D-N-2）只有 `iot.up.*.sim`，不含真实上行 `iot.up.*`。processor 按 subject 决定模拟语义：`.sim` 上的信封一律按模拟处理，只接受 `PUBLISH` 与允许注入的 Topic；非 `.sim` subject 上 `simulated = true` 的信封丢弃。因此 device 被攻破时只能注入不写时序库与最新值、不发系统应答、不改变设备状态的模拟数据，不能伪造真实上行与连接事件（P2 数据面共享契约 §5.13、§11.1）。
  - 每个服务还需要：转发死信的 `dlq.{svc}.>` 发布权（MQ-58，由 `pkg/mq` 写入）；使用 `pkg/leader` 选主时对租约 KV 的访问。租约 key 的形式是「用途.服务」（如 `outbox.iam`），按 key 逐个授权，不能写成 `$KV.<bucket>.<svc>.>`。以默认 bucket `iot_leader`、key `outbox.iam` 为例，publish 需要：`$JS.API.STREAM.INFO.KV_iot_leader`（获取 bucket 与校验 TTL）、`$KV.iot_leader.outbox.iam`（竞选、续约、让出）、`$JS.API.DIRECT.GET.KV_iot_leader.$KV.iot_leader.outbox.iam`（读取）、`$JS.API.CONSUMER.CREATE.KV_iot_leader.*.$KV.iot_leader.outbox.iam`（watch 的有序消费者，名称随机），以及 bucket 级的 `$JS.API.CONSUMER.DELETE.KV_iot_leader.*`（watch 结束时删除有序消费者）与 `$JS.FC.KV_iot_leader.>`（流控应答）；投递经 `_INBOX.>` 订阅。bucket 由 `iotctl nats init` 预建（MQ-11），服务不需要建 bucket 的权限。
  - 拉取自己的 durable 所需的 JetStream API（以 AUDIT 上的 `iam-audit` 为例）：`$JS.API.INFO`、`$JS.API.STREAM.INFO.<启动时校验的 stream>`、`$JS.API.CONSUMER.CREATE.AUDIT.iam-audit`、`$JS.API.CONSUMER.DURABLE.CREATE.AUDIT.iam-audit`、`$JS.API.CONSUMER.INFO.AUDIT.iam-audit`、`$JS.API.CONSUMER.MSG.NEXT.AUDIT.iam-audit`、`$JS.ACK.AUDIT.iam-audit.>`、`$JS.API.STREAM.MSG.GET.AUDIT`（按 MAX_DELIVERIES 通告取回原消息转入 DLQ），并订阅 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.AUDIT.iam-audit`。

P3 每个服务与分组使用独立账号。新增授权以[共享契约 §8](../design/p3-contracts.md#8-nats-与存储最小权限)逐行登记，禁止沿用 `SERVICE_PERMISSIONS`。共用账号的拒绝项须覆盖新增专属主题、durable、租约、SUB 正文和管理 API。rule-sink 只能拉取与确认本组，notify-egress 与规则脚本进程没有 NATS 身份。正向和反向 ACL 必须用真实请求验证。

processor 的技术写只限已授代和分区的计划、静态校验槽及处理凭证。data-writer 只按实例开上游流与相应 consumer 的 INFO。维护循环用 `ingest-plan-maintainer` 独立身份，仅允许获准分区的 guard 写、必要 INFO 和枚举的 `PROC_PLAN_{p}` 流 PURGE，不授 MSG.GET。NATS 账号不能检查 PURGE 请求内的过滤器，可信封装依据已获证的关闭意图生成非空精确过滤器，禁止通用透传。

已登记的 P1 服务授权（本地落在 `deploy/nats/nats-server.conf` 的 `IAM_PERMISSIONS`、`APIGW_PERMISSIONS`、`PRODUCT_PERMISSIONS`、`DEVICE_PERMISSIONS`、`PKI_PERMISSIONS`，五个服务使用独立口令，完整 subject 以该文件为准）与 P2 数据面服务的授权（每个部署单元独立用户，由 T2-17 写入同一文件；表中只列业务 subject，各 durable 的 JetStream API、MAX_DELIVERIES 通告、`dlq.{svc}.>` 与 `_INBOX.>` 按上文模板逐个写全，stream 名逐个列出，`*` 不能代替 `UPLINK_*`；P2 数据面共享契约 §11.1）：

| NATS 用户 | publish 允许 | subscribe 允许（除 JetStream API 与 `_INBOX.>` 外） |
|---|---|---|
| iam | `dom.iam.>`、`audit.iam.>`、`dlq.iam.>`、`task.iam.>`、`rt.*.task`，按名称授权 `iam-audit`、`iam-task-user-import`、`iam-task-audit-export`、`iam-task-login-export` 的拉取与 ack。选主键为 `outbox.iam`、`partman.iam`、`cleanup.iam`、`catalog.iam`、`access-key-cleanup.iam`、`security-sample.iam`、`log-seal.iam`、`directory-sync.iam`、`grant-sweep.iam`、`task-cleanup.iam`、`object-cleanup.iam`、`overview.iam` | `dom.iam.permission.changed`（core 广播）和这四个 durable 的 MAX_DELIVERIES 通告 |
| apigw | `audit.apigw.>`（代租户读操作审计，ADR-0032）、`dlq.apigw.>`；`apigw-dom-token`、`apigw-dom-tenant` 的查询、创建、拉取与 ack；只校验 DOMAIN、DLQ（不需要 AUDIT 的 stream 查询）；apigw 不使用 leader | `dom.iam.app.changed`（core 广播；apigw 不做 `perm_ver` 早期拒绝，不订阅 `dom.iam.permission.changed`，ADR-0031）；两个 durable 的 MAX_DELIVERIES 通告 |
| product（P1，`PRODUCT_PERMISSIONS`，product 设计第 10 节） | `dom.product.>`、`audit.product.>`；leader 租约 KV（`outbox.product`）；只校验 DOMAIN、AUDIT（P1 没有 durable consumer，不需要 `dlq.product.>` 与拉取授权） | `dom.iam.permission.changed`（core 广播） |
| device（`DEVICE_PERMISSIONS`，独立口令 `IOT_NATS_DEVICE_PASSWORD`） | `dom.device.>`、`audit.device.>`、`task.device.>`、`dlq.device.>`、`iot.down.*`（原连接应答）、`iot.up.*.sim`（在线调试注入，D-N-2；只能发布模拟信封，不能发布真实上行 `iot.up.*`，processor 按 subject 强制模拟语义）、`rt.*.task`（`pkg/lro` 推送导入导出任务状态）；leader 租约 KV（`outbox.device`、`task-cleanup.device`、`security-sample.device`）；校验 DOMAIN、AUDIT、TASKS、DLQ、`EVENTS_0`～`EVENTS_7`、`KV_iot_leader`、`UPLINK_0`～`UPLINK_7`；查询、创建、拉取、确认 `DOMAIN.device-dom-product`、各 EVENTS 分区的 `device-status`、`device-shadow`、`device-request`、`device-file` 及 `TASKS.device-task-import`、`TASKS.device-task-export`，以及 DOMAIN、`EVENTS_{p}`、TASKS 的 `STREAM.MSG.GET`（MAX_DELIVERIES 转 DLQ） | `dom.iam.permission.changed`、`dom.iam.tenant.updated`、`dom.product.product.changed`（core 广播）；上述 durable 的 MAX_DELIVERIES 通告 |
| pki（P1，`PKI_PERMISSIONS`，独立生成口令） | `dom.pki.certificate.revoked`、[六个审计主题](../design/pki.md#9-事件与审计)、必要的流信息与 `outbox.pki`、`expiry.pki` 租约 | `dom.iam.permission.changed` 与选主、发布应答，无 durable |
| ota（P4，`OTA_PERMISSIONS`，独立口令 `IOT_NATS_OTA_PASSWORD`） | `iot.evt.*.ota.>`（升级事件）、`iot.down.*`（原连接应答）、`task.ota.verify`（固件校验任务）、`audit.ota.>`；只校验 AUDIT 与 `KV_iot_leader`；leader 租约 KV（`outbox.ota`、`report.ota`、`maintenance.ota`、`task-cleanup.ota`）。目前没有 durable，消费者随后续任务登记后再授权 | 仅 `_INBOX.>` |
| 后续使用 `pkg/authz` 的服务 | `dom.{svc}.>`、`audit.{svc}.>`、`dlq.{svc}.>` 与自身 durable 的拉取与 ack；leader KV（若使用） | `dom.iam.permission.changed`（core 广播） |
| 使用产品缓存的服务（device、connector、processor、command、data-writer 等，不论是否使用 `pkg/authz`） | — | `dom.product.product.changed`（core 广播，ADR-0033）；新增订阅方时同步更新授权（MQ-20） |
| connector（P2，每个节点；独立口令，部署 `connector-dom-device` 前从共用口令切换，MQ-64） | `iot.up.*`（`*` 只匹配一个 token，不含调试注入的 `iot.up.*.sim`）、`iot.trace.*`、`iot.node.*.ctl`（节点控制只授予 connector）、`audit.connector.>`（踢线的同步审计，ADR-0043）；对 `iot.down.<自身节点>` 请求的应答（`allow_responses`）；`connector-dom-device`、`connector-dom-pki`、`connector-dom-tenant` 的查询、创建、拉取与 ack；leader 租约 KV（`reaper.connector`，节点宕机回收者）；启动时校验 `UPLINK_0`～`UPLINK_7`、`TRACE_0`～`TRACE_7`、DOMAIN、DLQ、AUDIT（`$JS.API.STREAM.INFO.<stream>` 逐个列出） | `iot.down.<自身节点>`、`iot.node.<自身节点>.ctl`（生产以 scoped signing key 的权限模板 `iot.down.{{name()}}`、`iot.node.{{name()}}.ctl` 限定，进程启动时以节点 ID 为 name 自签用户 JWT；本地静态账号授权为 `iot.down.*`、`iot.node.*.ctl`，[connector 设计](../design/connector.md) 第 14 节）；`dom.device.device.changed`（ADR-0035）、`dom.product.product.changed`、`dom.iam.permission.changed`（core 广播）；三个 durable 的 MAX_DELIVERIES 通告 |
| processor（P2） | `iot.evt.*.prop.>`、`iot.evt.*.event.>`、`iot.evt.*.status.>`、`iot.evt.*.reply.>`、`iot.evt.*.raw.>`、`iot.evt.*.delivery.>`、`iot.scriptretry.>`（脚本池不可用或租户过载时转存）、`iot.trace.*`、`iot.down.*`（系统应答，只发布）、`rt.*.prop`、`rt.*.status`、`audit.processor.>`（脚本熔断人工干预的同步审计，ADR-0043）；`processor-uplink`（`UPLINK_{p}`）、`processor-timer`（`TIMERS`）与各池 `processor-script-{pool}`（`SCRIPT_RETRY`，按池名逐个列出）的拉取与 ack；不使用 leader | `dom.product.product.changed`（core 广播）；各 durable 的 MAX_DELIVERIES 通告 |
| data-writer（P2） | `audit.data.>`（DDL 审计与 data-api 的重放审计）、`task.data.>`（data-api 写入的任务步骤），均经 data 唯一的 outbox relay（运行在 data-writer，与 data-api 同库）；`data-writer-tdengine`、`data-writer-cmdlog`、`data-writer-latest`、`data-writer-trace`、`data-dom-tsl`、`data-dom-tenant` 的拉取与 ack；leader 租约 KV（`outbox.data`、`schema.data`、`cmdlog.data`） | `dom.product.product.changed`（core 广播）；上述 durable 的 MAX_DELIVERIES 通告 |
| command（P2） | `iot.down.*`（指令请求-应答）、`iot.evt.*.cmd.>`（outbox relay）、`iot.rpc.reply.*`、`rt.*.cmd`、`audit.command.>`；`command-reply`、`command-delivery`、`command-status`（`EVENTS_{p}`）、`command-timer`（`TIMERS`）的拉取与 ack；leader 租约 KV（`outbox.command`、`finalize.command`（终结扫描）、`cq-rebuild.command`（离线队列重建者）） | `iot.rpc.reply.*`（发起同步调用的副本等待应答）、`dom.product.product.changed`、`dom.iam.permission.changed`（core 广播）；四个 durable 的 MAX_DELIVERIES 通告 |
| scheduler（P2） | `timer.>`（服务端只向 `timer.{owner}.{kind}` 发布，owner 取自调用方身份，ADR-0040）、`audit.scheduler.>`（分片租约审计，经 outbox relay）；`TIMERS`、`AUDIT`、`KV_iot_leader` 的 `STREAM.INFO`；leader 租约 KV（`shard-00.scheduler`～`shard-15.scheduler` 共 16 个分片租约，以及 `outbox.scheduler`，逐键授权） | —（只订阅 `_INBOX.>`，没有 durable） |
| push（P2） | 无业务 subject | `rt.>`（按有活动连接的租户订阅 `rt.{tenant}.>`）、`dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`（core 广播，后两项见 ADR-0045）；不消费 JetStream |
| script-runner（P2） | 无 NATS 账号 | — |
| 共用的 `SERVICE_PERMISSIONS`（尚未收紧授权的服务） | 其余放行；deny `$JS.API.STREAM.DELETE.>`、`$JS.API.STREAM.PURGE.>`、`$JS.API.STREAM.UPDATE.>`、`$JS.API.STREAM.MSG.DELETE.>`、`dom.product.>`、`dom.pki.>`、`audit.pki.>`、PKI 的两把租约、`dlq.device.>`、`dom.device.>`、`audit.device.>`、`task.device.>`、device 四类 durable 的 `$JS.API.CONSUMER.{CREATE,DURABLE.CREATE,DELETE,MSG.NEXT}.<stream>.<durable>` 与 `$JS.ACK.<stream>.<durable>.>`、leader 租约键 `$KV.iot_leader.outbox.device` 与 `$KV.iot_leader.task-cleanup.device`（逐个列出，device 设计第 10 节）；部署 `connector-dom-device` 之前另行拒绝 `$JS.API.CONSUMER.{CREATE,DURABLE.CREATE,DELETE,MSG.NEXT}.DOMAIN.connector-dom-device`（含带过滤 subject 的 CREATE 形式）、`$JS.ACK.DOMAIN.connector-dom-device.>` 以及 `iot.node.*.ctl` 的发布与订阅（ADR-0035 约定 7）；0075 起提前拒绝 `iot.evt.*.status.>`，状态事件只能由 processor 发布（重放除外，device 设计附录 A D-N-21），`iot.evt` 的其他 type 由各自的生产者设计决定；P2 服务全部切换为独立用户后另 deny `iot.up.>`、`iot.evt.>`、`iot.scriptretry.>`、`iot.trace.>`、`iot.down.>`、`iot.node.>`、`iot.rpc.reply.>`、`rt.>`、`timer.>`、`task.data.>`、`audit.connector.>`、`audit.processor.>`、`audit.data.>`、`audit.command.>`、`audit.scheduler.>`，以及 P2 新增 durable（含 `EVENTS_{p}.data-writer-cmdlog` 与 `TASKS.data-task-dlq-replay`）的拉取与 ack、leader 租约键 `reaper.connector`、`outbox.command`、`finalize.command`、`cq-rebuild.command`、`outbox.data`、`schema.data`、`cmdlog.data`、`task-cleanup.data`、`outbox.scheduler` 与 `shard-00.scheduler`～`shard-15.scheduler`（逐键列出） | deny `iot.node.*.ctl`（部署 `connector-dom-device` 前生效）；P2 服务切换后另 deny `iot.down.>`、`iot.node.>`、`rt.>` |
| data-api（P2；DLQ 重放与批量重放任务） | `dom.>`、`audit.>`、`iot.evt.>`、`iot.up.*`、`iot.up.*.sim`、`iot.scriptretry.>`、`timer.>`（只用于 DLQ 重放；deny `dom.iam.permission.changed`、`dom.iam.app.changed`、`dom.product.product.changed`、`dom.device.device.changed`）；`rt.*.task`（批量重放任务的状态推送）；`dlq.data.>`；`DLQ` 流的读取与删除所需的 JetStream API；`TASKS.data-task-dlq-replay` 的查询、创建、拉取与 ack，TASKS 的 `STREAM.INFO` 与 `$JS.API.STREAM.MSG.GET.TASKS`；leader 租约 KV（`task-cleanup.data`，`pkg/lro` 清理者；不持有 `outbox.data`） | `dom.product.product.changed`、`dom.iam.permission.changed`（core 广播）；`data-task-dlq-replay` 的 MAX_DELIVERIES 通告 |

遥测日志在上表之外增加的授权。流名按分区逐个列出，`KV` 指 `KV_iot_telemetry`，读取用 `STREAM.INFO` 与 `STREAM.MSG.GET`：

| NATS 用户 | 增加的 publish 授权 | 不授予 |
|---|---|---|
| connector | `iot.telraw.*`；`TELEMETRY_RAW_{p}` 的 `STREAM.INFO`；读取 KV | 标准化日志、KV 写入、读取原始日志 |
| processor | `iot.telstd.*`、`$KV.iot_telemetry.source.*`、`$KV.iot_telemetry.owners`；`TELEMETRY_RAW_{p}` 的 `STREAM.INFO` 与临时消费者；`TELEMETRY_{p}` 的 `STREAM.INFO`、`STREAM.MSG.GET`；读取 KV | 原始日志写入、名单、开关、读者位置 |
| data-writer | `iot.telretry.data-writer-tdengine.*`、`iot.telretry.data-writer-latest.*`、两个读者的 `$KV.iot_telemetry.position.<读者>.*`；`TELEMETRY_{p}` 的 `STREAM.INFO` 与临时消费者；`TELEMETRY_RAW_{p}` 的 `STREAM.INFO`；`TELEMETRY_RETRY` 上两个 durable 与 `STREAM.MSG.GET`；读取 KV；leader 租约 `telemetry-trim.data` | 两级日志写入、清理、其他读者的位置 |
| rule-eval | `$KV.iot_telemetry.position.rule-eval.*`、`dlq.rule.rule-eval-retry`；`TELEMETRY_{p}` 的 `STREAM.INFO` 与临时消费者；`TELEMETRY_RAW_{p}` 的 `STREAM.INFO`；`TELEMETRY_RETRY` 上自己的 durable；读取 KV | 同上，以及写入重试流 |
| data-api | 三个读者的 `iot.telretry.<读者>.*`（只用于死信重放）；`TELEMETRY_RETRY`、`TELEMETRY_RAW_{p}`、`TELEMETRY_{p}` 的 `STREAM.INFO`（重放前核对流没有重建） | 读取两级日志的内容、KV |
| ingest-plan-maintainer | `TELEMETRY_RAW_{p}`、`TELEMETRY_{p}` 的 `STREAM.INFO` 与 `STREAM.PURGE`；读取 KV | 读取帧内容、任何写入 |
| ingest-recovery | `TELEMETRY_RAW_{p}`、`TELEMETRY_{p}` 的 `STREAM.INFO`；读取 KV | 读取帧内容、任何写入与清理 |
| startup-check | 三个重试 durable 的 `CONSUMER.INFO` | 其余全部 |

临时消费者只授 `$JS.API.CONSUMER.CREATE`、`INFO`、`MSG.NEXT`、`DELETE` 的 `<流名>.*`，名称由客户端随机生成。名单 `roster` 与开关 `switch` 只由运维身份通过 iotctl 修改。connector 在生产以 scoped signing key 自签用户 JWT，上表的授权要同样写入该权限模板。

```text
# deploy/nats 中 processor 用户的授权（示意；完整的 JetStream API 授权以模板为准）
# 注意：NATS 的 * 只能匹配一个完整 token，不能写成 UPLINK_* 这样的部分通配
processor: {
  publish: {
    allow: [
      "iot.evt.*.prop.>", "iot.evt.*.event.>", "iot.evt.*.status.>",
      "iot.evt.*.reply.>", "iot.evt.*.raw.>", "iot.evt.*.delivery.>",
      "iot.scriptretry.>",
      "iot.trace.*", "iot.down.*", "rt.*.prop", "rt.*.status",
      "audit.processor.>",
      "$JS.API.CONSUMER.MSG.NEXT.*.processor-uplink",
      "$JS.ACK.*.processor-uplink.>",
      "$JS.API.CONSUMER.MSG.NEXT.TIMERS.processor-timer",
      "$JS.ACK.TIMERS.processor-timer.>",
      # 每个 script-runner 池一个 durable，按池名逐个列出
      "$JS.API.CONSUMER.MSG.NEXT.SCRIPT_RETRY.processor-script-p0",
      "$JS.ACK.SCRIPT_RETRY.processor-script-p0.>"
    ]
  }
  subscribe: {
    allow: ["_INBOX.>", "dom.product.product.changed"]
  }
}
```

## 14. 版本兼容

- **MQ-68 必须**：消息体只做向后兼容的变更：只新增字段；不改字段编号、类型与语义；删除的字段编号和名字用 `reserved` 保留；枚举只新增取值。由 `make lint-breaking`（buf breaking）守护。
- **MQ-69 必须**：消费端忽略未知字段；未知枚举值按 `*_UNSPECIFIED` 处理并计数。
- **MQ-70 必须**：不兼容的变更定义新的消息类型和新的 ce-type 版本（`.v2`）：过渡期内生产者同时发布 v1 与 v2，所有消费者升级后再停发 v1；全过程写改动记录，涉及多个服务时写 ADR。
- **MQ-71 必须**：新增事件类型时同步更新：事件契约 proto、本规范的 subject 表与 ce-type 表、消费者登记表、相关服务的设计文档。

## 15. 监控与告警

- **MQ-72 必须**：`pkg/mq` 统一输出下表中的应用指标。流级缓冲时长使用 nats-exporter 的服务端数据，由 Prometheus 记录规则生成。标签只用 stream、consumer、结果等取值有限的维度，禁止使用租户、设备或完整 subject（见 [可观测性规范](observability.md)）。
- **MQ-73 必须**：至少配置以下告警：积压持续增长超过 10 分钟；有积压但 10 分钟内没有任何 ack（这两条都排除因熔断暂停拉取的消费者，它们由对应的熔断告警负责）；DLQ 有新增；outbox 延迟超过 60 秒；outbox 有被隔离的记录；有效缓冲时长低于运维窗口；发布错误率升高。
- **MQ-74 必须**：processor、data-writer 等数据链路消费者配置 KEDA 的 NATS JetStream 扩缩器，按积压扩缩。
  - 遥测日志没有 durable 积压，processor、data-writer 与 rule-eval 另按 `iot_telemetry_reader_lag_frames` 扩缩，两种触发器取较大的副本数。
- **MQ-75 必须**：NATS 服务端指标（JetStream 存储、stream 与 consumer 状态、慢消费者、集群路由）由 exporter 采集到 Prometheus，部署配置放在 `deploy/nats/`。

| 指标 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `iot_mq_consumer_pending_messages` | gauge | `stream`、`consumer` | 尚未投递的积压（KEDA 扩缩依据） |
| `iot_mq_consumer_ack_pending_messages` | gauge | `stream`、`consumer` | 已投递、未确认的消息数 |
| `iot_mq_messages_handled_total` | counter | `consumer`、`result`（ack、nak、term、dlq、skipped） | 处理结果 |
| `iot_mq_handler_duration_seconds` | histogram | `consumer` | 单条消息处理耗时 |
| `iot_mq_redelivered_messages_total` | counter | `consumer` | 重投次数（`NumDelivered` 大于 1） |
| `iot_mq_dlq_messages_total` | counter | `svc`、`consumer`、`reason` | 转入 DLQ 的消息数 |
| `iot_mq_dlq_unconfirmed_total` | counter | `svc`、`stage` | 末次转存、通告取原件或补写未获确认的次数。每个服务最多预置 3 个阶段，未启用 DLQ 时无序列。告警按服务合并，物理流、durable 与原序号见日志。同一源序号可有多次失败 |
| `iot_mq_replayed_messages_total` | counter | `consumer` | 首次投递的、带 `Iot-Replay` 头的消息数；启动时预置 0。按 consumer 与 `iot_data_dlq_replay_published_total` 比较（各脚本池的 `processor-script-{pool}` 合并为 `processor-script`），超出时触发 `IotDataReplayUnaccounted` |
| `iot_mq_consumer_ensure_errors_total` | counter | `consumer` | durable 确保（查询 stream 或 durable、缺口回调、创建或更新）失败次数，失败后退避重试 |
| `iot_mq_consumer_paused` | gauge | `consumer` | 消费者因熔断经 `Consumer.Pause()` 暂停拉取（1 为暂停，作用于该 consumer 的全部 stream；P2 数据面共享契约 §16.1） |
| `iot_mq_consumer_stream_paused` | gauge | `stream, consumer` | 按物理流区分同名消费者的拉取暂停状态。启动时为 0，暂停为 1，恢复为 0。沿用原 durable 汇总指标 |
| `iot_mq_publish_duration_seconds` | histogram | `stream` | 发布到收到 PubAck 的耗时 |
| `iot_mq_publish_errors_total` | counter | `stream`、`kind` | 发布失败次数 |
| `iot_mq_outbox_pending_records` | gauge | `svc` | 未发布的 outbox 记录数（不含被隔离的记录） |
| `iot_mq_outbox_lag_seconds` | gauge | `svc` | 最老未发布记录的年龄（不含被隔离的记录） |
| `iot_mq_outbox_dead_records` | gauge | `svc` | 被隔离（`dead_at`）的 outbox 记录数（MQ-42） |
| `iot_mq_outbox_priority_lag_seconds` | gauge | `svc` | 优先 subject 中最老未发布记录的年龄（MQ-40；只在配置了优先 subject 的服务上有值） |
| `iot_mq_stream_buffer_seconds` | gauge | `stream` | 由 nats-exporter 指标经 Prometheus [记录规则](../../deploy/observability/prometheus/rules/mq.rules.yaml) 估算有效缓冲时长（MQ-10） |
| `iot_mq_connection_events_total` | counter | `event`（disconnected、reconnected、closed、error、slow_consumer） | NATS 连接事件 |
| `iot_mq_connected` | gauge | 无 | 连接是否处于已连接状态 |
| `iot_mq_outbox_relayed_total` | counter | `svc`、`result`（published、duplicate、failed、dead） | outbox relay 的发布结果 |
| `iot_leader_is_leader` | gauge | `election` | 本实例是否为 leader（`pkg/leader`） |
| `iot_leader_transitions_total` | counter | `election`、`event`（elected、lost、resigned） | leadership 变化次数 |

## 16. 评审速查

| 检查点 | 规则 |
|---|---|
| 经 `pkg/mq` 收发，biz 不依赖 nats，消息体为 protobuf | MQ-02、MQ-04 |
| subject 无设备级 token，由构造函数生成，已在表中登记 | MQ-05、MQ-13 至 MQ-20 |
| stream 的保留策略、Discard、去重窗口与容量符合约定，定义在 `pkg/mq`，由 `iotctl nats init` 创建 | MQ-06 至 MQ-12 |
| 消息头齐全，mid 只在源头生成，派生 mid 可重复推导 | MQ-26 至 MQ-28 |
| ce-type 命名、版本号正确 | MQ-29 |
| 消费者声明了幂等手段；有副作用的处理使用 inbox，MQ-32 登记的例外除外 | MQ-32 至 MQ-35 |
| 领域事件经 outbox，relay 选主并在每批发布前核验租约 | MQ-38 至 MQ-42 |
| durable 命名、AckWait、MaxDeliver、错误分类正确 | MQ-44 至 MQ-52 |
| 发布失败把背压传回上游，没有吞错 | MQ-53 至 MQ-56 |
| DLQ 头与重放方式正确，有告警 | MQ-58 至 MQ-61 |
| 优雅退出顺序正确 | MQ-62、MQ-63 |
| 账号最小权限，没有 `>` 全通配 | MQ-64、MQ-65 |
| 契约变更向后兼容，不兼容变更走新版本 | MQ-68 至 MQ-71 |
