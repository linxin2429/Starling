---
status: 已接受
date: 2026-12-22
decision-makers: 仓库所有者 + 架构组
---

# ADR-0040 定时器经 scheduler 内部接口按版本登记与取消，到期消息经新增的 TIMERS 流投递给所属服务

## 背景与问题

P2 有三类需要可靠到期的定时器：processor 托管的离线防抖（协议 §11.4，默认 5 s，10 万设备重连时约 1700 个/秒）、command 的同步调用超时与离线补发、重试、有效期（协议 §5.5、§11.5）。总体设计 §2 规定 scheduler 是统一的持久化定时器服务（Valkey + PG，分片 + 租约），ADR-0016 约定 4 也把规则的延迟与 cron 交给 scheduler，但没有规定其他服务如何登记定时器、到期后如何把消息交回所属服务。

这些定时器的丢失直接影响 P2 验收：防抖定时器丢失会让设备一直显示在线（「kill -9 后无幽灵在线」），同步调用的超时定时器丢失会让指令停在未终结状态。到期处理在所属服务内，需要至少一次投递、重试与 DLQ；登记方需要在提交点前确认定时器已持久化（例如 processor 在 ack `DISCONNECT` 信封之前）。

问题：其他服务如何向 scheduler 登记、取消定时器，到期消息如何可靠地交回所属服务？

## 决策驱动因素

- 可靠性：登记成功后进程崩溃、Valkey 丢失都不丢定时器；到期消息至少一次投递，可重试、可进 DLQ、可重放。
- 幂等与乱序：同一业务对象的定时器会被反复登记与取消（设备反复上下线），重试、乱序到达的登记不能复活已取消或已到期的定时器。
- 隔离：一个服务不能登记、取消或接收其他服务的定时器。
- 规模：重连尖峰下登记与取消各约 1700 次/秒，到期时延 P99 < 1 s。
- 一致性：沿用平台已有的事件投递机制（`pkg/mq` 的 durable、DLQ、data-api 重放），不另造回调通道。

## 备选方案

- 方案 A：内部 gRPC 登记与取消 + 到期消息发布到新增 JetStream 流 TIMERS，所属服务以 durable 消费
- 方案 B：内部 gRPC 登记 + 到期时 scheduler 回调所属服务的内部 gRPC
- 方案 C：登记与到期都经 JetStream（调用方发布登记消息，scheduler 消费）
- 方案 D：到期消息发布到现有 TASKS 流（`task.{svc}.{kind}`）

## 决策结果

选择：「方案 A」，因为登记需要同步确认才能作为调用方的提交点，到期投递需要 durable 消费提供的重试、背压与 DLQ，而这两者分别是 gRPC 与 JetStream 的长处；独立的流使定时器风暴与其他任务互不挤占容量，授权也能按 subject 限定到所属服务。

### 落地约定

1. **接口**：`iot.scheduler.v1.InternalService` 提供 `ScheduleTimers`（权限码 `scheduler:timer:schedule`）与 `CancelTimers`（`scheduler:timer:cancel`），`internal: true`、只接受 SERVICE 主体，按 `internal.callers` 逐方法放行（P2 为 processor、command）。两个方法都按批（1～500 条）调用，结果与请求同序。
2. **身份与所属**：定时器身份为（owner, `tenant_id`, `kind`, `key`）；owner 取调用方的服务身份（内部主体令牌绑定的服务名），不接受请求指定。`kind` 满足 `^[a-z][a-z0-9_]{0,31}$`，`key` ≤ 128 字节，`payload` ≤ 4 KiB，`fire_time` 不晚于现在加 7 天再加 1 小时，早于现在则立即到期。超限返回整批 `INVALID_ARGUMENT`，只用来拦截调用方的编程错误；登记方的业务上限必须严格小于这一上限（例如异步指令有效期最多 7 天），余下的 1 小时吸收调用方与 scheduler 之间的时钟偏差与登记延迟。
3. **版本**：每个身份保留最高版本，定时器结束后保留 24 小时。版本小于最高版本、或等于最高版本但该版本已到期或已取消的登记返回 `SUPERSEDED` 且不生效；同版本同内容返回 `UNCHANGED`（同一 `fire_id`）；更高版本或同版本不同内容替换并生成新 `fire_id`；超出配额的条目返回 `QUOTA_EXCEEDED`（约定 9）。`CancelTimers` 可带 `max_version`，只取消版本不大于它的定时器，并把最高版本提升到 `max_version`；不带时无条件取消。
4. **持久化**：`ScheduleTimers` 返回前定时器已写入 scheduler 的 PG（事实来源，ADR-0017 约定 6，按租户 RLS）；Valkey `iot:sch:*` 只作近端到期索引，丢失后从 PG 重建。
   - 登记与取消：scheduler 按 `tenant_id` 把一批分组，每组在一个 `db.WithTenant` 事务内执行（PG-24；服务主体令牌不带租户，`tenant_id` 由调用方服务按上游消息的 ce-tenant 或已认证主体填写，scheduler 只用它做 RLS 作用域与配额，不用它授权其他服务的定时器）。任何一组失败时整批返回 `UNAVAILABLE`，此时其他租户组可能已经提交；调用方整批重试，靠（owner, `tenant_id`, `kind`, `key`）加版本保证幂等，已提交的条目返回 `UNCHANGED` 或 `SUPERSEDED`。
   - 到期扫描与索引重建：按分片跨租户读取到期定时器、标记已到期，以及从 PG 重建 Valkey 索引，登记为 PG-28 的平台任务，使用 `scheduler_platform` 账号与 `pkg/db` 的平台模式（`AsPlatform`）；该账号只授予定时器表的 `SELECT` 与状态列的 `UPDATE`。审计粒度：到期扫描是持续运行的平台任务，按「分片租约周期」汇总审计，即副本获得某分片租约时写一条（执行主体、分片、开始时间），释放或失去租约时写一条（结束时间、到期条数、失败条数），不逐次扫描、不逐个定时器审计；这一粒度作为受控例外登记在 PG-28。
   - Valkey 索引 `iot:sch:*` 按分片组织，键中不带租户段，属 SEC-55「key 中带租户」的受控例外：值中带 `tenant_id`，到期处理按该租户进行；只有 scheduler 能访问该前缀（Valkey ACL `~iot:sch:*`）。
5. **投递**：到期后发布 `iot.event.v1.TimerFired` 到 `timer.{owner}.{kind}`，ce-type `iot.scheduler.timer.fired.v1`，`Nats-Msg-Id` = `fire_id`，`ce-time` = 计划到期时间，`ce-tenant` = 租户；收到 PubAck 后才把定时器标记为已到期。发布后、标记前崩溃会以同一 `fire_id` 重发。到期时延目标 P99 < 1 s。
6. **流**：`TIMERS`，subject `timer.>`，WorkQueue，Discard new，去重窗口 10 分钟，MaxAge 7 天，生产 R3；定义在 `pkg/mq`（`TimerStream`、`TimerSubject`），由 `iotctl nats init` 创建。所属服务以 `<svc>-timer` durable 过滤 `timer.<svc>.>`（P2：`processor-timer`、`command-timer`）。
7. **消费端幂等**：到期处理必须复核业务状态（如会话 epoch、指令状态），重复或迟到的到期不产生额外副作用。
8. **授权**：scheduler 的 NATS 用户只能发布 `timer.>`；所属服务只能拉取自己的 durable；data-api 的 DLQ 重放可发布 `timer.>`。
9. **配额与规模**：每个（owner, 租户）未结束定时器默认上限 1,000,000。配额逐条判定：会使该（owner, 租户）超限的条目结果为 `QUOTA_EXCEEDED` 且不生效，同批其他条目照常生效，因此一个租户超限不影响同批的其他租户；调用方按条目隔离该租户并告警。scheduler 按定时器身份分片，分片以 `pkg/leader` 租约分配给副本。
10. **范围**：P2 只提供一次性定时器；cron（带时区）与持续时长随 P3 rule 以兼容方式新增。

### 影响

**正面**

- 定时器登记成为调用方明确的提交点；到期消息复用 durable 的重试、背压、DLQ 与 data-api 重放，运维方式与其他流相同。
- owner 由身份决定、subject 按 owner 隔离，一个服务无法登记或截获其他服务的定时器。
- 版本规则与惰性复核配合，使取消丢失、登记重试与乱序都不会产生错误的到期处理。

**负面**

- 新增一个流（MQ-06），需要在 NATS 规范、容量与授权中登记，部署时由 `iotctl` 创建。缓解：与其他流同一套定义、校验与告警。
- 到期多一跳 JetStream，时延增加毫秒级。缓解：P99 目标 1 s 足以覆盖。
- `ScheduleTimers` / `CancelTimers` 是有副作用的批量方法，却不带 `request_id`，偏离 API-80 与 API-83。理由：一批可以跨租户，API-81 以「租户 + 方法 + request_id」为键的去重无法直接套用；每一条都按（owner, `tenant_id`, `kind`, `key`）加版本条件 upsert 或条件取消，每个租户组在一个 PG 事务内执行（约定 4），整批失败时可能部分租户组已提交，重复请求的结果仍然确定（同一 `fire_id` 的 `UNCHANGED`），另加一个只接受不去重的 `request_id` 只是形式上满足规范，真正去重还要多一张表并给 processor 热路径增加一次写入。缓解：作为「内部天然幂等批量方法」受控例外登记在 API-80（只接受 SERVICE 主体、`internal: true`、白名单由配置强制），API-83 引用该例外，proto 注释写明。
- PG 承担重连尖峰时约 3400 行操作/秒。缓解：按分片与到期时间分区，scheduler 设计给出索引与清理策略，并在 P2 压测中验证。
- processor 在设备消息链路上同步调用 scheduler，偏离架构原则 3（热路径不做同步跨服务调用）、LAY-43 与 MQ-03。理由：登记必须是 ack `DISCONNECT` 之前的同步持久化确认（方案 C 的否决理由），协议 §11.4 与总体设计 §5 也把离线防抖交由 processor 托管给 scheduler。缓解：该调用作为受控例外登记在 LAY-43，满足其约束（带 deadline、按批、按版本幂等、依赖不可用时的处理写明）；processor 对 scheduler 的单次调用总预算 1 s，并配调用方熔断；scheduler 不可用、超时、熔断打开或该条登记结果为 `QUOTA_EXCEEDED` 时，processor 把需要防抖的 `DISCONNECT` 降级为立即离线，`CONNECT` 的取消尽力执行，阻塞最多一个调用预算、持续到熔断打开为止（P2 数据面共享契约第 5.2 节）。command 的定时器登记与取消意图与指令状态变化在同一 PG 事务中写入 command 库内的意图表，由 command 的定时器登记者批量调用 `ScheduleTimers`，全部得到结果后才标为完成，失败时退避重试（同上第 5.5、12.1 节）；不扩展 `pkg/mq/outbox`。

### 确认方式

- scheduler 集成测试：kill -9 后已返回的定时器全部到期；Valkey 清空后到期不丢；同一 `fire_id` 重复发布被去重；版本规则的表驱动单测（迟到登记、取消后登记、同版本重试）。
- P2 压测：10 万设备重连尖峰下到期时延 P99 < 1 s，防抖定时器无丢失；`make smoke` 中非 scheduler 用户发布 `timer.processor.debounce` 被拒。

### 复审条件

- 定时器规模超出单流或 PG 的承载（例如百万级长期定时器）。
- P3 引入 cron 后，到期消息需要不同的保留或优先级。

## 各方案优缺点

### 方案 A

- 优点：登记同步确认；到期至少一次投递、可重试、可进 DLQ 与重放；按 subject 隔离授权；容量独立。
- 中性：所属服务需要为每类定时器建 durable 消费。
- 缺点：新增流的登记与容量规划。

### 方案 B

- 优点：不新增流；到期即调用，时延最低。
- 缺点：scheduler 需要维护各服务的回调接口、重试、退避与失败隔离，等于在 scheduler 内重写一套消息投递；所属服务的处理变慢会直接拖住 scheduler 的到期循环；回调失败没有现成的 DLQ 与重放。否决。

### 方案 C

- 优点：调用方与 scheduler 完全解耦，scheduler 不可用时登记消息在流中缓冲。
- 缺点：登记不再是同步提交点，调用方无法确认定时器已持久化就 ack 上游消息；登记与取消在流中的顺序与版本规则更难保证；还需要另一个流承载登记消息。否决。

### 方案 D

- 优点：不新增流。
- 缺点：TASKS 的 `task.{svc}.>` 只允许 `{svc}` 自己发布（服务内部任务），scheduler 跨服务发布破坏这一授权边界；定时器尖峰会挤占导入导出等任务的容量与去重窗口。否决。

## 相关链接

- 设计文档：[P2 数据面共享契约](../design/data-plane.md) 第 5.2、6.1、8.2 节；[总体设计](../architecture/platform-design.md) §2、§5.4、§6「scheduler」
- 规范：[NATS 消息规范](../standards/messaging-nats.md) MQ-06、MQ-44～MQ-50；[API 设计规范](../standards/api-design.md) API-80、API-83；[PostgreSQL 规范](../standards/database-postgresql.md) PG-24、PG-28；[安全规范](../standards/security.md) SEC-55、SEC-120；[设备协议](../protocol/device-protocol-v1.md) §5.5、§11.4、§11.5
- 相关 ADR：ADR-0004（事件总线）、ADR-0008（提交点与幂等）、ADR-0016 约定 4（定时交给 scheduler）、ADR-0017 约定 6（定时器落 PG）、ADR-0027（服务身份）
- 改动记录：[0100 P2 数据面共享契约冻结](../0100-p2-data-plane-contracts.md)、[0109 接受 P2 依赖的五份 ADR](../0109-p2-dependent-adr-acceptance.md)
