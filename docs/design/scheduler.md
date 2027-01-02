# scheduler 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/scheduler`（部署单元 1 个：`scheduler serve`；一次性子命令 `scheduler migrate`；没有运维子命令） |
| 负责人 | scheduler 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 待评审 |
| 日期 | 2026-12-22 |
| 实施阶段 | P2「核心数据链路」：一次性定时器；第 3 节逐项标注后移项的承接阶段 |
| 关联 ADR | [ADR-0040 定时器登记与 TIMERS 流](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0044 定时器配额近似判定](../adr/0044-scheduler-timer-quota-approximation.md)（部分取代 ADR-0040 约定 9 的硬上限）、[ADR-0041 状态条件更新与下游幂等代替 inbox](../adr/0041-state-conditional-update-idempotency.md)（约束到期消息的消费方）、ADR-0004（选主与租约）、ADR-0006（分库与 RLS）、ADR-0008（提交点与幂等）、ADR-0010（UUIDv7）、ADR-0016 约定 4（规则的定时交给 scheduler，P3）、ADR-0017（Valkey 不是事实来源）、ADR-0027（服务身份）、ADR-0028（审计）、ADR-0029（GORM）（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0105 P2 scheduler 设计与契约](../0105-scheduler-design.md)；契约见 [0100](../0100-p2-data-plane-contracts.md)；ADR-0044 见 [0110](../0110-p2-design-adrs.md) |
| 上游设计 | [P2 数据面共享契约](data-plane.md) §5.2、§6.1～§6.4、§8.1、§8.2、§11、§12、§13、§17.1（下文称「数据面契约」）；[总体设计](../architecture/platform-design.md) §2、§5.4、§5.5、§6「scheduler」；[设备协议](../protocol/device-protocol-v1.md) §5.5、§11.4、§11.5 |

跨服务契约（方法、消息、版本规则、调用方行为、验收口径）以数据面契约、`api/proto/iot/scheduler/v1` 与 `api/proto/iot/event/v1/timer.proto` 为准，本文只引用，给出 scheduler 内部的实现设计。

> **P3 增量设计。** [P3 调度设计](p3-scheduler.md) 固定持续条件复核、时区日历、历史查询、缺口恢复和巡检。一次性协议保持兼容，cron 单独记录定义和发生序号。

## 1. 背景

- **业务场景**：平台有一类工作需要「到某个时刻再做」：设备断开后等 5 秒，没有重连才算离线；同步调用 30 秒没有应答就超时；设备上线 5 秒后补发排队的指令；失败的指令按退避时间重试；异步指令到有效期后过期。这些定时器丢失会直接变成用户看得到的错误：设备一直显示在线，指令永远停在「执行中」。
- **为什么是独立服务**：在进程内存里计时，进程退出就丢；各服务各自实现持久化定时器，会重复建设分片、接管、积压监控与幂等投递。scheduler 统一承担这些工作，登记方只负责登记、取消和处理到期消息。
- **规模特点**：绝大多数定时器登记后几秒内就到期或被取消（离线防抖），另有一部分挂起数小时到数天（异步指令有效期）。登记高峰来自故障：10 万设备在 60 秒内重连时，登记与取消各约 1700 条/秒。
- **与其他服务的关系**：processor、command 经内部 gRPC 登记与取消；到期消息经 TIMERS 流交回登记方自己的消费者。scheduler 不调用任何业务服务，不解析载荷，没有北向接口。P4 起它只在租户注销时调用 iam 核实清理请求并回执（[清理与注销](p4-purge.md)第 5.1 节）。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 登记可靠：`ScheduleTimers` 返回成功的定时器一定投递一次以上，除非在计划到期之前被取消或取代 | 登记 10 万个定时器并持续取消、覆盖，期间反复 kill -9 任一 scheduler 副本、清空 Valkey、重启 NATS，恢复后逐个核对：每个已返回 `CREATED` / `REPLACED` / `UNCHANGED`、且没有在计划到期之前被取消或取代的 `fire_id` 都在 TIMERS 中出现 |
| G2 | 版本规则正确：迟到、乱序、重试的登记与取消不产生错误结果 | 第 5.3 节两张判定表逐行有用例；`FuzzTimerModel` 用随机操作序列与参考模型比较，60 s 无失败 |
| G3 | 到期及时 | 到期时延（第 5.5 节口径）P99 < 1 s：稳态与 10 万设备 60 秒重连尖峰下都满足；停用 Valkey 后仍满足 |
| G4 | 副本故障自动接管 | 2 个与 3 个副本中，kill -9 其中一个，或使它只断开 NATS、只断开 PostgreSQL，其分片都在 20 s 内由其他副本接管；正常退出时每个分片的停顿不超过 1 s |
| G5 | 投递幂等：重复投递使用同一 `fire_id` | 在「PubAck 之后、标记之前」注入崩溃，重发的消息被 TIMERS 去重（10 分钟窗口内只有一条）；两个副本同时认为自己持有同一分片时，不产生新的 `fire_id`，不丢失定时器 |
| G6 | 登记能力满足尖峰 | 登记与取消各 1700 条/秒（每次调用 8 条，载荷约 300 字节，单租户与 1000 租户两种分布）持续 60 s：调用 P99 < 100 ms，没有 `UNAVAILABLE` 与 `DEADLINE_EXCEEDED` |
| G7 | 配额逐条判定，一个租户超限不影响其他租户 | 同一批中租户 A 达到上限、租户 B 未达到：A 的条目为 `QUOTA_EXCEEDED`，B 的条目生效。默认上限、单租户 1700 条/秒时，多个副本的计数时刻不同、负载集中在一个副本，超出上限的幅度也不超过 1% |
| G8 | 隔离：一个服务不能登记、取消或接收其他服务的定时器 | 越权矩阵：未登记的服务、只有 `schedule` 权限的服务调用取消、非 SERVICE 主体都被拒并计数；processor 取消与 command 同键的定时器得到 `NOT_FOUND`；scheduler 以外的 NATS 用户（data-api 除外）发布 `timer.processor.debounce` 被拒 |
| G9 | 积压与故障可见 | 停止 NATS 后 3 分钟内触发 `IotSchedulerShardUnowned`；使 TIMERS 写满后 3 分钟内触发 `IotSchedulerDispatchStalled`；第 15 节每条告警有规则测试与 runbook；看板可区分「登记失败」「投递停顿」「消费积压」 |

同一版本以首次登记的内容为准（[ADR-0083](../adr/0083-timer-first-content.md)），因此重试不会替换已返回的 `fire_id`，G1、G2 对 `ScheduleTimers` 都成立。

## 3. 范围与非目标

### 3.1 职责的阶段归属

以总体设计 §6「scheduler」的功能清单与 §10 的 P2 范围边界为准：

| 职责 | 归属 | 说明 |
|---|---|---|
| 延迟、超时类一次性定时器的登记、覆盖、取消 | **P2 实现** | 第 5、6.1、6.2 节 |
| 到期投递到 TIMERS | **P2 实现** | 第 6.3 节 |
| 分片、租约与副本间均衡 | **P2 实现** | 第 6.4 节 |
| in-flight 回收、幂等投递 | **P2 实现** | 第 6.3、6.5 节 |
| 按（登记方, 租户）的配额 | **P2 实现** | 第 6.6 节 |
| 积压、时延指标与告警 | **P2 实现** | 第 15 节 |
| cron（带时区） | **P3**，随 rule；data 的降采样同样依赖它 | 只给出扩展点（第 5.6 节），P2 不建表、不加接口 |
| 持续时长（条件持续 N 秒才触发） | **P3**，随 rule | 可由一次性定时器加版本取消实现（第 5.6 节） |
| 定时器查询接口 | **P3**，随 rule 按需提供 | P2 的登记方都有自己的业务记录（指令、设备状态），用户查询业务记录而不是定时器；排障用只读账号与 runbook |
| 租户注销时清理定时器 | **P4**，见[清理与注销](p4-purge.md)第 7.3 节 | 停用租户的定时器照常到期，到期处理由登记方复核（附录 A SCH-N-3） |

### 3.2 非目标

- 不执行业务动作：到期只发布消息，动作由登记方在自己的消费者中完成并复核业务状态（ADR-0040 约定 7）。
- 不保证恰好一次，也不保证同一键的多个版本按序到达：投递至少一次，顺序由消费方按版本与业务状态判断（MQ-36）。
- 不提供毫秒级精度：到期时延目标为 P99 < 1 s。
- 不承担服务内部的周期任务：outbox 清理、分区维护、终结扫描等仍由各服务经 `pkg/leader` 选主执行。

## 4. 架构

### 4.1 架构图

```mermaid
flowchart LR
  subgraph callers["登记方"]
    P["processor"]
    M["command"]
  end
  subgraph svc["services/scheduler（每个副本相同）"]
    direction TB
    SVC["service 传输层<br/>InternalService"]
    BIZ["biz 领域层<br/>版本判定、配额、投递循环、分片均衡"]
    DATA["data 数据层<br/>定时器仓储、索引、发布、租约"]
    SVC --> BIZ
    DATA --> BIZ
  end
  subgraph deps["依赖组件"]
    PG[("PostgreSQL iot_scheduler<br/>定时器表，事实来源")]
    VK[("Valkey iot:sch:*<br/>近端到期索引、副本名单")]
    KV[["NATS KV iot_leader<br/>16 个分片租约、outbox 租约"]]
    T[["TIMERS<br/>timer.owner.kind"]]
    A[["AUDIT"]]
  end
  P -->|"ScheduleTimers、CancelTimers"| SVC
  M -->|"ScheduleTimers、CancelTimers"| SVC
  DATA -->|"登记与取消：租户事务<br/>到期扫描与标记：平台账号"| PG
  DATA --> VK
  DATA --> KV
  DATA -->|"TimerFired<br/>投递循环直接发布，补投递经 outbox"| T
  DATA -->|"分片租约审计（outbox）"| A
  T -->|"processor-timer"| P
  T -->|"command-timer"| M
```

每个副本同时承担两种角色：处理登记与取消请求（无状态，任意副本均可处理），以及持有若干分片并投递其中到期的定时器（同一分片同一时刻只有一个持有者）。

| 组件 | 职责 | 备注 |
|---|---|---|
| service | DTO 转换、`owner` 取自主体、错误映射 | `iot.scheduler.v1.InternalService` |
| biz | 版本判定（纯函数）、配额判定、投递循环、分片分配算法、清理编排 | 不依赖 proto、GORM、nats、redis、`pkg/db`、`pkg/mq`、`pkg/leader`（LAY-22） |
| data | 定时器仓储（应用账号与平台账号）、Valkey 索引与副本名单、TIMERS 发布、分片租约、审计、指标 | 迁移与 GORM 模型在 `internal/data/` |

### 4.2 关键设计决策

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 每个定时器身份只有一行，行内保存当前版本；`pending` 状态下当前版本就是最高版本，结束后同一行保留 24 小时作为最高版本记录 | 版本规则（数据面契约 §8.2）只需要「最高版本 + 它是否已结束」。覆盖、取消、到期都是同一行的更新，唯一索引保证一个身份不会有两个有效定时器 |
| D2 | 固定 16 个分片，分片号由身份的哈希算出并存入行内；分片数是代码常量，不是配置 | 单分片投递能力约 1 万条/秒（第 12 节），16 个分片满足 P5 的 10 倍规模。改变分片数需要重写存量行的分片号，不能靠改配置完成 |
| D3 | 分片以 `pkg/leader` 租约独占；副本名单只列出能投递的副本，用于均衡与让出 | 独占性由 NATS KV 租约保证（ADR-0040 约定 9）；`pkg/leader` 不负责把 16 个租约分散到多个副本，由副本名单计算每个副本的目标数量。租约只证明副本能访问 NATS，能否访问 PostgreSQL 由名单反映。名单错误只影响由谁投递，不影响正确性（第 6.4 节） |
| D4 | PG 扫描决定投递什么，Valkey 索引只决定何时提前唤醒扫描 | 索引丢失、过期、多余都不会造成漏发或错发；不需要在 PG 与 Valkey 之间做一致性协议。索引只记录 2 秒内到期的新登记，内容很少 |
| D5 | 不设「投递中」的持久状态：先发布、收到 PubAck 后把行标记为已到期；中途崩溃由下一个持有者用同一 `fire_id` 重发 | 与数据面契约的状态机一致。增加一个认领状态要多一次写入，且仍然需要重发与去重 |
| D6 | 登记与取消先锁定已有行，再在内存中按判定表折叠整组条目，最后一次写回 | 一批内允许同一身份出现多次，结果必须与逐条执行相同；判定是纯函数，便于穷举测试 |
| D7 | 配额按有时限的缓存计数近似判定，不使用计数行（ADR-0044，PG-46 的受控例外） | 条件 UPDATE 计数在这里会成为热点：单租户 10 万设备重连时约 580 个事务/秒更新同一行，实测单行计数的上限为 490 个事务/秒，去掉计数行后为 3720 个事务/秒（第 12 节）。另外，到期标记由平台账号完成，它没有其他表的写权限（ADR-0040 约定 4），无法在同一事务内扣减。配额用于保护共享容量，可以接受第 6.6 节给出的误差 |
| D8 | 定时器表不做物理分区，以 `(shard, fire_at, id)` 部分索引组织到期扫描 | ADR-0040 要求按分片与到期时间组织数据，并把索引与清理策略交给本设计。这里用部分索引实现：PostgreSQL 分区表的唯一约束必须包含分区键，按到期时间做物理分区会使「一个身份一行」无法用唯一索引保证。P2 总行数约 1000 万，扫描只读部分索引的头部，代价与总行数无关；规模超过 5000 万行时重新评估（第 20 节 Q2） |
| D9 | 已结束行的删除由应用账号在租户事务内执行，平台账号只列出待删的行 | ADR-0040 约定 4 只授予平台账号 `SELECT` 与状态列的 `UPDATE`；与 device 的任务清理做法一致 |
| D10 | 就绪检查只包含 PostgreSQL | 登记只依赖 PG。NATS 或 Valkey 故障时如果摘除全部副本，登记会跟着失败，processor 的防抖会无谓地降级 |
| D11 | 取消或覆盖已过到期时刻的定时器时，在同一事务经 outbox 投递原版本 | 取消由任意副本处理，不依赖分片持有者。持有者被 kill -9 后分片最多停顿 20 s，期间设备在防抖期之外重连，它的 `CONNECT` 会取消已到期而未投递的防抖定时器，这次断开就没有 OFFLINE，不满足数据面契约 §12.7(b)。outbox 使「改行」与「投递」同时提交，不需要一行保存两个版本 |

## 5. 领域模型

### 5.1 概念

| 概念 | 含义 |
|---|---|
| 登记方 `owner` | 调用方的服务身份，取主体令牌的 `IssuedBy`（kid 登记的服务名），不接受请求指定 |
| 身份 | （`owner`, `tenant_id`, `kind`, `key`），唯一标识一个业务对象的一个定时器 |
| 版本 | 登记方给出的非负整数，如会话 epoch、尝试次数；用来判断登记与取消的新旧 |
| `fire_id` | 一次有效登记的 UUIDv7。登记生效时生成，重复投递时沿用；也是到期消息的 `ce-id` 与 `Nats-Msg-Id` |
| 分片 | 身份的哈希取模，决定由哪个副本投递 |
| 已结束行 | 状态为已到期或已取消的行，保留 24 小时，只用来拒绝迟到的登记 |

时间一律取 `pkg/clock`。`fire_time` 截断到微秒后存储与比较，与 PostgreSQL `timestamptz` 的精度一致，否则读回的到期时刻与登记时不相等。

### 5.2 状态

状态机与迁移条件以数据面契约 §8.2 的状态图为准，存储取值为 `pending`、`fired`、`canceled`：

| 迁移 | 触发者 | 前置条件 | 写入 |
|---|---|---|---|
| 无 → `pending` | `ScheduleTimers` | 无记录，配额允许 | 插入行，新 `fire_id` |
| 无 → `canceled` | `CancelTimers` 带 `max_version` | 无记录 | 插入行，版本为 `max_version`，没有 `fire_id` 与到期时间 |
| `pending` → `pending` | `ScheduleTimers` | 版本更高 | 覆盖版本、`fire_id`、到期时间、载荷 |
| `pending` → `fired` | 分片持有者 | 收到该 `fire_id` 的 PubAck，且行内 `fire_id` 未变 | 状态、`ended_at` |
| `pending` → `canceled` | `CancelTimers` | 未带 `max_version`，或版本 ≤ `max_version` | 状态、`ended_at`；版本取两者较大值；清空载荷 |
| 已结束 → `pending` | `ScheduleTimers` | 版本更高，配额允许 | 同覆盖，清空 `ended_at` |
| 已结束 → 删除 | 清理 | `ended_at` 早于 24 小时前 | 删除行 |

`pending` 行被更高版本覆盖或被取消时，如果原版本已过到期时刻，另按第 5.3 节补投递。

### 5.3 判定规则

判定是纯函数 `Decide(现有行, 登记条目)` 与 `DecideCancel(现有行, 取消条目)`，对应数据面契约 §8.2 的语义：

| 现有行 | 登记条目 | 结果 | 占用新配额 |
|---|---|---|---|
| 无 | 任意 | `CREATED` | 是 |
| 任意 | 版本低于行内版本 | `SUPERSEDED` | — |
| `pending`，未到期 | 版本相同，不论内容 | `UNCHANGED`，返回原 `fire_id`，首次登记的到期时间与载荷继续有效 | — |
| `pending`，已到期 | 版本相同，不论内容 | `SUPERSEDED`，原 `fire_id` 照常投递 | — |
| `pending` | 版本更高 | `REPLACED`，新 `fire_id` | 否（原来已计入） |
| 已结束 | 版本相同 | `SUPERSEDED` | — |
| 已结束 | 版本更高 | `REPLACED`，新 `fire_id` | 是 |

占用新配额的条目在超出配额时结果改为 `QUOTA_EXCEEDED`，现有行不变。

| 现有行 | 取消条目 | 结果 | 版本 |
|---|---|---|---|
| 无 | 不带 `max_version` | `NOT_FOUND`，不写入 | 返回 0 |
| 无 | 带 `max_version` | `NOT_FOUND`，插入已取消的行 | `max_version` |
| `pending` | 不带 `max_version` | `CANCELED` | 不变 |
| `pending` | `max_version` ≥ 行内版本 | `CANCELED` | `max_version` |
| `pending` | `max_version` < 行内版本 | `KEPT_NEWER`，不写入 | 不变 |
| 已结束 | 不带 `max_version`，或 `max_version` ≤ 行内版本 | `NOT_FOUND`，不写入 | 不变 |
| 已结束 | `max_version` > 行内版本 | `NOT_FOUND`，提升版本，24 小时保留期重新起算 | `max_version` |

- **补投递**。登记和取消在锁齐已有行后从同一主库读取一次 `clock_timestamp()`。若原行仍为 `pending` 且 `fire_at` 不晚于该时刻，有效取消和升版都在改行的同一事务中把原版本的 `TimerFired`（原 `fire_id`）写入 `mq_outbox`。同版再登记不改行，原 ID 由扫描照常投递。
- 「无记录时带 `max_version` 的取消也要插入行」是离线防抖正确性的一部分：`CONNECT(e)` 的取消先于同一设备迟到的 `DISCONNECT(e−1)` 到达时，这一行使后者得到 `SUPERSEDED`。因此每次设备上线都会写一行，容量按此计算（第 12 节）。
- 同一批中同一身份出现多次时，按请求顺序逐条应用以上规则（含补投递），后一条看到前一条的结果。
- 24 小时保留期过后，极迟的旧版本登记会被当作新身份创建。能产生这种情况的只有 14 天内的 DLQ 重放，登记方在到期时复核业务状态，不会产生错误结果。

**为什么不比较内容。** `UNCHANGED` 要让登记方确信这个版本还会触发一次，`SUPERSEDED` 表示不会再因本次登记而触发。到期消息可能已经处理完、只是尚未标记，这时即使内容相同也不能返回 `UNCHANGED`，否则 command 会漏掉刚入队的指令。未到期时一律沿用原登记，重试、拆批和乱序都得到同一个 ID。要改到期时间或载荷，登记方必须升版。四个调用方的同版内容差异及处理见 [ADR-0083](../adr/0083-timer-first-content.md)。

**升版与取消的裁决时刻。** 补投规则见 [ADR-0070](../adr/0070-matured-timer-replacement.md)，以成功事务的锁内裁决为准。到期前裁决、到期后提交仍按到期前替换处理。主库时钟须在换主前后保持单调。旧页和补投用同一 ID，TIMERS 仅在去重窗口内去重。新旧版本的 ID 不同，可能都投递，登记方须复核业务状态。

**`ScheduleTimerIntents` 不再启用。** 它按 [ADR-0076](../adr/0076-timer-intent-receipts.md) 实现，该提议已否决。接口默认不授权，没有调用方，等待删除。它允许同一版本改内容并补投原 ID，不适用上表中同版本的两行。下文的「新入口」指它，「旧入口」指 `ScheduleTimers`。

### 5.4 到期消息

投递 `iot.event.v1.TimerFired`，字段取自定时器行：`schedule_time` 为该版本的登记时间，其余同名对应。subject 为 `mq.TimerSubject(owner, kind)`，ce-type 为 `mq.CETypeTimerFired`，头的取值见数据面契约 §6.3。投递循环与补投递共用同一个构造函数，消息内容相同；补投递以 `fire_id` 作为 outbox 记录 ID，relay 用它作 `Nats-Msg-Id`。

登记时的 span 已采样时，把它的 `traceparent` 存入行内，投递时写入消息头，使「断开 → 防抖 → 离线」在同一条追踪上；未采样时不存，使用当前（扫描页或取消、登记请求）的 span。

### 5.5 到期时延的口径

到期时延 = PubAck 时间 − 应投递时刻，应投递时刻 = max(`fire_time`, 登记时间)。登记时 `fire_time` 已经过去的定时器从登记时间起算：节点宕机回收者补发的断开事件以租约到期时间为基准计算防抖到期时间，登记时往往已经过期，从 `fire_time` 起算会把回收耗时记成 scheduler 的时延。补投递不计入到期时延，由 outbox 延迟指标覆盖。

### 5.6 cron 与持续时长的扩展点（P3）

- **持续时长**：规则条件开始成立时以递增版本登记一次性定时器，条件不再成立时以 `max_version` 取消。现有接口已经足够，不需要新的定时器类型。
- **cron** 的 P3 方案以独立计划游标与发生记录跟踪发布和缺口。复用分片、接管和 TIMERS 投递，避免在原 `timer` 行混用业务版本与周期序号。具体见 [ADR-0051](../adr/0051-p3-scheduling-and-analytics.md)。

P2 的表、分片算法与 `TimerFired` 不为 cron 预留字段。

## 6. 关键流程

### 6.1 登记

```mermaid
sequenceDiagram
  autonumber
  participant C as 登记方
  participant S as service
  participant B as biz
  participant PG as PostgreSQL
  participant V as Valkey
  C->>S: ScheduleTimers 或 ScheduleTimerIntents（1～500 条，可跨租户）
  S->>S: 校验主体与白名单，owner 取 IssuedBy
  S->>B: 登记（owner, 条目）
  B->>B: 校验 fire_time 上限，按 tenant_id 分组并记住原位置
  par 每个租户组一个事务，至多 8 组并行
    B->>PG: BEGIN，设置 app.tenant_id
    opt 新入口
      B->>PG: 按 intent_id 顺序占位并核对已提交回执
    end
    B->>PG: 按 id 顺序锁定已有行，再读取主库裁决时刻
    B->>B: 逐条判定，配额计数过期或即将过期时重新计数
    B->>PG: 按（kind, timer_key）顺序插入新行（冲突不写入）
    B->>PG: 更新已有行，写入补投递的 outbox 记录，结算新入口回执
    alt 有行因并发登记未能插入
      B->>PG: ROLLBACK，整组重做，至多 3 次
    else 全部写入
      B->>PG: COMMIT（提交点）
    end
  end
  opt 2 秒内到期的条目
    B->>V: 写近端索引，读写超时 50 ms，失败只计数
  end
  B-->>S: 与请求同序的结果
  S-->>C: 与请求同序的 ScheduleResult 列表
```

- **整批校验**。格式由 `protovalidate` 拦截器检查。旧入口按本地时间检查 7 天加 1 小时的到期上限，超出返回 `INVALID_ARGUMENT`，metadata 为 `field.timers[i].fire_time`。新入口只对新意图在各租户锁齐后按 PG 主库时刻检查该上限，时间截断到 UTC 微秒，字段为 `field.intents[i].timer.fire_time`。已有回执的重试仍需处于意图受理窗内。
- **提交点**。全部租户组提交后才返回成功。某组存储失败返回 `UNAVAILABLE`。新入口在锁内发现意图超窗、已存摘要不符时返回 `INVALID_ARGUMENT`。两种错误都可能已有其他租户组提交，不能整批换号。
- **重试**。`ScheduleTimers` 整批、拆批或乱序重试时，已提交的条目按第 5.3 节得到 `UNCHANGED` 或 `SUPERSEDED`，不再写库，也不生成新 ID。
- **新入口的意图回执**。按 [ADR-0076](../adr/0076-timer-intent-receipts.md) 固定每条意图和内容。批内同一意图异参直接拒绝。组内先在 `timer_receipt` 按唯一键批量占位，遇冲突用下一条语句读取已提交结果。已有回执只核对当前行，原 ID 仍待投返回 `UNCHANGED`，否则返回 `SUPERSEDED`。首个决定与补投同事务保存，配额拒绝撤销占位。同批重复意图复用前一项决定，仍按输入顺序复核生效 ID。
- **并发控制**：已有行按主键顺序加锁（PG-44）；全部锁定之后，新行以一条多值 INSERT 按（kind, timer_key）顺序写入，因为它会等待其他事务尚未提交的相同身份。标记与清理使用 `SKIP LOCKED`，不等待其他事务。因此这些事务之间不会死锁；死锁检测默认 1 秒才触发，等于 processor 的全部预算，不能靠重试吸收。并发创建同一身份时，后插入者冲突，回滚整组后重做，重做时能看到已提交的行。重做 3 次仍冲突按存储繁忙返回 `UNAVAILABLE`。
- **租户并行**：一批 500 条最多涉及 500 个租户，串行执行会超过 processor 的 1 秒预算，因此每次调用至多并行 8 个租户事务。

### 6.2 取消

取消与登记使用同一流程：分组、锁定、按第 5.3 节判定（含补投递）、写回，不检查配额，不写索引。索引中残留的条目只会让持有者多扫描一次。

### 6.3 到期投递

首个读页事务在 PG 主库取一次 `clock_timestamp()` 作为本轮截止。每页在 READ COMMITTED 读写事务中按索引选候选，再按主键升序排队取 `FOR SHARE`，与登记锁序一致。锁后复核 `pending`、原 `fire_id` 和原 `fire_at`。仅丢弃失效的候选，事务提交后发布其余项。以原候选数和原页末项判断翻页，复核后整页为空也可能需要继续。每页时限 3 秒，其中等锁最多 2 秒，在事务内设置，短于平台账号的 5 秒。锁超时、读页失败或提交未知中止本轮。上述失败或候选失效均不提升本轮水位、不清近端索引，下一轮从头重查。进展依赖前方候选有限、锁等待最终落在预算内及发布恢复。

分片持有者为每个分片运行一个投递循环，满足以下任一条件时开始一轮扫描：

- 到达上一轮从 PG 得知的下一个到期时刻；
- 近端索引中出现已到期的条目（每 100 ms 用一次 pipeline 查询本副本持有的全部分片）；
- 距上一轮已满 1 秒。

两轮之间至少间隔 100 ms，使尖峰时多个定时器合并投递。

```mermaid
sequenceDiagram
  autonumber
  participant W as 分片投递循环
  participant K as 分片租约
  participant PG as PostgreSQL（平台账号）
  participant T as TIMERS
  participant V as Valkey
  W->>PG: 首页取主库时刻 cutoff
  loop 按（fire_at, id）逐页，每页 500 条，直到没有到期的行
    W->>PG: 选 pending 且 fire_at ≤ cutoff 的一页，按主键加锁复核并提交
    W->>K: 校验租约仍由本副本持有
    break 校验失败
      W->>W: 不发布本页，退避后重新开始一轮
    end
    W->>T: 异步发布 TimerFired（Nats-Msg-Id = fire_id），等待 PubAck，限时 5 s
    T-->>W: 逐条结果
    W->>PG: 把已确认且 fire_id 未变的行标记为 fired
  end
  W->>PG: 读取下一个到期时刻
  W->>V: 无失败或失效候选时，删除 cutoff 之前的索引条目
```

- **标记语句**以 `id` 与 `fire_id` 为条件，并跳过被其他事务锁定的行。没有标记成功的行有两种情况：已被取消或覆盖，不需要处理；正被登记事务锁定但内容未变，下一轮以同一 `fire_id` 重发，被 TIMERS 去重。
- **单条失败不阻塞其他条目**：翻页以最后一行的（`fire_at`, `id`）为游标，失败的行留在 `pending`，下一轮从头扫描时重试。
- **整体失败**（租约校验失败、TIMERS 写满、NATS 不可用、标记失败）：该分片按 200 ms 起、翻倍、上限 5 秒加抖动退避，成功后恢复。已持久化的定时器不受影响。
- **循环何时结束**：只在 `pkg/leader` 取消任期 ctx 时结束。`FencingToken` 对任何读取错误都返回失败，不只在租约被接管时；如果校验失败就返回，`pkg/leader` 会删除仍然有效的租约。租约确实被接管时，续约在 5 秒内失败并取消任期 ctx，这段时间的校验都不通过，不会发布。
- **并发上限**：每副本同时发布的页不超过 8 个，在途消息不超过 4000 条，低于 MQ-55 规定的每连接 4096 条。
- **索引不可用**：读取索引失败时扫描周期从 1 秒缩短为 200 ms，每秒重试一次索引，成功后恢复。这时唤醒完全依靠 PG，到期时延仍低于 1 秒。

索引为什么只需要 2 秒内到期的条目：持有者至少每秒从 PG 读取一次下一个到期时刻，登记后 2 秒以上才到期的定时器一定会被看到。只有「登记后很快到期、又恰好由另一个副本处理登记」的定时器需要索引提醒。索引丢失后也不需要写回：下一轮扫描（不超过 1 秒）就从 PG 重新得到全部近端定时器，这就是 ADR-0040 约定 4 所说的从 PG 重建。

取消或覆盖与投递并发时的结果：

| 时序 | 结果 |
|---|---|
| 计划到期之前取消或被更高版本覆盖 | 原版本不投递 |
| 计划到期之后、标记之前取消 | 返回 `CANCELED`，原版本经 outbox 投递一次；持有者已经发布过的，被 TIMERS 去重。登记方按业务状态判断（ADR-0040 约定 7） |
| 计划到期之后、标记之前登记更高版本 | 返回 `REPLACED`，原版本同上投递一次，新版本到期后另行投递 |
| 计划到期之前同版本再次登记 | 返回 `UNCHANGED` 和原 `fire_id`，到期后投递一次首次登记的内容 |
| 计划到期之后、标记之前同版本再次登记 | 返回 `SUPERSEDED`，原版本照常投递 |

### 6.4 分片租约与均衡

- **租约**：键为 `shard-00.scheduler`～`shard-15.scheduler`，bucket `iot_leader`，TTL 15 s、每 5 s 续约（`pkg/leader` 默认值）。
- **副本名单**：每个副本每 2 秒刷新一次。先用至多 1 秒检查自己能否投递：读取任意一个分片租约键（键不存在也算成功），并在两个 PostgreSQL 连接池上各执行一次轻量查询。全部成功后把自己的标识（与租约中的标识相同，为 Pod 名）写入 `iot:sch:members`，有效期 6 秒；任一失败时删除自己的记录。最后读取全部有效副本。就绪检查只看登记用的连接池（D10），断开 NATS 或平台账号不可用的副本不会被摘除，靠名单把它的份额转给其他副本。
- **目标数量**：有效副本按标识排序，前 `16 mod n` 个副本的目标为 `⌈16/n⌉`，其余为 `⌊16/n⌋`，合计恰好 16。
- **竞争与让出**：
  - 持有数低于目标时，参与全部未持有分片的竞争，达到目标后停止。停止时等在途的竞选得到结果，此时才取得的租约立即删除，由仍在竞争的副本接管；停止前已经取得的计入持有数，超出目标时按下一条让出。
  - 持有数连续 3 次检查（6 秒）高于目标时，每次检查让出至多 2 个分片。让出前完成当前页，再由 `pkg/leader` 删除租约，等待中的副本立即接管。
  - 读不到名单（Valkey 不可用）时目标视为 16：参与竞争，不让出。
  - 自己的检查失败时停止竞争。连续 3 次（6 秒）失败且名单中有其他副本时，让出全部分片与 `outbox.scheduler`；访问不了 PostgreSQL 的副本仍能续约，只有主动让出才能换手。单次超时不会引起迁移。名单中没有其他副本，说明 PostgreSQL 或 NATS 整体不可用，换手没有意义，保持现状。

```mermaid
sequenceDiagram
  autonumber
  participant A as 副本 A（持有 00～07）
  participant K as NATS KV 租约
  participant V as Valkey 副本名单
  participant B as 副本 B（持有 08～15）
  A-xA: kill -9
  Note over V: 最多 6 s 后 A 的名单记录过期
  B->>V: 读取名单，只剩 B，目标变为 16
  B->>K: 竞争 00～07，租约仍有效，等待
  K-->>B: 最多 15 s 后租约过期，竞争成功
  B->>B: 写租约审计，立即扫描已过期的定时器
```

- **故障接管**：kill -9 或只断开 NATS 时，最多 15 s 后租约过期，通知丢失时另有最多 5 s 的轮询，因此分片停顿的上限为 20 s。只断开 PostgreSQL 时，最多 7 s 后开始让出，加上当前页至多 5 s 的超时，不超过 12 s。该副本同时持有 outbox 租约时，补投递的上限为 20 s 加 relay 的空闲轮询间隔 2 s。数据面契约 §12.5 所引用的接管时间取 22 s。
- **正常退出**：分片管理组件的 ctx 被取消后，先删除自己的名单记录，停止竞争与均衡，但以独立于该 ctx 的内部 ctx 继续续约和投递 3 秒，使其他副本刷新名单、提高目标并开始等待这些租约；然后各分片完成当前页、删除租约，由等待中的副本立即接管，停顿不超过 1 s。名单中没有其他副本，或名单读不到（其他副本的目标都是 16，已在等待）时，省去这 3 秒。名单记录删除失败时，其他副本要等它过期（最多 6 秒）才开始竞争，这次退出按故障接管的上限计算。
- **旧持有者恢复运行**：进程长时间停顿后恢复时，可能与新持有者短暂同时投递同一分片。每页发布前校验租约，把重叠缩短到一页；重叠部分使用相同的 `fire_id`，标记是条件更新，不会丢失或产生新的消息。

### 6.5 in-flight 回收

「投递中」只存在于持有者的内存。以下情况的定时器在 PG 中仍为 `pending`，由下一轮扫描或下一个持有者重发，不需要单独的回收任务；重发之前被取消或覆盖的，按第 5.3 节补投递：

| 中断位置 | 已发布 | 重发后的结果 |
|---|---|---|
| 读取之后、发布之前 | 否 | 正常投递 |
| 发布之后、PubAck 之前 | 未知 | 同一 `fire_id` 重发，TIMERS 在 10 分钟内去重 |
| PubAck 之后、标记之前 | 是 | 同上，去重后标记 |
| 标记之前 PG 停机超过 10 分钟 | 是 | 可能重复投递一条，登记方按业务状态判断后不处理 |

### 6.6 配额

配额为每个（登记方, 租户）的 `pending` 行数上限，默认 1,000,000，按近似计数判定（[ADR-0044](../adr/0044-scheduler-timer-quota-approximation.md)）。每个副本为每个（登记方, 租户）缓存一个估计值：最近一次从 PG 得到的行数，加上此后本副本新增的行数。新增在判定时计入，事务回滚时退回。

- **判定**：剩余额度（上限减估计值）按请求顺序分给需要新配额的条目，分完后的条目为 `QUOTA_EXCEEDED`。
- **计数的有效期**：从计数开始时起算，为上次计数耗时的 20 倍，且不短于下限；下限在估计值低于上限的 80% 时为 10 秒，达到 80% 后为 1 秒。100 万行的计数约 0.16 秒，因此接近默认上限时有效期约 3.2 秒。
- **重新计数**：在当前登记的租户事务内按部分索引计数，数到「上限 + 1」为止；本副本尚未提交的新增保留在估计值中。剩余有效期短于上次计数耗时，就由当前登记提前重新计数，期间其他登记继续使用未过期的估计值；没有计数或计数已过期时，必须等计数完成才能判定。同一副本对同一（登记方, 租户）同时只做一次计数，约占一个连接的 5%。
- **超出幅度**：其他副本的新增在下一次计数之前不可见。总数达到上限后，每个副本最迟在一个有效期后开始拒绝，因此超出量不大于该（登记方, 租户）在一个有效期内的登记量，与副本数无关。默认上限、1700 条/秒时约 5400 条，在 ADR-0044 给出的 0.6% 以内，并随登记速率按比例增加。前提是每个副本在总数由 80% 增加到上限的过程中至少重新计数一次；默认上限时，登记速率不超过 2 万条/秒（约为设计尖峰的 12 倍）即可满足。
- **误拒**：取消与到期要到下一次计数才反映，因此贴近上限的租户释放额度后，最多一个有效期（默认上限时约 3.2 秒）内仍可能得到 `QUOTA_EXCEEDED`。processor 按降级处理，command 退避后重试。

某个（登记方, 租户）每分钟第一次被拒时记一条 `warn` 日志，带租户 ID，供定位；指标不带租户标签（OBS-11）。

### 6.7 清理与统计

分片持有者另有三项周期工作。

- **清理**，每 10 秒一次：平台账号列出本分片 `ended_at` 早于 24 小时前的行（每页 1000 条，每次至多 10 页），按租户分组，由应用账号在租户事务内删除。删除时先以 `SKIP LOCKED` 锁定并重复检查状态与时间：正被登记或取消的行跳过，留到下一次；刚被重新登记的行不会误删。
- **回执清理**。每轮另取最多 10 页、每页 1000 条已到期回执。平台查询和租户删除均核对主库语句时间，按租户分组后按行 ID 升序加锁，跳过被锁行。删除数计入分片释放审计，清理失败记日志并留待下轮。
- **统计**，每 60 秒一次：本分片 `pending` 行数，写入指标。

### TLA+ 模型

[IntentExpiry](tla/command/IntentExpiry.tla) 检查一个意图在锁前到达、跨时限裁决、回滚重试与清理交错时的至多一次生效、截止和保留期。时间越过所有有效期且清理持续成功时最终释放。35,931 个状态，按整数小时推演，不涵盖时钟回拨、主从丢写和实际排队时间。

[TimerDispatch](tla/command/TimerDispatch.tla) 检查一个身份、两个版本、两任持有者的水位、补投与标记，并确认已到期的 ID 不丢失、到期前被替换的 ID 不发布，1554 个状态。[混跑配置](tla/command/TimerDispatch.mixed.cfg)检查旧副本仍允许同版改内容时，取消、补投与标记的性质不受影响，2718 个状态。[TimerResend](tla/command/TimerResend.tla) 检查同版再登记的返回值能否让 command 的补发既不漏掉新入队的指令，也不绕过队首，94 个状态。[TimerReplacement](tla/command/TimerReplacement.tla) 用一条旧记录、一个替换事务及两任持有者检查 ADR-0070 的锁内裁决、补投和转发进展，288 个状态。未覆盖批量锁等待、实际时钟精度与消费方副作用。见[反例与验收场景](tla/command/README.md#定时器同版本替换的两条承诺冲突)。

[TimerRetry](tla/command/TimerRetry.tla) 用两个已到期意图和一次重试检查回执防重与已到期 ID 保留，11 个状态。固定同一租户、同一版本和两种内容，未覆盖实际回执表与配额。[TimerScan](tla/command/TimerScan.tla) 用两个同页候选、一名读者与一名写者检查稳定到期项进展及失败时水位，32 个状态。未验证真实 PG 排队与超时预算。

## 7. 状态机

定时器状态机见第 5.2 节与数据面契约 §8.2。分片在副本上的状态：

```mermaid
stateDiagram-v2
  state "未持有" as Idle
  state "竞争中" as Contending
  state "投递中" as Active
  state "退避" as Backoff
  state "让出中" as Releasing
  [*] --> Idle
  Idle --> Contending : 持有数低于目标
  Contending --> Idle : 持有数达到目标，不能投递，或进程退出
  Contending --> Active : 取得租约，写入租约审计
  Active --> Backoff : 租约校验、发布或标记整体失败
  Backoff --> Active : 退避到期
  Active --> Releasing : 持有数连续高于目标，连续不能投递，或进程退出
  Backoff --> Releasing : 持有数连续高于目标，连续不能投递，或进程退出
  Active --> Contending : 续约失败，立即停止投递
  Backoff --> Contending : 续约失败
  Releasing --> Idle : 当前页完成，删除租约
```

进程退出时，先移出副本名单并继续投递 3 秒，再进入「让出中」（第 6.4 节）。

## 8. 数据模型

### 8.1 实体关系

库 `iot_scheduler` 已由 `deploy/postgres/initdb` 创建，账号为 `scheduler_{migrator,app,platform,ro}`。业务表只有一张；`mq_outbox` 由 `pkg/mq/outbox` 提供，承载分片租约审计与补投递的到期消息（第 5.3 节）。

```mermaid
erDiagram
  timer {
    uuid id PK "行 ID，UUIDv7"
    uuid tenant_id "所属租户，RLS"
    text owner "登记方服务名"
    text kind "定时器种类"
    text timer_key "定时器键"
    smallint shard "分片号 0 到 15"
    bigint version "当前版本，即最高版本"
    text state "pending、fired、canceled"
    uuid fire_id "到期消息 ID，可空"
    timestamptz fire_at "计划到期时间，可空"
    timestamptz scheduled_at "当前版本的登记时间，可空"
    bytea payload "登记方载荷"
    text trace_parent "登记时的 traceparent，可空"
    timestamptz ended_at "结束时间，可空"
    timestamptz created_at "创建时间"
    timestamptz updated_at "更新时间"
    text created_by "创建主体"
    text updated_by "更新主体"
  }
```

### 8.2 表 `timer`

| 列 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `id` | `uuid` | `NOT NULL`，主键 | 行 ID（UUIDv7）；同一身份覆盖时不变 |
| `tenant_id` | `uuid` | `NOT NULL` | 所属租户 |
| `owner` | `text` | `NOT NULL`，`^[a-z][a-z0-9_-]{0,31}$` | 登记方服务名，取自调用方身份 |
| `kind` | `text` | `NOT NULL`，`^[a-z][a-z0-9_]{0,31}$` | 定时器种类 |
| `timer_key` | `text` | `NOT NULL`，`^[A-Za-z0-9_.:-]{1,128}$` | 定时器键 |
| `shard` | `smallint` | `NOT NULL`，0～15 | 分片号，由身份计算 |
| `version` | `bigint` | `NOT NULL`，≥ 0 | 当前版本，也是该身份的最高版本 |
| `state` | `text` | `NOT NULL`，`pending` / `fired` / `canceled` | 状态 |
| `fire_id` | `uuid` | 可空 | 当前版本的到期消息 ID；由取消直接创建的行为空 |
| `fire_at` | `timestamptz` | 可空 | 计划到期时间（微秒）；为空的情形同上 |
| `scheduled_at` | `timestamptz` | 可空 | 当前版本的登记时间；为空的情形同上 |
| `payload` | `bytea` | `NOT NULL DEFAULT ''`，≤ 4096 字节 | 登记方载荷，不解析；取消时清空 |
| `trace_parent` | `text` | 可空，≤ 64 字符 | 登记时已采样的 W3C traceparent；未采样为空 |
| `ended_at` | `timestamptz` | 可空 | 到期或取消的时间；`pending` 时为空 |
| `created_at`、`updated_at` | `timestamptz` | `NOT NULL DEFAULT now()` | 应用按 `pkg/clock` 写入 |
| `created_by`、`updated_by` | `text` | `NOT NULL` | `system:<登记方>`；到期标记写 `system:scheduler` |

表级检查约束：`pending` 行的 `fire_id`、`fire_at`、`scheduled_at` 非空且 `ended_at` 为空；已结束行的 `ended_at` 非空。

| 索引 | 列 | 用途 |
|---|---|---|
| `pk_timer` | `(id)` | 标记与删除 |
| `uk_timer_tenant_id_owner_kind_timer_key` | `(tenant_id, owner, kind, timer_key)`，唯一 | 一个身份一行；登记与取消的查找 |
| `idx_timer_shard_fire_at_id` | `(shard, fire_at, id) WHERE state = 'pending'` | 到期扫描、下一个到期时刻、分片计数 |
| `idx_timer_shard_ended_at` | `(shard, ended_at) WHERE state <> 'pending'` | 清理 |
| `idx_timer_tenant_id_owner` | `(tenant_id, owner) WHERE state = 'pending'` | 配额计数 |

- **RLS**：`ENABLE` 与 `FORCE`，租户策略 `rls_timer_tenant`，平台策略 `rls_timer_platform`（`pkg/db.EnableRLS` 生成）。
- **授权**：`scheduler_app` 为 DML；`scheduler_platform` 只有 `SELECT` 与 `UPDATE (state, ended_at, updated_at, updated_by)`，没有插入与删除权限。引用角色名的语句写在 Go 迁移中（PG-48）。
- **autovacuum**：每次状态变化都会产生死元组（状态与时间列在索引中，不能 HOT 更新），表级参数设为 `autovacuum_vacuum_scale_factor = 0.02`、`autovacuum_vacuum_threshold = 10000`。
- **分片函数**：对 `owner`、`tenant_id` 的 16 字节、`kind`、`timer_key` 以 0x00 分隔后计算 FNV-1a 64 位哈希 `h`，分片号为 `(h XOR (h >> 32)) mod 16`。算法与分片数以固定向量的测试锁定，上线后修改需要数据迁移。

**登记回执表**。[timer_receipt](../../services/scheduler/internal/data/migrations/20261229141000_create_timer_receipt.sql) 以 `(tenant_id, owner, intent_id)` 唯一，保存内容摘要、首次结果、版本、可空的原 ID 和清理时刻。按 `(shard, expires_at, id)` 扫描。启用并强制 RLS。应用账号可读、插入、删除并更新结算列，平台账号仅可读 id、tenant_id、shard、expires_at。迁移先于服务升级，旧程序无需写回执。容量、过期、迁移顺序与回退见 [ADR-0076](../adr/0076-timer-intent-receipts.md)。

### 8.3 平台任务（PG-28）

| 平台任务 | 平台账号的操作 | 审计 |
|---|---|---|
| 分片到期扫描与标记 | 读取到期行与下一个到期时刻，更新状态列 | 按分片租约周期汇总：取得租约时写 `audit.scheduler.shard.acquired`，释放或失去租约时写 `audit.scheduler.shard.released` |
| 已结束行与过期回执清理 | 只读列出待删项，删除由应用账号在租户事务内执行 | 同一条 `released` 记录中，已结束行计入 `purged_count`，回执与周期计划请求合计为 `request_purged_count` |
| 分片统计 | 只读计数 | 不单独审计，与扫描同属一个租约周期 |

两条记录的内容如下，经 `mq_outbox` 发布：

| 字段 | 取值 |
|---|---|
| 租户、操作者 | 平台租户；`audit.SystemActor("scheduler")` |
| 实体、动作 | `shard`；`acquired`、`released` |
| 资源 | `scheduler.iot/Shard`，`shards/<分片号>` |
| 新值 | `iot.scheduler.v1.ShardLeaseAuditSummary`：执行副本、租约 revision、开始时间；`released` 另填结束时间、原因（再均衡、退出、失去租约、不能投递）、投递条数、失败条数、清理条数 |
| 旧值 | 不填 |

- 取得租约后先提交 `acquired` 再开始扫描。写入失败时退避重试；持续失败说明本副本访问不了 PostgreSQL，按第 6.4 节让出。
- 副本被强制结束时没有 `released` 记录，由下一条 `acquired` 的时间界定上一个周期。
- `released` 写入失败记 `error` 日志，不阻塞让出。

### 8.4 关键语句

登记与取消、配额计数、到期扫描、标记与清理的写法（省略公共列）：

```sql
-- 登记与取消：按主键顺序锁定一组身份（scheduler_app，RLS 生效）
WITH keys AS MATERIALIZED (
  SELECT k.kind, k.timer_key, (SELECT hit.id FROM timer hit
      WHERE hit.tenant_id = ? AND hit.owner = ? AND hit.kind = k.kind AND hit.timer_key = k.timer_key) AS id
  FROM unnest(?::text[], ?::text[]) AS k(kind, timer_key)
  ORDER BY id
)
SELECT t.id, t.kind, t.timer_key, t.version, t.state, t.fire_id, t.fire_at, t.scheduled_at, t.payload, t.trace_parent
FROM keys k CROSS JOIN LATERAL (
  SELECT id, kind, timer_key, version, state, fire_id, fire_at, scheduled_at, payload, trace_parent
  FROM timer t
  WHERE t.tenant_id = ? AND t.owner = ? AND t.id = k.id AND t.kind = k.kind AND t.timer_key = k.timer_key
  FOR UPDATE OF t
) t
WHERE k.id IS NOT NULL;

-- 插入新行：各行按（kind, timer_key）排序，没有返回的行即与并发登记冲突（scheduler_app）
INSERT INTO timer (id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id, fire_at, scheduled_at, payload, trace_parent, ended_at)
VALUES (…), (…)
ON CONFLICT (tenant_id, owner, kind, timer_key) DO NOTHING
RETURNING kind, timer_key;

-- 配额计数：数到上限加 1 为止
SELECT count(*) FROM (
  SELECT 1 FROM timer WHERE tenant_id = ? AND owner = ? AND state = 'pending' LIMIT ?
) s;

-- 到期扫描（scheduler_platform）
SELECT id, fire_id, fire_at
FROM timer
WHERE shard = ? AND state = 'pending' AND fire_at <= ? AND (fire_at, id) > (?, ?)
ORDER BY fire_at, id
LIMIT ?;

-- 同一事务锁定候选并复核，结果按原页次序交付
SELECT id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id, fire_at,
       scheduled_at, payload, trace_parent, ended_at, updated_at
FROM timer WHERE id = ANY(?::uuid[]) ORDER BY id FOR SHARE;

-- 标记已到期（scheduler_platform）：只处理 fire_id 未变且未被锁定的行
WITH l AS (
  SELECT t.id FROM timer t
  JOIN unnest(?::uuid[], ?::uuid[]) AS f(id, fire_id) ON t.id = f.id AND t.fire_id = f.fire_id
  WHERE t.ended_at IS NULL
  FOR UPDATE OF t SKIP LOCKED
)
UPDATE timer t SET state = 'fired', ended_at = ?, updated_at = ?, updated_by = 'system:scheduler'
FROM l WHERE t.id = l.id
RETURNING t.id;

-- 清理（scheduler_app，在租户事务内）：跳过正被登记或取消的行
WITH l AS (
  SELECT id FROM timer
  WHERE tenant_id = ? AND id = ANY(?) AND state <> 'pending' AND ended_at < ?
  FOR UPDATE SKIP LOCKED
)
DELETE FROM timer t USING l WHERE t.id = l.id AND t.tenant_id = ?;
```

- 加锁规则在 PostgreSQL 17.11 上验证：16 个连接在 2000 个键上并发登记（每事务 8 个），2 个连接同时清理这些行，没有死锁；清理去掉 `SKIP LOCKED`，或新行不排序时，同样的负载都出现死锁。
- 单个身份直接按租户、登记方、种类和业务键查找。多个身份用 `db.Array` 传入（PG-74）。每个身份由标量子查询按完整唯一键取回主键，按主键顺序物化后用 `LATERAL` 逐项锁定。查找和锁定两步使用相同的租户和登记方参数。锁定时再次给出完整身份，规划器可以按主键或身份唯一键点查。
- 压测发现，直接将 `unnest` 与定时器表连接时，租户分布改变而统计信息尚未更新，可能出现大范围扫描。此前用派生键集做归并连接的原型，单租户 10 万行时一次查找超过 25 ms。集成测试覆盖 1、8、500 个键的执行计划，核对查找与锁定的索引条件和 `LockRows` 节点数。
- 平台账号按 PG-03 带 `BYPASSRLS`，扫描直接沿部分索引读取 500 条后停止。没有这个属性时，策略条件使规划器低估行数，改为读取全部到期行再排序，每页代价随积压增长（第 12 节）。集成测试以与部署相同的角色属性断言扫描计划不含排序。
- 到期候选与下一个到期时刻都在事务内执行 `SET LOCAL enable_sort = off`，固定沿 `idx_timer_shard_fire_at_id` 按序读取。前者还要在同一读写事务中锁行。平时未结束的行接近 0，规划器可能选用 `idx_timer_tenant_id_owner`，积压后每次扫描都读完全部未结束的行再排序。集成测试在统计信息陈旧时核对执行计划。
- 标记语句以 `ended_at IS NULL` 表示未结束，它与 `state = 'pending'` 等价（约束 `ck_timer_lifecycle`）。平时未结束的行接近 0，写成 `state = 'pending'` 时规划器按这个估计改用部分索引，积压后每次标记都扫描全部未结束的行：重连尖峰中平均标记 11 行要访问 1092 个数据块、用时 8.3 ms。集成测试在统计信息陈旧时核对标记只按主键定位。

### 8.5 Valkey key

| key | 写入方 | 结构与内容 | TTL |
|---|---|---|---|
| `iot:sch:{<ss>}:due`（`<ss>` 为两位分片号） | 处理登记的副本 | 有序集合：分数为 max(到期时间, 登记时间) 的毫秒值，成员为 `<tenant32>:<timer32>`；只写 2 秒内到期的条目 | 60 s，每次写入续期 |
| `iot:sch:members` | 各副本 | 有序集合：副本标识 → 有效期毫秒 | 60 s，每次写入续期 |

- 分数取到期时间与登记时间的较大者。登记时间来自应用，cutoff 来自主库。时钟偏差、时间截断或登记事务迟交都可能让新写的提示落在清理范围内。PG 的定期扫描仍从头查询，不依赖提示的保留。
- `due` 的键中不带租户段，成员带租户 ID，属 SEC-55 已登记的例外；`members` 不含租户数据。
- 两个键都不是事实来源，丢失后按第 6.3、6.4 节处理，不需要恢复操作。

TDengine 与 S3 不涉及。

## 9. API

没有北向接口，不注册到 apigw。内部接口 `iot.scheduler.v1.InternalService` 已冻结，请求、响应与校验规则以 proto 为准：

| 方法 | 权限码 | 调用方 | 调用方预算 | 审计 |
|---|---|---|---|---|
| `ScheduleTimers` | `scheduler:timer:schedule` | processor、command、rule、alarm | P2 为 1 s 总 deadline，`UNAVAILABLE` 至多 3 次尝试 | 不逐次审计（SEC-120 例外） |
| `ScheduleTimerIntents` | `scheduler:timer:scheduleIntents` | 仅限 processor、command、rule、alarm 显式授权，默认均无权限 | 调用方固定意图，超窗拒绝 | 同上 |
| `CancelTimers` | `scheduler:timer:cancel` | processor、command、rule、alarm | 沿用旧登记预算 | 同上 |

- **调用方白名单**由 `internal.callers` 配置，经 `pkg/authz.NewCallerAuthorizer` 逐方法判定。配置校验每个服务的可用权限码，不接受通配。每个调用方在 `principal_token.keys` 中有对应的 kid。旧登记、新登记、取消分别授权。
- **非服务主体**在 `principal_types` 校验处被拒。鉴权器的用户授权部分使用没有任何权限的角色提供方，scheduler 鉴权不访问 iam。
- **错误**：没有专属 reason。

| 情况 | 返回 |
|---|---|
| 字段非法、`fire_time` 超过上限 | `INVALID_ARGUMENT`，metadata `field.timers[i].…` |
| 新入口规格非法、同标识异参或超窗 | `INVALID_ARGUMENT`，定位 `intents[i].timer.…` 或 `intents[i].intent_id` |
| 调用方未登记或没有该方法的权限 | `PERMISSION_DENIED` |
| PG 连接失败、语句超时、并发重试耗尽、主从切换 | `UNAVAILABLE` |
| 调用方 deadline 到期 | `DEADLINE_EXCEEDED` |
| 超出配额 | 条目结果 `QUOTA_EXCEEDED`，不是错误 |

新增方法与请求、响应消息，保留旧方法与事件格式。不要在新方法不可用时降级重发。调用方切换另审。

## 10. 事件

**生产**

| Stream | Subject | `ce-type` | 消息体 | `Nats-Msg-Id` | 消费者 |
|---|---|---|---|---|---|
| `TIMERS` | `timer.{owner}.{kind}` | `iot.scheduler.timer.fired.v1` | `iot.event.v1.TimerFired` | `fire_id` | `processor-timer`、`command-timer` |
| `AUDIT` | `audit.scheduler.shard.acquired`、`audit.scheduler.shard.released` | `iot.audit.record.created.v1` | `iot.event.v1.AuditRecord` | 审计记录 ID | iam |

**消费**：无。scheduler 不订阅任何 subject。P4 新增 `scheduler-dom-purge`，只接收租户注销的清理请求（[清理与注销](p4-purge.md)第 11 节）。

- 投递循环直接发布 `TimerFired`；补投递的 `TimerFired` 与审计记录由 outbox relay 发布。
- 事件样例 `iot.scheduler.timer.fired.v1` 已随 0100 提交。
- 启动时以 `mq.VerifyStreams` 校验 TIMERS、AUDIT 与租约 bucket 存在且参数一致，不创建（MQ-11）。
- TIMERS 为 WorkQueue：某个登记方没有消费者时，它的到期消息会留到 7 天后过期并占用容量。因此新增登记方时，先部署它的 `<svc>-timer` 消费者，再把它加入 `internal.callers`。

**NATS 授权**（用户 `scheduler`）：

| 方向 | subject |
|---|---|
| publish | `timer.>`、`audit.scheduler.>` |
| publish | `$JS.API.INFO`、`$JS.API.STREAM.INFO.{TIMERS,AUDIT,KV_iot_leader}` |
| publish | 17 个租约键 `shard-00.scheduler`～`shard-15.scheduler`、`outbox.scheduler` 各自的 `$KV.iot_leader.<键>`、`$JS.API.DIRECT.GET.KV_iot_leader.$KV.iot_leader.<键>`、`$JS.API.CONSUMER.CREATE.KV_iot_leader.*.$KV.iot_leader.<键>`；bucket 级的 `$JS.API.CONSUMER.DELETE.KV_iot_leader.*`、`$JS.FC.KV_iot_leader.>` |
| subscribe | `_INBOX.>` |

## 11. 配置

`services/scheduler/conf.Config`，环境变量前缀 `IOT_SCHEDULER_`，层级用 `__`，密钥经 `*_FILE` 注入：

| 键 | 默认 | 说明 |
|---|---|---|
| `app` | `name=scheduler` | 进程级配置 |
| `grpc.addr` | `:9000` | 内部 gRPC |
| `db` | `scheduler_app`，`max_conns` 20 | 登记、取消、清理删除、审计 |
| `db_platform` | `scheduler_platform`，`max_conns` 8，`allow_platform` 开启 | 扫描、标记、列出、统计 |
| `migrate` | `scheduler_migrator`；`app_role`、`platform_role` | 直连主库 |
| `nats` | 用户 `scheduler`，`async_max_pending` 4096 | — |
| `cache` | 用户 `scheduler`；`read_timeout`、`write_timeout` 50 ms；`max_retries` −1（不重试） | 索引与副本名单。每次调用另以 50 ms 的 ctx 限制取连接与建连；ctx 不能中断已开始的读写，因此故障时单次最长约 100 ms |
| `leader` | bucket `iot_leader`，`ttl` 15 s | 分片租约与 outbox 选主；与其他服务共用 bucket，TTL 必须一致 |
| `outbox` | `pkg/mq/outbox` 默认值 | 租约审计与补投递 |
| `principal_token.keys` | `processordev1`、`commanddev1`（本地） | 调用方公钥与服务名绑定 |
| `internal.callers` | processor、command 各两个权限码 | 第 9 节 |
| `quota.pending_per_tenant` | 1,000,000 | 每个（登记方, 租户）的 `pending` 上限，1～3,000,000：没有可用的计数时，登记要等计数完成，300 万行约 0.5 秒，须在调用方的 1 秒预算内 |
| `register.tenant_parallelism` | 8 | 每次调用并行的租户事务数，1～16，且不超过 `db.max_conns` 的一半 |
| `dispatch.batch_size` | 500 | 每页条数，1～1000 |
| `dispatch.concurrency` | 8 | 每副本同时发布的页数；与 `batch_size` 的乘积不超过 `nats.async_max_pending` |
| `dispatch.publish_timeout` | 5 s | 一页等待 PubAck 的上限，须小于 `leader.ttl` |

配置校验失败时拒绝启动。以下取值是代码常量，改变它们需要重新验证本设计：

| 常量 | 取值 |
|---|---|
| 分片数 | 16 |
| `fire_time` 上限、已结束行保留期 | 7 天 + 1 小时、24 小时（契约规定） |
| 扫描周期、索引不可用时的扫描周期、两轮最小间隔、索引查询周期 | 1 s、200 ms、100 ms、100 ms |
| 写索引的到期窗口 | 2 s |
| 副本名单刷新周期、有效期、能否投递的检查时限 | 2 s、6 s、1 s |
| 高于目标时让出：连续检查次数、每次至多让出 | 3 次、2 个 |
| 不能投递时让出全部分片：连续失败次数 | 3 次 |
| 正常退出时移出名单后继续投递的时长 | 3 s；与完成当前页、删除租约一起计入 `app.shutdown.timeout`（默认 30 s） |
| 配额计数的有效期（ADR-0044 约定 2） | 上次计数耗时的 20 倍；下限在估计值低于上限的 80% 时为 10 s，达到 80% 后为 1 s |
| 清理周期、统计周期 | 10 s、60 s |

## 12. 容量评估

**负载假设**（数据面契约 §13）：重连尖峰登记、取消各 1700 条/秒，持续 60 秒，每次调用约 8 条，合计约 420 次调用/秒；稳态下行 100 条/秒，按同步调用占 20%、异步指令中 10% 需要重试估算。

**实测**：PostgreSQL 17.11 容器（8 核、`shared_buffers` 2 GB、`fsync` 开启），表中 800 万行，其中 200 万 `pending`，载荷 60 字节。到期扫描与分片计数在相同索引、200 万 `pending` 行的库上以带 `BYPASSRLS` 的角色测量：

| 项目 | 结果 |
|---|---|
| 登记事务，单租户，每事务 8 条，16 个连接 | 3720 个事务/秒，平均 4.3 ms |
| 同上，事务内另更新一行配额计数 | 490 个事务/秒，平均 32.6 ms |
| 登记事务，1000 个租户，每事务 1 条，16 个连接 | 3900 个事务/秒，平均 4.1 ms |
| 同上，32 个连接 | 5570 个事务/秒，平均 5.7 ms |
| 到期扫描一页 500 条，分片积压 6 万条 | 0.8 ms；角色不带 `BYPASSRLS` 时 88 ms |
| 读取下一个到期时刻 | 0.02 ms |
| 单分片 12.5 万 `pending` 行计数 | 22 ms |
| 单租户 100 万 `pending` 行配额计数 | 159 ms |
| 每行存储 | 表 260 字节，索引 214 字节 |
| 每次行写入的 WAL | 约 850 字节 |

**推算**：

| 维度 | 估算 | 依据 |
|---|---|---|
| 登记事务 | 最坏约 3400 个/秒 | 每个条目属于不同租户。2 个副本共 40 个连接，32 个连接的实测值为 5570 个/秒；P2 验收环境租户数少，约 420 个/秒 |
| 总行数 | 约 1000 万行 | 已结束行保留 24 小时，因此总行数取决于每日创建量，而不是存量：`expire` 约 690 万/天、`rrpc` 约 170 万/天、`retry` 约 70 万/天，`debounce` 与 `resend` 每设备至多一行，合计 20 万 |
| 存储 | 约 5 GB | 每行 474 字节；带断开信封的防抖行每设备至多一行，另占约 30 MB |
| `pending` 行数 | 稳态约 70 万 | 异步指令终态时取消 `expire`，存量约等于未终结的异步指令；按 10% 的异步指令发往离线设备、有效期 24 小时计算 |
| WAL | 尖峰约 3.5 MB/s，稳态约 0.4 MB/s | 尖峰每秒约 3400 次行写入，其中登记另带约 300 字节的断开信封；稳态每秒约 400 次，含清理 |
| 投递能力 | 单分片约 1 万条/秒 | 一页约 50 ms：扫描 1 ms、校验租约 1 ms、发布 30 ms、标记 15 ms。尖峰时每个分片约 110 条/秒 |
| TIMERS | 尖峰 1700 条/秒，约 1.5 MB/s | 防抖到期消息携带断开信封，每条约 0.9 KB（消息体约 0.5 KB，消息头约 0.4 KB）。10 万设备的一次重连尖峰约 90 MB；消费者全部停止、持续以尖峰速率写入时，1 GiB 约可缓冲 12 分钟 |
| 补投递 | 接管期间至多约 850 条/秒，合计约 1.7 万条 | 一个副本的 8 个分片停顿 20 s，期间到期的防抖定时器全部在接管前被取消；relay 每批 100 条连续发布，满批时不等待 |
| 空闲开销 | 约 32 次短查询/秒，每副本 10 次 Valkey pipeline/秒 | 16 个分片每秒各扫描一次 |
| Valkey | < 1 MB | 只有 2 秒内到期的登记 |
| PG 连接 | 每副本 28 个（20 + 8），2 副本 56 个，HPA 上限 6 副本时 168 个 | PG-68，经 PgBouncer。登记与投递使用不同的池，登记洪峰不会阻塞投递 |
| 实例 | 2 副本，各 1 核、512 MiB | 一页最大 500 × 4 KiB，8 页在途约 16 MiB |

**瓶颈与扩展**：首个瓶颈是 PG 的提交速率，其次是单表的 autovacuum。增加副本可以分散投递与请求处理，但不能提高 PG 的写入上限；百万设备规模的处理办法见第 20 节 Q2。

### 12.1 P2 服务级复测

[0153](../0153-p2-scheduler.md) 在同一台主机启动两个独立的 scheduler 进程（各设 `GOMAXPROCS=1`），通过带服务令牌的 gRPC 提交请求。使用 PostgreSQL 17.11、NATS JetStream 和 Valkey 的测试容器，直接连接 PostgreSQL，启动后查询确认 `fsync=on`、`synchronous_commit=on`、`shared_buffers=128MB`。数据库从空表开始，各场景顺序执行。同步复制、PgBouncer 与跨主机网络时延不在本次测量中。

每个场景持续 60 秒，登记和取消各按表中的速率发送，一次调用 8 条。每个登记携带 300 字节，计划在 1 秒后到期。取消使用独立业务键与版本上限，模拟 CONNECT 先到，实际写入取消记录，让登记的定时器全部进入投递流程。收到的每个 `fire_id` 都和成功登记返回的值、`Nats-Msg-Id` 逐一核对。

宿主机为 AMD Ryzen 7 9800X3D，8 核 16 线程。测试驱动和服务进程共用逻辑核 0～7。PostgreSQL 使用 Docker 本地卷，底层为 ext4，WAL 采用 `fdatasync`。测试前停止同机编译与其他压测。在同版镜像和同类卷上用 `pg_test_fsync` 写入单个 8 KiB 块，`fdatasync` 平均每次 2.012 ms，`fsync` 平均每次 4.158 ms。第 12 节开头的原型测量使用了不同的库规模和缓存大小。

| 场景 | 登记、取消各自速率（条/秒） | 登记 P99 | 取消 P99 | 写入 TIMERS 的时延 P99 | PubAck 时延 P99 所在桶上界 |
|---|---|---|---|---|---|
| 稳态，单租户 | 100 | 10.89 ms | 8.16 ms | 89.00 ms | 100 ms |
| 尖峰，单租户 | 1700 | 11.12 ms | 10.31 ms | 102.26 ms | 200 ms |
| 尖峰，1000 租户 | 1700 | 26.58 ms | 25.06 ms | 102.92 ms | 200 ms |
| 尖峰，单租户断开 Valkey | 1700 | 13.22 ms | 12.40 ms | 102.67 ms | 200 ms |

三组尖峰分别在 60.002、60.004、60.003 秒内完成登记和取消各 102000 条，无调用错误。四组 312000 条到期投递均在 1 秒内收到 PubAck。写流时延用 JetStream 消息时间计算。第 5.5 节的时延取两个副本累计直方图的增量，计到整页收到确认。另以单副本、单分片同时到期 2 万条测量，从计划到期到末页确认用时 936.138 ms，约 21364 条/秒。

| 场景 | PG 提交/秒 | WAL（MB/s） | 每秒采样的最大待投递条数 | 平均 CPU 较高的副本（核） | 结束时较大的副本 RSS（MiB） |
|---|---|---|---|---|---|
| 稳态 | 373.9 | 0.25 | 104 | 0.115 | 59.1 |
| 单租户尖峰 | 899.6 | 4.26 | 1850 | 0.358 | 61.6 |
| 千租户尖峰 | 3853.2 | 4.37 | 1839 | 0.716 | 64.2 |
| 单租户断开 Valkey | 930.6 | 5.76 | 1837 | 0.381 | 66.4 |

提交速率取 `pg_stat_database` 的近似值，包含只读事务。WAL 按 LSN 差值计算，受检查点和各场景开始时已有数据的影响。这里每次登记还会产生一次到期标记，估算写入带宽时要计入这些更新。CPU 从发出请求统计到末批消息核对完成。并行编译时曾出现 25 个会话同时等待 WAL 写锁且调用超时，详见 [0153 的逐轮记录](../0153-p2-scheduler.md#23-验证结果)。部署时需要为同步刷盘预留独立的存储吞吐。

第 20 节 Q1 中不依赖近端索引的方式在本次单租户尖峰满足时延目标。与开启索引的同速率组相比，断开 Valkey 后改用 200 ms 扫描，平均每秒多提交约 31 次，PubAck 的 P99 仍在 200 ms 桶内。当前仍按 ADR-0040 保留近端索引。是否移除由仓库所有者决定。

另以四个进程测试默认配额。先写入同一租户的 99.5 万条待投递记录，各副本先后计数并各登记 8 条，首次调用耗时 69.81～85.32 ms。再将 85% 的请求路由到最后计数的副本，每秒登记 1700 条，持续 12 秒。最终 15168 条被拒，待投递总数 1000264 条，超出上限 0.0264%，符合 G7。超出幅度随实际计数耗时和请求速率变化。

第 20 节 Q4 的三个告警保留第 15 节的阈值。单次尖峰中登记和取消各 10.2 万条，超过 `IotSchedulerInternalCallsBurst` 的 5 万条下限。该调用方无历史或此前每 10 分钟同类操作平均不足 1.02 万条时会触发信息级告警。稳态每秒 100 条维持 1 小时后，同速率下不会越过 10 倍基线。各组正常登记均无 `superseded`。一分钟的短定时器实验不覆盖长期离线库存，`IotSchedulerPendingHigh` 仍按 70 万稳态存量估算与 200 万阈值监控，需在生产持续观察。

## 13. 可靠性

**失败模式**

| 故障 | 影响 | 检测 | 处置 |
|---|---|---|---|
| PostgreSQL 不可用 | 登记返回 `UNAVAILABLE`，投递暂停；已有的持有者不变，期间重启的副本不参与竞争 | `/readyz`、`IotSchedulerDispatchStalled`、`IotSchedulerShardUnowned` | processor 把防抖降级为立即离线，command 写登记意图（数据面契约 §5.2、§5.5）；恢复后立即扫描已过期的定时器 |
| PostgreSQL 主从切换，异步复制 | 切换前最后若干毫秒已返回的登记可能丢失 | — | 指令由 command 的终结扫描兜底；防抖丢失会使设备停留在线，生产环境为本库开启同步复制（第 20 节 Q3） |
| NATS 不可用 | 租约续约失败，全部分片停止投递；登记不受影响 | `IotSchedulerShardUnowned` | 恢复后重新竞争租约，不超过 20 s 开始投递积压；期间被取消或覆盖的已到期定时器留在 outbox，恢复后投递 |
| 单个副本只断开 PostgreSQL，或只有平台池不可用 | 其分片停顿至多 12 s；只断平台池时登记仍正常 | 错误日志、`iot_leader_transitions_total` | 该副本移出名单并让出全部分片与 outbox 租约，由其他副本接管；恢复后重新均衡 |
| 单个副本只断开 NATS | 其分片停顿至多 20 s；登记仍正常，补投递由另一副本的 relay 发布 | `iot_leader_transitions_total`、错误日志 | 该副本移出名单，其他副本接管全部分片并稳定持有；恢复后重新均衡 |
| TIMERS 写满 | 发布被拒，定时器留在 PG | `iot_mq_publish_errors_total`、`IotSchedulerDispatchStalled` | 按分片退避，outbox relay 同样退避重试；处置对象是停顿的消费者 |
| Valkey 不可用 | 索引与副本名单不可用 | `iot_scheduler_index_degraded` | 扫描周期缩短为 200 ms；不做均衡，已持有的分片不变；每次写索引最多多等约 100 ms，登记仍在调用方的 1 s 预算内返回 |
| 副本 kill -9 | 其分片停顿至多 20 s，在途请求中断 | `iot_leader_is_leader` | 其他副本接管。停顿期间被取消或升版的已到期定时器经 outbox 投递 |
| 副本滚动升级 | 每个分片停顿不超过 1 s | — | 摘流、移出名单、继续投递 3 s、完成当前页、删除租约 |
| 副本长时间停顿后恢复 | 短暂重复投递 | `iot_scheduler_fires_total{result="duplicate"}` | 第 6.4 节 |
| 副本时钟快于实际时间 | 提前投递，提前量等于偏差 | 节点 NTP 监控 | 离线防抖按 `fire_time` 判定，提前到达时设备在剩余时间内重连会多一条离线记录，由 epoch 合并覆盖；偏差由 NTP 控制在远小于 1 s |
| 登记方的消费者停止 | TIMERS 积压 | `iot_mq_consumer_pending_messages` | 由登记方处理；WorkQueue 按 subject 区分消费者，不影响其他登记方，直到流写满 |

**超时与重试**

| 调用 | 超时 | 重试 |
|---|---|---|
| 内部 gRPC | 调用方 deadline，沿 ctx 传到 PG | 由调用方决定 |
| 登记与取消事务 | 语句 5 s（账号级），以 ctx 先到者为准 | 死锁与序列化失败由 `pkg/db` 重试；并发创建冲突重做至多 3 次 |
| 平台扫描、标记 | 3 s、5 s | 下一轮 |
| 发布一页 | 5 s | 下一轮，同一 `fire_id` |
| Valkey | 读写超时 50 ms，单次最长约 100 ms | 不重试 |

**提交点**：登记与取消在全部租户事务提交后返回；到期在 PubAck 之后标记，或在取消、覆盖它的事务中转入 outbox。**一致性**：PG 是唯一事实来源，TIMERS 与 Valkey 都可以由它重新产生。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 内部主体令牌，受众 `iot-internal`，kid 与服务名绑定（ADR-0027） |
| 授权 | 只接受 SERVICE 主体，按调用方与方法放行；`owner` 只取令牌的签发服务，请求中没有这个字段 |
| 多租户 | `tenant_id` 由登记方给出，只用于 RLS 作用域、配额与 `ce-tenant`（PG-24）；`timer` 启用 RLS 并显式带租户条件；跨租户访问只有第 8.3 节三项平台任务 |
| 对象级权限 | 身份包含 `owner`，查找语句以调用方身份为条件，因此一个服务看不到其他服务的定时器 |
| 敏感字段 | 载荷不得包含密钥（proto 注释约定）；日志、追踪、审计与错误信息都不记录载荷 |
| 出站请求、用户脚本 | 不涉及 |
| 审计 | 平台任务按租约周期审计（PG-28 例外）。两种登记与取消仅更新高频内部状态，用户操作由上游审计，按 SEC-120 不逐次写业务审计。三种权限独立授予第 9 节列出的服务，保留调用计数、逐条结果计数、拒绝告警与突增告警 |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 被攻破的服务冒充 processor 取消离线防抖，使离线设备显示在线 | kid 只能签发登记的服务名；`owner` 取签发者；未登记的调用计为 `unknown` 并告警 |
| T 篡改 | 伪造到期消息让在线设备离线或让指令提前超时 | `timer.>` 只授予 scheduler 与 data-api（DLQ 重放）；到期处理必须复核业务状态。data-api 的剩余风险已登记在 NATS 规范第 13 节 |
| T 篡改 | 登记方传入他租户的 `tenant_id` | 白名单服务受信任，按上游消息的 `ce-tenant` 或已认证主体填写；身份包含 `owner`，影响只限于该服务自己的定时器 |
| R 抵赖 | 否认登记或取消 | `created_by`、`updated_by` 记录登记方；调用按服务与方法计数；平台任务有审计 |
| I 信息泄露 | 经日志或只读账号读取载荷 | 载荷不含密钥且不写日志；`scheduler_ro` 受 RLS 约束 |
| D 拒绝服务 | 一个租户或登记方制造大量定时器 | 按（登记方, 租户）配额；登记与投递使用独立连接池；每批至多 500 条、载荷至多 4 KiB；`fire_time` 有上限 |
| D 拒绝服务 | 反复触发配额计数消耗数据库 | 计数有上限，有效期不短于上次耗时的 20 倍，同一副本对同一（登记方, 租户）同时只做一次 |
| E 权限提升 | 利用平台账号跨租户改写定时器 | 平台账号不能插入、删除，也不能改到期时间、版本与载荷；只在第 8.3 节的代码路径使用 |

**剩余风险**：白名单内的服务被攻破后，可以操作自己名下任意租户的定时器。最严重的是以很大的 `max_version` 取消离线防抖：最高版本保留 24 小时，这期间受影响设备的断开登记都得到 `SUPERSEDED`，不再产出 OFFLINE，约 200 次调用就能影响 10 万台设备。单靠 scheduler 无法区分这类请求与正常请求，由两条告警发现：`IotSchedulerInternalCallsBurst` 按条目数发现批量操作，`IotSchedulerSupersededHigh` 发现断开登记大量失效。指令类定时器另有 command 的终结扫描兜底。

## 15. 监控告警

**指标**（子系统 `scheduler`，标签不含租户）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_scheduler_timers_pending` | gauge | — | 本副本持有的分片中 `pending` 的定时器数，按实例求和 |
| `iot_scheduler_fire_delay_seconds` | histogram | — | 到期时延，口径见第 5.5 节；桶在 1 s 附近加密 |
| `iot_scheduler_dispatch_lag_seconds` | gauge | — | 本地现在减投递水位，取持有分片的最大值。取得租约时以本地时刻初始化。完整扫描成功时水位为本地扫描起点，发布失败时还取与最早失败行应投时刻的较早者。首页取得投递槽和连接后，用主库 cutoff 与取时请求的本地往返中点估算时差。整轮用此时差把 fire_at 折算到本地，再与应用写入的 scheduled_at 取较晚者作为应投时刻。读页失败或候选失效保留原水位。释放分片后不再计入，无持有者由 `IotSchedulerShardUnowned` 发现 |
| `iot_scheduler_fires_total` | counter | `result`（`published`、`duplicate`、`failed`、`stale`） | 投递结果；`duplicate` 为命中去重窗口，`stale` 为发布后发现已被取消或覆盖 |
| `iot_scheduler_timer_operations_total` | counter | `caller`、`outcome`（`created`、`replaced`、`unchanged`、`superseded`、`quota_exceeded`、`canceled`、`not_found`、`kept_newer`） | 逐条结果 |
| `iot_scheduler_internal_calls_total` | counter | `caller`、`method`、`result`（`allowed`、`denied`） | 内部调用判定；`denied` 预置 0 |
| `iot_scheduler_index_degraded` | gauge | — | 近端索引不可用、改用 200 ms 扫描时为 1 |
| `iot_scheduler_purge_lag_seconds` | gauge | — | 最早一个超过保留期而未删除的行已超期的时间 |

另使用 `pkg` 提供的 `grpc_server_*`、`iot_leader_*`、`iot_db_*`、`iot_cache_pool_*`、`iot_mq_publish_*`、`iot_mq_outbox_*`。

**日志与追踪**：登记不逐条记日志。取得、让出、失去分片记 `info`；整体投递失败每个分片每分钟至多一条 `error`。每页投递一个 span `scheduler.dispatch`，属性为分片号与条数，以 span link 关联已采样的登记（OBS-43）。

**看板** `iot-scheduler.json`：调用量与时延、逐条结果、到期时延与投递滞后、各分片持有者、`pending` 与清理、PG / NATS / Valkey 依赖、运行时。

**告警**（`scheduler.rules.yaml`，runbook 在 `docs/ops/runbooks/scheduler/`）

| 告警 | 条件 | 级别 | 处置方向 |
|---|---|---|---|
| `IotSchedulerDispatchStalled` | `max(iot_scheduler_dispatch_lag_seconds) > 30` 持续 1 分钟 | critical | 查 TIMERS 是否写满、PG 与平台账号是否可用、持有者的错误日志 |
| `IotSchedulerShardUnowned` | 有持有者的分片少于 16 个，持续 1 分钟；没有任何样本时同样触发 | critical | 查副本、NATS KV，以及是否所有副本都访问不了 PostgreSQL（不能投递的副本不参与竞争） |
| `IotSchedulerFireDelayHigh` | 到期时延 SLO 的多窗口燃烧率 | warning | 查 PG 时延与积压；`IotSchedulerDispatchStalled` 触发时抑制 |
| `IotSchedulerInternalAvailabilityBudgetBurn` | 内部接口可用性 SLO 燃烧率 | critical / warning | 查 PG |
| `IotSchedulerInternalLatencyBudgetBurn` | 内部接口时延 SLO 燃烧率 | warning | 查连接池等待、锁等待 |
| `IotSchedulerInternalCallsDenied` | 10 分钟内 `denied` 增长 | warning | 漏配白名单，或服务被攻破 |
| `IotSchedulerInternalCallsBurst` | 某调用方 10 分钟内登记或取消的条目数（分别统计）超过此前 1 小时平均值的 10 倍，且超过 5 万条；没有历史数据时平均值按 0 计 | info，带 `team="security"`，送安全值班 | 对照 connector 的上线数，区分重连尖峰与异常调用 |
| `IotSchedulerSupersededHigh` | processor 10 分钟内的登记条目中 `superseded` 超过 1000 条且占 20% 以上 | warning | 断开登记大量失效会使设备停留在线：查会话 epoch 是否回退、最高版本是否被异常抬高 |
| `IotSchedulerPendingHigh` | `sum(iot_scheduler_timers_pending) > 2000000` 持续 10 分钟 | warning | 查 command 的取消意图是否积压、是否有登记方只登记不取消 |
| `IotSchedulerPurgeLagHigh` | `max(iot_scheduler_purge_lag_seconds) > 3600` 持续 30 分钟 | warning | 查长事务与 autovacuum |
| `IotSchedulerOutboxLagHigh`、`IotSchedulerOutboxQuarantined` | 与其他服务相同（MQ-42） | warning | 补投递的到期消息或租约审计未发布：前者会推迟 OFFLINE，查 TIMERS 是否写满 |

`IotSchedulerInternalCallsBurst` 按条目而不是调用次数统计，因为一次调用可带 500 条，取消 10 万台设备的防抖只需 200 次调用；下限 5 万条低于这样一次批量取消，也低于一次 10 万设备的重连尖峰，重连尖峰会触发它，所以级别为 info。

`IotSchedulerPendingHigh` 的阈值约为稳态估算的 3 倍，远低于没有取消时的存量（数据面契约 §13.3 估算约 864 万），能在取消意图积压时提前发现；由 P2 压测校准（第 20 节 Q4）。配额拒绝由登记方告警（`IotCommandTimerQuotaExceeded`、`IotProcessorDebounceDegraded`），这里不重复。

**SLO**（30 天）

| SLO | 目标 | SLI |
|---|---|---|
| internal-availability | 99.95% | 两种登记与取消未返回服务端错误码的比例 |
| internal-latency | 99% | 两种登记与取消耗时 ≤ 100 ms 的比例 |
| fire-delay | 99% | 到期时延 ≤ 1 s 的比例 |

**健康检查**：`/healthz` 只反映进程存活；`/readyz` 只检查登记用的 PG 连接池（D10）。启动时另要求 NATS 可连接且流与 bucket 校验通过。

## 16. 包结构

```text
services/scheduler/
├── cmd/scheduler/main.go          cli.Execute：serve / migrate / version / probe
├── conf/conf.go                   配置结构、默认值与校验（第 11 节）
├── server/                        公开：装配（供 allinone 复用）
│   ├── server.go                  Serve、Migrate、New、Register、Handle
│   ├── infra.go                   两个 PG 池、NATS、Valkey、公钥集
│   ├── wire.go                    wireCtx（各钩子的共用依赖）与 registers 钩子表
│   ├── register_api.go            内部 RPC 注册和鉴权
│   ├── register_dispatch.go       投递循环与索引唤醒，向 wireCtx 提供 biz.ShardRunner（S3）
│   ├── register_shards.go         分片管理组件，含 outbox relay 的启停（S4）
│   ├── authorizer.go              调用方白名单与拒绝序列预置
│   ├── components.go              流校验、outbox relay 的构造
│   └── migrate.go
└── internal/
    ├── service/
    │   ├── internal.go            一次性定时器登记与取消
    │   ├── convert.go             DTO 与领域模型转换
    │   └── errors.go              错误映射
    ├── biz/
    │   ├── timer.go               领域模型、分片函数
    │   ├── decide.go              Decide、DecideCancel（纯函数，第 5.3 节）
    │   ├── register.go            登记与取消用例：分组、折叠、重做
    │   ├── quota.go               配额估计与重新计数
    │   ├── dispatch.go            分片投递循环、退避、清理与统计编排
    │   ├── balance.go             目标数量计算、竞争与让出规则、退出流程（纯函数 + 循环）
    │   ├── ports.go               端口定义
    │   └── errors.go              哨兵错误
    └── data/
        ├── data.go                应用账号连接池与 Transactor
        ├── models.go              GORM 模型
        ├── timer_event.go         定时器行 → TimerFired 事件，投递循环与补投递共用
        ├── timer_repo.go          应用账号：锁定、插入、更新、补投递、计数、删除
        ├── due_store.go           平台账号：扫描、标记、下一个到期时刻、列出、统计
        ├── index.go               近端索引
        ├── members.go             副本名单与能否投递的检查
        ├── publisher.go           到期消息的批量发布
        ├── lease.go               pkg/leader 适配
        ├── auditor.go             租约审计
        ├── metrics.go             指标注册，OperationMetrics 与 ShardMetrics
        └── migrations/
```

端口由 S1 在 `ports.go` 中全部写定；`Transactor`、`OperationMetrics`、`ShardMetrics` 与 `OutboxRelay` 的实现也归 S1，其余由 S2、S3、S4 实现：

```go
// Transactor 声明租户事务的边界（PG-25，应用账号）。
type Transactor interface {
    // InTx 在租户 tenant 的读写事务中执行 fn：fn 返回错误时回滚并原样返回，死锁与序列化失败时整体重试，因此 fn 必须可重复执行。
    // 登记用例在 Insert 有冲突时让 fn 返回 ErrConcurrentCreate，回滚后重做，至多 3 次。
    InTx(ctx context.Context, tenant uuid.UUID, fn func(ctx context.Context) error) error
}

// TimerRepo 读写一个租户的定时器，全部方法只在 Transactor 的事务内工作。
type TimerRepo interface {
    ClaimIntents(ctx context.Context, tenant uuid.UUID, owner string, claims []IntentClaim, now time.Time) (map[uuid.UUID]Receipt, error)
    FinishIntents(ctx context.Context, tenant uuid.UUID, owner string, results []Receipt, now, retainUntil time.Time) error
    DecisionTime(ctx context.Context, tenant uuid.UUID) (time.Time, error)
    Lock(ctx context.Context, tenant uuid.UUID, owner string, keys []Key) ([]*Timer, error)
    // Insert 返回实际插入的身份；与并发登记冲突的身份不在其中。
    Insert(ctx context.Context, ts []*Timer) ([]Key, error)
    Update(ctx context.Context, ts []*Timer) error
    // EnqueueFired 把已到期版本的到期消息写入 outbox，记录 ID 为 fire_id（第 5.3 节「补投递」）。
    EnqueueFired(ctx context.Context, ts []*Timer) error
    CountPending(ctx context.Context, tenant uuid.UUID, owner string, limit int64) (int64, error)
    DeleteEnded(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, before time.Time) (int64, error)
    DeleteReceipts(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (int64, error)
}

// DueStore 按分片跨租户读取与标记（平台账号，第 8.3 节），每个方法自行开启平台模式的事务。
type DueStore interface {
    ListDue(ctx context.Context, shard int, cutoff time.Time, after Cursor, limit int) (DuePage, error)
    ListExpiredReceipts(ctx context.Context, shard, limit int) ([]EndedRef, error)
    NextFireTime(ctx context.Context, shard int) (time.Time, bool, error)
    MarkFired(ctx context.Context, fired []FiredRef, now time.Time) ([]uuid.UUID, error)
    ListEnded(ctx context.Context, shard int, before time.Time, limit int) ([]EndedRef, error)
    CountPending(ctx context.Context, shard int) (int64, error)
}

// FirePublisher 发布一页到期消息，返回与输入同序的结果。
type FirePublisher interface {
    Publish(ctx context.Context, ts []*Timer) []FireResult
}

// NearIndex 是近端到期索引；返回错误时调用方改用缩短的扫描周期，不影响登记与投递的结果。
type NearIndex interface {
    Add(ctx context.Context, es []NearEntry) error
    // Due 返回 shards 中已有到期条目的分片。
    Due(ctx context.Context, shards []int, now time.Time) ([]int, error)
    Trim(ctx context.Context, shard int, cutoff time.Time) error
}

// Members 是副本名单。
type Members interface {
    // Refresh 在 available 为 true 时续期本副本的记录，为 false 时（不能投递或进程退出）删除它，返回刷新后的全部有效副本。
    Refresh(ctx context.Context, available bool) ([]string, error)
}

// DispatchProbe 检查本副本能否投递：读取一个租约键，并在两个连接池上各执行一次轻量查询，任一失败即返回错误。
type DispatchProbe interface {
    Check(ctx context.Context) error
}

// ShardLeases 竞争分片租约。
type ShardLeases interface {
    // Contend 竞争一个分片，每次取得租约时以任期 ctx 调用 term，失去租约后继续竞争。ctx 取消时等在途的竞选或续约得到结果、
    // term 返回，并删除本副本持有的租约后才返回。
    Contend(ctx context.Context, shard int, term func(ctx context.Context, l Lease)) error
}

// Lease 是一个任期内的租约。
type Lease interface {
    Revision() uint64
    // Verify 向服务端确认租约仍由本副本持有；每页发布前调用，出错时放弃本页。
    Verify(ctx context.Context) error
}

// OutboxRelay 竞争 outbox.scheduler 租约并发布 outbox 记录，阻塞到 ctx 取消。由分片管理运行，让出全部分片时一并停止。
type OutboxRelay interface {
    Run(ctx context.Context) error
}

// ShardRunner 在一个任期内投递、清理与统计一个分片，阻塞到 ctx 取消，返回各项条数，由分片管理写入审计。
type ShardRunner interface {
    Run(ctx context.Context, shard int, l Lease) ShardStats
}

// ShardAuditor 在平台租户的事务中写分片租约审计（第 8.3 节）；释放原因由分片管理给出：再均衡、退出、失去租约或不能投递。
type ShardAuditor interface {
    Acquired(ctx context.Context, t ShardTerm) error
    Released(ctx context.Context, t ShardTerm, reason ReleaseReason, s ShardStats) error
}

// OperationMetrics 记录登记与取消的指标（S2 使用）。
type OperationMetrics interface {
    // Operation 记录 caller 的 n 条结果为 outcome 的登记或取消。
    Operation(caller string, outcome Outcome, n int)
}

// ShardMetrics 记录投递、清理与统计的指标（S3、S4 使用）。
type ShardMetrics interface {
    // Fired 记录 n 条投递结果：published、duplicate、failed 或 stale。
    Fired(result FiredResult, n int)
    // FireDelay 记录一条到期时延（第 5.5 节）；ctx 用于 exemplar。
    FireDelay(ctx context.Context, d time.Duration)
    // Watermark 更新分片的投递水位（第 15 节）：分片管理在取得租约时、写审计之前写入当时的时刻，之后由投递循环更新。
    // 指标在抓取时按当前时间计算滞后。
    Watermark(shard int, t time.Time)
    Pending(shard int, n int64)
    PurgeLag(shard int, d time.Duration)
    IndexDegraded(degraded bool)
    // Forget 由分片管理在任期结束时调用，清除该分片的水位、行数与清理滞后。
    Forget(shard int)
}
```

`iot_scheduler_internal_calls_total` 由 `server/authorizer.go` 直接记录，不经过 biz。

依赖的共享库：T2-1 的 `mq.TimerStream`、`mq.TimerSubject`、`mq.CETypeTimerFired`；发布使用已有的 `Publisher.PublishMsgs`，补投递使用 `outbox.Writer`。`leader.Elector.Run` 只能调用一次，因此每次开始竞争时新建 `Elector`。`Contend` 要求 `Run` 在竞选或续约请求在途时被取消也不留下无人续约的租约，由 S0 修改 `pkg/leader` 实现。不引入新的第三方依赖，不依赖其他服务。

## 17. 测试策略

| 层 | 内容 |
|---|---|
| biz 单测 | 第 5.3 节两张表逐行，补投递的两种情形（取消、更高版本）；同版本改内容后整批、拆批与乱序重试只有一个 ID；同批重复身份；`fire_time` 边界与微秒截断；配额的有效期随耗时与 80% 阈值变化、额度按请求顺序分配、到期前提前计数时其他登记不等待、没有计数或计数过期时等待计数完成、回滚退回、释放额度后不超过一个有效期可再登记；目标数量对 1～17 个副本合计为 16；让出的滞后与每次上限、名单读不到；检查失败 1、2 次不迁移，连续 3 次且有其他副本时全部让出，没有其他副本时保持现状；退出时先移出名单再释放；投递循环的唤醒条件、最小间隔、翻页、单条失败、整体失败退避，租约校验失败一次后不让出、下一轮以同一 `fire_id` 投递（`clock.NewFake`、`synctest`） |
| 模型 fuzz | `FuzzTimerModel`：随机的时间推进、登记、取消、到期、清理序列与逐条执行的参考模型比较。不变式：每个身份至多一个有效定时器；`pending` 行的版本等于最高版本；保留期内最高版本不下降；结束的版本不会重新生效；已过到期时刻的版本被取消或被更高版本覆盖时恰好补投递一次；分组方式不改变结果。本服务没有解析类代码，不适用 TEST-32 的其他 fuzz |
| 分片函数 | 固定向量；100 万个设备 ID 与指令 mid 的分布，最大分片不超过平均值的 1.05 倍 |
| data 集成 | 迁移、COMMENT、RLS 隔离与省略租户条件的兜底（TEST-49）；平台账号不能插入、删除、修改到期时间；扫描计划为索引扫描且不含排序，登记查找不使用归并连接；并发创建同一身份只有一行且结果确定；反向顺序的两批登记（已有身份、新身份各一组）与涉及同一批行的清理并发执行，没有 `40P01`，登记在 1 s 预算内完成；标记跳过锁定行与已覆盖的行；清理不删除刚重新登记的行；4 个配额估计器计数时刻不同、负载集中在其中一个时，超出量不大于一个有效期内的登记量 |
| 投递集成 | 真实 NATS：`TimerFired` 的头与字段，补投递的消息与直接投递相同；PubAck 后、标记前中断，重发被去重；TIMERS 写满时定时器保留并在恢复后投递；两个持有者同时投递同一分片时每个 `fire_id` 只有一条消息；平台账号失效时（取得租约后从未扫描成功，以及已知的下一个到期时刻在 1 小时之后两种情形），投递滞后持续增长；补投递与持有者的发布重叠时只有一条消息 |
| 分片集成 | 1 → 2 → 3 个副本的均衡与收缩；2 个与 3 个副本时，正常退出一个，逐分片测量的停顿不超过 1 s；kill -9 一个副本后 20 s 内全部接管；3 个副本的两种情形在 2 ms 网络时延下各重复 20 轮，使各分片错开换手；接管前取消或覆盖已到期的定时器，原 `fire_id` 仍出现且只有一条；一个副本只断开 NATS、只断开 PostgreSQL、只有平台池不可用三种情形：20 s 内 16 个分片与 outbox 租约都由其他副本持有，此后 60 s 内没有换手，恢复后重新均衡；PostgreSQL 整体不可用 60 s，期间不换手，恢复后立即投递；Valkey 停止期间不让出、不影响投递；FLUSHALL 后短定时器的时延低于 1 s；租约审计成对 |
| 鉴权 | 两种登记与取消分别验证主体类型、调用方和独立权限。核对仅有旧权限、仅有新权限、未登记的拒绝计数与跨登记方隔离 |
| 服务级场景 | `test/integration/scheduler`：kill -9 循环下的 G1 核对；停用 Valkey、重启 NATS、PG 短时不可用；Valkey 保持连接但不响应时，单次调用不超过约 100 ms，含 2 秒内到期条目的 `ScheduleTimers` 在 1 s 内返回成功，投递循环改用 200 ms 扫描，到期时延 P99 < 1 s |
| e2e | 随 processor、command 的主线用例：断开后 5 秒离线、防抖内重连不离线、指令过期 |
| 压测 | `test/load`：G3、G6 的两种租户分布，防抖载荷约 300 字节；P2 总体验收中的 10 万设备重连与 kill -9 scheduler，按数据面契约 §12.7(b) 核对 OFFLINE 条数 |
| 告警规则 | 200 次调用取消 10 万条触发 `IotSchedulerInternalCallsBurst`，没有历史数据时同样触发，command 的稳态流量不触发；其余告警各一例触发与不触发 |

覆盖率门禁：biz ≥ 70%，变更行 ≥ 80%。

## 18. 发布与回滚

1. 由 `iotctl nats init` 创建 TIMERS 流，配置 `scheduler` 的 NATS 用户与 Valkey 用户。
2. 执行 `scheduler migrate`，部署至少 2 个副本，确认 16 个分片都有持有者。
3. 部署 processor、command 的定时器消费者，再放开它们的登记调用。

- **灰度**：副本无状态，按副本滚动。新旧版本同时运行时，分片由租约独占，登记由行锁串行，互不影响。
- **回滚**：回滚应用版本，不执行 down 迁移。首个版本之后的表变更按 expand / contract 进行。分片函数与分片数不得在单个版本内改变。
- **停用 scheduler**：processor 自动把防抖降级为立即离线，command 的指令由终结扫描兜底；已登记的定时器在恢复后继续投递。
- **部署清单**：compose 服务 `scheduler` 与 `scheduler-migrate`。Helm 在现有 chart 中增加 scheduler：服务与迁移清单、凭据字段（没有 KMS、分页密钥与签名私钥，有 `CACHE` 与 `DB_PLATFORM` 口令、两个调用方公钥）、网络策略的调用与依赖关系、`values` 与 schema；副本数沿用默认的 2～6，PodDisruptionBudget 沿用现有模板。`terminationGracePeriodSeconds`（现有模板为 60 s）不小于 `app.shutdown` 的摘流与停止时限之和，后者含移出名单后继续投递的 3 s。

## 19. 实现任务拆分

改动记录编号在各任务开工时取 `make next-change-id`。

```mermaid
flowchart LR
  T21["T2-1 pkg/mq 增强"] --> S1
  S1["S1 骨架、配置、迁移"] --> S2["S2 登记与取消"]
  S1 --> S3["S3 到期投递"]
  S1 --> S4["S4 分片租约与均衡"]
  S0["S0 pkg/leader 修正"] --> S4
  S2 --> S5["S5 部署与可观测"]
  S3 --> S5
  S4 --> S5
  T217["T2-17 授权基线"] --> S5
  S5 --> S6["S6 场景验证与压测"]
```

S2、S3、S4 可并行，文件互不重叠：

- 共用的领域类型、端口、事务入口、指标、GORM 模型、`TimerFired` 构造与 `wireCtx` 在 S1 中写定，`wire.go`、`components.go`、`infra.go` 只在 S1 修改。
- S1 提供三个 `register_*.go` 桩：RPC 返回 `UNIMPLEMENTED`，`ShardRunner` 只等待 ctx 取消，分片管理及它运行的 outbox relay 不启动。S2、S3、S4 各自替换一个桩并补装配集成测试。
- 各任务需要修改的共享配置与代码见附录 B。
- S3、S4 先以端口替身完成单测与集成测试。依赖索引与清理删除（S2）、真实投递（S3）的组合用例，由最后合并的一方补齐。

| 任务 | 内容 | 独占文件 | 验收 |
|---|---|---|---|
| S0 | 竞选与续约的请求不随取消中断，取消后不留下无人续约的租约 | `pkg/leader`（共享库，单独小提交） | 请求在途时取消的回归用例；使用 `pkg/leader` 的各服务测试不变 |
| S1 | 模块、`go.work` 与 archcheck 登记；`cmd`、`conf`、`server` 装配与三个桩；迁移、模型；`biz/timer.go` 的类型与分片函数、`ports.go`；鉴权；iam 权限目录的对账扫描增加 `iot.scheduler.v1`（按 iam Q9 单独小提交） | `cmd`、`conf`、`configs/scheduler.yaml`、`server`（三个桩之后移交）、`internal/data/{data,models,metrics,timer_event}.go`、`migrations`、`internal/biz/{timer,ports,errors}.go` | 迁移与 RLS 集成测试；鉴权矩阵（方法返回 `UNIMPLEMENTED`）；配置校验反例；分片函数固定向量 |
| S2 | `Decide`、`DecideCancel`；登记与取消用例、补投递、配额、应用账号仓储、近端索引、两个 RPC | `server/register_api.go`、`internal/biz/{decide,register,quota}.go`、`internal/data/{timer_repo,index}.go`、`internal/service` | G2、G7；并发与死锁用例；G6 的单机测量 |
| S3 | 投递循环、索引唤醒、平台账号仓储、发布、清理与统计 | `server/register_dispatch.go`、`internal/biz/dispatch.go`、`internal/data/{due_store,publisher}.go` | G5；投递集成测试；单分片 5000 条/秒以上 |
| S4 | 分片管理与退出流程、副本名单、租约适配、审计 | `server/register_shards.go`、`internal/biz/balance.go`、`internal/data/{members,lease,auditor}.go` | G4；分片集成测试 |
| S5 | compose、镜像、Prometheus 抓取、Helm、NATS 授权、看板、告警规则与测试、SLO、runbook | `deploy`、`docs/ops/runbooks/scheduler` | `make up` 后 16 个分片有持有者；G8 的 NATS 反例；规则测试通过；Prometheus 中有 `iot_scheduler_*` 指标 |
| S6 | 服务级场景、压测与参数校准，以约 300 字节的防抖载荷复测并回填第 12 节 | `test/integration/scheduler`、`test/load` | G1、G3、G6、G9 |

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 是否保留 Valkey 近端索引。扫描周期固定为 200 ms 时，只用 PG 也能满足 P99 < 1 s，去掉索引后只剩副本名单使用 Valkey | S6 分别测量开启与停用索引的时延与 PG 负载；停用后仍满足目标时，写新 ADR 部分取代 ADR-0040 约定 4，去掉索引 | 仓库所有者，S6 之后 |
| Q2 | 总行数超过 5000 万（百万设备规模）时单表的 autovacuum 与索引维护是否可接受 | P5 压测；不满足时按 `shard` 做 LIST 分区，唯一索引加入 `shard` 列，身份唯一性不变 | P5 |
| Q3 | 生产环境是否为 `iot_scheduler` 开启同步复制（PG-70） | 已决定：生产环境开启，否则主从切换可能丢失最近的防抖定时器。代价是提交时延增加，P5 测量并复核 G3、G6 | 仓库所有者（0123） |
| Q4 | `IotSchedulerPendingHigh`、`IotSchedulerInternalCallsBurst`、`IotSchedulerSupersededHigh` 的阈值 | 以 S6 的稳态与尖峰实测值校准 | S6 |
| Q5 | 配额是否按近似计数判定（第 6.6 节） | 已决定：采用 ADR-0044（2026-12-24 接受） | 仓库所有者 |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 主要意见 |
|---|---|---|---|
| — | — | 待评审 | — |

## 附录 A 遗留事项

| 编号 | 事项 | 承接 | 验收 |
|---|---|---|---|
| SCH-N-1 | cron 定义、时区、错过触发的处理与登记接口（第 5.6 节） | P3，rule 与 scheduler 设计修订 | 夏令时切换与停机跨越触发点的用例 |
| SCH-N-2 | 登记方增加 rule、data：白名单、公钥、`<svc>-timer` 消费者与 NATS 授权 | P3 | 先有消费者再放开登记 |
| SCH-N-3 | 租户注销时删除该租户的定时器与周期计划 | P4 已设计，见[清理与注销](p4-purge.md)第 7.3 节 | 注销后该租户在 scheduler 没有任何行，回执包含删除数 |
| SCH-N-4 | 定时器查询接口 | P3，按 rule 的需要 | 只能查询自己名下的定时器 |
| SCH-N-5 | 百万设备规模的分区与同步复制（第 20 节 Q2、Q3） | P5 | 10 倍尖峰下 G3、G6 满足 |

## 附录 B 随实现任务登记的共享配置与代码

以下内容与代码一起提交，按第 19 节的任务排列。规范、总体设计与 JetStream 容量中的对应规定已写入各自文档，不在此重复。

### B.1 S0 `pkg/leader`：竞选与续约的请求不随取消中断

**现状**：`Elector.Run` 以可取消的 ctx 调用 `kv.Create` 与续约的 `kv.Update`。请求已到服务端而应答未返回时取消，`Run` 直接返回，不删除键；这个租约没有人续约，也没有人工作，要等 TTL（15 s）过期。全部使用 `pkg/leader` 的服务在正常退出时都可能遇到。scheduler 有 3 个及以上副本时，每次换手都会取消多余的竞争，出现得更频繁：单向网络时延 2 ms 时，模拟 3 个副本换手 60 轮，20 轮出现这样的分片；按下面的修改后 60 轮都没有。

**修改**（`pkg/leader/leader.go`，S4 之前单独小提交）

- 竞选改为使用不随 `Run` 的 ctx 取消、时限为 TTL/3 的 ctx：

  ```go
  // campaign 竞选一次。请求发出后即使 ctx 取消也等到结果（时限 TTL/3）：服务端可能已写入租约，放弃等待会使它无人续约，直到过期。
  func (e *Elector) campaign(ctx context.Context) (uint64, error) {
      cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.ttl/3)
      defer cancel()
      return e.kv.Create(cctx, e.key, []byte(e.identity))
  }
  ```

- `Run` 的循环开头先检查 `ctx.Err()`，已取消时返回；竞选成功后再检查一次，已取消时按 revision 删除租约并返回，不调用 `onElected`。
- `renew` 的 ctx 改为 `context.WithTimeout(context.WithoutCancel(ctx), e.ttl/3)`，取得最新 revision 后再让出。
- 包注释与 `Run` 的注释写明：取消后最多等待 TTL/3 才返回。

**回归用例**（`pkg/leader/leader_test.go`，经带时延的代理连接 NATS）：竞选请求在途时取消、续约请求在途时取消，`Run` 返回后键都不存在，或已由其他实例取得。

### B.2 S1 模块、调用方登记与 iam 权限目录

- `go.work` 增加 `./services/scheduler`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。没有新的第三方依赖。
- `Makefile` 的 `COMPOSE_KEY_IDS` 需要 `processordev1`、`commanddev1`：由 processor 的 PR-1、command 的 C1、script 的 S1 与本服务中先开工的一方增加，两把公钥都要在 scheduler 启动前存在。
- `configs/scheduler.yaml`：

  ```yaml
  principal_token:
    keys:
      processordev1:
        service: processor
        principal_types: [service]
      commanddev1:
        service: command
        principal_types: [service]
  internal:
    callers:
      processor: ["scheduler:timer:schedule", "scheduler:timer:cancel"]
      command: ["scheduler:timer:schedule", "scheduler:timer:cancel"]
  ```

- iam 权限目录（`services/iam/internal/data/catalog/{catalog_test.go,role_templates.yaml}`，按 iam 设计 Q9 单独小提交）：
  - 空导入 `iot/scheduler/v1` 的生成代码，`catalogPackages` 追加 `iot.scheduler.v1`；增加 `TestProtoPermissionsScanScheduler`，断言内部权限码包含 `scheduler:timer:schedule` 与 `scheduler:timer:cancel`，且这两个码不在外部权限码中。
  - 内部权限码不写入 `menus.yaml` 与角色模板，「登记」就是纳入对账扫描，使它们不会被误加到菜单或模板中。
  - 按数据面契约 §11.4 递增 `catalog_version`，取合入时的最大值加 1；模板内容不变，`templateDigests` 中新版本的摘要与上一版本相同。每次递增都会使全部租户重写内置角色，因此与 [script 设计](script.md) S5 的权限码登记合并为一次提交，由先开工的一方完成，另一方核对。

### B.3 S5 部署与可观测

**本机环境文档**（`docs/ops/local-environment.md`）

- 第 5 节端口表增加一行，端口为建议值，与其他 P2 服务的取值不重复；`deploy/compose/.env.example` 增加 `IOT_SCHEDULER_GRPC_PORT=19006`、`IOT_SCHEDULER_ADMIN_PORT=19106`：

  | 服务 | 宿主端口（默认） | 变量 | 容器端口 | 绑定 | 用途 |
  |---|---|---|---|---|---|
  | scheduler | 19006 / 19106 | `IOT_SCHEDULER_GRPC_PORT` / `IOT_SCHEDULER_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 内部 gRPC（processor、command 调用，供 e2e 使用）/ 管理端口（`/metrics`、`/readyz`）；没有业务 HTTP 端口 |

- 第 6 节增加 scheduler 的凭据小节：`scheduler_app`、`scheduler_platform`、`scheduler_migrator` 三个 PostgreSQL 账号，NATS 用户 `scheduler`，Valkey 用户 `scheduler`，调用方公钥 `processordev1.pub`、`commanddev1.pub`。scheduler 不调用其他服务，没有签名私钥。

**compose、NATS 与 Makefile**

- `deploy/compose/docker-compose.yaml`：一次性服务 `scheduler-migrate` 与服务 `scheduler`，`read_only`、`cap_drop: [ALL]`、`no-new-privileges`，`mem_limit: 512m`；依赖 postgres、nats-init、valkey。验收与压测时运行 2 个副本，此时 gRPC 与管理端口都不映射到固定宿主端口，经 compose 网络访问。
- `Makefile`：`DEMO_IMAGES` 增加 `scheduler`；`COMPOSE_SECRET_VARS` 增加 `valkey_scheduler_password=IOT_VALKEY_SCHEDULER_PASSWORD`（变量已有）与 `nats_scheduler_password=IOT_NATS_SCHEDULER_PASSWORD`（变量由 T2-17 提供）；`make up` 的初始化服务注释补 `scheduler-migrate`。
- `deploy/nats/nats-server.conf`：`SCHEDULER_PERMISSIONS` 按第 10 节展开 17 个租约键。
- `make smoke` 增加反例：scheduler 不能发布 `iot.evt.0.status.online`，processor 不能发布 `timer.processor.debounce`。

**Prometheus**：`deploy/observability/prometheus/prometheus.yaml` 在 `device` 任务之后增加：

```yaml
  - job_name: scheduler
    scrape_protocols: [OpenMetricsText1.0.0, OpenMetricsText0.0.1, PrometheusText0.0.4]
    dns_sd_configs:
      - names: [scheduler]
        type: A
        port: 9090
        refresh_interval: 15s
    relabel_configs:
      - source_labels: [__meta_dns_name]
        target_label: service
```

同批提交 `scheduler.rules.yaml` 及规则测试、`deploy/observability/slo/scheduler.yaml` 与看板 `iot-scheduler.json`。

**Alertmanager**：`deploy/observability/alertmanager/alertmanager.yaml` 的 `inhibit_rules` 增加：

```yaml
  # 分片无持有者或投递停顿时，到期时延必然升高，以原因告警为主
  - source_matchers: ['alertname=~"IotSchedulerShardUnowned|IotSchedulerDispatchStalled"']
    target_matchers: ['alertname="IotSchedulerFireDelayHigh"']
    equal: [env, cluster]
```

**Helm**（`deploy/helm/starling`）：服务清单目前固定为 P1 的五个服务，凭据字段按服务名分支，需要逐处增加 scheduler：

| 文件 | 修改 |
|---|---|
| `templates/_helpers.tpl`（`starling.fields`） | serve 角色单独给出字段：`APP__DEV_SECRET_SHA256`、`NATS__PASSWORD`、`DB__PASSWORD`、`DB_PLATFORM__PASSWORD`、`CACHE__PASSWORD`，以及 processor、command 的 `PRINCIPAL_TOKEN__KEYS__<KID>__PUBLIC_KEY`；没有 `KMS__TRANSIT__TOKEN`、`PAGINATION__KEY` 与 `SERVICE_TOKEN` 私钥。migrate 角色沿用现有字段 |
| `templates/services.yaml`、`migrate.yaml`、`external-secrets.yaml` | 服务清单增加 `scheduler`；端口只有 gRPC 与管理端口 |
| `templates/network.yaml` | `$calls` 增加 `scheduler`（不调用其他服务）；processor、command 的条目由各自的任务加入并包含 `scheduler`；`$deps` 增加 `scheduler`：`pool`、`valkey` |
| `values.yaml`、`values.schema.json` | `keyIDs.processor`、`keyIDs.command`（与 processor 的 PR-7、command 的 C8 共用，先开工的一方增加）；`image.digests.scheduler` |
| `README.md`、`test/helm` | 服务表与迁移、服务数量的说明；测试中的服务清单与配置样例 |

**iotctl**：`IotSchedulerOutboxQuarantined` 的处置需要 `iotctl outbox requeue` 支持 scheduler。服务名白名单、参数说明与手册的修改位置见 [command 设计](command.md)附录 C.9，由先开工的一方一次加入全部 P2 服务，或逐个追加。
