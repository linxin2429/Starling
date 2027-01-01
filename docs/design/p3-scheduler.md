# P3 持久等待、日历调度与到期对账

| 项目 | 内容 |
|---|---|
| 服务与阶段 | `services/scheduler`，P3 增量，沿用单个部署单元 |
| 负责人及评审 | 调度与数据面维护团队，待架构组与 rule、alarm、data 维护者评审 |
| 日期与状态 | 2026-12-27，待评审。调度器已实现并完成模块级功能验证，尚未开展压测 |
| 设计依据 | [总体设计](../architecture/platform-design.md) §5、§6、§10，[P2 共享契约](data-plane.md) §8.2，[scheduler](scheduler.md) §5.6、附录 A，[P3 总览](p3.md) |
| 决策与记录 | [ADR-0040](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0044](../adr/0044-scheduler-timer-quota-approximation.md)、[ADR-0051](../adr/0051-p3-scheduling-and-analytics.md)、[0239](../0239-p3-detailed-design.md)、[0244](../0244-p3-contracts.md)、[0246](../0246-p3-scheduler.md) |

## 1. 背景与交付边界

冷柜超温持续五分钟后要复核样本是否连续。告警升级前要知道实例是否已确认。降采样错过三个整点后要知道哪些窗口需要补算。这些业务用同一条到期通道，但分别依赖**业务代次**、**计划时刻**与**已发布的证据**。scheduler 决定何时唤醒，登记方决定唤醒后能做什么。

| 目标 | P3 可验收的结果 |
|---|---|
| SCH-N-1 | 支持显式时区的分钟级 cron，跨夏令时、跨月、宕机和后补登记均有确定结果。一次已决定的触发在换主和重试中沿用一个 ID |
| SCH-N-2 | 增加 rule、data，另纳入 alarm。越权登记、查询、取消和跨服务拉取均失败，原 processor、command 契约不变 |
| SCH-N-4 | 只读自己名下某个键的当前状态，能区分尚未发布、已发布、策略跳过和超出对账保留期。查询不返回业务载荷 |
| [规则调研](rulego-research.md) R3、R4、R6、R7 与 R9 的缺报部分 | 支持持续触发和恢复、探头静默、防抖及延迟动作。试跑调用真实 scheduler 次数为 0。过期取消、迟到重投、双副本竞争不产生第二次业务副作用 |

P3 不提供北向调度 API、跨租户任务列表、任意脚本或 SQL 调度、逐次无限补跑、通用事件序列和动作效果确认。服务自己的重试、清理、扫描由本服务持久任务或选主循环执行。租户注销清理 SCH-N-3 随 P4 实现，见[清理与注销](p4-purge.md)第 7.3 节，期间停用由登记方阻止执行。P4 影子、Jobs 和网关拓扑、P7 资产与围栏、P8 边缘不提前获得登记权限。百万设备下的物理重分区和同步复制性能复核仍属 P5 的 SCH-N-5。

### 1.1 核对过的基线

- 主线 `58fc39f` 已有 [内部定时器协议](../../api/proto/iot/scheduler/v1/internal_service.proto) 和 [TimerFired](../../api/proto/iot/event/v1/timer.proto)，与 `feat/p2@72160c3` 的这两份协议一致。P3 实施基线为已合入 P2 的 `4f507cd`，保留 `services/scheduler/` 的旧迁移、服务入口与一次性定时器回归。
- P2 的 `internal/biz/{timer,decide,register,quota}.go` 保留每键最高版本，`internal/data/due.go` 以平台连接池按 `(shard,fire_at,id)` 扫描，按行 ID 与 `fire_id` 标记。投递与补投递共用 `internal/data/timer_event.go`。已有 `timer` 迁移与应用、平台角色分权。保留到期扫描的索引计划回归，避免积压时每页重扫全部未结束行。
- `20261224161001_create_timer.sql` 的 `timer.payload` 为非空 `bytea`。正常到期时 `due.go` 的 `markSQL` 只更新状态、结束时间和审计列，原载荷仍可读。但 P2 的 `DecideCancel` 允许对已结束行抬高版本，`Registrar.apply` 此时清空载荷、沿用旧 ID，且仅对待发状态改为已取消。已发 7 后取消至 8 可能留下版本 8、状态 `fired` 与第 7 代的 ID。第 3.3、6.3 节约束新调用方的写入及读取，避免把这类行当作第 8 代已发布的证据。
- P2 的 `conf/conf.go`、`server/register_api.go` 只接受登记与取消两种权限，方法及拒绝计数显式列举。仅修改 YAML 无法开通新调用。P2 运行中就绪检查只依赖应用库，冷启动仍需连接 NATS、核验 TIMERS、AUDIT 与租约桶。P2 的分片数、发布预算和流配置见第 8、10 节。
- P2 §5.6 曾设想把每次 cron 的下一次触发写成普通 `timer`。现有持有者读到过期行就会发出，无法先按当前时间合并错过的周期，旧副本也不认识 cron 修订。P3 在同库单独保存每键一个下一时刻和至多一条待发快照，沿用分片、租约、批量发布器与 TIMERS。P2 的扫描 SQL、版本判定及已有行均无需改写。

## 2. 架构与提交点

各服务在自己的租户事务中保存业务状态、等待或计划与登记意图。后台登记者按原计划调度，业务消息的确认不等待跨服务 RPC。持续时长和周期触发的权威状态分开存放。

```mermaid
flowchart LR
  subgraph owners["登记方，各自独立的 PostgreSQL"]
    R["rule<br/>等待、延迟、周期触发"]
    A["alarm<br/>升级、风暴汇总"]
    D["data<br/>降采样批次"]
  end
  subgraph sch["scheduler，所有副本同构"]
    direction TB
    S["service<br/>InternalService"]
    B["biz<br/>版本、日历、配额、分片调度"]
    T["data<br/>仓储、租约、发布器"]
    S --> B
    T --> B
  end
  subgraph infra["调度存储与消息"]
    PG[("iot_scheduler<br/>timer、cron 定义、游标和流水")]
    V[("Valkey<br/>近端索引、副本名单")]
    K[["NATS KV<br/>16 个分片与 outbox 租约"]]
    M[["TIMERS<br/>timer.owner.kind"]]
    U[["AUDIT"]]
  end
  R -->|"gRPC"| S
  A -->|"gRPC"| S
  D -->|"gRPC"| S
  T --> PG
  T --> V
  T --> K
  T -->|"TimerFired"| M
  T -.->|"审计 outbox"| U
  M -.->|"rule-timer"| R
  M -.->|"alarm-timer"| A
  M -.->|"data-timer"| D
```

| 可观察的事实 | 提交点 | 还不能推断的结论 |
|---|---|---|
| 业务等待已接收 | 登记方 PG 写入业务状态与意图后 ack 原消息 | scheduler 是否已收到 |
| 已登记 | scheduler 的租户事务提交，RPC 返回有效结果或后续查询证实 | 到期消息是否已发出 |
| 已决定 cron 触发 | 游标保存不可变待发快照，分配 `occurrence_id` 和序号 | 外部是否见过消息。崩溃后可能处于已经发出但尚未记账的状态 |
| 已发布 | 收到 JetStream PubAck 并提交定时器终态或 cron 的 `PUBLISHED` 流水 | 登记方是否已处理、命令是否已执行 |
| 已处理 | 登记方业务条件更新、去重、任务或动作意图同事务提交 | 下游结果由各服务独立追踪 |

## 3. 一次性等待与持续时长

### 3.1 身份和业务时钟

身份为 `(owner,tenant_id,kind,key)`。同一个租户、同一键可以有不同种类。P3 新调用方只用正数 `int64 version`，在本地事务内递增，内容变化必须换代。取消必带 `max_version`，重建对象使用新的 UUIDv7。scheduler 的 `fire_id` 标识一次有效登记，业务防重按身份和代次进行。

| subject | key 与 version | 计划时刻及复核责任 |
|---|---|---|
| `timer.rule.wait` | `rule_wait.id` 与 `generation` | 每个状态键一个等待，覆盖最早待结算观测、持续、恢复、缺报、防抖或窗口收尾。复核规则和绑定版本、节点、对象、证据、代次、逻辑截止与允许迟到时间 |
| `timer.rule.delay` | `rule_wait.id` 与 `generation` | 分支已持久化后的唤醒时刻。按执行、分支及节点恢复，重新检查停用、授权、动作时限 |
| `timer.alarm.escalation` | 实例 UUID 与升级代，首代 1 | 每个待升级阶段一个到期。确认、关闭或重排后失效，重排不能重用旧代 |
| `timer.alarm.storm` | 汇总桶 UUID 与代次 1 | 到桶结束时复核是否已封口或已产生摘要，同桶最多一份 |

一次性定时器的 `fire_time`、登记时间均为 UTC，写 PG、比较和重试前截到微秒。scheduler 硬上限为当前时刻加 7 天 1 小时，过去的时刻立即投递。P3 业务等待最长 7 天。rule 的逻辑时刻使用 UTC 毫秒值，唤醒再加迟到容忍 `L`（0～60 秒，默认 5 秒），剩余至少 59 分钟吸收时钟偏差。延迟动作与其后续步骤共享最初 24 小时的执行期限。时长均按经过的秒数计算，不按本地日历加天。alarm 逐级只登记下一次到期。超限配置在业务发布时拒绝。

### 3.2 持续、恢复、安静期和缺报

1. [规则运行时](rule-runtime.md) 决定有效采样、顺序与窗口。rule 保存起点 `t0` 与业务截止 `t0+duration`。同一状态键的下一结算时刻 `D` 取未结算观测和业务截止的最小值。只为它登记 `fire_time=D+L`，复核逻辑窗口仍截止到 `D`。首次成立记起点，后续有效样本可改变最早唤醒并升代，但不重置持续起点。中断则废止当前代并发出取消意图。恢复等待使用独立起点和代次。
2. 安静期防抖在每次有效变化时从最后一次变化重新计算，更新等待代次和到期时刻。探头缺报以对象加入或激活时刻加 `first_grace` 为首报截止，续报从对应测点最后一次有效接收的 `receive_time` 开始计时，按设备、测点分别重置。网关存活、其他测点上报、历史补传及模拟消息不能续期。设备时间与接收时间不混用。
3. 到期先在登记方按同一对象串行复核，检查计划截止、等待代、证据完整性、样本最大间隔与输入处理进度。必要数据尚在队列、依赖不可用或窗口不能闭合时持久化待复核或重排更高代，禁止用处理时间推断持续成立。配置切换、停用和恢复都要在产生业务意图前再次校验。没有合格证据时不触发，也不伪造恢复。试跑使用虚拟时钟与内存等待。

**冷柜验收向量**取演示 `L=0`、触发阈值 8 ℃、恢复阈值 5 ℃、允许相邻样本间隔 90 秒。10:00 首次测到 9 ℃，目标 10:05。10:01 测到 4 ℃ 中断，10:03 再次测到 9 ℃ 后每分钟保持，10:05 旧到期即便被补投递也无效，10:08 只产生一次触发意图。10:09 和 10:10 均测到 4 ℃ 后只产生一次恢复意图。另测中间静默超过 90 秒及另一探头一直上报，原持续证据失效，单独复核缺报。业务阈值比较与同刻样本顺序按运行时，scheduler 不解析测量值。

### 3.3 到期与撤销并发

一次性状态沿用 P2 版本判定。带版本的取消可以先于首次登记。对 rule、alarm，凡 `DecideCancel` 返回 `Write=true`，`Registrar.apply` 都把当前水位写为 `canceled` 并清空载荷，包括抬高已发版本。未写入的取消不改原行。processor、command 保持 P2 行为。登记方随意图保存原载荷字节及其摘要。若消息先于登记回包，先落待核实记录，等回包或按第 7.2 节核验。

```mermaid
stateDiagram-v2
  [*] --> Pending: 首次登记并获配额
  [*] --> Canceled: 取消先到并写最高版本
  Pending --> Pending: 同代同内容重试或有效替换
  Pending --> Fired: PubAck 后按行 ID 与 fire_id 标记
  Pending --> Canceled: 取消覆盖当前代
  Fired --> Canceled: 更高取消水位写入
  Fired --> Pending: 新版本并获配额
  Canceled --> Pending: 新版本并获配额
  Fired --> [*]: 保留满 24 小时后清理
  Canceled --> [*]: 保留满 24 小时后清理
```

| 场景 | scheduler 行为 | 登记方行为 |
|---|---|---|
| 同代重试 | 未到期返回 `UNCHANGED` 并复用 `fire_id`，已到期或已结束返回 `SUPERSEDED` | 收到 `SUPERSEDED` 后用 `GetTimer` 核实，可能仍是等待标记的 `PENDING`，不能当作已执行 |
| 同代改内容 | 不生效，仍按首次登记的时刻和载荷触发，返回值同上（[ADR-0083](../adr/0083-timer-first-content.md)） | P3 本地把计划时刻和载荷固化在意图中，重试重用原字节。检测到冲突先隔离，修正时升代 |
| 先取消 7，再登记 7，随后登记 8 并重放取消 7 | 依次 `NOT_FOUND` 并写版本 7、`SUPERSEDED`、`REPLACED`、`KEPT_NEWER` | 只允许等待 8 胜出。带版本取消即使未找到活动行也视为水位已写入 |
| 已发 7，再取消至 8 | 返回 `NOT_FOUND` 和版本 8，`GetTimer` 只返回取消水位与结束时间。仅取消至 7 则不改已发记录 | 以本地撤销状态阻断第 7 代，隔离与水位 8 冲突的活动意图 |
| 到期未标记时被取消或高代覆盖 | 在更新旧行的事务内写原 `fire_id` 的补投递 outbox。直接投递也可能已在途 | 按当前业务状态判定旧代无效，记录原因后 ack。取消成功不保证消息消失 |
| 结束记录清理后迟到登记 | 24 小时后旧代可能被当成新键 | 后台发送前重读本地最新意图，已废止的意图禁止再发。消费时无有效等待就不执行，业务终态与去重证据至少保留 30 天 |

一次性等待按登记方事务与消息确认划分重试范围。

```mermaid
sequenceDiagram
  autonumber
  participant B as rule 或 alarm
  participant P as 登记方 PG
  participant S as scheduler
  participant M as TIMERS
  B->>P: 提交等待代次、截止与登记意图
  Note over B,P: 成功后才确认原始输入
  B->>S: 后台 ScheduleTimers
  S-->>B: 已提交的逐条结果或传输失败
  alt 调用结果未知
    B->>P: 保留意图，重读当前代后重试
  else 已注册
    B->>P: 按同一代回填 fire_id
  end
  opt 条件中断
    B->>P: 先撤销本地等待并提交取消意图
    B->>S: 后台 CancelTimers 带 max_version
  end
  S->>M: 直接投递或补投递原 fire_id
  M->>B: TimerFired 可能早于登记回包
  B->>P: 锁等待，校验当前代及证据，提交处理结果或待复核任务
  B-->>M: 提交成功后 ack
```

## 4. cron 的日历与补跑

### 4.1 表达式和时区

调度器、规则校验和试跑共用新增的 `pkg/cronexpr`。它只接收显式起点、时区数据版本和时间边界，不读系统当前时间、系统时区、数据库或网络。装配层注入只读时区目录。登记方通过 `pkg/clock` 给出原业务修订启用时刻 `start_time`，首次登记与重试都取从该时刻起**含起点**的第一个匹配时刻，后继严格大于已决定的计划时刻。投递延迟不会造成周期漂移。

| 项目 | 固定约束 |
|---|---|
| 语法 | ASCII，最长 128 字节，恰好五段，用单个空格分隔。分钟 0～59、小时 0～23、日 1～31、月 1～12、周 0～6（周日为 0）。秒恒为 0 |
| 每段 | 单个 `*` 或 `*/n`，或由逗号分隔的整数、闭区间 `a-b`、步长区间 `a-b/n`。步长从该区间起点算，范围 1～字段完整宽度。拒绝反向、越界、空项、符号和重叠项。日与周至少一段是字面 `*`，各段按逻辑与匹配 |
| 不接受 | 秒或年列、宏、名称、`?`、`L`、`W`、`#`、嵌入时区、命令、环境变量。无效日期永远不顺延。如 `0 2 31 4 *` 登记失败，`0 2 29 2 *` 仅闰年触发 |
| 时区 | `time_zone` 必填，值为 `UTC` 或构建清单中大小写完全匹配的 IANA 地区名，最长 64 字节。拒绝空值、`Local`、缩写、裸偏移、文件路径或穿越片段。只查清单，不拼接请求路径 |
| 上界 | 单次正向或反向搜索最多跨 8 个公历年再加 2 日，覆盖跨非闰世纪的闰日。按月、日、时、分的位集合跳转，检查时间戳合法范围和循环预算。首次找不到有效时刻返回 `INVALID_ARGUMENT`，已有定义遇异常按第 5 节阻塞并告警 |

[IANA 时区数据库](https://www.iana.org/time-zones)会随地区规则改变。[Go 的 time.Date](https://pkg.go.dev/time#Date) 对夏令时切换形成的二义性不保证选择哪一侧。发布包因此携带固定版本及摘要的 TZif 数据与清单，用 [LoadLocationFromTZData](https://pkg.go.dev/time#LoadLocationFromTZData) 加载，显式记录 `tzdb_version`。只依赖 Go 标准库，不引入 cron 执行框架。当前 [内嵌清单](../../pkg/cronexpr/README.md) 取自 Go 1.27.5 随附的 IANA 2026c，启动时校验原始档案摘要。UTC 单独识别，其余地区必须指定 `2026c`。

**解析一个本地候选分钟**时，先按公历验证年月日，再将这些分量按 UTC 编为临时值 `w`。使用 [ZoneBounds](https://pkg.go.dev/time#Time.ZoneBounds) 遍历 `w` 前后各 24 小时内的恒定偏移区间，对每个不同偏移 `o` 验证 `u=w-o` 在该区间内并能精确回转到原本地分量。首尾无界及区间跳转不前进要显式处理。构建时校验清单内偏移绝对值小于 24 小时。候选为零则跳过，有多个取最早 UTC。**先去重再与搜索下界比较**，在第二段重复时间内启动不会选到第二次。按 UTC 区间求前驱、后继时同样验证该分钟是首个映射。跳过不存在的本地分钟不构成漏投。

| 计划与本地日期 | 预期 UTC 结果 |
|---|---|
| `30 2 * * *`，America/New_York，2026-03-08 | 当日 02:30 不存在，下一次为 03-09 06:30Z |
| `30 1 * * *`，America/New_York，2026-11-01 | 只选 05:30Z，不选 06:30Z。05:45Z 才生效则从次日开始 |
| `45 1 * * *`，Australia/Lord_Howe，2026-04-05 | 只选 04-04 14:45Z，跳过 15:15Z，覆盖半小时回拨 |
| `0 12 * * *`，Pacific/Apia，2011-12-30 | 整个本地日期不存在，不产生触发或补跑 |
| `0 0 * * *`，Asia/Kathmandu，2026-12-27 | 12-26 18:15Z，覆盖非整点偏移 |

升级时先在全体副本放入新旧数据，再切换新增定义使用的版本。旧定义继续用原版本。登记方比较未来一年计划差异，受影响的配置依原权限和审计重新发布高修订，禁止就地修改已生成的待发快照。历史触发按保存的 UTC、偏移和版本解释。确认无活动定义、待发重试和需要复现的留存配置引用旧版本后才移除对应数据。

### 4.2 调度策略与缺口表示

`kind=cron` 为内部保留种类。每个定义属于 `(owner,tenant_id,key)`，键在重启、同定义改版和停用期间保持。rule 用 `rule_cron.id`，同一绑定有多个触发器时各分配一个。data 用 `rollup_schedule.id`，每个启用降采样的租户一个 UTC 小时计划，以规范 UUID 的 16 字节做 FNV-1a 32 位散列，分钟固定为 `5 + hash(tenant_id) % 50`，由 [data](p3-data.md) 计算后持久化，产品分页与窗口由 data 决定。

分片在批量锁定定义和游标的 SQL 中取一次主库 UTC 时刻 `C`。结果到达时若本机与样本相差超过 1 秒，回滚本批，保留原来待发和游标。即使本机稍快，仍按主库样本判断是否到期。令 `A=next_at` 为最早尚未决定的有效时刻。若 `A>C` 就不操作，否则从 `C` 反向找最后一个匹配时刻 `B`。按下表最多选一个待发点，游标更新为严格晚于 `C` 的下一个匹配时刻。一次长停顿仍只需查首尾，无需从 `A` 开始逐分钟枚举。

| `misfire_policy` | 登记方选择 | 选中条件 | 未选择的匹配时刻 |
|---|---|---|---|
| `SKIP` | 普通规则和交互动作默认值 | `0 ≤ C-B < 60s`，仅发最近一个未满一分钟的时刻 | 记录 `GAP`，原因 `SKIPPED` |
| `LATEST` | 周期聚合和降采样，data 只允许此值 | `0 ≤ C-B ≤ 24h`，仅发最新一次 | 选中时此前部分记 `COALESCED`，未选中记 `EXPIRED` |

策略由业务侧填入，协议中的未指定和未知值直接拒绝。一次决定产生零或一条 `GAP` 和零或一条可投递发生记录。选中 `B` 时，若 `A<B`，缺口覆盖 `[A,B)`。没有选中时覆盖 `[A,B+1µs)`。只表示该修订在此区间内的有效计划点，不把间隔中的每个时刻均视为丢失。保存左右边界、原因、修订及原时区版本，无匹配则不记空区间。缺口不伪造 `TimerFired`。

例如 UTC 每小时第 5 分钟，已有下一时刻 09:05，12:11 恢复。取 `SKIP` 时 09:05 至 12:05 全部记为一段缺口。取 `LATEST` 时缺口为 `[09:05,12:05)`，只发布 12:05。两者下一次都是 13:05。若 09:05 在宕机前已经形成待发快照，恢复后必须先按原 ID 重试它，从 10:05 起再做上述决定。此时消息可能晚于策略时限，执行前还需业务过期检查。

## 5. 定义修订与发布竞争

### 5.1 版本独立于触发序号

`revision` 是登记方持久化的定义修订。每次启用、换表达式、换绑定或切换时区数据都增大修订，不复用已停用的修订。每个键另有只增不减的流水号 `seq`，从 1 开始，按**记录**分配，一条压缩缺口也占一个号。两者均为有符号正 64 位整数，禁止溢出回绕。达到上限时拒绝继续分配，告警后在登记方先关闭旧键，再创建新键。

定义和待发快照可以独立变化。定义当前停用时仍可能有一个已决定的旧修订待发。

```mermaid
stateDiagram-v2
  [*] --> Active: 首次有效 UpsertCron
  [*] --> Disabled: DisableCron 先到
  Active --> Active: 更高修订覆盖
  Active --> Disabled: max_revision 覆盖当前修订
  Active --> Blocked: 既有定义无法求后继
  Blocked --> Disabled: 有效停用
  Blocked --> Active: 更高可用修订
  Disabled --> Disabled: 提高或维持停用水位
  Disabled --> Active: 严格更高修订并获得配额
```

| 请求及锁内条件 | 结果与更新 |
|---|---|
| Upsert，未登记或修订更高 | `CREATED` 或 `REPLACED`。从新 `start_time` 计算首个匹配时刻，原修订已有待发快照保留 |
| Upsert，修订低于当前，或等于停用水位 | `SUPERSEDED`，返回最新水位，不创建新触发 |
| Upsert，同一活动或阻塞修订 | 同一表达式、时区、时区数据版本、策略、起点及载荷字节返回 `UNCHANGED`，不重置游标。内容不同返回 `ABORTED / CRON_REVISION_CONFLICT` |
| Disable，存在更高修订 | `KEPT_NEWER`，不更改较新定义 |
| Disable，未登记或 `max_revision ≥ current_revision` | 写入或提高停用墓碑，返回 `DISABLED`，墓碑未改变时 `UNCHANGED`。取消后清除活动载荷和下一时刻，保留键、最高修订、序号和待发快照 |
| 配额不足 | `RESOURCE_EXHAUSTED / QUOTA_EXCEEDED`，旧定义与游标不变。重试前核实自己的意图仍是最新 |

墓碑在 P3 常驻，拒绝停用早于首次登记、重投超出 24 小时等场景下的旧版本复活。对不存在的键也须保存停用水位。停用不检查新增配额。已阻塞定义仍持有配额，`GetCron` 返回故障码，临时存储或依赖错误由重试处理，不写入确定性阻塞状态。

### 5.2 换版与停用的界线

- 登记方按键串行提交新修订或停用，记录启用时刻与旧版截止，先撤销本地执行资格再发送变更。新修订的 `start_time` 为本地实际生效时刻，必须严格晚于该键前一启用时刻，禁止人为回填以触发历史动作。预定未来生效的替换由登记方到生效点再提交。在同一时刻跨修订时，旧区间右开、新区间左闭。已有启用记录的停用墓碑仍保留最近启用时刻。高修订的起点小于或等于该时刻时按修订冲突拒绝。
- scheduler 在同一租户事务内锁定定义和游标，再决定先后。已决定的旧快照继续发布。尚未决定的旧时刻若已经到期，将 `[旧 next_at,锁内现在+1µs)` 记为一条 `GAP`，原因 `REPLACED` 或 `DISABLED`，不再生成旧触发。新修订单独从其生效时刻求解，故迟到切换时不同修订的时间范围可能相交。登记方按有效区间和当前授权复核。
- 登记方更新状态与提交动作意图必须竞争同一行或相同版本条件。停用先提交，旧触发只记录失效。动作先提交，未派发部分在派发前再验停用和有效期，已发出的请求按原动作 ID 核对，不承诺撤回。重放不会重新启用定义。
- 未生效的旧 RPC 返回晚于新 RPC，只能用本地意图版本条件更新对应行。停用 7 先于登记 7，返回停用墓碑和 `SUPERSEDED`。登记 8 成功后重复停用 7，得到 `KEPT_NEWER`。调用结果未知时先读当前状态，再按原参数和请求 ID 重试。

### 5.3 先决定，再发布，最后确认

每键至多一个待发快照。所有待发内容都保存在不按时间淘汰的游标行中，按月清理的流水只含终态。这样即使消息总线长时间不可用也能逐键恢复。

```mermaid
stateDiagram-v2
  [*] --> Gap: 策略跳过或定义关闭
  [*] --> Pending: 选中计划点且事务提交
  Pending --> Pending: 发布失败或确认未知，同 ID 重发
  Pending --> Published: PubAck 后条件更新与写流水同事务
  Gap --> [*]: 月分区过保留期
  Published --> [*]: 月分区过保留期
```

从分片读取到消费者确认，中间没有持锁调用 NATS 的步骤。

```mermaid
sequenceDiagram
  autonumber
  participant W as 分片持有者
  participant P as scheduler PG
  participant J as TIMERS
  participant O as 登记方
  W->>P: 平台池按分片读取到期候选 ID 和租户
  W->>P: 租户事务锁定定义、游标并重查时间和修订
  alt 已有待发快照
    P-->>W: 原 ID、序号、修订、载荷和计划时刻
  else 有应决定的时刻
    W->>P: 提交缺口、可选待发快照、下一时刻及序号
  end
  opt 有待发快照并且仍持有租约
    W->>J: 以 fire_id 发布
    J->>O: 到期可能早于发布方记账
    O->>O: 持久化待核对项
    O-->>J: 提交后 ack
    alt 收到 PubAck
      J-->>W: 已接收或命中去重
      W->>P: 按待发 ID 与序号写 PUBLISHED 并清待发
    else 未确认
      W->>P: 按同一待发 ID 更新重试时间，保留快照
    end
  end
  O->>W: 后台查询已发布流水与缺口，任意副本受理
  W-->>O: 同一键的已定案前缀
```

1. 仅在没有待发快照时决定新时刻。同事务先为缺口分配序号并追加流水，再为选中的点分配下一个序号与 `pkg/idgen` UUIDv7。保存原修订、原登记时刻、计划 UTC、当地分钟与偏移、时区数据版本、载荷和可选追踪上下文。提交前故障全部回滚，未提交的 ID 禁止发布。
2. `last_seq` 为已分配的最大序号，`settled_seq` 为可连续查询的最大序号。无待发时两者相等，有待发时后者为 `pending_seq-1`。例如 41 已发布，42 待发，换版使 43 成为一条缺口，此时只公开至 41。42 确认后直接公开至 43。流水不依赖提交时间或 UUID 的自然顺序。
3. 每次发布前复核分片租约。收到 PubAck 后在租户事务内以 `(tenant_id,schedule_id,pending_id,pending_seq)` 匹配游标，胜出者追加 `PUBLISHED`，清空待发、更新可见序号和下一次扫描时间。新修订在此之前已安装时不得覆盖它的 `next_at`。已失去租约、标记失败或进程退出，由后继从同一快照重发。迟到的成功或失败回执若已不匹配则不写任何内容。
4. 计划时间已过但登记晚到、扫描停顿、待发重试是不同的延迟。前两者按第 4 节合并，重试只能重发已决定的内容。待发未确认时不继续堆积逐周期的消息，确认后从已保存的 `next_at` 重新合并。节点时钟回拨时不回退下一时刻或序号，严重偏差按第 11 节隔离。

## 6. 内部 API 与权限

### 6.1 方法和输入

扩展 `iot.scheduler.v1.InternalService`，方法仍无 HTTP 映射，设置 `internal: true` 和明确的 `PRINCIPAL_TYPE_SERVICE`，由 `internal.callers` 逐方法授权。检查签发公钥绑定、主体 `ID=IssuedBy`，从签发者取 `owner`，不接受请求指定。服务令牌不带租户，调用方从原已认证主体、已校验消息或对应租户意图取得非空规范 UUID，按 PG-24 进入租户事务，SQL 额外约束租户与 owner。跨 owner 查不到同键资源。

| RPC | 权限码 | 允许的服务名 | 输入与结果 |
|---|---|---|---|
| `ScheduleTimers` | `scheduler:timer:schedule` | processor、command、rule、alarm | P2 的 `TimerSpec`，1～500 项，响应逐条与输入同序。新增 rule 只允许 wait、delay，alarm 只允许 escalation、storm |
| `CancelTimers` | `scheduler:timer:cancel` | 同上 | P2 的 `TimerRef`，1～500 项，保留 P2 未带版本上限的行为。rule、alarm 调用必须显式带正数上限 |
| `GetTimer` | `scheduler:timer:read` | rule、alarm | `tenant_id,kind,key`。只查本服务上述一次性种类，返回最高版本、状态、可用的 ID、时间与 `payload_digest` |
| `UpsertCron` | `scheduler:cron:upsert` | rule、data | `tenant_id,key,revision,expression,time_zone,tzdb_version,misfire_policy,start_time,payload,request_id`，单条完整替换，返回 `outcome,current_revision,active,next_fire_time` |
| `DisableCron` | `scheduler:cron:disable` | rule、data | `tenant_id,key,max_revision,request_id`，条件停用，返回 `outcome,current_revision,active` |
| `GetCron` | `scheduler:cron:read` | rule、data | `tenant_id,key`，查询当前定义、修订、下一时刻及待发与已决进度 |
| `ListCronOccurrences` | `scheduler:cron:read` | rule、data | `tenant_id,key,after_seq,page_size,page_token`，按该键跨修订的流水号升序读取已定案记录 |

- 协议文件位于 `api/proto/iot/scheduler/v1/`，新增请求、响应与状态枚举均要写中文注释、字段行为及 protovalidate 规则，枚举零值 `UNSPECIFIED` 只作占位。身份键保持 P2 的 `[A-Za-z0-9_.:-]{1,128}`，P3 使用小写 UUIDv7 标准字符串。业务 RPC 不接受系统巡检种类或保留键。载荷均为可选 `bytes`，最多 4096 字节，只带不透明引用，重试沿用源字节，不含联系方式、密钥、命令参数和脚本。除载荷、UTC 专用的版本省略条件与协议标为可选的 `request_id` 外，cron 写入字段必填。
- `revision`、`max_revision` 为正数，时间用 `Timestamp`，显式校验有效范围和微秒精度。日历与业务限制在分配配额前检查。非 UTC 定义须传预览时已固定的 `tzdb_version`，最多 32 字节，必须在已部署的只读清单内。UTC 可留空，统一存为 `UTC`。同修订重试沿用该值，不用新目录重算旧游标。
- 调用方总预算建议一次性批量和查询 1 秒，cron 读写 2 秒。遵循 `pkg/grpcx` 对 `UNAVAILABLE` 在预算内最多 3 次尝试的规则。后台对超时或暂时性错误按租户退避并加抖动，首次 1 秒，上限由调用方设定且不超过 5 分钟，data 上限 1 分钟。连续 5 分钟未登记成功则告警，保留当前意图供对账。

### 6.2 写入幂等和错误

一次性两个批量方法沿用 [API-80](../standards/api-design.md) 的受控例外。格式错误整批拒绝，`field.timers[i].…` 标出问题。合法请求按租户分组，在各自事务内按输入顺序折叠，某组失败可能已有其他组提交，可安全重试。超限条目独立返回 `QUOTA_EXCEEDED`，其他租户继续。只对仍有效的登记和取消意图重试。

cron 变更按 API-80、81、83 携带持久化 UUIDv4 `request_id`，标注 `OPTIONAL` 与 `field_info.format=UUID4`，内部客户端每次都填。空值只能得到修订的条件幂等，不提供首次响应复现。非空时按租户、方法和请求 ID 唯一，摘要纳入实际 owner 和全部业务参数。首次在事务内尝试占用唯一键，设置有界锁等待。相同请求回放 24 小时内首次已提交响应，即使定义后来已变化。owner 或内容不同返回 `INVALID_ARGUMENT` 并标明 `field.request_id`，尚在执行返回 `ABORTED / CONFLICT`。重复响应不重复审计。回滚未提交时无结果可回放，调用方仍用原 ID 重试。已明确拒绝的业务请求再次尝试前先核实资格并生成新请求 ID，原修订不变。

| gRPC code 与 reason | 处理 |
|---|---|
| `INVALID_ARGUMENT` | 表达式、时间、时区、策略、键或分页参数无效，按 `field.*` 定位，不做无限重试 |
| `UNAUTHENTICATED` / `PERMISSION_DENIED` | 凭据缺失失效 / 主体、白名单或种类越权，记录拒绝并告警 |
| `NOT_FOUND` | 目标不存在、已过一次性保留期或不在授权范围内，不泄露其他 owner 信息 |
| `FAILED_PRECONDITION / PRECONDITION_FAILED` | 一次性登记证据不完整或旧行无法证明发布代次，暂停该键并报警，不返回推断的 ID 或摘要 |
| `ABORTED / CRON_REVISION_CONFLICT` | 唯一新增领域 reason，在 `errors.proto` 明示 code 和 `current_revision`。读取定义后由控制面修正，不能循环提交同一冲突修订 |
| `RESOURCE_EXHAUSTED / QUOTA_EXCEEDED` | cron 名额或总量不足，metadata 含 `quota,limit`。不挤掉已登记项，不把拒绝当作活动计划 |
| `UNAVAILABLE` / `DEADLINE_EXCEEDED` | 依赖故障或结果未知，保留意图和时间边界，隔离重试，禁止重新计算从现在开始的延迟 |

### 6.3 一致读与流水分页

所有查询返回 `tenant_id,owner,key` 供核验。`GetTimer` 另返回 `kind,current_version,state,fire_id,fire_time,schedule_time,ended_time,payload_digest`。应用账号按完整身份在主库一次显式列查询中读取状态、版本、ID、各时刻、`updated_by` 与原载荷，所有字段来自同一行快照。响应绝不返回原载荷。

| 状态 | 响应约束 |
|---|---|
| `PENDING` | 必有 `fire_id,fire_time,schedule_time,payload_digest`，无结束时间。可能已经在途，不能用作发布证明 |
| `FIRED` | 上述字段及 `ended_time` 齐全，且最后写入者为 PubAck 标记路径的 `system:scheduler`。只证明当前保存的发生，无法追溯已覆盖的前代 |
| `CANCELED` | 除身份、版本、状态外仅返回 `ended_time`。抬高水位和取消先到均不返回 ID、计划时刻、登记时刻或摘要 |

`payload_digest` 是 scheduler 对登记时 `TimerSpec.payload` 原始字节计算的 SHA-256，响应使用固定 32 字节的 `bytes`。空载荷也返回 32 字节摘要，缺失不能按空载荷处理。登记方用相同输入计算，不重新序列化或纳入信封、时间、ID。正常发布保留原字节，查询时直接计算，无需新增存储列。P2 的 `internal/data/timer.go` 在取消更新时把 `updated_by` 置为 `system:<owner>`，由此排除第 1.1 节的旧行。未通过发布路径检查或必要字段不全返回 `FAILED_PRECONDITION`。若未来提前清除载荷，须在清除前原子保存与该代和 ID 绑定的摘要，否则同样暂停核对。

`GetCron` 在同一主库快照返回 `current_revision,active,state,expression,time_zone,tzdb_version,misfire_policy,start_time,next_fire_time,last_seq,settled_seq,pending_id,pending_revision,pending_fire_time,fault`。停用墓碑可查，首次停用即建的墓碑无日历内容。阻塞时 `active=false` 且 `state=BLOCKED`。有待发时 `next_fire_time` 指向尚未决定的下一时刻，可能已过期。读请求不推进时钟、不触发发布。

`ListCronOccurrences` 用于后台对账。明细按 `seq` 严格升序，包含 `seq,cron_revision,kind,tzdb_version,decided_time`。选择 `PUBLISHED` 时另给 `occurrence_id,fire_time,schedule_time,published_time,utc_offset_seconds`，选择 `GAP` 时另给 `from_time,to_time,reason`。两种结果通过 `oneof` 区分，均不返回载荷。`after_seq` 是非负整数，未设置从 0 开始。若大于当前已决前缀则返回 `ABORTED / CONFLICT` 并告警核实水位，不能静默回退。首次 `after_seq=0`，其余请求从登记方已持久化的连续前缀之后读取，不用流序号代替。

- 首次读取主库同一快照的 `settled_seq` 为 `through_seq`。用终态落库时间 `created_at` 过滤最近 30 天，附该键及 `after_seq < seq ≤ through_seq`。时间范围下界取首次查询时刻减 30 天，上界取下一 UTC 日界并用 `through_seq` 限制新行。首页还在同一快照内检查该前缀中有无 `created_at` 不早于上界的行。取连接跨日或两个副本略有时差时，若发现这样的行，返回 `UNAVAILABLE` 并由登记方沿用原水位重查。禁止把这些行报为缺失，禁止签发会漏掉尾行的游标。后续页仍按已签名的时间范围和序号上界查询，不受新提交行影响。分区裁剪不依赖计划时间，迟到发布仍留足查询窗口。
- 页大小默认 20、上限 500，负数非法，多取一条。使用 [pkg/pagination](../../pkg/pagination/pagination.go) 签名键集游标，包含原时间界限、`through_seq`、上一条序号和 15 分钟过期时刻，绑定 owner、租户、键和原始 `after_seq`。不提供 skip 或总数。篡改、换条件或过期按 `field.page_token` 拒绝，重新从本地水位查询。仅 `next_page_token` 为空表示本轮结束。
- 逐项比对期望序号，末页还要比较 `through_seq`。首尾、内部存在缺号或整段已清理时都返回 `truncated=true` 和缺失的闭区间 `missing_ranges`，空页也可带此标志。在途前缀不报告截断。30 天内应可查而缺失的行按数据异常告警。调用方只能在落下缺口处置记录后推进该段，不能以最大已见序号覆盖未知区间。

## 7. 消息、对账与巡检

### 7.1 到期事件兼容策略

复用 `TIMERS` 单流，`timer.>`，WorkQueue、file、DiscardNew、MaxAge 7 天、重复检测窗口 10 分钟，生产 R3，开发 R1。遵循 [NATS WorkQueue 保留规则](https://docs.nats.io/learn/jetstream/retention-policies)，同一 subject 只交由一个 durable，多个副本共享。消费者确认后消息可被删除，不能靠流回看处理历史。

- `iot.event.v1.TimerFired` 字段 1～9 与 P2 保持二进制兼容。正常发布 `ce-type=iot.scheduler.timer.fired.v1`，`ce-id=Nats-Msg-Id=fire_id`，`ce-tenant=tenant_id`，`ce-time` 是 UTC 毫秒格式的计划时间，精确比较以消息体的微秒时间为准。沿用 `pkg/mq.Builder` 构造其余 CloudEvents 头、`traceparent` 与原始载荷。
- 仅 `kind=cron` 填新增字段 `int64 cron_revision=10`、`string occurrence_id=11`、`int64 occurrence_seq=12`，要求修订和序号为正、`occurrence_id=fire_id` 为 UUIDv7、`occurrence_seq=version=seq`。兼容字段必须允许 P2 缺省，以上交叉约束由消息级校验实现。此时 `fire_time` 为原 UTC 计划点，`schedule_time` 为这一修订登记时刻，`published_time` 只在对账流水公开。缺口本身没有消息 ID。
- `rule-timer`、`alarm-timer`、`data-timer` 分别过滤 `timer.rule.>`、`timer.alarm.>`、`timer.data.>`。普通 kind 分别为 `wait/delay/cron`、`escalation/storm`、`cron`。三者另处理第 7.3 节的系统巡检。第四个 `notify-timer` 只过滤 `timer.notify.orphan_check`。部署单元依次为 rule-eval、alarm、data-api、notify-api。P2 的 processor-timer、command-timer 配置不变。
- 新增 durable 都为 pull、AckExplicit，`MaxDeliver=5`、`AckWait=30s`、处理预算 10 秒。拉取与在途上限按各服务设计逐个校准，遵循 MQ-53。逐条确认，排队中由 `pkg/mq` 续期。未知 ce-type 计数后 ack，已知类型的非法字段或头体不符转 DLQ，暂时性错误抖动退避，整体故障暂停拉取并续期。

以每批 64 条、每副本 4 个并行批、一个 durable 共享 6 个副本的压测为例。按批量处理上界 `6 × (64 + 4 × 64) = 1920`，单条失败 NAK 平均 0.2 条/秒、滞留 300 秒另留 60 条，合计 1980，可选 `MaxAckPending=2048`。低频的 data-timer 采用逐条处理，4 个副本、拉取 8 条、并发 2，共 `4 × (8 + 2) = 40` 条，128 的上限另留 88 条。副本上限、批处理参数或失败率变大时按各服务的实际预算重算并同步修改所有副本，不能单独抬高拉取并发。

### 7.2 业务去重、漏发检测和补偿

**所有消费者**使用 `pkg/mq` 放入的租户上下文，核对 subject、头、消息 ID、owner、kind、键、版本、时刻与本地意图。校验失败不写业务状态，永久错误遵循 MQ-49。确定过期的旧代和已处理重复按原因计数后确认。需要副作用时在同一事务写 inbox 和可恢复意图，或按 [MQ-32](../standards/messaging-nats.md) 登记的状态条件更新保障只推进一次，保留相应证据至少 30 天。消费端禁止持锁调用外部依赖。

**一次性等待**由登记方按本地截止索引发现漏项。[alarm](alarm.md) 每秒扫描超过截止 5 秒未处理的待办，[rule](rule.md) 在截止 5 秒后启动对账。正常消息须逐字节核对原载荷或比较其 SHA-256，并核对已保存的登记 ID。消息早到、回包丢失、消息缺失或 ID 冲突时，后台在事务外查 `GetTimer`，本地扫描只触发复核。

1. 已确认未发起或明确被拒的有效意图按原时刻和字节补登。调用结果未知时先按原键查询，匹配的 `PENDING` 继续等待，临时故障退避。查询无记录且仍能排除结束记录已清理时，可按原意图幂等重试。超出 24 小时保留范围且无可信证据，冻结待核查。
2. **只接受同键、同代、同刻、同摘要的 `FIRED` 补偿**。逐项匹配 `owner,tenant_id,kind,key`、`current_version=generation`、原登记的 UTC 微秒 `fire_time` 及 32 字节 `payload_digest`。检查权威 `fire_id` 非空、业务已到期。取消水位与活动意图冲突、版本或内容不符、摘要缺失、发布代次无法证明均隔离，不自动换代，不用旧消息或本地时钟替代证据。
3. 即便登记回包与到期消息同时丢失，仍可凭以上快照回填 `fire_id`。若本地已有不同 ID，只有同一不可变意图通过全部核对且本代尚未处理，才可按旧 ID 条件替换并留存新旧 ID 与核对依据。登记方事务内重读本地代次、意图、撤销和业务状态，与正常消费竞争同一条件更新，复用同一业务处理器。晚到的回包不能覆盖核实结果，已完成或已退役的代次不能复活。补偿不向 TIMERS 伪造到期消息。

**cron** 收到提示只在登记方持久化待核实记录并 ack。后台按 `(tenant_id,key)` 单飞读取 `GetCron` 和 `ListCronOccurrences`。到期提示早于调度端记账时短退避重读，不作缺失处理。启动、序号跳跃、计划点超时或连续到期未推进都触发独立对账。rule 对普通场景按下一计划时间优先核对，data 另每 10 分钟扫一次活动租户。查询按租户配额分页，故障时保留本地水位，防止重启同时扫全库。

| 权威对账结果 | 登记方落库后才推进的处理 |
|---|---|
| `PUBLISHED` 与提示一致或提示丢失 | 按原修订、计划时间、发生 ID 建立唯一待办。只用本地发布配置重建输入，不执行消息携带的命令。普通规则重验当前授权、时段、停用及有效期，`SKIP` 已满 60 秒的场景仅记录过期 |
| `PUBLISHED` 与待核对项冲突 | 隔离不可信提示，保留证据并告警。根据权威元数据恢复合法待办，不能让伪造的大序号阻断之后的正常序号 |
| `GAP` | 普通动作只记原因。周期聚合和降采样依据有效区间按窗口补算，按窗口修订去重，不追加历史指令或通知。data 每次常规重算 3 个整点小时窗，UTC 零点后首次整点计划另重算 2 个已关闭日窗，缺口另分批处理 |
| `truncated` | 明示失去逐次发布证明的范围。用业务端已安排窗口上界与有效配置重建可验证统计，原始数据过期则记录不可恢复区间，严禁捏造执行结果 |
| 当前修订不一致或计划丢失 | 确认旧修订已经停止、恢复时仍获授权。按登记方当前意图补登记或补停用。调度库回档造成序号回退时冻结原键，按第 11 节恢复 |

DLQ 按 `dlq.{svc}.{consumer}` 登记。P3 新增可重放对象仅限 rule-timer、alarm-timer、data-timer 的已登记业务种类。系统巡检（含 notify-timer）拒绝原消息重放，按漏日核对恢复。data-api 按登记的过滤范围、原始头体和租户边界检查重放，逐次审计。重放沿用 `ce-id` 和消息体，增加 `Iot-Replay`，仅 `Nats-Msg-Id` 改为 `<fire_id>-r<n>`。它不能跨 owner 查询计划，重放本身不赋予执行资格。合法重放与原投递走同一复核路径。早于计划时刻、身份不符、停用、过期和重复都不能触发额外动作。

### 7.3 PG-18 孤儿记录巡检

scheduler 仅为 [PG-18](../standards/database-postgresql.md) 内置下列四个固定系统计划。平台租户固定为 `audit.PlatformTenantID`，`key=orphan_check`，payload 为空，UTC 每天一次。系统计划不接收 gRPC 参数，不为 notify 授予 scheduler 调用权限，不授予调度器向业务服务发起 RPC 的能力。

| 计划 UTC | subject | 消费者 |
|---|---|---|
| 02:00 | `timer.rule.orphan_check` | rule-timer |
| 02:05 | `timer.alarm.orphan_check` | alarm-timer |
| 02:10 | `timer.data.orphan_check` | data-timer |
| 02:15 | `timer.notify.orphan_check` | notify-timer |

系统计划复用第 5 节的游标与待发快照，`origin=system`，owner 只能取四个编译期目标之一。随调度服务启动由对应分片持有者在平台租户事务内幂等建账，初次起点为开通当日 UTC 零点，策略 `LATEST`。每轮重启依唯一键保留原进度。建立或升级系统计划须经发布审核并在同一事务写审计。业务定义和查询强制 `origin=business`。固定四项独立计量，不占业务配额。

巡检沿用 `TimerFired` 字段 1～9，`version` 为计划 UTC 日的 `YYYYMMDD` 整数，重投复用原 `fire_id`。消费者核验平台租户、固定键、owner、日期、分钟及空载荷，禁止接受任意扫描参数。按服务和 UTC 日幂等记录一份待办后 ack。启动和每小时比对最近已到计划日与最近完成日，漏掉多日时保存缺口并合并为一次完整巡检。已运行的任务从持久检查点继续，不能靠新提示反复重置。

各服务自行持租约，只查自己的库。按 PG-28 以平台池分页列出待检租户与键，再以租户事务验证逻辑引用，区分允许清理的历史引用和真正孤儿。每次巡检记范围、进度、错误和结果审计，非零孤儿触发告警。禁止自动级联删除。scheduler 自身按分片租约每天核对定义与游标一一对应、流水所属定义、名额和待发约束，缺失时只读定位，按同一审计要求处理。固定计划登记与本地巡检分别重试，两者失败后各自每分钟重试。巡检代次低于上次记录时先复核租约。已失效的持有者停止本轮工作，仍持有租约的副本报告代次倒退，保留水位并触发持续失败告警。

## 8. 数据模型、分片和资源隔离

### 8.1 PostgreSQL 模型

下图省略各表共用的租户审计列。逻辑关联都在 scheduler 自己的 `iot_scheduler` 库内。一次性键与周期定义各自独立，二者通过配额读取合计。

```mermaid
erDiagram
  cron_schedule ||..|| cron_cursor : "同一租户定义的进度"
  cron_schedule ||..o{ cron_occurrence : "按修订追加的终态"
  timer {
    uuid id PK "P2 当前行"
    uuid tenant_id "租户"
    text owner "登记服务"
    text kind "一次性种类"
    text timer_key "业务键"
    bigint version "最高版本"
    text state "待发、已发或已取消"
    uuid fire_id "当前到期消息 ID"
    timestamptz fire_at "到期 UTC"
    bytea payload "原登记字节，取消写入时清空"
    timestamptz ended_at "结束时间，待发时为空"
  }
  cron_schedule {
    uuid id PK "内部定义 ID"
    uuid tenant_id "租户"
    text origin "business 或 system"
    text owner "登记服务或固定目的服务"
    text timer_key "服务持久键或保留键"
    bigint revision "当前修订或停用水位"
    text state "active、disabled 或 blocked"
    timestamptz start_at "原生效时刻"
    text expression "五段表达式"
    text time_zone "IANA 名称或 UTC"
    text tzdb_version "固定的时区数据版本"
    text misfire_policy "skip 或 latest"
  }
  cron_cursor {
    uuid id PK "进度行 ID"
    uuid tenant_id "租户"
    uuid schedule_id "逻辑关联 cron_schedule.id"
    bigint shard "0 到 15"
    bigint last_seq "已分配最大序号"
    bigint settled_seq "已定案连续序号"
    timestamptz next_at "下一计划点"
    timestamptz wake_at "下一次调度扫描时间"
    uuid pending_id "待发的 occurrence_id"
    bigint pending_seq "待发序号"
    bigint pending_revision "待发修订"
    timestamptz pending_fire_at "原 UTC 计划点"
  }
  cron_occurrence {
    uuid id PK "发布行沿用待发 ID，缺口另分配"
    timestamptz created_at PK "终态落库月"
    uuid tenant_id "租户"
    uuid schedule_id "逻辑关联 cron_schedule.id"
    bigint seq "键内连续流水号"
    bigint cron_revision "原定义修订"
    text kind "published 或 gap"
    timestamptz fire_at "发布的计划点"
    timestamptz published_at "收到 PubAck 的时间"
    timestamptz from_at "缺口左界"
    timestamptz to_at "缺口右界"
    text reason "缺口原因"
  }
  cron_capacity {
    uuid id PK "服务租户名额行"
    uuid tenant_id "租户"
    text owner "登记服务"
    bigint held "占用名额数"
  }
  cron_request {
    uuid id PK "幂等记录 ID"
    uuid tenant_id "租户"
    text owner "用于对比请求身份"
    text method "方法"
    uuid request_id "客户端 UUIDv4"
    bytea digest "规范请求摘要"
    bytea response "首次响应"
    timestamptz expires_at "过期时间"
  }
  cron_inspection_progress {
    uuid id PK "巡检进度 ID"
    uuid tenant_id "固定平台租户"
    bigint shard "巡检分片"
    bigint lease_revision "租约代次"
    timestamptz checked_until "已完成区间的右界"
  }
```

新增表均用 `pkg/idgen` 生成 UUIDv7 主键，顺序号用 `bigint`，时间用 `timestamptz`。统一补全 `tenant_id,created_at,updated_at,created_by,updated_by`，时间来自注入时钟，主体取 `system:<已认证服务>` 或后台的 `system:scheduler`。每表每列写中文 COMMENT，声明单位、范围和空值条件。状态用 `text` 与 CHECK，父子表均启用并强制 RLS，不建物理外键、触发器或数据库枚举。

| 表 | 补充列与约束 | 索引和更新 |
|---|---|---|
| `cron_schedule` | `scheduled_at,payload,trace_parent,fault,shard`。墓碑无活动载荷。活动时日历字段非空，载荷 ≤4096 字节，追踪头 ≤64 字符，`revision>0`。system 只允许平台租户、保留键和固定服务组合 | 唯一 `(tenant_id,owner,origin,timer_key)`，巡检 `(shard,id)`。只在改版、停用或阻塞时写定义 |
| `cron_cursor` | `pending_scheduled_at,pending_decided_at,pending_payload,pending_trace_parent,pending_tzdb_version,pending_offset_seconds,retry_at,attempts`。待发组除可选追踪头外全有或全无。无待发时 `settled_seq=last_seq`，有待发时 `0≤settled_seq=pending_seq-1<last_seq`。可由 UTC 与偏移还原当地分钟 | 唯一 `(tenant_id,schedule_id)`，分片巡检 `(shard,id)`，部分索引 `(shard,wake_at,id) WHERE wake_at IS NOT NULL`。有待发取重试时间，否则取下一计划点，停用且无待发时置空 |
| `cron_occurrence` | 另记 `shard,decided_at,scheduled_at,tzdb_version,utc_offset_seconds`。发布行须有计划时刻及 PubAck 时间，缺口行须有原因和递增时间边界，二者互斥。不存业务载荷 | 按 UTC 终态落库月 RANGE 分区，主键 `(id,created_at)`，唯一索引 `(tenant_id,schedule_id,seq,created_at)`，仅追加。修订不是游标的排序列 |
| `cron_capacity` | 每服务租户一行，`held≥0`，启用或解除最后一个占用条件时更新，重试不重复扣减 | 唯一 `(tenant_id,owner)`，条件更新见第 8.3 节 |
| `cron_request` | 另存 `shard`，请求摘要固定 32 字节，响应只存方法约定的非敏感结果。按 24 小时保留 | 唯一 `(tenant_id,method,request_id)`，清理索引 `(shard,expires_at,id)`。过期唯一键在租户事务内按条件重占 |
| `cron_inspection_progress` | 平台租户的内部巡检进度，固定 16 行，检查通过才提交 `checked_until` | 唯一 `(tenant_id,shard)`，租约代次写入前校验不超出正 64 位范围 |

[PostgreSQL 17 分区限制](https://www.postgresql.org/docs/17/ddl-partitioning.html#DDL-PARTITIONING-DECLARATIVE-LIMITATIONS)要求唯一约束覆盖分区键。因此 `cron_occurrence` 的局部唯一索引只能发现同一时间键的冲突。跨月唯一性由**不分区**的游标行锁与待发条件更新保证。只有持有同一游标锁并成功分配新序号或清理匹配待发 ID 的事务能追加相应记录。新旧分片持有者同时写回时后者重新检查，不能自行换落库月份重插。

### 8.2 迁移、租约和访问范围

- goose 增量 SQL 创建新表、注释、检查、索引及 RLS，按 PG-48 以独立 Go 迁移参数化角色策略和 GRANT。沿用 `scheduler_app`、`scheduler_platform`、`scheduler_migrator`。旧迁移不修改。用 [pkg/db.Partman](../../pkg/db/partman.go) 在 migrate 完成及独立每日维护任务中直连主库，预建本月和未来 3 个月的 `cron_occurrence_pYYYYMM`，不建 DEFAULT。子表同步设置租户策略，显式撤销应用对流水的 UPDATE、DELETE 和 TRUNCATE。少于 2 个未来分区即告警。
- 流水查询窗口 30 天。物理保留取 30 天加 1 小时，覆盖 15 分钟页令牌及维护交叉。整月上界过期后才 `DETACH PARTITION … CONCURRENTLY` 并删除。分区不存在时事务回滚，保留待发或原游标，补好分区再恢复。高频一次性到期不逐条写 cron 流水，继续按 P2 清理已结束行。
- `scheduler_platform` 继承 P2 对 `timer` 的 SELECT 以及 `state,ended_at,updated_at,updated_by` 列更新。新增跨租户访问只经 `db.AsPlatform`，只读 `cron_cursor` 到期候选和 `cron_request` 过期候选的 ID、租户、分片、时间。清理每分钟每分片最多 500 项，切应用账号按租户重新验到期，`SKIP LOCKED` 跳过繁忙记录。扫描与清理数加入现有租约起止审计。
- 本地 PG-18 巡检另单次审计，只在平台池获得五张调度业务表的租户和定位列。巡检进度另以平台租户的 `cron_inspection_progress` 保存，不依赖其他业务表。仅允许平台租户事务使用该表，以租约代次和旧水位条件更新，进度与本次结果审计同事务。定义和游标按分片枚举，名额行由固定分片 0 负责，按租户用应用账号比对未分区表，流水按上次已查到的 UTC 时间至当前封闭时间段分批检查，带 `created_at` 界限与 `(shard,created_at,id)` 索引，回看上一小时防止迟提交。定义墓碑常驻，不会因日常清理反向制造孤儿。首次检查覆盖全部仍在保留期内的行。禁止平台账号读 cron 业务载荷、请求响应、摘要或写入新表。系统计划与业务写入均通过应用账号的 `db.WithTenant`，不在迁移中执行租户 DML。
- 分片沿用 P2 的 16 个固定槽。对 owner 字节、租户 UUID 的 16 个原始字节、kind 和 key 按顺序以单个零字节分隔，无末尾分隔符，用 FNV-1a 64 位求 `x`，再取 `(x XOR (x >> 32)) % 16`。业务定义的 kind 为 cron，系统巡检取 orphan_check。与 EVENTS 的分区数无关。沿用 `iot_leader` 的 `shard-00.scheduler` 至 `shard-15.scheduler`，TTL 15 秒、每 5 秒续约，以及原 `outbox.scheduler` 租约。

同一分片持有者分别运行 P2 一次性循环与 cron 循环。cron 每 250 毫秒或在已知下一时刻扫描，固定本轮截止，按 `(wake_at,id)` 键集翻页。每页至多 100 个候选，按租户轮转，每租户每轮最多实际处理 20 个键，余下保留到下一轮。每次探查至多 20 个键，锁冲突、已改期或事务回滚均不占名额，继续探查同页和后续页。新决定、缺口、确定性阻塞与已待发重试均按键占用名额，同键合并缺口并决定待发只计一次。有积压时处理完本轮立刻开始下一轮，未发出任务且只遇忙锁时抖动退避 50～200 毫秒。逐租户批量重查、升序锁定、核验版本和截止，批量写入。分页继续越过本页繁忙或失败的项，下一轮从索引头部重新拾取。一次性近端索引和 `iot:sch:members` 沿用原键、权限及降级方式，cron 不额外依赖 Valkey。无新增 TDengine、S3 或跨库读取。

### 8.3 配额与并发边界

1. 每个 `(owner,tenant_id)` 默认最多 1000 个业务 cron 名额。一键满足活动、阻塞或有已决定未确认的快照任一条件即占 1 个名额。停用后仍有待发时保留，最后一次确认后释放。跨修订更新、原键重启且旧待发仍在、投递重试都不重复占用。只在占用条件由假变真或由真变假时修改 `cron_capacity`。用 `INSERT … ON CONFLICT DO NOTHING` 建零行，随后在定义事务内 `UPDATE … SET held=held+1 … WHERE held<limit`，未命中即拒绝。释放要求 `held>0`，违反不变量时回滚并告警。
2. 同时计入 ADR-0044 的约 100 万未结束项总量。修改租户仓储 `CountPending`，在一个快照读取一次性 pending 数加本租户 owner 的 `held`。cron 首次占用与一次性新增共用 `quota.take` 的预留和 `finish` 的提交或回退，刷新前查询不能把本次增量重复计入。释放在下一次刷新体现。更换副本、取消、重试和计数并发按 P2 模型测试。
3. 近似计数有效期取查询耗时的 20 倍与下限的较大值。估值达到 80% 前下限 10 秒，之后 1 秒。假设计数耗时 160 毫秒、近满单租户 2000 个新增/秒且爬升期足够刷新，按 3.2 秒加一次计数成本估计可短时多接纳约 6720 项。仅为容量保护，不能用于计费、精确剩余量或替代 1000 个 cron 业务名额的硬限制。
4. 统一锁顺序为幂等键、定义、游标、涉及变更的名额行，最后写终态流水与审计。批量操作同表按主键升序，跳过已锁候选，PG 用 READ COMMITTED。并发首次创建遇唯一冲突时回滚重读，重试至多 3 次。事务重试必须清空未提交的预留和暂存结果，重新计算，事务内无网络调用。日历搜索先对快照预计算，锁内校验修订、起点、下一点和截止是否仍匹配，跨过新计划点就重算或退出重试。
5. 控制面与登记方按租户限制激活规模和速率。超额租户独立退避，其他租户继续。生产初值按每副本的每个（owner，租户）5 次启用或换版/秒、100 次日历查询/秒限流，允许 1 秒突发，另留停用 10 次/秒、积压核对 20 次/秒。若 1000 个定义分别调用一次 Get 和一次 List，按单副本正常查询速率需约 20 秒。部署用副本数核算整体上界，不把进程限流误作全局硬配额。固定巡检与应用清理不占这两个池。高频配置滥用、未见过的键不断生成墓碑由调用突增、墓碑增长和磁盘阈值联合发现，先收紧对应 owner 的变更入口。

## 9. 安全和可审计性

- `UpsertCron` 和 `DisableCron` 带 `audit: true`。按 SEC-120，在配置、名额和请求结果的同一 PG 事务内通过 `mq_outbox` 向 AUDIT 写 `audit.scheduler.cron.upserted` 或 `audit.scheduler.cron.disabled`，`ce-type=iot.audit.record.created.v1`。包含调用主体、目标租户、键、修订、前后状态、时间策略、结果，载荷及追踪原文不入审计。业务权限、审批、数据范围、原提交者及启停原因由 rule、data 在控制面记录。重试命中幂等结果不重写审计。
- 一次性批量登记和取消继续适用 SEC-120 的数据面内部变更例外，无用户直接调用，只承载已审计的上游行为产生的高频等待。不新增 API-80 例外。任何服务主体都不能变更固定巡检。平台任务的分片租约、孤儿巡检和人工修复分别审计。
- 验签公钥只登记 processor、command、rule、alarm、data 的受信服务身份，支持轮换重叠期。IAM 目录只登记内部权限，外部用户与 APP 无法申请。scheduler 没有业务签发私钥，分页签名密钥单独管理，至少 32 字节，走 `*_FILE`，轮换期接受上一把密钥签发的未过期页令牌。
- NATS 仅 scheduler 和受审计的 data-api 重放身份可发布 `timer.>`。四个新消费者只允许操作自己的 durable、确认主题、告警通告和对应 DLQ，公共身份显式拒绝。路由未命中、冒名、调用越权均计数。平台 DLQ 查看和重放不赋予跨服务读计划权限，尤其不能以查询返回业务密文绕过原授权。
- 仍有两项信任边界。受信登记服务可能伪造自己名下的租户和高版本，靠按调用方限流、异常停用与墓碑告警、源业务审计发现。重放组件被攻破可能伪造合法头体，靠一次性本地意图校验、cron 权威流水核对、巡检固定计划与单日去重限制影响。关键状态不允许从消息载荷直接构造。运维处置只通过审计过的所有者修复流程，不开放任意补发接口。

## 10. 容量、隔离和扩展条件

以下按 [P3 验收基线](p3-acceptance.md) 推估。M1 为 10 个租户、10 万设备、每秒 1 万条单点属性。M10 是租户数与总量均放大 10 倍的 P5 容量规划。实际 cron 数量、时间分布、载荷及用户突发需要在预生产测量，不能用混合负载替代全量有状态的上界。

| 维度 | M1 | M10 | 假设及推导 |
|---|---|---|---|
| 稳态规则等待 | 100 条/秒 | 1000 条/秒 | 输入中 1% 有状态，每次产生一次到期。另为重排保留同等速率，计划处理 200 / 2000 条/秒 |
| 活动等待 | 1000 个键 | 1 万个键 | 每设备每 10 秒一个点，1% 设备有一个活动等待。多个节点并存时按独立状态键数增加 |
| 单次登记批量 | 25 批/秒 | 250 批/秒 | 含重排，假设每批 8 条。取消按同量另压。P2 重连还需单独叠加登记与取消各 1700 / 17000 条/秒 |
| 周期定义 | 100 个每分钟、900 个每小时 | 1000 个每分钟、9000 个每小时 | 包含 data 错峰计划，另有 4 个固定日计划。平均约 1.92 / 19.17 次/秒。分钟边界上分别可集中到 1000 / 1 万次 |
| 周期流水 | 约 16.56 万行/日 | 约 165.6 万行/日 | 分钟计划数 × 1440 加小时计划数 × 24，另加缺口、改版与巡检。时间分布不能用日均写入替代整点峰值 |
| 周期存储 | 预留 10 GiB | 预留 100 GiB | 物理存留按 62 天向上取整，含索引估 512 B/行，分别约 4.9 / 49 GiB，另留一倍给缺口、膨胀、维护。WAL、备份与副本另计 |
| 一次性行新增上界 | 1728 万行/日 | 1.728 亿行/日 | 假设重排也换新键，`200 / 2000 × 86400`。按每行含索引 640 B，24 小时留存约 10.3 / 103 GiB，另计活跃项、P2 原存量与删除滞后 |

**单流容量。** P2 的 `configs/iotctl/dev.yaml` 为 32 MiB，压测覆盖为 1 GiB。P3 保留开发值，M1 取 1 GiB，M10 从 4 GiB 起算。假设每条含头及存储开销 1 KiB，等待含重排 200 / 2000 条/秒，其他稳定到期再留 50 / 500 条/秒，另叠加一次 60 秒的重连尖峰与一轮整点集中触发。

- M1 停顿 600 秒约 `(250 × 600 + 1700 × 60 + 1000) × 1 KiB × 1.5 ≈ 371 MiB`。
- M10 同口径约 `(2500 × 600 + 17000 × 60 + 10000) × 1 KiB × 1.5 ≈ 3.62 GiB`。R3 的 4 GiB 逻辑上限需 12 GiB 物理额定空间，另留存储余量。4 KiB 的最大载荷不能代入 1 KiB 均值，若大载荷持续、全量有状态或告警风暴重叠，先按实测字节率调大预算或收紧新业务准入。
- 同一 TIMERS 内没有按 owner 预留的硬容量。某个 durable 长期停顿仍可拖满整流，影响 P2。用分片、租户轮转与独立发布名额隔离正常突发，缓冲跌破 600 秒时优先限流新增非关键 cron 配置、暂停历史补算扩张、恢复积压服务。写满后依靠 PG 保留并退避重试，不能丢弃或覆盖待发来释放配额。

**每副本资源起点。** 沿用 2～6 副本，M1 从每副本 1 核、512 MiB 起测。应用池 20、平台池 8，2 个副本 56 个客户端，6 个副本 168 个，迁移和维护短连接另算。cron 的决定与确认并发至多 4 个应用连接，管理查询另限 4 个，分片候选扫描至多 2 个平台连接，均在原池内。按 PG-68 将客户端合计与 PgBouncer、各服务后端池合计与 PG 最大连接的 80% 校验。生产同 P2 启用至少 1 个同步副本。

P2 默认发布页 500 条、8 页并行、等待 PubAck 最多 5 秒。cron 用独立信号量，每次至多 32 条、2 批并行，沿用 P2 发布器。启动校验 `500 × 8 + 32 × 2 = 4064 ≤ nats.async_max_pending`（默认 4096），独立计算内存副本和 outbox 遇背压后的退避。单键失败从 200 毫秒抖动退避到 5 秒，满页有余量时连续处理。异步发布成功率以逐条 PubAck 统计。

**扩展边界。** 首先测 PG 提交与真空清理、并发热点、WAL、时区换算和归档分区的索引代价。M1 持续满日高估约 1728 万新增键，叠加 P2 约 1000 万存量，仍在原 5000 万行复核线以下。M10 已超过复核线。上线前按 SCH-N-5 复测跨分片分布、索引膨胀和同步复制，若需拆分，优先按现有 16 个逻辑分片路由并保留完整业务唯一键。更换分片算法和修改现有主键须另行前滚设计。禁止只改分片常量或假定增加 Pod 能消除 PG 饱和。1000 个名额是单租户上限，若全平台每个租户都开满分钟计划，还需重新评估峰值和磁盘。

## 11. 故障、告警与处置

### 11.1 SLO 和观测

P2 到期指标保留原口径。新增 cron 常态到期时延也取 PubAck 减 `max(fire_time,schedule_time)`，目标 P99 小于 1 秒。分开记录决策延迟、待发重试时长和登记方处理延迟。主动跳过的时刻不计入成功样本，按缺口单独统计。已决定但没有 PubAck 的条目通过最老待发时间发现，不能只看成功投递的直方图。M1 稳态的每批 8 条登记和取消 P99 小于 100 毫秒，cron 管理读写 P99 小于 500 毫秒。单副本强杀后 20 秒内接管，正常退出分片停顿不超过 1 秒。

新增计数器 `iot_scheduler_cron_decisions_total{owner,policy,result}`、`iot_scheduler_cron_publish_total{owner,result}`、`iot_scheduler_cron_queries_total{method,result}`，直方图 `iot_scheduler_cron_fire_delay_seconds` 与 `iot_scheduler_cron_publish_duration_seconds`，仪表 `iot_scheduler_cron_pending`、`iot_scheduler_cron_oldest_pending_seconds`、`iot_scheduler_cron_due_lag_seconds`、`iot_scheduler_cron_blocked`、`iot_scheduler_cron_orphans`、`iot_scheduler_cron_inspection_failed`、`iot_scheduler_cron_future_partitions` 和 `iot_scheduler_clock_skew_seconds`。分片探测以应用主库 `clock_timestamp()` 对照本地请求往返中点。绝对偏差超过一秒时，即使只有一个副本也让出所有租约。标签值仅来自固定服务、方法、策略与结果枚举。ID 不作标签。按 `scheduler.cron.plan`、`scheduler.cron.publish`、`scheduler.cron.reconcile` 建 span，以 link 关联发起修订和批处理。日志只在边界限速记录分类和可追踪 ID，禁止输出载荷、分页令牌和签名材料。

P2 看板新增 cron 分片延迟、最老待发、按原因跳过、重复确认、对账截断与分区数，和登记方的未登记意图年龄、连续水位及未核实到期并排。以下规则配 Prometheus 规则测试和 `docs/ops/runbooks/scheduler/` 手册，新增 SLO 纳入 Sloth。

| 规则与级别 | 条件 | 首轮处置 |
|---|---|---|
| `IotSchedulerCronStalled`，critical | 最老待发或尚未决定的最早计划滞后超过 30 秒，持续 1 分钟 | 对照分片租约、PG 事务、TIMERS 容量与四个 durable 的积压，先恢复无法确认的环节 |
| `IotSchedulerCronBlocked`，critical | 阻塞定义数大于 0 持续 1 分钟 | 通过 owner 查故障与时区清单，恢复被引用版本或用更高修订重新发布 |
| `IotSchedulerCronTruncated`，warning | 5 分钟内出现查询截断 | 核验停机时长、归档分区和调用方连续水位，超出窗口按第 7.2 节处理 |
| `IotSchedulerCronInspectionFailed`，warning | 任一持有分片最近一次本地一致性巡检失败持续 5 分钟 | 检查 PG 权限和租约，对照 `lease_revision_regressed` 日志及第 11.2 节，重试成功或任期结束后清除本副本相应计数 |
| `IotSchedulerCronOrphan`，critical | 巡检确认真孤儿或计数不一致 | 隔离受影响键，比对配置审计与原始 PG 记录，禁止直接清游标 |
| `IotSchedulerCronPartitionLow`，warning | 每日维护失败或未来完整月少于 2 | 查询维护作业和分区上界，修复权限与锁冲突后重跑维护 |

沿用 `IotSchedulerShardUnowned`、`IotSchedulerDispatchStalled`、`IotSchedulerInternalCallsBurst` 和发布错误告警，校准新调用方速率基线。生产看板区分“活跃名额接近上限”和“存量超出预估”。新接入后不能把原告警增量一概调高为静默。

### 11.2 故障与恢复路径

| 故障 | 允许的行为与恢复判据 |
|---|---|
| PostgreSQL 不可用 | 新登记返回不可用，原有效状态由业务意图保存。应用库故障摘就绪，平台池单独故障让出分片。恢复后重试原意图、原版本，先处理待发，再计算各键缺口 |
| NATS 或租约不可用 | 运行中仍接受可持久化的业务登记。停止新投递，重连后按原 ID 续发。新启动实例须先通过流与租约校验。换主后检查 16 个分片都有持有者 |
| 恢复 KV 后代次倒退 | 对照 `cron_inspection_progress.lease_revision` 与当前任期初始代次。保留 PG 原水位与待发，核实恢复范围后使用能证明更新的 KV 快照，或等正常续约使 KV 修订超过历史最大值后滚动交接。用新任期的 `checked_until`、同事务审计及孤儿结果确认恢复。禁止清 PG 水位或手工伪造 KV 续约 |
| TIMERS 满、PubAck 超时、发布后被杀 | 结果未知时保留快照或 P2 pending。去重窗口外可能有多条相同消息。恢复消费者后核对发布流水和登记方前缀，不能把去重命中当作业务成功 |
| Valkey 故障或 FLUSHALL | 一次性扫描改为每 200 毫秒，cron 的 PG 游标继续工作。恢复后重建近端提示，不从 Valkey 判断计划是否有效 |
| 分区缺失、主从切换跨月 | 已确认但未能落流水时待发仍在。补分区后同 ID 重发。跨月两次确认只有一次条件更新成功。生产同步复制故障时按数据库策略阻塞写入，不降级成内存登记 |
| 时钟跳变、时区包缺失 | 监测节点与可信时间源偏差，绝对值超过 1 秒的节点停止参与分片竞争并告警，恢复同步再接管。持锁决定与回执记账各自复核时钟。即使两次探测间发生跳变，也不提前写入跳过缺口。已发布但无法完成记账时，恢复后仍用相同发生 ID 重试。时区清单校验失败拒绝启用 cron。业务端仍以计划时间阻止提前触发 |
| 主库回档、业务库与调度库水位冲突 | 先停相关键的动作和自动覆盖，核对双方备份时间、最新修订、待发和本地已处理前缀。已证实的结果以业务记录为准，原键无法证明连续性时持久封禁并停用，业务侧以新键和新的未来生效点恢复。回档范围记录为缺口，补统计不补历史控制 |
| 业务服务停顿超过保留期 | 按本地未完成意图、原授权、计划和已完成窗口核对，向用户展示过期或不可恢复的区间。先核实时区、修订和动作结果，不从 DLQ 任意重建副作用 |

## 12. 发布、兼容与回滚

1. 在 P2 服务基线上同步 [共享契约](p3-contracts.md)、proto 与生成客户端。新增方法和可选字段，用 `make lint-breaking` 对照合入后的 P2 基线，保留 P2 旧消费者和旧客户端兼容用例。显式扩展服务白名单、验签公钥、IAM 权限目录扫描、DLQ 登记及重放过滤、拒绝计数和告警。
2. 先执行 `scheduler migrate up`、`scheduler migrate partitions`，核对角色、RLS、父子分区和索引。compose、Helm 依 [部署专题](p3-operations.md) 同步密钥注入、网络策略和维护作业。新增 `cron.enabled`、`cron.system_checks_enabled` 默认为关，`quota.cron_per_tenant` 默认为 1000，分页密钥与时区清单须在启用前校验。
3. 先滚动部署能识别新定义的全部 scheduler 副本，保持 P2 的旧配置子集。再部署四个新 durable 并核验拉取、确认和拒绝跨服务访问。全部持有者升级完成后开放新授权与系统巡检，先开单租户等待、普通 cron 和降采样，再逐步放量。无业务 HTTP 端口，无新增流或分片租约。混合版本时不向仍会命中旧服务器的客户端开放新 RPC。
4. `cron.enabled` 控制新业务定义的准入，关闭后仍允许停用、查询和处理既有计划。`cron.system_checks_enabled` 控制内置计划的开通，停用已有系统计划须通过受审计的部署变更明确封闭，保留水位与已决定快照。部署修订 `cron.system_checks_revision` 默认为 1，相同或更低修订不改写已安装计划。默认关闭时不建账。停用已开通计划时将开关置为关并提高修订，重新开通再提高修订。滚动退出先停止新认领，完成在途页或保留待发，沿用 P2 摘流与分片交接。
5. 回滚先在业务端冻结新动作和登记，持久化停用，按键对账。保留能识别 P3 的持有者与消费者直到活动定义、待发、未决意图及需处置的重放均清零。降级期间不能撤掉用于拒绝迟到事件的水位。若确需回 P2 二进制，先清除新白名单和不识别的配置，禁用所有 P3 登记调用。新增表、审计、历史分区和维护任务保留，生产仅前滚修复，禁止用 Down 或清空 TIMERS 回退。

## 13. 实施依赖和验收

下表列出模块和跨服务验收的责任边界。跨服务变更随契约冻结一起评审，按 [总体验收](p3-acceptance.md) 汇集证据。

| 任务 | 依赖与落点 | 完成证据 |
|---|---|---|
| S3-1 日历与协议 | P2 基线、ADR-0051。新增 `pkg/cronexpr`、时区清单，扩展 `api/proto/iot/{scheduler,event}/v1` | 生成、lint、兼容检查。旧协议请求与响应、旧 `TimerFired` 全通过。规则预览与 scheduler 用同一测试向量 |
| S3-2 存储与迁移 | S3-1。scheduler 的 `internal/data/migrations`、`server/migrate.go`、仓储和配额读取 | 真 PG 17 两租户隔离、无租户报错、平台列权限、唯一冲突、跨月分区及维护。按 PG-37 提供带 RLS 的规模化查询计划 |
| S3-3 控制面 | S3-1、2。`conf`、`server/register_api.go`、`internal/service`、`internal/biz`、`internal/data/timer.go`、IAM 权限对账 | 权限矩阵、一次性取消水位和查询摘要、API-81 并发、停用先到、过期请求、总量与精确名额并发测试，审计和幂等结果同事务 |
| S3-4 分片投递 | S3-2、3。`internal/biz/cron_{dispatch,maintenance}.go`、`internal/data/{cron_scan,cron_inspection,timer_event}.go`、`server/server.go` | 真实 NATS、Valkey、PG 故障注入。两持有者并发、流满、待发期间换版、同 ID 重发、先收后记账均可恢复 |
| S3-5 所有者联调 | S3-3、4。rule、alarm、data、notify 的意图、消费者、核对任务与 ACL | 所有到期与补偿通过同一状态条件。复用原重放测试清单并加入四个 durable，禁止放宽未知消费者检查 |
| S3-6 部署与验收 | S3-5。compose、Helm、`deploy/observability`、`docs/ops/runbooks/scheduler`、`test/{integration,e2e,load}` | 混合发布与降级演练、告警规则测试、P2 回归、M1 与专项压测，保留配置、输入、原始分位数和逐项对账结果 |

### 13.1 必测反例与通过条件

- **一次性登记与到期同时失联**。丢弃登记回包和到期消息，分别用空载荷、含零字节的载荷和 4096 字节载荷。断言 `PENDING` 和 `FIRED` 的摘要都等于原字节的 SHA-256，只有后者可恢复 ID 并推进一次。同代同刻将 A 替成 B 后发布，原 A 意图必须隔离。另测 A 改为 B 再改回 A 后发布，已保存的旧 ID 仅在全部证据一致时可替换。并发注入旧回包、重复消息和业务撤销，最多一个有效提交。
- **取消与空载荷**。预置 P2 已发 7 又取消至 8 的旧行，即使第 8 代预期空载荷也须返回 `FAILED_PRECONDITION`。P3 对 rule、alarm 跑同一序列，得到 `CANCELED`、版本 8，无 ID 与摘要。取消至 7 不改已发记录，本地已撤销则不得推进。另测原时刻相差 1 微秒、缺失摘要、超过保留期且无据，均不补执行。
- **时间向量和 fuzz**。用假时钟测试第 3、4 节全部边界，比较慢速 UTC 枚举参考模型和跳转实现。在回拨两段之间启动、首次登记落在计划点、`SKIP` 恰迟 60 秒、`LATEST` 恰迟 24 小时与多 1 微秒、跨 2100 年闰日分别断言首尾。表达式解析、时区名称和游标解码做 fuzz。无 panic、无死循环、无重复 UTC，日历变更前后旧快照不漂移。
- **单键并发模型**。随机交错正常登记、冲突、停用、时钟推进或回拨、跨月、失败重试和两个持有者。检查同一时刻每键至多一个待发，`settled_seq ≤ last_seq`，无重复业务发生，所有可见序号要么有终态要么明确截断。并发 1001 个新键仅 1000 个获得业务名额，停用未确认的键后名额在确认时释放一次。
- **交付故障**。在待发提交之前、之后、PubAck 之前、之后、落流水之后各强杀一次，注入重复确认、去重窗口外重投、待发期间跨月停用、恢复时已错过多个计划。已决定的触发只出现一个逻辑 ID，每一段无投递的应到时刻均有缺口解释。只投递最后一次后停掉消费者，模拟 MaxAge 清理，验证没有后续消息也能主动发现遗漏。
- **授权与重放**。逐个服务测试无凭证、用户主体、错误签发者、不同 owner 同键、同 owner 不同租户、伪造系统巡检、篡改令牌和重放头。核对失败无动作、无跨租户结果。巡检漏两日只补一次，产生有范围的审计，预置孤儿有告警且不会被物理删除。
- **负载与容量**。按 M1 预热 3 分钟、稳态 30 分钟、排空 5 分钟。另跑 1000 个计划同分钟、一个热租户与分散租户、P2 重连 60 秒叠加、整流满及逐租户配额拒绝。核对每条计划、发生 ID、缺口和业务副作用数。过载专项验证队列有界、业务意图可恢复、原 processor 和 command 的登记与接管目标不退化。单独记录 P5 M10 的预测与实测差距。
- **实现门禁**。后续在仓库根运行 `make ci` 和 `make test-integration`，对 `pkg/cronexpr` 的覆盖率至少 80%，scheduler biz 至少 70%，变更行至少 80%。所有仓储方法覆盖真实容器，端到端通过模拟器和 REST 驱动规则与告警，不把直接写库冒充业务验收。

### 13.2 调度器模块验证

在 `services/scheduler` 运行 `go test -race -count=1 -shuffle=on -tags integration ./...`。集成套件使用临时 PostgreSQL 17、NATS 和 Valkey 容器，测试结束即清理。下表的直接造数与故障注入仅用于本服务不变量检验。跨服务端到端结果由[总体验收](p3-acceptance.md)汇集。

| 检验 | 复核入口与实际行为 |
|---|---|
| 已有卷与部署互斥 | `TestUpgradeFromOneShotSchema` 在 P2 末版 20261224161002 建立已有等待，升级后核实行和版本仍在，分区已建立，重复维护幂等，竞争部署锁时明确失败 |
| 权限与保留 | `TestCronPostgres` 核实跨租户不可见、平台列权限、子分区追加限制、幂等并发和到期清理。缺月分区时 `TestPartitionRecovery` 验证写入返回 `UNAVAILABLE`，不推进原水位，补分区后同请求成功 |
| 配额与引用 | `TestThousandthCronSlot` 在已有 999 份占用时让两个请求争最后一份，只成功一个。 `TestCronInspection` 注入孤儿并核实只读定位、进度条件及告警保留 |
| 发布与回执 | `TestCronRecovery` 注入流满、PubAck 后终态写入被拒、停用再换主和旧 ID 重发。 `TestLateAckAcrossMonth` 用 PG 真实事务和两个受控发布器交错确认，第二个持有者先完成，旧回执跨月迟到仍只有一条发布流水和一次名额释放 |
| 查询边界 | `TestHistoryCrossesUTCDate` 用独立读写时钟跨日、跨月查询，首页发现签名窗口可能漏行时返回可重试错误，已签发的上一轮游标保持有效，真实缺号和过期仍报告缺失 |
| 偏差与交接 | `TestCronClockJumpBeforeDecision` 和 `TestCronClockJumpBeforeAck` 在持锁决定、收到回执后分别跳动墙钟，核对序号、下一计划点及原 ID 恢复 |
| 忙锁与名额 | `TestCronSkipLockedTenantHead` 持有同一租户同一分片前 20 个定义锁，验证第 21 键可发布。`TestCronTenantLimitCountsWork` 检查部分锁冲突、改期与积压混合时，实际处理数每轮不超过 20 |
| 巡检故障 | `TestCronInspectionFencing`、`TestCronInspectionRetry` 和 `TestCronInspectionIndependentOfSystemRegistration` 分别验证失效持有者、有效代次回退、故障重试及内置计划无法登记时的独立核查 |
| 证据与时间 | `TestTimerEvidenceBytes` 覆盖同代载荷更换、空载荷、4096 字节及取消水位。日历包 `FuzzParse` 和调度器 `FuzzCronCursor` 各完成单进程 5 分钟校验。另以假时钟和不变式模型核对回拨、闰日、缺口及旧代确认 |

**PG-37 查询计划。** 在服务模块执行 `go test -count=1 -tags integration -v -run '^TestCronQueryPlans$' ./internal/data`。临时库为定义、游标各补入 10000 行，单键的实际月分区含 10000 行终态。造数完成后执行 `ANALYZE`，以业务角色在启用 RLS 的租户事务中执行 `EXPLAIN (ANALYZE, BUFFERS)`。分片候选走受限平台角色。以下为一次功能验证的执行阶段共享缓冲命中页数，可按日志复核计划形状，不作为吞吐或时延指标。

| 查询 | 命中页数 | 计划约束 |
|---|---:|---|
| 定义读取、定义及游标锁定 | 8、9 | `uk_cron_schedule_tenant_id_owner_origin_timer_key` 和 `uk_cron_cursor_tenant_id_schedule_id`，未顺序扫描业务表 |
| 批量重查锁定 | 11 | 定义主键定位，按租户和计划唯一索引取游标 |
| 终态首次分页、续页 | 16、11 | 同一主库快照取 21 行。明细使用本月租户、计划和序号复合索引。首页另用本月分片时间索引和已预建的 3 个空分区检查上界之外有无已决行，续页裁掉未来分区 |
| 平台候选续页 | 102 | `idx_cron_cursor_shard_wake_at_id` 按索引顺序读取 100 行，无额外排序 |

## 14. 已定取舍与评审状态

P3 采用有界的补跑策略、独立 cron 进度、同一到期流、服务内业务复核及只读对账。长期待发与终态流水分开，避免清理未交付消息。后续若要求秒级 cron、逐次补跑、分流优先级、跨区域调度或超过第 10 节的单库容量边界，再按 ADR-0051 的复审条件评估。

当前没有影响任务拆分的待定接口。时区清单已固定。PG 清理吞吐和每条实际存储开销待后续性能验收核实。评审状态为待评审，尚无批准记录。
