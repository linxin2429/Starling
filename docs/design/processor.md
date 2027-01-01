# processor 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/processor`（部署单元：1 个，`processor serve`；没有数据库，不提供 `migrate`） |
| 负责人 | processor 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 待评审 |
| 日期 | 2026-12-22 |
| 实施阶段 | P2「核心数据链路」；第 3 节逐项标注后移项的承接阶段 |
| 关联 ADR | 依据（已接受）：[ADR-0008](../adr/0008-storage-commit-points-and-idempotency.md)（提交点与派生 mid）、[ADR-0012](../adr/0012-script-runner-isolation.md)（脚本隔离）、[ADR-0020](../adr/0020-mochi-jetstream-puback-verification.md)（上行提交与重放）、[ADR-0033](../adr/0033-product-config-distribution-and-cache-invalidation.md)（产品配置缓存）、[ADR-0040](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)（定时器登记）、[ADR-0041](../adr/0041-state-conditional-update-idempotency.md)（下游幂等代替 inbox）、[ADR-0042](../adr/0042-script-execution-subprocess.md)（脚本在执行子进程中运行）、[ADR-0043](../adr/0043-synchronous-audit-without-postgresql.md)（同步发布审计）、[ADR-0044](../adr/0044-scheduler-timer-quota-approximation.md)（定时器配额近似判定）。索引见 [ADR 索引](../adr/README.md) |
| 关联改动记录 | [0102 P2 processor 设计与契约](../0102-processor-design.md)；实现记录见第 19 节 |
| 上游设计 | [P2 数据面共享契约](data-plane.md)（下文称「数据面契约」）；[总体设计](../architecture/platform-design.md) §5.3～§5.6、§6「processor」；[设备协议](../protocol/device-protocol-v1.md)（下文称「协议」）§3～§5、§10、§11.4、§14.5；[product 设计](product.md) §5.6、§6.3；[script-runner 设计](script.md) |

跨服务契约（流、subject、消费者参数、消息字段、内部接口、键模式、授权）以数据面契约与 `api/proto` 为准，本文只引用，只展开 processor 内部的做法。

> **P3 增量设计。** [上行重投与窗口完整性](p3-ingest.md)补充第 6 节。首个业务发布前固定规范化结果、逐点资格和原分区序号。重投不得按新阈值和脚本重新判定。编码转存只补应答，禁止再次派生事件。原消费者在输出或转存获确认、处理凭证也获确认后才确认源项。详见[共享契约](p3-contracts.md) §4、§7。

## 1. 背景

- **业务场景**：设备上报的属性、事件和指令应答，以及连接的建立与断开，都先由 connector 写入 UPLINK。processor 把这些信封变成经过校验、时间统一、可去重的标准事件，供存储、最新值、设备状态、指令与推送使用，并向设备返回处理结果。
- **现状**：P1 已有物模型、产品配置及其缓存库，没有任何组件消费 UPLINK。数据面契约冻结了 processor 与上下游的接口，内部的流水线、熔断阈值、缓存容量与运维入口由本文给出。
- **与其他服务的关系**：上游是 connector（真实上行）、device（在线调试注入）与 scheduler（到期定时器）。同步依赖 product（配置与物模型，有缓存）、scheduler（批量登记）、script-runner（批量脚本）。下游是 EVENTS、TRACE 的消费者、push 与 connector（应答）。processor 不直接写任何业务数据库。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 吞吐与时延 | 1 万 msg/s 持续 30 分钟，`iot_processor_process_duration_seconds` P99 < 1 s；`processor-uplink` 稳态积压不超过 1 万条且不持续增长（数据面契约 §12.7） |
| G2 | 不丢消息 | 反复 `kill -9` 与滚动发布期间，已提交到 UPLINK 的合法上报全部产出事件，按「设备 × 1 分钟窗口」与落库行数一致 |
| G3 | 重复处理结果相同 | 同一信封重投、转存重试、DLQ 重放产出的事件 mid 与内容相同；设备 10 分钟内重发得到与首次相同的 code，且不产出新事件（数据面契约 §12.2 列出的两种例外除外） |
| G4 | 离线判定准确，没有幽灵在线 | 数据面契约 §12.7 的 (a)(b)(c) 三项全部通过（排除第 6.7 节的已知偏差），`processor-timer` 的 DLQ 为空 |
| G5 | 租户脚本故障互相隔离 | 数据面契约 §12.7「脚本资源耗尽时被隔离」通过；某租户占 1% 流量、脚本单条 45 ms 时，其他租户的处理时延 P99 增加不超过 50 ms；脚本耗时中等、只剩 1 个 processor 副本时（第 6.8 节核算表），其他租户的 P99 < 1 s。各场景下 `processor-uplink` 积压不持续增长 |
| G6 | 依赖故障不进 DLQ | EVENTS 写满、product 不可用、脚本池不可用各反复开合 10 次以上，`processor-*` 的 DLQ 为空；最大 NumDelivered：`processor-uplink` 与 `processor-timer` 不超过 3，`processor-script-{pool}` 低于 20。三节点 NATS 中一个节点被 kill 时，DLQ 为空，NumDelivered 不超过 6，leader 不在该节点上的分区不受影响 |
| G7 | 模拟数据不影响真实状态 | 注入 `.sim` 的应答、连接事件、非允许 Topic 全部被拒绝；含应答元素的 `up_raw` 不改变指令状态 |
| G8 | 可干预的脚本熔断 | 平台管理员打开或重置后，全部副本 10 秒内生效，重启与扩容的副本同样生效 |

## 3. 范围与非目标

### 3.1 职责的阶段归属

| 职责 | 阶段 | 说明 |
|---|---|---|
| 系统 Topic 路由、属性 / 事件 / 批量上报、指令应答（`set_reply`、`get_reply`、`{sid}_reply`） | **P2 实现** | 第 6.2、6.3 节 |
| 物模型校验、时间戳校正、批量拆分、标准化 | **P2 实现** | 第 6.3 节；校验器由 `protocol/tsl`（T2-14）提供 |
| 设备重发去重 | **P2 实现** | 第 6.4 节 |
| 发布 EVENTS、TRACE、`rt` 推送与系统应答 | **P2 实现** | 第 6.5、6.6 节 |
| 上下线状态事件与离线防抖 | **P2 实现** | 第 6.7 节，经 scheduler |
| 透传解码与应答编码、自定义 Topic 转换、SCRIPT_RETRY 转存与重试 | **P2 实现** | 第 6.8 节 |
| 在线调试注入的处理 | **P2 实现** | 第 6.9 节；注入接口归 device |
| 脚本熔断的人工干预 | **P2 实现** | 第 6.10 节 |
| 处理量计量 | **P2 实现平台级指标** | 第 15 节。P2 不提供按租户的消息数，它随 P4 的按租户用量统计实现 |
| 租户日消息配额（6900）、按租户的用量统计 | **P4** | P2 不检查（数据面契约 §3.2）。P4 见[配额与计量](p4-quota.md)第 8 节，接入点为第 6.1 节「解析配置」之后、脚本解码之前 |
| `SUB_LOGIN` / `SUB_LOGOUT` | **P2 实现处理规则与单测**，P4 随 connector 启用（[网关与子设备](p4-gateway.md)） | 与直连设备共用第 6.7 节的原因表 |
| 影子、远程配置、标签、文件、证书轮换、OTA、Job、`history/post`、`pack/post`、拓扑 | **P4** | P2 按第 6.2 节回 501 或只计数。P4 见 [P4 数据面](p4-dataplane.md)第 3～5 节 |
| NTP 应答 | **P4** | 数据面契约 §5.11，[P4 数据面](p4-dataplane.md)第 4.2 节 |
| 设备日志 | **P4** | P2 在产品未开启时回 412，开启时回 501。P4 见 [P4 数据面](p4-dataplane.md)第 4.3 节 |
| 休眠态 `UPLINK_KIND_SLEEP`、`lifetime_expired` 防抖 | **P6** | 随 LwM2M 接入 |

### 3.2 非目标

| 能力 | 处理 |
|---|---|
| 写 TDengine、最新值、设备状态、指令状态 | 归 data、device、command |
| 设备身份认证与 Topic ACL | 归 connector；processor 信任 UPLINK 信封中的身份（数据面契约 §14） |
| 执行租户脚本 | 归 script-runner（SEC-03、SEC-80） |
| 核对应答是否对应真实指令 | 归 command（数据面契约 §5.7） |
| 按租户保留期过滤过早的数据点 | 归 data-writer（`NotBefore`，数据面契约 §12.3） |
| 保证同一设备的消息有序 | 不承诺（MQ-36），下游按采样时间、epoch、revision 判断新旧 |

## 4. 架构

### 4.1 组件与依赖

```mermaid
flowchart LR
  UP[["UPLINK_p"]] --> SVC
  SR[["SCRIPT_RETRY"]] --> SVC
  TM[["TIMERS"]] --> SVC
  APIGW["apigw"] -->|"gRPC"| SVC
  subgraph proc["services/processor（每个副本相同）"]
    direction TB
    SVC["service 传输层<br/>批量与逐条消费者、脚本熔断 gRPC"]
    BIZ["biz 领域层<br/>流水线 标准化 防抖判定<br/>应答 暂停门"]
    DATA["data 数据层<br/>缓存 熔断 发布 去重 会话读取"]
    SVC --> BIZ
    DATA --> BIZ
  end
  DATA -->|"配置 物模型"| PRD["product"]
  DATA -->|"登记 取消"| SCH["scheduler"]
  DATA -->|"解码 编码 转换"| RUN["script-runner 各池"]
  DATA -->|"iot:proc 读写<br/>iot:sess、iot:node:index 只读"| VK[("Valkey")]
  DATA --> EV[["EVENTS_p"]]
  DATA --> TR[["TRACE_p"]]
  DATA -->|"转存"| SR
  DATA -->|"core"| RT["rt 推送、iot.down 应答"]
```

- 依赖方向为 `service → biz ← data`，`server` 是组合根。`biz` 只使用自己定义的端口与值类型，以及 `protocol/alink`、`protocol/topic`、`protocol/tsl`、`pkg/idgen`、`pkg/clock`、`pkg/errorx`。
- 进程没有主备之分，全部副本执行相同的工作，不使用 `pkg/leader`。
- 端口：gRPC 9000（只供 apigw）、管理端口 9090。

### 4.2 关键设计决策

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 一批中不需要脚本的消息为一组，需要脚本的按租户各为一组；各组独立走完全部阶段，全部完成后一次返回逐条结果 | 一次脚本调用最长 2 s。分组后，同批其他消息与其他租户的事件、应答、时延样本都不等待它 |
| D2 | 标准化写成无 I/O 的纯函数：输入信封、配置与物模型，输出事件、应答码与追踪内容。按失败复核由流水线发起，取得新配置后再调用一次 | 同一输入必得同一输出，重投幂等可以直接用单测与 fuzz 证明 |
| D3 | 会暂停拉取的依赖（EVENTS、SCRIPT_RETRY、product）由独立的探测循环判断恢复 | 暂停后没有业务流量可用来试探；放行真实消息试探会在依赖仍故障时反复失败 |
| D4 | 暂停用「按原因计数的门」控制 | 多个依赖可能同时故障，任一原因存在就保持暂停，避免先恢复的一方提前放行 |
| D5 | SCRIPT_RETRY 的流故障只暂停 `processor-uplink` | `processor-script-{pool}` 继续消费才能腾出空间，一起暂停会使流永远写满 |
| D6 | 处理断开信封时，若防抖到期时刻已过，不登记定时器，直接按到期规则判定 | 积压或崩溃重投时设备往往已重连并取消了该版本，登记只会得到 `SUPERSEDED`，漏掉应有的 OFFLINE |
| D7 | 防抖定时器的 `payload` 直接保存断开信封的原始字节 | 到期时沿用 mid、原因、节点与接收时间，不需要另存状态；重投时原定时器未到期则返回 `UNCHANGED`，已到期则返回 `SUPERSEDED`，都由原定时器触发 |
| D8 | 每个进程对每个租户最多 2 个在途脚本调用、每次最多 16 条。租户等不到名额，或者 `processor-uplink` 已经积压而该租户的名额连续用满 1 s、仍有调用在排队且积压没有缩短时，视为过载：它的消息转存 SCRIPT_RETRY，不占用批次；超出转存上限的部分按 6801 处理 | 批次名额由全部租户共用，等待一个慢脚本会拖住所有分区。只看等待时间不够：单次调用只有几十毫秒时，等待到不了时限，批次却一直被占用。2 个副本合计 4 个在途调用，等于 2 个 script-runner 副本给单个租户的执行名额。核算见第 6.8 节 |
| D9 | 脚本熔断的人工干预存放在 Valkey 控制表，各副本每 5 秒轮询 | 熔断是各副本的进程内状态。只广播一次时，之后启动的副本不知道已打开的熔断 |
| D10 | 干预的审计同步发布到 AUDIT 并等待 PubAck：执行前一条「已请求」，执行后一条实际结果 | processor 没有 PostgreSQL，不能使用 outbox；做法与登记见 ADR-0043 |
| D11 | 契约规定的取值（批大小、超时、投递次数、去重窗口、应答有效期）是代码常量，配置只开放容量与熔断参数 | 单独调整会破坏 MQ-53 算式或与 script-runner、connector 的约定 |
| D12 | 会暂停拉取的熔断关闭后设 60 秒观察期，期间第一次故障就重新打开；触发打开的消息留在本地，不 NAK | 依赖反复好坏时，消息不会在每次开合中都消耗一次投递 |

## 5. 领域模型

### 5.1 概念

| 概念 | 说明 |
|---|---|
| 信封 `Envelope` | 一条上行信封加来源：真实或模拟（由 subject 决定）、来自 UPLINK 或 SCRIPT_RETRY |
| 设备报文 `Message` | 对应一个 method 的请求或应答。JSON Topic 的信封含一条；透传信封解码后可含多条 |
| 判定结果 `Outcome` | 一条信封的处理结论：设备码、待发布事件（已编号）、应答、去重键、是否留下追踪及其内容 |
| 去重键 | （设备、method、报文 `id`、原始报文）的摘要，数据面契约 §9.1 |
| 防抖登记 | 对一次断开的定时器登记，身份为（租户、`debounce`、设备 ID），版本为断开会话的 epoch |
| 暂停门 `Gate` | 某个消费者是否可以拉取；持有一组暂停原因 |
| 脚本引用 `ScriptRef` | （租户、产品、脚本版本）；一条信封的解码与应答编码使用同一个引用 |
| 租户过载 | 某租户的脚本调用超出名额，继续等待会占住批次（判定条件见第 6.8 节） |
| 人工干预 `Override` | 对某产品某脚本版本熔断的打开或重置，带递增序号 |

### 5.2 判定结果

每条 `PUBLISH` 信封必有且只有一个判定结果，决定四件事：

| 结论 | 产出事件 | 应答设备 | 写去重记录 | 确认上行 |
|---|---|---|---|---|
| 接受（200，含宽松模式的部分丢弃） | 是 | 按 `sys.ack` | 是 | 确认 |
| 设备报文错误（400、404、412、413、460、501、61xx） | 否 | 按 `sys.ack` | 带 `id` 且属于去重范围时写 | 确认 |
| 脚本错误（6800～6802） | 自定义 Topic 照常产出 RAW，透传不产出 | 只有 `up_raw` 应答（第 6.5 节） | 否 | 确认 |
| 重复 | 否 | 按首次的 code | 否 | 确认 |
| 拒绝（模拟信封违规、Topic 无权限） | 否 | 否 | 否 | 确认 |
| 平台侧故障，事件全部确认之前 | 可能已部分发布 | 否 | 否 | 转存、保留或 NAK（第 7.2 节） |
| 平台侧故障，应答编码阶段 | 已全部发布 | 否 | 已写 | 同上；重新处理时只编码与应答 |
| 信封非法，或单个产品、脚本的数据损坏 | 否（`get_reply` 的 REPLY 除外，第 7.2 节） | 否 | 否 | `mq.Permanent`，进 DLQ |

## 6. 关键流程

### 6.1 批处理流水线

`processor-uplink` 与 `processor-script-{pool}` 使用同一流水线，每批最多 64 条，整批时限 10 s。

```mermaid
flowchart TB
  IN["一批信封（≤ 64）"] --> DEC["1 解码与来源核对"]
  DEC --> CFG["2 解析产品配置与物模型<br/>批内按产品合并，≤ 2 s"]
  CFG --> SPLIT{"需要脚本？"}
  SPLIT -->|"否，合为一组"| D4["4 查去重窗口 ≤ 0.4 s"]
  SPLIT -->|"是，每个租户一组"| S3["3 脚本解码或转换 ≤ 2.2 s<br/>需要时转存 ≤ 2 s"]
  S3 --> D4
  D4 --> N5["5 标准化（纯函数）<br/>需要时复核配置 ≤ 0.5 s"]
  N5 --> P6["6 发布事件并等全部 PubAck<br/>同时处理防抖 ≤ 2 s"]
  P6 --> R7["7 写去重记录 ≤ 0.4 s，推送 rt"]
  R7 --> E8["8 脚本编码应答，只有透传 ≤ 2.2 s<br/>需要时转存 ≤ 2 s"]
  E8 --> O9["9 应答设备，判定是否留下追踪"]
  O9 --> OUT["各组都完成后，合并发布追踪<br/>返回逐条结果"]
```

第 3 步起各组并行，互不等待。

1. **解码与来源核对**：反序列化信封并执行 `protovalidate`，核对 `ce-id` 等于 `mid`、`ce-tenant` 等于 `tenant_id`；任一不符用 `mq.Permanent`。按 subject 确定是否模拟（第 6.9 节）。
2. **解析配置**：收集批内不同的 `productKey`，并发取产品配置与物模型校验器（`pkg/productclient.Cache` 与 `CompiledCache`）。配置中的租户、产品 ID 与信封不一致时用 `mq.Permanent`。自定义 Topic 没有匹配的 Topic 类时先复核配置（第 6.3 节），计入本阶段时限。`CONNECT` 与 `DELIVERED` 不需要产品配置。
3. **脚本**：第 6.8 节。转存 SCRIPT_RETRY 的信封得到 PubAck 后即可确认，不再走后面的阶段。
4. **去重查询**：第 6.4 节。
5. **标准化与复核**：第 6.3 节。
6. **发布与定时器**：事件用 `PublishMsgAsync` 逐条发布；定时器每批至多一次 `ScheduleTimers` 与一次 `CancelTimers`；到期时刻已过的断开用一次 `LookupMany` 读会话，其中有设备重连时再读一次节点索引，合计 ≤ 1 s。三者并行，由登记结果或会话得出的 OFFLINE 随后发布，仍计入本阶段的 2 s。
7. **写去重记录与 `rt` 推送**：在该信封的事件全部收到 PubAck 之后、编码应答之前。编码遇平台侧故障而转存时，记录与推送都已完成。
8. **编码应答**：规则见第 6.8 节。剩余时间不足 2.2 s 时不发出编码调用，按重试返回。
9. **应答与追踪**：core 发布与 TRACE 异步发布，失败只计数，不影响确认。成功的报文默认没有追踪（第 6.6 节）。

每个阶段的截止时间取图中的上限与流水线截止时间中的较早者。流水线截止时间为开始处理后 9.7 s，比整批时限早 0.3 s，正好容纳脚本组不含转存的全部阶段。到时仍未完成的消息单独按「重试」返回（第 7.2 节），包括转存还没有得到 PubAck 的；派生 mid 与去重记录保证重新处理时结果相同。已完成的消息照常确认，因此一个阶段变慢不会使整批重投。

**在途发布的上限**：一条信封最多产出 500 条事件（第 6.3 节），一批最多 3.2 万条。EVENTS 与 SCRIPT_RETRY 的异步发布共用 3072 个名额，取不到时等待；TRACE 另有 1024 个名额，取不到时丢弃整条追踪消息并按其中的条数计数，因此 TRACE 停滞不影响 EVENTS。两者合计等于每个 NATS 连接的在途上限 4096（MQ-55）。名额只在发布得到结果（PubAck、错误，或 `pkg/mq` 的异步发布超时，默认 5 s）时由 `pkg/mq` 的完成回调归还，阶段超时放弃等待时不归还，否则实际未确认数会超过上限。批次返回后回调仍会执行，名额不会遗失。

### 6.2 Topic 路由

`protocol/topic.Classify` 给出 Topic 种类与 method。信封中的 `product_key`、`device_name` 必须与 Topic 中的一致，不一致时按拒绝处理（403）。

| Topic | 处理 | 应答 |
|---|---|---|
| `thing/property/post` | 属性上报 | `post_reply` |
| `thing/event/{eid}/post` | 事件上报 | `post_reply` |
| `thing/batch/post` | 批量上报 | `post_reply` |
| `thing/property/set_reply`、`thing/property/get_reply`、`thing/service/{sid}_reply` | 指令应答 | 无 |
| `thing/model/up_raw` | 透传上行 | `up_raw_reply` |
| `thing/model/down_raw_reply` | 透传应答 | 无 |
| `/{pk}/{dn}/user/{path}` | 自定义 Topic | 无 |
| `thing/history/post`、`thing/pack/post`、`thing/config/get`、`thing/deviceinfo/update`、`thing/deviceinfo/delete`、`thing/file/upload/request`、`thing/file/download`、`thing/cert/renew`、`thing/topo/add`、`thing/topo/delete`、`thing/topo/get`、`thing/sub/register`、`thing/job/update`、`thing/ota/firmware/get` | 不处理，记追踪 | 加 `_reply` 的 Topic 回 501 |
| `shadow/update` | 不处理，记追踪 | `shadow/get`，`method` 为 `reply`，501 |
| `thing/log/post` | 不处理，记追踪 | `log/post_reply`：产品未开启设备日志回 412，开启回 501 |
| `/ext/ntp/{pk}/{dn}/request`、`/ota/device/inform/{pk}/{dn}`、`/ota/device/progress/{pk}/{dn}` | 只计数、记追踪（501） | 无 |
| 其他 | 拒绝（403），记追踪 | 无 |

501 与 412 的应答只解析报文的 `id` 与 `sys.ack`：报文无法解析或没有 `id` 时应答的 `id` 为空字符串，`sys.ack` 为 0 时不应答。

### 6.3 标准化

输入为信封、产品配置、物模型校验器，输出为判定结果。规则来自协议 §4、§5 与数据面契约 §5.4、§5.6、§7.4，此处给出判定次序与边界。

**次序**：产品存在（404）→ 报文大小与结构（`protocol/alink`）→ `method` 与 Topic 一致 → 物模型已发布（6100）→ 报文 `ts` 可解析（6109）→ `params` 结构（460）→ 数量上限 → 逐数据点校验 → 组装事件 → 核对属性事件的展开字段数（`property/post`、`property/get_reply` 与 `batch/post` 各采样组）。前一步失败时返回该步的 code，不继续。

| 判定 | 规则 |
|---|---|
| 产品不存在 | 404，写追踪并确认，不重试。应答只解析 `id` 与 `sys.ack`，没有应答的 Topic 只写追踪，`up_raw` 用 `id` 为空的 JSON 应答 |
| 报文结构 | 不是合法 UTF-8（含字符串内的字节）、JSON 非法、重复键、缺少 `id` 或 `params`、`id` 不符合协议 §4.1、`version` 主版本不是 1、`method` 与 Topic 不一致：400；嵌套超过 16 层、`id` 超过 64 字节、`method` 超过 128 字节：413 |
| 报文 `id` | 接受字符串与 0～2^53 − 1 的整数，整数转为十进制字符串后用于应答、去重与事件 |
| 物模型未发布 | 物模型类上行与 `get_reply` 的属性提取：上行回 6100；`get_reply` 只产出 REPLY |
| 报文 `ts` | 只用于属性、事件与批量上报，指令应答不读取。缺省取接收时间；无法解析时整条回 6109；超前接收时间 5 分钟以上改用接收时间，置 `event_time_corrected` |
| `params` 结构 | 以下情形整条回 460，与校验模式无关：`params` 不是对象；事件缺少 `value`；`batch/post` 的 `properties` 或 `events` 不是对象，其成员不是数组，数据点不是对象，或数据点缺少 `value` 或 `time` |
| 数量 | `property/post` 超过 200 个属性、`batch/post` 超过 500 个数据点：413；两者没有任何数据点时回 200，不产出事件 |
| 透传信封的数量 | 逐元素判定之前先对全部解码元素计数：属性与批量上报按数据点计，属性获取应答计 2（REPLY 与 PROPERTY），其他元素与没有数据点的上报计 1。合计超过 500 时全部元素判为 413，不产出任何事件 |
| 属性 | 含 `value` 键的对象按包装形式解析（`get_reply` 除外）；类型、范围、标识符由 `protocol/tsl` 判定（6101～6103） |
| 事件 | 6105、6106 由 `protocol/tsl` 判定；级别取自物模型 |
| 数据点时间 | 取自身 `time`，没有时取报文 `ts`；超前的处理同报文 `ts`；无法解析或早于 2000-01-01 判为该点的 6109 |
| 严格模式 | 按报文中的出现次序取第一个错误的 code，整条不产出 |
| 宽松模式 | 丢弃非法数据点，其余照常，应答 200 并列出 `data.dropped`（`batch/post` 的 `{time}` 为原取值的 JSON 文本）；事件上报没有可丢弃的单位，非法时与严格模式相同 |
| 属性事件的展开字段 | 按[设备协议](../protocol/device-protocol-v1.md)第 5.1、5.3、5.6 节核对每条 PROPERTY 的最终取值，最多 8,192 个根属性与结构中的标量路径。`property/post` 与 `batch/post` 超限时整条回 413，不保留该请求的 PROPERTY、EVENT 或丢弃清单；`property/get_reply` 超限时保留 REPLY、丢弃派生 PROPERTY，不向设备应答，追踪记录 `code=413`、`reason=too_large`（不保留 `dropped` 列表），该条应答的全部属性点（含校验未通过与本次因超限丢弃的点）计入 `iot_processor_points_total{kind="property",result="dropped"}`。未知标识符仍触发复核。透传解码时其余元素独立判定，只有保留的事件参与编号，`get_reply` 超限不污染同批其他请求元素的聚合应答码 |
| `ts` 过早时的 `property/post` | 各数据点按上面三行判定：自带合法 `time` 的属性仍然产出。此时 PROPERTY 的事件时间改用接收时间，置 `event_time_corrected` |
| 迟到 | `property/post` 按事件时间、`batch/post` 按每组时间、事件按自身时间与接收时间比较，落后超过产品迟到阈值置 `backfill` |
| `event_time_corrected` | 事件时间或其中任一数据点的时间被改用接收时间时为 true |
| 布尔 | 上行始终接受 `true` / `false` 与 0 / 1；产品的「布尔按整数下发」只影响下行 |
| 批量拆分 | 属性按校时后的 Unix 毫秒分组，各组按该毫秒在报文中首次出现的顺序排列。若组内有点经校时改用接收时刻，事件时间和全组采样时间都保留该接收时刻的原始精度。属性组在前，设备事件在后。`dropped` 只放在第一条 PROPERTY，并写入追踪 |
| 同一时刻的重复点 | `batch/post` 中同一属性的多个合法数据点经时间修正后 `time` 相同时合并为一个。标量与数组取靠后的值，struct 按字段合并，同一字段取靠后的值，与时序库按列覆盖的结果一致。空对象不移除已有字段，两个空对象合并仍为 `{}`。被合并的点不列入 `dropped`。规则运行时把一条事件内重复的标识符判为永久错误，整条上报不参与判断，设备的窗口规则重新计时，因此不能输出重复点。设备事件不合并 |
| `dropped` 的上限 | 应答、PROPERTY 与追踪相同：标识符截断到 64 字节，`{time}` 截断到 32 字节，最多 500 条，超出的省略；空字符串键按未知标识符判定，写作 `(empty)`。只有未知标识符过多的 `get_reply` 会超出 500 条 |
| 指令应答 | 报文结构不合法（code 同上），`id` 为空或缺少 `code`（400）时只写追踪并确认，不产出事件；其余一律产出 REPLY，不校验服务输出（command 同样原样返回） |
| `command_mid` | 产品开启「数字 ID 兼容」时留空，否则复制报文 `id` |
| `get_reply` | 先产出 REPLY；`code` 为 200、`data` 是对象、至少一个取值合法且展开字段不超过 8,192 时再产出 PROPERTY，全部时间取接收时间，不受校验模式影响。`data` 的取值一律按直接取值解析：`{value, time}` 形式的对象不拆包装，按物模型判为不合法并列入 `dropped`。展开字段超过 8,192 时保留 REPLY、丢弃 PROPERTY，追踪记 `code=413`、`reason=too_large`，全部属性点计入 `iot_processor_points_total{kind="property",result="dropped"}`。解码出的 `thing.property.get` 应答相同 |
| 编号 | 一条信封的全部事件按产出次序从 0 编号：第 0 条沿用信封 mid，第 i 条（i ≥ 1）为 `idgen.Derive(信封 mid, i)` |

字段数核算只依赖本次规范化的结果，不增加状态转换。发布、重投与确认沿用第 6.12 节的处理计划和 [ProcessorCommit](tla/command/ProcessorCommit.tla) 的提交次序。模型不展开属性值，计数与应答边界由回归测试核对。

**按失败复核**：以下三种情况可能是本副本的产品配置缓存落后，流水线按 ADR-0033 约定 2 调用 `productclient.Cache.Recheck`（每副本每产品 10 秒一次）：

- 属性上报、批量上报或 `get_reply` 中出现物模型没有的属性标识符，不论校验模式；
- 事件标识符不存在（6105）；
- 自定义 Topic 没有匹配的 Topic 类，在第 6.1 节第 2 步复核。

批内按产品合并、并发执行，合计不超过 0.5 s，含取新版本物模型与编译。得到更大的 `revision` 或物模型版本时用新配置重新判定一次；超时、出错或没有更新时维持原判定。回源不随等待方取消，超时后的结果仍写入缓存，供后续消息使用。其他错误不触发复核，由广播与 5 分钟 TTL 保证更新。

### 6.4 去重

- **范围与键**按数据面契约 §9.1。透传信封以解码结果中第一个带 `id` 的元素为键；没有 `id`、自定义 Topic 与模拟信封不去重。
- **批内合并**：同一批中去重键相同的消息先归为一组，只处理第一条，其余等待并使用它的 code。第一条因平台侧故障没有结论时，整组按同一方式处理。
- **记录**：首次应答的 code 与首次信封 mid 的末 2 字节，后者用来区分记录由谁写入。
- **查询**：设信封接收时间在分桶 b，查询 b − 2 到 min(处理时刻所在分桶, b + 2) 的每个分桶，每桶一次 `HGET`，整批放在一个 pipeline。处理及时的消息查 3 个分桶；经过退避、转存或积压的消息会多查 1～2 个，因为设备的重发可能已先被处理，并写入更晚的分桶。
- **命中其他信封写入的记录**：设备重发。不产出事件，按首次的 code 重新应答，留下追踪并置 `duplicate`。
- **命中本信封写入的记录**：事件已发布，是否留下追踪也已判定（第 6.6 节），只重新编码并应答，结果计为 `ok`。应答编码阶段转存或退避、写入记录后崩溃都属于这种情况。
- 两种命中的应答都不含 `data.dropped`。
- **写入**：`HSETNX` 加 `EXPIRE 900`，在事件全部确认之后，编码与发出应答之前，写入分桶 b。
- **Valkey 故障**：跳过去重，计 `iot_processor_dedup_errors_total`，照常处理。重复上报由派生 mid、TDengine 覆盖写与最新值比较吸收，事件类可能多一行（数据面契约 §12.2）。

### 6.5 提交次序与应答

```mermaid
sequenceDiagram
  autonumber
  participant U as UPLINK_p
  participant P as processor
  participant E as EVENTS_p
  participant S as scheduler
  participant V as Valkey
  participant R as script-runner
  participant C as connector
  participant T as TRACE_p
  U->>P: 一批信封
  P->>V: 查去重窗口
  par 事件
    P->>E: 逐条异步发布（Nats-Msg-Id 为派生 mid）
    E-->>P: 全部 PubAck
  and 防抖
    P->>S: ScheduleTimers、CancelTimers 各至多一次
    S-->>P: 逐条结果
  end
  P->>V: 写去重记录
  P-)P: core 发布 rt.tenant.prop 或 rt.tenant.status
  opt 透传
    P->>R: EncodeRaw
    R-->>P: 二进制应答
  end
  P-)C: iot.down.node（SYSTEM_REPLY）
  opt 本批有需要留下的追踪
    P-)T: MessageTraceBatch
  end
  P->>U: 逐条 ack
```

- **不应答**的情形：`sys.ack` 为 0、遗嘱（`mqtt.will` 为 1）、模拟信封、信封缺少 `node` 或 `connection_id`、该 Topic 没有应答（第 6.2 节，含 `down_raw_reply`）。`up_raw` 解码失败或遇到租户侧脚本错误时无法得知 `sys.ack`，视为需要应答（协议 §10.3），其余各项照常适用。
- **应答字段**按数据面契约 §7.3：QoS0，有效期为发送时间加 10 秒，`connection_id` 取原信封。应答时连接已断开或变化时由 connector 丢弃。
- **应答报文**：`{"id","code","msg","data"}`，`msg` 为固定的英文短句加出错的标识符（截断到 64 字节），不含报文的其他内容。`data` 在宽松模式下为 `{"dropped":[…]}`，其余为 `{}`。
- **`rt` 推送**：PROPERTY 发往 `rt.{tenant}.prop`，STATUS 发往 `rt.{tenant}.status`，消息体与头和 EVENTS 中的一致。模拟的 PROPERTY 同样推送，供调试页面显示。

### 6.6 报文追踪

`PUBLISH` 信封处理结束时，满足以下任一条件才产生一条 `MessageTrace`（[ADR-0054](../adr/0054-exception-only-message-traces.md)）。其余报文处理成功，由产出的事件说明结果，不构造也不发布追踪。没有数据点的上报（第 6.3 节）与解码为空数组的透传报文也按成功处理，既没有事件也没有追踪。

| 条件 | 判定 |
|---|---|
| 处理失败 | `code` 不是 200 |
| 有附加原因 | `code` 为 200 而 `reason` 非空：应答编码失败（`reply_encode_failed`） |
| 部分丢弃 | `dropped` 非空 |
| 重复 | 设备重发，命中其他信封的记录或与同批的其他信封合并（第 6.4 节），本次不产出事件 |
| 模拟报文 | 按第 6.9 节处理的信封，在线调试以追踪取得处理结果 |
| 产品开启调试 | `runtime.debug_enabled` 为 true。记录全部报文，只用于联调 |

- **判定时机**：去重记录写入、应答编码结束之后。事件全部确认之前的转存、保留、NAK 与进 DLQ 不产生，由最终处理它的那一次判定。应答编码阶段转存或退避时按当时的结果判定；重新处理命中本信封的去重记录时不再产生，期间产品开启调试，或者补编码仍然失败，也不补记。
- **合并发布**：整批各组都处理完成后，把分区与租户都相同的合并为一条 `MessageTraceBatch` 发布，编码后超过 64 KiB 时拆分（ADR-0047）。
- `payload` 只在产品开启调试，或 code 不是 200 时填写，超过 16 KiB 截断。其他条件产生的追踪只有元数据。
- `code` 对不需要应答的报文同样填写：指令应答为 200、400 或 413，只计数的 Topic 为 501，自定义 Topic 为 200 或脚本错误码。
- `reason` 为有限的固定值：`invalid_payload`、`method_mismatch`、`invalid_params`（460）、`too_large`、`tsl_not_published`、`tsl_rejected`、`time_invalid`、`product_not_found`、`not_implemented`、`feature_disabled`、`script_missing`、`script_failed`、`script_timeout`、`script_circuit_open`、`script_tenant_busy`（`script_*` 各项的来源见第 6.8 节）、`reply_encode_failed`、`simulated_forbidden`、`topic_forbidden`。
- `process_latency` 与时延指标取 max(0, 当前时间 − `receive_time`)，两者来自不同节点的时钟。取值时刻为事件全部 PubAck 时；不产出事件的信封为判定完成时。命中本信封去重记录的重新处理不再记样本。

透传信封解码后含多个元素时：

| 取值 | 规则 |
|---|---|
| 追踪 `code` | 全部元素按次序第一个不是 200 的 code，都成功为 200。模拟信封丢弃了应答元素时固定为 403（`simulated_forbidden`） |
| `method`、`device_message_id` | 取作为去重键的元素；没有元素带 `id` 时 `method` 取第一个元素，`id` 为空；解码失败或超过长度上限（第 6.3 节）时为空 |
| 去重记录 | 应答的聚合 code（数据面契约 §5.9）；没有需要应答的元素时为追踪 `code` |

指标 `iot_processor_messages_total` 的 `result` 由追踪 `code` 决定，没有留下追踪的报文同样计数。

### 6.7 连接状态与离线防抖

`CONNECT`、`SUB_LOGIN` 产出 ONLINE（`reason` 为 `connect`），并以 `max_version = epoch − 1` 取消定时器；取消失败只计数。断开原因的分类按数据面契约 §5.2，不在表中的原因按需要防抖处理并记日志。

```mermaid
flowchart TB
  A["断开信封（epoch e，接收时间 t）"] --> B{"原因立即离线？"}
  B -->|"是"| OFF["发布 OFFLINE(e)"]
  B -->|"否"| C{"取得产品配置？"}
  C -->|"取不到：不可用或配置损坏"| DEG["降级：发布 OFFLINE(e)<br/>cause 为 product_config"]
  C -->|"产品已删除，或防抖为 0"| OFF
  C -->|"是，防抖 D"| F{"当前时间 ≥ t + D？"}
  F -->|"是"| J["读会话注册表"]
  F -->|"否"| R["ScheduleTimers<br/>version = e，到期 = t + D"]
  R -->|"CREATED REPLACED UNCHANGED"| ACK["确认，等待到期"]
  R -->|"SUPERSEDED"| ACK2["确认，不产出"]
  R -->|"不可用、超时、熔断打开"| DEG2["降级：发布 OFFLINE(e)<br/>cause 为 scheduler"]
  R -->|"QUOTA_EXCEEDED"| DEG3["降级：发布 OFFLINE(e)<br/>cause 为 quota"]
  T["TimerFired（到期时刻 F）"] --> J
  J -->|"读取失败或熔断打开"| DEG4["降级：发布 OFFLINE(e)<br/>cause 为 session_read"]
  J --> K{"存在 epoch 大于 e、<br/>上线时间 ≤ F + 1 s 的会话？"}
  K -->|"是"| L{"会话所在节点<br/>租约有效？"}
  K -->|"否"| OFF
  L -->|"是"| N["确认，不产出"]
  L -->|"否"| OFF
  L -->|"读取失败或熔断打开"| DEG4
```

- **到期时刻已过（D6）**：例如 processor 在处理断开信封时被杀，30 秒后重投，设备在第 20 秒（防抖 5 秒之外）重连并取消了更低版本。此时登记得到 `SUPERSEDED`，这次断开就没有 OFFLINE。直接按到期规则判定，上线时间晚于 `t + D + 1 s`，正确产出 OFFLINE(e)。回收者处理大量过期会话时也不再产生只会立即到期的登记。
- **已登记、到期而尚未投递时重连**：scheduler 分片接管最长 20 秒，期间 `CONNECT` 的取消或更高版本的登记会先到达。scheduler 保证已过到期时刻的版本仍投递一次（[scheduler 设计](scheduler.md) §5.3「补投递」），processor 照常按 `fire_time` 判定，不会漏掉 OFFLINE。
- **同一批内同一设备有多条未到期的断开**：只登记 epoch 最大的一条，其余按 `SUPERSEDED` 处理，因为更大的 epoch 说明设备已在到期前重连。同一 epoch 重复（回收者补发）时登记后到的一条。
- **`payload` 与到期核对**：`payload` 为断开信封的 protobuf 字节，超过 4096 字节时去掉 `properties`。到期时核对租户、设备 ID 与 epoch 和 `TimerFired` 的字段一致，不一致或 `kind` 不认识时用 `mq.Permanent`。
- **配额误拒**：scheduler 按近似计数判定配额，租户的定时器刚释放时约 3 秒内仍可能得到 `QUOTA_EXCEEDED`（ADR-0044），按图中降级处理，只使短暂断开也显示离线。
- **会话归属**：注册表条目的 `tid`、`did` 与定时器的设备不一致时（同名重建），视为没有会话。
- **节点租约**：宕机节点可能留下没有索引的会话条目，回收者不会再为它补发离线（[connector 设计](connector.md#610-节点租约与回收者)第 6.10 节）。因此要确认会话所在节点仍然有效，才以已重连为由不产出。用 `Reader.Nodes` 读节点索引中尚未到期的节点，整批至多一次，没有设备重连时不读，不随设备数增加往返。必须先读会话再读节点索引。颠倒或并行时，节点可能在两次读取之间被回收，迟到的登记会被误认为已重连。健康节点的索引短暂缺失时多产出一条 OFFLINE(e)，处理同下文的已知偏差。
- **OFFLINE 的内容**沿用断开信封的 mid、epoch、原因、节点与接收时间。登记实际成功而响应丢失时，降级与到期产出的是同一条事件。
- **已知偏差**：以下情况会多产出一条 OFFLINE(e)。它的 epoch 不大于已有状态，device 按 epoch 合并，不影响设备状态，只使 `status_log` 多一行：
  - 设备已在防抖期内重连，但所在节点的索引缺失或暂时没有续约；
  - 回收者对已经按到期处理过的会话再次补发断开；
  - 设备在防抖期内重连后又断开，之后断开信封才被重投或从积压中处理，或者 `TimerFired` 才被重投。此时注册表中已没有防抖期内的那个会话。

### 6.8 脚本处理与 SCRIPT_RETRY

**调用规则**

- 透传信封调用 `DecodeRaw`，开启脚本的自定义 Topic 调用 `TransformPayload`。每个租户组按 `ScriptRef` 与入口函数分成若干次调用，并发经 `pkg/scriptclient` 发出，不重试。
- 每次调用最多 16 条、输入合计不超过 3.5 MiB。单条执行上限为 50 ms，script-runner 为 16 条保留 950 ms 的执行预算，等待与回源不占用它（[script-runner 设计](script.md) §6.1），因此合规的脚本不会因整批预算用尽得到 6802。
- 发出之前由 `pkg/scriptclient` 依次取得本租户名额（每进程 2 个）与池名额（每进程每池 32 个），合计最多等待 200 ms。名额由 `processor-uplink` 与 `processor-script-{pool}` 共用，解码、编码、转换都计入。租户名额占满时，等待中的同一脚本版本、同一函数的调用在得到名额时合并为一次请求，合计仍不超过 16 条与 3.5 MiB；停顿后各批次同时排出的小调用因此只占用很少几次。取得名额后总以完整的 2 s 超时发出，等不到则不发出，不会有调用因剩余时间不足而得到 `TIMEOUT` 或 `DEADLINE_EXCEEDED`。
- `script_version` 为 0 时不调用，直接判为 6800；不以产品的 `data_format` 判断。
- 自定义 Topic 按产品配置中有发布权限的 Topic 类匹配。复核后仍没有匹配的类时，真实信封按未开启脚本处理，照常产出 RAW，因为 connector 已做过 ACL；模拟信封没有经过 connector，拒绝（403）。
- 解码输出先按第 6.3 节计数，再按数据面契约 §5.9 逐元素判定并聚合应答。

**结果的处理**

| 结果 | 解码与转换 | 应答编码（事件已发布，去重记录已写） |
|---|---|---|
| 租户侧错误：逐条失败、整批的 `SCRIPT_NOT_FOUND`、`SCRIPT_COMPILE_FAILED`、`SCRIPT_CIRCUIT_OPEN`，调用方侧租户熔断 | 按 6800～6802 处理 | 改用 JSON 应答，code 保留处理结果 |
| 租户过载，脚本没有执行：200 ms 内等不到本租户的名额，或得到 `SCRIPT_TENANT_BUSY` | `processor-uplink`：转存并进入旁路，见下文；`processor-script-{pool}`：退避重试，第 20 次投递仍如此时按 6801 处理，不进 DLQ | 改用 JSON 应答。转存后须重新解码，会加重该租户的过载 |
| 平台侧故障：数据面契约 §5.9 所列各项，或池名额等不到（没有发出请求，不计入按池熔断） | `processor-uplink`：转存；`processor-script-{pool}`：熔断打开时 `mq.Hold`，关闭时退避重试 | 同左；重新处理时命中本信封的去重记录，只编码与应答 |
| 重试不会成功：源码摘要或版本不符（带 `cause=source_mismatch` 的 `INTERNAL`，只涉及一个脚本版本）、`INVALID_ARGUMENT`（调用方缺陷）。其他 `INTERNAL` 属于平台侧故障 | `mq.Permanent`，进 DLQ，重新发布脚本或修复缺陷后重放 | 改用 JSON 应答 |

设备码与追踪 `reason` 按来源确定，`pkg/scriptclient` 在逐条结果中给出来源：

| 来源 | 设备码 | `reason` |
|---|---|---|
| `script_version` 为 0、`SCRIPT_NOT_FOUND` | 6800 | `script_missing` |
| 逐条 `EXCEPTION`、`OUTPUT_INVALID`、`OUTPUT_TOO_LARGE`，`SCRIPT_COMPILE_FAILED`，解码出的元素按数据面契约 §5.9 判为 6801 | 6801 | `script_failed` |
| 逐条 `TIMEOUT` | 6802 | `script_timeout` |
| `SCRIPT_CIRCUIT_OPEN`、调用方侧租户熔断打开（含人工打开） | 6801 | `script_circuit_open` |
| 租户过载且超出转存上限，或第 20 次投递仍过载 | 6801 | `script_tenant_busy` |

编码阶段转存的信封如果没有去重记录（写入失败、超过 15 分钟，或报文不带 `id`），重新处理时按派生 mid 再次发布相同的事件。

**平台侧故障的处理**

```mermaid
sequenceDiagram
  autonumber
  participant U as UPLINK_p
  participant P as processor
  participant R as script-runner 池 p0
  participant SR as SCRIPT_RETRY
  U->>P: 含池 p0 租户的透传信封
  alt 池熔断关闭
    P->>R: DecodeRaw
    R--xP: 平台侧故障
  else 池熔断已打开
    P->>P: 不调用
  end
  P->>SR: 原信封，头不变（iot.scriptretry.p0）
  SR-->>P: PubAck
  P->>U: ack，不应答设备
  loop 池熔断打开期间，按 2 s 至 30 s 的间隔
    P->>R: gRPC 健康检查（不带租户输入）
  end
  R-->>P: 连续 3 次成功，熔断关闭
  P->>P: 恢复 processor-script-p0 拉取
  SR->>P: 重新处理，应答设备
```

- 每个池一个 `processor-script-{pool}`，启动时按配置的池列表创建，该池熔断打开时暂停。
- **退避**：`processor-script-{pool}` 对平台侧故障返回普通错误，由 `pkg/mq` 按投递次数指数退避（MQ-49），20 次投递约 1 小时。不使用错误中的 `retry_after_ms`（1～2 s）：`mq.Retry` 是固定延迟，会在一分钟内用完全部投递次数。
- 池的探测由 `pkg/scriptclient` 在后台执行，不依赖业务流量：`processor-uplink` 在熔断打开时直接转存，`processor-script-{pool}` 已暂停，都不会发出调用。健康检查只说明进程可用，不含 script-runner 回源 product；关闭后仍失败时，由观察期立即重新打开（第 7.1 节）。

**租户过载与慢脚本**

一个租户的设备分布在全部分区。脚本耗时不超过 50 ms 就不会触发 script-runner 的熔断，但足以让含该租户的批次长时间占用名额，因此由 processor 限制单个租户的占用：

- **旁路**：满足以下任一条件时，`processor-uplink` 此后 30 秒不再为该租户调用脚本，消息直接转存 SCRIPT_RETRY，由 `processor-script-{pool}` 处理；30 秒后恢复尝试。
  - 某次调用因租户过载而没有执行（上文结果表）。
  - `processor-uplink` 已经积压且没有在追赶，而主消费为该租户发出的未完成调用（含等待名额的）多于 2 个的状态已经连续保持 1 s。积压在每批开始处理时判断：批内首次投递的最早一条消息，`receive_time` 距今超过 500 ms。单次调用只有几十毫秒时等待到不了 200 ms，靠这个条件发现。重投的消息本来就旧，不参与判断。补处理每批同时发出多次调用，不计入这个条件，否则旁路到期后会立即重新进入。
  - 正在追赶指：以 500 ms 为一个窗口，主消费各批最早消息的最大年龄比上一窗口小 10% 以上，按这个速度 5 秒内能追上。依赖停顿后 16 个批次同时追赶，每个租户的调用会持续排队，但脚本并非供不应求，积压随之缩短；脚本供不应求时积压持平或增长。用满至少 1 s，使比较的两个窗口都在停顿结束之后。
- **整池能力不足**：`processor-uplink` 已经积压，且某个池未完成的调用多于 32 个时，本批中该池的脚本消息按平台侧故障转存。这时没有租户占满自己的名额，而是各租户的脚本合计超出池的执行能力。
- 暂停较久、积压在 5 秒内追不上，而恢复后的追赶使名额持续用满时，同样触发以上条件：脚本消息延后处理，不丢失，`processor-uplink` 更快追上。
- **转存上限**：满足以下任一条件时，过载租户的消息不再转存，按 6801 处理。平台侧故障的转存不受限制。
  - 该租户的待补处理时间超过 15 分钟。每个进程为每个过载租户累计：转存一条加上该租户最近的单条平均耗时（解码、编码两次调用除以 2 个名额），随时间等速减少。积压因此能在约 15 分钟内补完。
  - SCRIPT_RETRY 已用一半（1 GiB）。另一半留给平台侧故障。不论过载租户的报文多大，都不会写满这个流而使全部租户停顿。每 5 秒查询一次用量，期间加上本进程新转存的字节。
- **对其他租户的影响**：同池其他租户因平台侧故障转存的消息可能排在过载租户之后，延后约 15 分钟，不丢失；多个租户同时过载时会更久。过载租户的转存用完一半容量后，其他也已过载的租户超出名额的消息同样得到 6801。

核算（1 万 msg/s，透传 10%，2 个副本，每个副本 16 个批次名额；每次调用的固定开销按 3 ms 估算，未注明时每条报文 1 KiB；非脚本消息的 P99 与消息年龄由离散事件仿真得到，由 PR-8 实测校准）：

| 场景 | 结果 |
|---|---|
| 正常负载，透传全部属于一个单条 1.2 ms 的租户 | 每进程 500 条/秒，每次调用约 6 条、10 ms，解码加编码占用约 1.7 个名额；消息年龄最大约 0.15 s，不触发过载。批次更小时固定开销占比升高，但名额等待会让下一批凑得更多 |
| 某租户占 10% 流量、单条 2 ms，或占 5%、单条 5 ms | 名额分别只够处理到达量的约 91%、77%。由积压条件进入旁路，非脚本消息 P99 约 0.2 s，`processor-uplink` 不再积压；转存净增约 90、115 条/秒，至少约 50 分钟后才达到转存上限 |
| 只剩 1 个 processor 副本，透传全部属于一个单条 1.2 ms 的租户 | 一个进程约能处理 720 条/秒，到达 1000 条/秒。由积压条件进入旁路，非脚本消息 P99 约 0.4 s，转存净增约 280 条/秒，另一个副本恢复后补完 |
| 一个池的 200 个租户共占 5% 流量，单条都是 8 ms | 没有租户占满名额，合计超出一个池的执行能力。由整池条件转存，非脚本消息 P99 约 0.6 s，`processor-uplink` 积压不持续增长，由 `IotScriptRunnerUnavailable` 告警 |
| 4 个 processor 副本、script-runner 只剩 1 个副本，透传全部属于一个单条 1.2 ms 的租户 | 8 个调用共用 2 个执行名额，每次最多 16 条、约 22 ms，最多等待 3 × 22 ≈ 66 ms，低于 script-runner 的 550 ms 准备时间，不会得到 `SCRIPT_TENANT_BUSY` |
| 某租户占 1% 流量，单条 45 ms | 到达 100 条/秒，补处理能力约 44 条/秒，约 12 分钟后超出部分得到 6801；转存积压不超过约 4 万条（39 MiB）。旁路期间不占用批次名额，每 30 秒的一次尝试约占名额总时间的 2% |
| 同上，每条报文 64 KiB | 净增约 3.5 MiB/s，约 5 分钟后达到 1 GiB，此后只按补处理速度继续转存，其余得到 6801；SCRIPT_RETRY 仍有 1 GiB 供平台侧故障使用 |
| UPLINK 积压 20 分钟后以 3 万条/秒恢复，透传全部属于一个单条 1.2 ms 的租户 | 转存积压最多约 94 万条（0.9 GiB），待补处理时间约 11 分钟，两项上限都没有达到，不丢消息 |

### 6.9 在线调试注入

- subject 为 `iot.up.{p}.sim` 或 `iot.scriptretry.{pool}.sim` 的信封按模拟处理，忽略信封中的 `simulated` 取值；真实 subject 上 `simulated` 为 true 的信封拒绝。
- 模拟信封只接受 `PUBLISH`，Topic 限于属性、事件、批量上报、`up_raw` 与设备有发布权限的自定义 Topic。其余一律拒绝：计数，`PUBLISH` 另记追踪（403）。
- `up_raw` 解码出的应答元素（带 `code`）逐个按 403 丢弃，同一信封的请求元素照常处理。
- 照常校验、发布事件与推送，事件带 `simulated`；不查去重窗口，不应答，不登记定时器。
- 脚本执行与真实上行共用脚本版本的熔断与租户名额：反复注入使脚本失控的报文，会使该产品的真实透传上行一起被熔断（device 设计第 14 节已知缺口）。

### 6.10 脚本熔断的人工干预

脚本超时、抛出异常或内存超限由 script-runner 在执行子进程中隔离并自行熔断（ADR-0042）。processor 侧的自动熔断由 `pkg/scriptclient` 在每个副本内维护，只针对反复造成 script-runner 服务进程退出的脚本（数据面契约 §8.3）。只有部分输入造成退出时，成功的调用会清零计数，熔断不会自动打开，需要人工处理。

```mermaid
sequenceDiagram
  autonumber
  participant O as 平台管理员（经 apigw）
  participant A as processor 副本 A
  participant PR as product
  participant N as AUDIT
  participant V as Valkey 控制表
  participant B as 全部副本
  O->>A: OpenProcessorScriptCircuit（产品，脚本版本）
  A->>A: 校验主体为平台管理员，租户取自主体
  A->>PR: ResolveProductConfig（租户，产品 ID），不经缓存
  alt 产品不属于该租户
    A-->>O: PROCESSOR_PRODUCT_NOT_FOUND
  else 版本不是当前已发布版本
    A-->>O: PROCESSOR_SCRIPT_VERSION_MISMATCH
  end
  A->>V: 读该产品的当前记录与总条数
  alt 该版本已是手动打开
    A-->>O: 当前记录，不审计、不写入
  else 需要新增一条，但控制表已满且清理后仍满
    A-->>O: QUOTA_EXCEEDED
  else 请求剩余时间不足 1.5 s
    A-->>O: UNAVAILABLE，未执行
  end
  Note over A,V: 以下步骤不受请求取消与超时影响
  A->>N: 审计 open_requested（前值为当前记录），等待 PubAck
  alt 审计发布失败
    A-->>O: UNAVAILABLE，未执行
  end
  A->>V: Lua：写入干预并取得递增序号
  A->>N: 审计 opened（实际结果），等待 PubAck
  A-->>O: 最近一次干预
  loop 每 5 秒
    B->>V: HGETALL
    B->>B: 按序号应用未处理过的干预（OpenCircuit 或 ResetCircuit）
  end
```

- **打开**：该脚本版本的消息按 6801 处理，不调用 script-runner，也不做半开探测。探测对只有部分输入出问题的脚本会成功并关闭熔断，使人工打开失去作用。
- **重置**：清除该版本的打开、疑似与计数状态，恢复自动判定。上次重置之后自动熔断可能再次打开，因此重复重置照常审计并写入，不视为无操作。
- **新版本不受影响**：熔断键含脚本版本，租户发布新脚本后按新键重新计数。
- **轮询失败**：保留已应用的状态，计 `iot_processor_script_override_sync_failures_total` 并告警。控制表整体丢失时，已应用打开的副本保持打开（缺少记录不等于重置），新启动的副本不知道该干预；Valkey 恢复后按 runbook 重新提交。
- **启动**：开始消费前先读取一次控制表，2 秒内读不到则继续启动，由轮询补上。
- **控制表已满**：只在需要新增一条而条数达到 1000 时清理。取时间最早的 50 条打开记录向 product 并发核实（同时最多 10 个，合计 500 ms），产品已删除或脚本版本已更新的，在内容未变的条件下删除；到时没有结果的保留。删除记录不改变各副本已应用的状态。Lua 写入时再检查一次上限，防止并发超出。
- **时限**：apigw 传来的请求时限为 5 s。
  - 前置检查使用请求的 context：向 product 核实目标产品 1 s，每次 Valkey 操作 500 ms（含重试），加上清理控制表合计最多 3 s。
  - 发布「已请求」审计之前，请求剩余时间不足 1.5 s 时不执行，返回 `UNAVAILABLE`。
  - 从发布「已请求」审计起，使用 `context.WithoutCancel` 派生、时限 2.5 s 的 context：两次审计各 1 s，写控制表 500 ms。处理函数在第二次审计结束后才返回，因此客户端断开后仍会写入实际结果，超出请求时限的只可能是第二次审计。
- **写入失败**：请求没有发出时返回 `UNAVAILABLE`，未执行；已发出但超时或连接中断时返回 `TIMEOUT`，结果未知，运维先读取再决定是否重试，重复提交得到相同状态。执行后的审计记录写明实际结果（第 10 节）。

### 6.11 启动与退出

1. 加载配置，连接 NATS，以 `mq.VerifyStreams` 校验 `UPLINK_0`～`UPLINK_{P-1}`、`EVENTS_0`～`EVENTS_{P-1}`、`TRACE_0`～`TRACE_{P-1}`、`TIMERS`、`SCRIPT_RETRY`、`DLQ`（永久错误）与 `AUDIT`（人工干预的审计）。缺失或参数不一致时列出具体的流并退出。
2. 订阅 `dom.product.product.changed`，读取人工干预，启动按池探测与各熔断的探测循环。
3. 启动消费者与 gRPC 服务，进入就绪。product、scheduler、script-runner、Valkey 不可用不阻止启动，由熔断与降级处理。
4. 退出：停止拉取，等待处理中的批次完成（不超过 10 s），等待异步发布的确认，关闭连接。留在本地未处理的消息由服务端在 AckWait 后重投。

### 6.12 启用 P3 的上行处理

首次启用先按[上行完整性方案](p3-ingest.md)第 7 节停发、排空并登记来源代。启动时将只读激活清单与显式配置、实际流逐项比对，检查分区数、创建时间、位序、副本数、关闭边界和技术流配额。任一不符均退出。保持 P2 配置的实例不签发来源、逐点资格或处理凭证，切换时须先撤销旧实例的写权限。

启动时和运行期间每 10 秒，业务连接和技术连接各自核对 UPLINK、SCRIPT_RETRY、EVENTS、计划、关闭边界与凭证流的物理身份。两端均关闭重连发送缓冲。任一连接断开、重连或暂时无法核实时，暂停拉取、业务发布、新计划与凭证，并让就绪检查失败。此后逐秒复查，双端核对通过且校验期间没有再次切换连接才能恢复。已经确认流重建、数据丢失或位序回退时，原进程保持暂停。核账后重新启动，来源代变更还须按切换步骤重新部署。

```mermaid
flowchart TD
  I["核实当前投递与首次 UPLINK 位置"] --> P{"已选中规范化结果？"}
  P -->|否，且原位置开放| C["解析、验模、计算逐点资格并竞争完整计划头"]
  P -->|是| R["校验原文、阶段、输出清单与摘要"]
  C --> R
  R --> G{"关闭边界的条件写是否确认？"}
  G -->|否| H["保留源项，下一次重新核实"]
  G -->|是| O["按原字节发布、执行固定转存或只补应答"]
  O --> A{"所有必需的发布均已确认？"}
  A -->|否| H
  A -->|是| B["按实际来源合并成功序号及下游水位"]
  B --> V{"处理凭证是否获确认？"}
  V -->|是| K["确认源项"]
  V -->|否| H
```

图中主线适用于新鲜或已选定的 PUBLISH。重放缺少选定证据时不得创建新决定。已关闭的原始重投和可信重复转存只补当前物理位置的完成凭证。非 PUBLISH 沿用原有状态机，成功后同样等待凭证。模拟输入只保存跳过业务处理的决定，调试输出显式携带模拟标记和不合格位。

- 真正执行状态机前，逐一核对 mid、租户、产品及设备身份均为 RFC 4122 变体的 UUIDv7。实际上下线要求会话代次大于零。受控重放由 data-api 登记原位置保护，直到新物理位置获得连续证明。若原位置已关闭，未经证明的重放隔离。JetStream 再次投递已关闭的重放 U 时，只为该 U 补凭证。
- 恢复已选计划时，用其中待记账的去重键初始化批内索引。新到的同键设备重发必须等原项发布成功后才可选定重发结果。已有的两个独立决定保持各自原字节。
- 在 `internal/biz/normalize.go` 确定每个点的有效采样时间后计算 `rule_eligible`。当且仅当信封非模拟、事件非补传，且接收毫秒值减去采样毫秒值在零和本次产品阈值之间时为真，含两个端点。控制资格缺席时下游不可补算。
- `internal/biz/ingest.go` 将普通上报按来源分区分为两组，新设备加入较短的一组。同一设备所有输入保持原顺序，含脚本、信号或其他类型的设备留在原组，脚本继续按租户执行。普通组按条数共享每进程 1024 条准入，完成后即释放会话与名额。每组独立读计划、计算、选择、发布和提交凭证。追踪和源 ACK 仍等待本次消费调用返回，组内批量查重与主从项依赖仍保留。双组会增加产品、重发窗口和凭证批次。
- `internal/data/plan_session.go` 在同一批、同一来源代的普通首次 PUBLISH 中按原分区共用一次关闭边界读取。首个通过身份和位置检查的输入发起读取。普通上报只在本次分区探测证实没有既有计划时省去精确查头，详见[上行设计 §3.2](p3-ingest.md#32-选中一个完整结果)。重投、受控重放、脚本重试逐条读边界与原头。状态信号只核对各自边界。原始转存、解码和编码应答以摘要相连。重试编码只补应答，在 SCRIPT_RETRY 内禁止递归转存。
- 重放或脚本重试依赖的原计划头缺失时，重新读取分区关闭边界。只有新边界与实际投递能证明重复时才补凭证，读失败退避，未关闭的缺头仍拒绝。
- 候选按确定性 protobuf 编码，写前从最终字节恢复和核验全部输出。单输出在预留内存后复用估长时构造的消息，多输出逐条编码。只有存储明确确认创建并交回同一段内存，阶段、位置与摘要都一致时才复用本轮核验结果。读回的赢家即使内容相同也从读回字节恢复，校验槽明确通过后才从同一份原文按序发布。
- `internal/data/plan_verify.go` 将同一分区和同一关闭边界的计划合并校验。每副本主消费每分区最多同时处理两批、每批 64 项。达到 128 项、8 MiB 或等待 10 ms 即提交，单次校验上限 50 ms。10164 随机退避 1～8 ms，10071 直接结束该批。下一次源投递须重读边界和整份结果。大项独占一个 512 MiB 名额，普通项在全部分区共享 128 MiB。启动核算完整批次展开上界，运行时按实际字节预留。预留失败暂停拉取，异步回调未结束时继续保留相应预算。
- 主连接沿用第 6.1 节的名额。处理证据使用同身份的独立连接，计划写上限 512，凭证发布单独保留 128。每次处理完成时按 UPLINK 分区或真实脚本池合并 1～64 个已成功的物理序号，不补空洞。转存与事件的最高序号以实际 PubAck 为准。消费停止后等待两个连接上的在途确认。
- 计划空间达到 70% 时限制普通并发，达到 80% 或者余量不足时停止新计划。每个 UPLINK 分区独立暂停。首次停止时读取该分区 durable 的 `Delivered.Stream`，固定当时已交付的范围。只允许其中受阻后本地保留的原项、服务端重投和已选计划的后续阶段使用补全余量。每分区至多跟踪 1024 个受阻位置，普通准入成功后清空。这个范围只限制容量分配，关闭与回收仍以 writer 的实际凭证为准。范围以外的缺口或物理空间不足时应检查回收进度并按需扩容。

### 6.13 遥测日志

`telemetry.enabled` 为真时，另有一个组件处理 `TELEMETRY_RAW_{p}`，协议、归属和裁剪见[遥测日志设计](telemetry-log.md) §4.2。它与 UPLINK 链路共用路由、标准化、去重窗口、应答和追踪的代码，区别只在输入、输出和提交方式：

```mermaid
flowchart LR
  R["读取原始帧<br/>并行解码信封"] --> A["Assess<br/>产品、去重、标准化、编码"]
  A --> W["按末尾序号写入一帧"]
  W --> S["Settle<br/>去重记录、推送、应答、追踪"]
  S --> D["隔离的信封写入死信"]
  D --> K["每秒写入一次来源位置"]
  K --> R
```

- 各步按顺序执行，不提前计算下一帧。前一帧的去重记录总是先写入 Valkey，之后才查询下一帧，因此只需处理同一批内的重发。
- 提交后动作只依据已提交的帧和原始信封。接管者补做时读到的内容与正常路径相同，执行的也是同一段代码。帧中没有的只有计数和调试开关，补做时不重复计数，也不留调试追踪。
- 部分丢弃的上报也写入结论，否则补做时无法还原应答中的丢弃清单。同一信封再次出现时，原因记为 `redelivered`，只补应答，不留追踪，与 UPLINK 链路一致。
- 解码、计算和提交后动作在条数较多时各用 4 个协程。提交后动作按设备分组，同一设备的应答与推送保持上报次序。本机单分区追赶积压约 2.4 万条/秒，设计要求 1.25 万条/秒。
- 单条的共享步骤发生 panic 时，整批逐条重算，只隔离确实会触发它的上报，并以 ERROR 记录分区与来源位置。
- 停止时，已写入的帧在 9.7 s 内执行完提交后动作，再保存来源位置。动作随停止信号取消时没有错误返回，接管者会误以为已经完成。没有按时完成时重新读取末帧后补做，不推进位置。
- 产品服务整体不可用时原地等待。只有一个产品持续失败，而其他产品回源成功时，把它的上报记为隔离（`product_unavailable`），避免同一分区的其他租户一起停住。判断依据是：连续失败 10 分钟以上，且至少 5 次失败之间都有其他产品回源成功。隔离的上报不再参与规则判断，涉及设备的窗口要重新计时，因此先等待，由“停止前进”告警触发人工处置。认定后每 10 s 回源一次，不计入产品熔断。
- 信封不合法、产品数据损坏、单个产品持续失败或结果超过帧长时记为隔离，还原为 UPLINK 上的消息写入 `dlq.processor.processor-telemetry`。写入死信成功后才推进来源位置。修复原因后重放到 `UPLINK_p`，来源头写原始日志的分区（P 以上）和帧序号。处理器核对来源代与分区后按新到达的上行处理，另选计划，规则资格固定为不合格。
- 依赖不可用时原地重试，不写结论，也不跳过。原始日志缺少尚未处理的帧，或末尾小于已处理的位置时，该分区停止前进并告警，须按[上行完整性](p3-ingest.md)第 7 节核对。

### 6.14 TLA+ 模型

[Selection](tla/processor-pipeline/Selection.tla) 检查同块两位置、未知提交、关闭及一次重启，纯新版 240 个状态，旧单写与新批写共存时 472 个状态。模型将乱序确认推迟到前缀连续时才应用。跳过探测、跨过缺口、接受未知确认或跳过边界复核均产生反例。

[Lanes](tla/processor-pipeline/Lanes.tla) 检查两个独立组的 64 个状态。一个组可停顿，另一组在本身步骤公平执行时最终退出且释放占用，凭证失败不确认源。移除独立推进、名额隔离、压力通知、引用清理或凭证约束均有反例。[Queue](tla/processor-pipeline/Queue.tla) 检查两批独立到期和提交前断连的 16 个状态，取消范围混用或不复核连接均有反例。模型将原子提交视为全成或全败，省略协议编码、真实时限、字节数、乱序暂存、切块和回调实现，另由 Go 用例和 JetStream 实测核对。

[BatchGuard](tla/processor-batch/BatchGuard.tla) 检查两个分区、三项输入与一次重投的读取隔离和失败退出，共 3570 个状态。[Restore](tla/processor-batch/Restore.tla) 检查一个读者与回收者交错时的字节归属和缺头复核，共 42 个状态。[ReplayGuard](tla/processor-batch/ReplayGuard.tla) 检查同批首项、受控重放和分块回收的 9 个状态。实际时限和负载由专项验证，模型边界与反例见[上行设计 §8.2](p3-ingest.md#82-tla-模型)。

[ReconnectVerdict](tla/access/ReconnectVerdict.tla) 检查到期判定与节点租约，一台设备、一个接入节点，176 个不同状态覆盖登记晚于回收、节点宕机、租约短暂缺失、读取失败和事件乱序。节点回收后设备最终显示离线，仍连接的设备保持在线。不核对租约、先读租约再读会话，或 device 按到达顺序写状态，都有反例。未模拟定时器重投，重连早晚的判断见 [OfflineDebounce](tla/command/OfflineDebounce.tla)。

[ProcessorCommit](tla/command/ProcessorCommit.tla) 用一个信封、两条派生事件检查发布、转存和确认次序，覆盖 646 个状态。只确认部分事件就写去重窗口、未完成转存就确认信封，均有对应反例。模型固定派生结果，未模拟报文解析和批内分组。第 6.3 节的校时与分组只按当前报文和产品快照计算，没有额外状态转换，由单元测试核对时间边界。

## 7. 状态机

### 7.1 熔断与暂停

EVENTS、SCRIPT_RETRY、product 三个熔断的状态机相同，参数见第 11 节。

```mermaid
stateDiagram-v2
  state "关闭（正常处理）" as Closed
  state "打开（暂停拉取）" as Open
  state "半开（只有探测）" as Half
  [*] --> Closed
  Closed --> Open : 故障达到阈值，或观察期内第一次故障
  Open --> Half : 退避间隔到
  Half --> Open : 探测失败，退避间隔翻倍（上限 30 s）
  Half --> Half : 探测成功，不足 3 次，隔初始间隔再探测
  Half --> Closed : 连续 3 次成功，移除暂停原因
```

| 熔断 | 打开条件 | 探测 | 打开时的行为 |
|---|---|---|---|
| EVENTS（进程级） | 发布返回流已满，1 次即打开；任一分区停顿：自首次失败起 10 s 内没有一次 PubAck，失败只计无响应者、PubAck 超时与连接中断 | 对全部 EVENTS 分区取流信息：有 leader，且剩余容量 ≥ 5% | 暂停 `processor-uplink`、全部 `processor-script-{pool}`、`processor-timer` |
| SCRIPT_RETRY | 同上 | 同上，对象为 SCRIPT_RETRY | 只暂停 `processor-uplink`（D5） |
| product | 配置或物模型回源连续 5 次不可用（第 7.2 节） | 对最近失败的至多 3 个产品，以及同一方法最近一次成功的产品，绕过缓存直接回源；任一得到「不可用」以外的结果（含产品不存在、数据损坏）即为成功 | 暂停 `processor-uplink` 与全部 `processor-script-{pool}`；需要防抖的断开降级 |
| 脚本池（每池，`pkg/scriptclient`） | 连续 5 次平台侧故障 | gRPC 健康检查 | 暂停该池的 `processor-script-{pool}`；`processor-uplink` 直接转存 |
| scheduler | 连续 3 次失败或超时 | 5 s 后放行真实调用，连续 3 次成功关闭 | 不暂停：防抖降级，跳过取消 |
| Valkey | 连续 5 次失败或超时 | 同上 | 不暂停：去重放行，到期判定降级 |

- **短于 10 s 的停顿**：NATS 节点异常退出时，leader 在该节点上的流分区要重新选主，实测 4～8 s 内发布约 0.5 s 后返回无响应者，其他分区不受影响。此时不打开熔断，只有该分区的消息退避重试，至多投递 6 次，低于 MaxDeliver 8。正常停止节点时 leader 先行移交，没有停顿。
- 同一分区得到任一 PubAck 即清除停顿计时，因此单个租户的大批量上报使部分发布超时，不会使全部租户暂停。
- **剩余容量 5%**：EVENTS 每分区 3.5 GiB，5% 约为 1 万 msg/s 下 2 分钟的写入量，避免一恢复拉取就再次写满。
- **观察期**：前四个会暂停拉取的熔断关闭后 60 秒内，第一次故障就重新打开（流熔断为流已满，或一个分区的一批消息都没有得到 PubAck），探测间隔接着上次继续翻倍；平稳度过观察期后恢复原阈值与初始间隔。这样反复开合时，消息在每次关闭后不会再累积失败次数。
- **恢复耗时**：退避间隔只用于等待依赖恢复；首次探测成功后改用初始间隔确认，因此依赖恢复后，脚本池熔断最迟 30 + 2 × 2 = 34 s 关闭，product 与两个流熔断最迟 30 + 2 × 5 = 40 s 关闭。观察期内重新打开时接着使用退避间隔。
- **暂停门**：每个消费者一个门，门中有任一原因即调用 `Consumer.Pause`，全部移除才调用 `Resume`。原因只由熔断的状态变化登记与移除，并在使熔断打开的那次调用返回之前登记完成；handler 只读取门的状态。因此触发打开的消息也得到 `mq.Hold`，满足 `pkg/mq`「先暂停、再返回 Hold」的次序要求（数据面契约 §16.1）。
- **实现**：六个熔断都用 gobreaker 维护状态；流的停顿由本服务按分区计时，到时限才向熔断报告故障。会暂停拉取的熔断在打开后没有业务调用，由探测循环按自己的退避间隔经熔断发起探测，结果决定状态转移。脚本池熔断在 `pkg/scriptclient` 内，经状态回调登记暂停原因。

### 7.2 失败消息的处理

可重试的失败（表中的「重试」）统一处理：该消费者的暂停门已关闭时返回 `mq.Hold`，消息留在本地续期，不消耗投递次数；否则返回普通错误，由 `pkg/mq` 按投递次数指数退避（MQ-49）。

| 失败 | `processor-uplink` | `processor-script-{pool}` | `processor-timer` |
|---|---|---|---|
| 信封或 `TimerFired` 非法、配置与信封身份不符 | `mq.Permanent` | 同左 | `mq.Permanent` |
| 事件无法序列化（代码缺陷） | `mq.Permanent` | 同左 | 同左 |
| EVENTS 发布失败 | 重试 | 重试 | 重试 |
| product 不可用 | 重试；需要防抖的断开信封降级后 ack | 重试 | 不涉及 |
| 单个产品的数据损坏 | `mq.Permanent`；需要防抖的断开信封降级后 ack | `mq.Permanent` | 不涉及 |
| `get_reply` 取不到物模型 | 先发布 REPLY，再按上两行重试或进 DLQ | 同左 | 不涉及 |
| 脚本平台侧故障 | 转存后 ack | 重试 | 不涉及 |
| 租户过载（含 `SCRIPT_TENANT_BUSY`） | 转存后 ack，超出上限的按 6801 ack | 重试，第 20 次投递按 6801 ack | 不涉及 |
| 脚本调用重试不会成功（第 6.8 节） | `mq.Permanent` | 同左 | 不涉及 |
| 转存失败，或到时没有得到 PubAck | 重试 | 不涉及 | 不涉及 |
| scheduler、Valkey 失败 | 降级后 ack | 不涉及（SCRIPT_RETRY 只有 `PUBLISH`），去重放行 | 降级后 ack |
| 整批超过 10 s | 整批重试，按派生 mid 幂等 | 同左 | 该条重试 |

同一批中其他消息的结果不受影响。一条信封已发布的事件不回滚。

**product 故障的分类**

- **不可用**，计入熔断：`UNAVAILABLE`、超时、权限错误、方法未实现，以及没有注明原因的 `INTERNAL`（product 的 panic、数据库的未预期错误、连接被重置）。单个产品的问题漏注原因时也会打开熔断，由告警与日志中的产品定位。它连续失败 10 分钟以上，且至少 5 次失败之间都有其他产品回源成功时，认定为单个产品故障：之后每 10 s 回源一次，不再计入熔断，UPLINK 上的消息照常重试直到进入 DLQ，遥测日志中的上报记为隔离（第 6.13 节）。
- **单个产品的数据损坏**，不论同时涉及多少产品都不计入熔断：product 返回 metadata 带 `cause=data_corrupted` 的 `INTERNAL`；物模型的摘要或版本不符；物模型版本不存在，且复核配置后仍不存在；解析或编译失败。按重试处理会占满每分区 256 条的 NAK 余量，拖住同分区的全部租户，因此直接进 DLQ，修复后重放。失败结果按（产品、版本）缓存 1 分钟，不逐条回源与编译；每产品每分钟记一条 ERROR 日志，告警由 `IotMqDlqMessages` 覆盖。
- **需要防抖的断开信封**：除产品不存在外，因任何原因取不到产品配置都降级为立即 OFFLINE（第 6.7 节）。断开信封进 DLQ 会使设备停留在线。

**取得配置而取不到物模型**（不可用或损坏）时，只有需要物模型的报文按上表重试或进 DLQ，其他指令应答、自定义 Topic 与连接事件照常处理。`get_reply`（含透传解码出的 `thing.property.get` 应答）在 `code` 为 200 且 `data` 是对象时需要物模型，此时：

- 先发布 REPLY 并等到 PubAck，使等待结果的同步指令不受影响；随后不可用的重试，损坏的进 DLQ，不写去重记录，不发追踪。此时 ack 会丢失应答中的属性值。
- 重新处理或重放时，REPLY 以相同 mid 再次发布，PROPERTY 按第 6.3 节产出与编号。
- 透传信封含多个元素时，只提前发布编号已经确定的 REPLY：次序在第一个需要物模型的元素之前的，以及该元素自身的 REPLY。

## 8. 数据模型

PostgreSQL、TDengine、S3：不涉及，本服务没有这些存储的账号。

**Valkey 键**（写入方只有 processor，用户权限 `~iot:proc:*`）

| 键 | 结构与内容 | TTL | 容量（1 万 msg/s） |
|---|---|---|---|
| `iot:proc:dd:<tenant32>:{<device32>}:<bucket>` | 哈希：8 字节摘要 → 首次应答的 code（十进制），后接首次信封 mid 的末 2 字节；`<bucket>` 为接收时间秒 ÷ 300。同一设备的分桶在同一 slot | 15 分钟，写入时设置 | 约 170 MB（数据面契约 §9.1 的 130 MB 加每条约 4 字节） |
| `iot:proc:scriptctl` | 哈希：`<tenant32>:<product32>` → `<序号>:<open 或 reset>:<脚本版本>:<操作者 user32>:<毫秒时间>`；每个产品一条 | 无；写入时清理 7 天前的重置记录；最多 1000 条，处理见第 6.10 节。P4 起每小时核对一次，删除产品已不存在的记录（[清理与注销](p4-purge.md)第 7.4 节） | < 200 KB |

- 序号由 Lua 在一次执行中取得：已有最大序号加 1 与服务器毫秒时间中的较大者。控制表丢失重建后序号仍大于各副本已应用的序号。
- `iot:proc:scriptctl` 的键名不含租户段，登记为 SEC-55 的受控例外：各副本要一次读取全部租户的干预，条数有上限；租户在字段名中，按该租户应用；只有 processor 能访问该前缀。
- 只读：`iot:sess:{<pk>.<dn>}` 与 `iot:node:index`，经 `pkg/session`。

**进程内状态**：产品配置缓存、编译后的物模型校验器、各熔断计数、已应用的干预序号、各租户的脚本名额与过载状态（1 万个租户，按最久未使用淘汰）。全部可以由依赖重建，丢失只影响时延或重新计数。

**编译校验器缓存容量**：20000 条、256 MiB，先到者为限。20000 对应 P2 的产品基线（T2-6 验收），典型物模型（50 个属性）编译后约 12 KiB；达到 256 MiB 时淘汰最久未使用的条目，下次使用重新加载（≤ 2 s，内部接口 P99 < 20 ms）。

## 9. API

**proto 文件**：`api/proto/iot/processor/v1/processor_script_circuit_service.proto`

| RPC | HTTP 映射 | 权限码 | 主体 | 幂等 | 审计 |
|---|---|---|---|---|---|
| `GetProcessorScriptCircuit` | `GET /api/v1/products/{product}/processorScriptCircuit` | `processor:scriptCircuit:read` | USER | 天然幂等 | 否 |
| `OpenProcessorScriptCircuit` | `POST /api/v1/products/{product}/processorScriptCircuit:open` | `processor:scriptCircuit:open` | USER | 重复打开同一版本是无操作，不审计；`request_id` 只接受、不去重 | 是 |
| `ResetProcessorScriptCircuit` | `POST /api/v1/products/{product}/processorScriptCircuit:reset` | `processor:scriptCircuit:reset` | USER | 重复执行结果相同，每次都审计；`request_id` 同上 | 是 |

- **调用方**：平台管理员经 apigw，以 `X-Tenant-Id` 指定产品所属租户（SEC-51）。三个权限码为平台专用，不进入任何租户角色模板。
- **授权**：`pkg/authz` 按权限码校验。只有平台管理员能通过，因此注入的角色权限来源恒返回空授权，processor 不依赖 iam；`biz` 另行核对主体的 `PlatformAdmin`，不只依赖权限目录的配置。
- **租户与对象**：租户只取自认证主体，请求中没有租户字段；产品以（租户、产品 ID）向 product 核实，不匹配与不存在返回同一错误。
- **与 command 的入口**：形状相同，资源名不同（`commandScriptCircuit`）。需要屏蔽一个产品的全部脚本调用时分别操作两处。

**内部 API**：不提供。

**错误原因**（`errors.proto`，域 `processor.iot`）

| reason | gRPC code | HTTP | 场景 | 中文默认消息 | 英文模板（ERR-41、ERR-42） |
|---|---|---|---|---|---|
| `PROCESSOR_PRODUCT_NOT_FOUND` | `NOT_FOUND` | 404 | 产品不存在或不属于目标租户 | 产品不存在 | `Product {product} not found` |
| `PROCESSOR_SCRIPT_VERSION_MISMATCH` | `FAILED_PRECONDITION` | 400 | 请求的脚本版本不是当前已发布版本 | 脚本版本不是当前已发布的版本，请重新读取后再操作 | `Script version {script_version} is not the published version ({current_version}); reload and try again` |

英文模板在 `server` 装配时与 `authn.RegisterMessages` 一起注册到 `errorx.Catalog`，传给 `grpcx.ServerDeps`。

公共错误：`PERMISSION_DENIED`（非平台管理员）、`INVALID_ARGUMENT`、`QUOTA_EXCEEDED`（控制表已满，metadata `quota=script_circuit_overrides`）、`UNAVAILABLE`（product、NATS 或 Valkey 不可用，或请求剩余时间不足，操作未执行）、`TIMEOUT`（控制表写入结果未知，先读取再决定是否重试，API-82）。

**兼容性**：新增包，`buf breaking` 无影响。

## 10. 事件

**生产**（字段与 ce-type 见数据面契约 §6.3、§7.4、§7.5）

| 流 | subject | ce-type | `Nats-Msg-Id` | 失败处理 |
|---|---|---|---|---|
| EVENTS | `iot.evt.{p}.prop.…` | `iot.device.property.reported.v1` | 派生 mid | 第 7.2 节 |
| EVENTS | `iot.evt.{p}.event.…` | `iot.device.event.reported.v1` | 派生 mid | 同上 |
| EVENTS | `iot.evt.{p}.status.…` | `iot.device.status.changed.v1` | 连接或断开信封 mid | 同上 |
| EVENTS | `iot.evt.{p}.reply.…` | `iot.device.service.replied.v1` | 派生 mid | 同上 |
| EVENTS | `iot.evt.{p}.raw.…` | `iot.device.raw.reported.v1` | 信封 mid | 同上 |
| EVENTS | `iot.evt.{p}.delivery.…` | `iot.device.command.delivered.v1` | 信封 mid | 同上 |
| TELEMETRY | `iot.telstd.{p}` | `iot.device.telemetry.framed.v1` | 无，以流的末尾序号为写入条件 | 第 6.13 节 |
| SCRIPT_RETRY | `iot.scriptretry.{pool}`、`….sim` | 原信封的 ce-type | 信封 mid | 第 7.2 节 |
| TRACE | `iot.trace.{p}` | `iot.device.message.traced.v2` | 单条为信封 mid，多条由全部 mid 派生 | 按条数计数 |
| AUDIT | `audit.processor.script_circuit.{open_requested,opened,reset_requested,reset}` | `iot.audit.record.created.v1` | 审计记录 ID | 见下文「审计」 |
| core | `rt.{tenant}.prop`、`rt.{tenant}.status` | 与 EVENTS 相同 | — | 只计数 |
| core | `iot.down.{node}` | `iot.connector.downlink.requested.v1` | — | 只计数 |

设备状态事件只由 processor 发布（D-N-21；data-api 只为重放）。`{p}` 按设备 ID 计算，P4 的网关打包上报拆出的事件按子设备 ID 重新计算。

**审计**：按 [ADR-0043](../adr/0043-synchronous-audit-without-postgresql.md)，每次操作写两条记录，`request_id` 与 `resource_name` 相同。读取接口由 apigw 按代租户读取审计（ADR-0032），本服务不写。实体 `script_circuit`，资源类型 `processor.iot/ProcessorScriptCircuit`，租户为目标租户，操作者为平台管理员，前后值为 `ProcessorScriptCircuit` 的 API 表示。

| 动作 | 时机 | 内容 | 发布失败 |
|---|---|---|---|
| `open_requested`、`reset_requested` | 执行前，等待 PubAck | `RESULT_SUCCEEDED`，表示请求已受理；前值为控制表中的当前记录，没有时为空 | 不执行，返回 `UNAVAILABLE` |
| `opened`、`reset` | 执行后，等待 PubAck | 成功时后值为写入的记录；失败为 `RESULT_FAILED`，`error_reason` 与接口返回的原因相同 | 不改变接口返回值，记 ERROR 日志（带 `request_id`、资源名与实际结果），计 `iot_processor_audit_result_failures_total` 并告警；只有执行前记录的操作视为结果未知 |

**消费**（参数见数据面契约 §6.4）。三个 durable 都属于 MQ-32「下游幂等或确定 mid」类（ADR-0041 第二类），不使用 inbox：

| durable | 流 | 处理模式 | 幂等依据 |
|---|---|---|---|
| `processor-uplink` | `UPLINK_{p}` | 批量 64 条 / 20 ms，每分区 2 批 | 事件按派生 mid（ADR-0008 提交点第 2 条）；定时器按（设备, epoch）（ADR-0040）；设备重发按去重窗口 |
| `processor-script-{pool}` | `SCRIPT_RETRY` | 批量 64 条 / 20 ms，2 批 | 同上，没有定时器；MaxDeliver 20 |
| `processor-timer` | `TIMERS` | 批量 64 条 / 20 ms，每副本 4 批 | OFFLINE 沿用断开信封 mid；只读会话，按到期时刻判定（ADR-0040） |
| `dom.product.product.changed`（core） | — | `pkg/productclient` 广播 | 缓存失效可重复、可乱序 |

在途核算（MQ-53）：`processor-uplink` 每分区 4 副本 × (64 + 2 × 64) = 768 ≤ 1024，余 256 条供单条 NAK。`processor-script-{pool}` 在途 768 ≤ 4096，余 3328 条，不少于池反复退出时可能同时中断的 2560 条（数据面契约 §6.4）；租户过载时，等不到名额的消息在退避中可以占满余量，此时只重投已拉取的消息，同池其他租户的转存消息按第 6.8 节延后，不丢失、不进 DLQ。`processor-timer` 4 × (64 + 4 × 64) = 1280 ≤ 1600，余 320 条供单条重试。

遥测日志 `TELEMETRY_RAW_{p}` 没有 durable。每个分区由一个副本以有序消费者读取，位置取自标准化日志的末帧，不计入上述在途核算。

因此副本数上限为 4；超过 4 个副本前必须重新核算 MaxAckPending。

## 11. 配置

`services/processor/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_PROCESSOR_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 默认 | 说明与校验 |
|---|---|---|
| `app` | `name=processor` | 进程级配置 |
| `grpc` | `:9000` | 只供 apigw |
| `nats` | 用户 `processor`；`partitions` 8；`async_max_pending` 4096 | 分区数与 connector 一致（MQ-12）；`async_max_pending` 只能为 4096，与第 6.1 节的发布名额一致 |
| `ingest.source_epoch` | 空 | 启用 P3 时显式填写激活清单中的小写 UUIDv7 |
| `ingest.block_size` | 4096 | 与来源代共同固定，可选 4096、262144、1048576 |
| `ingest.verify_slot` | 未分配 | 启用后每个副本独占 0～63 的一个槽，空标签拒绝启动 |
| `ingest.replicas` | 1 | 允许 1 或 3，启用后预发和生产要求 3 |
| `ingest.baseline_path` | `/var/lib/starling/ingest/baseline.json` | 与 data-writer 共用的只读激活清单 |
| `telemetry.enabled` | 独立运行 `false`，标准部署 `true` | 是否处理遥测日志。启用时须已设置 `ingest.source_epoch` 并由 `iotctl` 建流，否则拒绝启动 |
| `cache` | 用户 `processor`；读写超时 500 ms，重试 1 次 | Valkey，`pkg/cache` |
| `principal_token` | 60 s，受众 `iot-internal` | 登记 apigw 的 kid；`trusted_client_info_issuers` 为 `apigw` |
| `service_token` | `processordev1`（`make env` 随机生成） | 调用 product、scheduler、script-runner 的身份 |
| `product` | `dns:///product:9000`；配置 1 s、物模型 2 s | `grpcx.ClientConfig` |
| `product_cache` | 20000 条，TTL 5 分钟 ± 10%，负缓存 30 s | `pkg/productclient` |
| `validator_cache.max_entries` / `max_bytes` | 20000 / 268435456 | 1～200000 / ≥ 16 MiB |
| `scheduler` | `dns:///scheduler:9000`；总超时 1 s，最多 3 次尝试 | 重试包含在 1 s 内 |
| `script.pools` | `p0`、`p1` → `grpcx.ClientConfig` | 必填，至少一个；`max_attempts` 只能为 1；与 command、product 使用同一份部署配置 |
| `script.dedicated` | 空 | 租户 ID → 池名 |
| `script.draining_pools` | 空 | 正在移除的池名：不参与路由，只保留 `processor-script-{pool}` 以处理剩余消息；不能与 `script.pools` 重名 |
| `script.max_in_flight_per_tenant` | 2 | 1～8；提高前按第 6.8 节重新核算 script-runner 的等待时间 |
| `script.max_in_flight_per_pool` | 32 | 1～64，不小于每租户的取值 |
| `breaker.stream.stall_timeout` | 10 s | EVENTS 与 SCRIPT_RETRY 的停顿时限；8～30 s：须长于流选主，且不能让消息用完 8 次投递 |
| `breaker.stream.min_free_ratio` | 0.05 | 0.01～0.5 |
| `breaker.product.failures` | 5 | 1～100 |
| `breaker.pool.failures` | 5 | 1～100；传给 `pkg/scriptclient` |
| `breaker.scheduler.failures` | 3 | 1～100 |
| `breaker.valkey.failures` | 5 | 1～100 |
| `breaker.*.probe_interval` | 流与 product 5 s，池 2 s，scheduler 与 Valkey 5 s | 1 s～1 min |
| `breaker.*.max_probe_interval` | 流、product、池 30 s | 不小于 `probe_interval` |
| `breaker.*.close_successes` | 3 | 1～10 |
| `breaker.*.watch_period` | 流、product、池 60 s | 10 s～10 min；关闭后的观察期 |
| `script_override.poll_interval` | 5 s | 1～10 s |

- 固定常量：批大小 64、凑批 20 ms、每分区 2 批、整批 10 s、`processor-timer` 每副本 4 批、各消费者 MaxDeliver 与 MaxAckPending、去重分桶与 TTL、应答有效期 10 s、人工干预上限 1000 条；脚本每次调用 16 条、等待名额 200 ms、判为积压的消息年龄 500 ms、名额连续用满 1 s、比较积压的窗口 500 ms、过载旁路 30 s、待补处理时间上限 15 分钟（还没有测量值的租户按单条 10 ms 计）、过载转存的流用量上限 50%。
- 生产环境启动时拒绝开发用的 `processordev1` 与默认口令（SEC 与 `pkg/conf` 的既有检查）。
- 变更池列表的步骤见第 18 节。

## 12. 容量评估

负载为数据面契约 §13.1：上行 1 万 msg/s，尖峰另加上线、下线各 1700 条/秒，透传占 10%。

| 维度 | 估算 | 依据 | 压测实测 |
|---|---|---|---|
| CPU | 1～1.5 核 | 每条 100～150 µs：protobuf 两次、JSON 解析、校验、序列化、SHA-256、约 6 次 NATS 收发 | 2 副本合计 1.90 核，每条约 190 µs |
| 单分区吞吐 | 到达约 1250 条/秒；2 副本 4 个批次名额，满批 64 条、每批 20 ms 时上限约 1.2 万条/秒 | 每批耗时由 Valkey 两次往返与 PubAck 决定，约 10～20 ms | 每分区 1261 条/秒；整批平均 90 ms（脚本 17 ms、编码与等待 22 ms、发布 12 ms、去重与会话记录各 5 ms），积压峰值 955 条，平时接近 0 |
| EVENTS 发布 | 约 1.08 万条/秒，在途约 60 条 | PubAck 约 5 ms | 1.09 万条/秒；PubAck P99 130 ms（三副本，两台设备共 32 个线程，含网络） |
| `processor-timer` | 尖峰 1700 条/秒；2 副本 × 4 批 × 64 条，每批 200 ms 时约 2560 条/秒 | 每批一次会话流水线读取，加一次并行发布；逐条处理时，尖峰的单条耗时由 4 ms 升到约 90 ms，只能处理约 170 条/秒（0214） | 重连风暴中一分钟平均 1638 条/秒，整批平均 242 ms，无积压残留 |
| Valkey | 约 5 万命令/秒，全部经 pipeline | 每条 3 次 `HGET`、1 次 `HSETNX`、1 次 `EXPIRE` | 全平台 9.4 万命令/秒，其中 `HGET` 3.0 万、`EXPIRE` 2.0 万、`HSETNX` 1.0 万；其余来自时序写入与指令 |
| scheduler 调用 | 登记、取消各 ≤ 210 次/秒 | 数据面契约 §13.3 | 重连风暴中登记、取消各约 1600 条/秒，对应登记 139 次/秒、取消 486 次/秒；取消高于估算，因为上线消息每批较少 |
| 脚本调用 | 每批每租户通常 1 次解码、1 次编码；每进程每租户 ≤ 2 个、每池 ≤ 32 个在途 | 4 副本合计每池 128，低于 script-runner 单副本 256 个批的准入上限；按租户的核算见第 6.8 节 | 两个池各 988 次/秒，P99 6.5 ms、6.2 ms |
| SCRIPT_RETRY | 平时为 0；单池不可用 30 分钟约 1 GiB；租户过载时每个租户不超过约 15 分钟的补处理量，全部过载租户合计不超过容量的一半（1 GiB） | 数据面契约 §13.2、第 6.8 节 | 稳态平均转存 314 条/秒（租户过载），占用不超过 2 MiB；单池停止 10 分钟占用 25 MiB |
| 内存 | 限额 2 GiB，`GOMEMLIMIT` 1600 MiB | 校验器 256 MiB；本地消息最多 8 分区 × 192 条，平均 1 KiB 时约 2 MiB，全部为 256 KiB 的极端情形约 384 MiB；其余为运行时与编解码 | 常驻内存峰值 174 MiB |

实测取自 P2 压测：稳态为 `p2-baseline` 的 10 万连接、每秒 1.01 万条、20 分钟，部署见 [0196](../0196-data-plane-throughput-optimization.md) 第 1.3、2.14 节；尖峰取自 `p2-reconnect-storm`，单池停止取自 `p2-script-pool-down`。

- **部署规模**：P2 压测 2 个副本，每个 2 核 2 GiB。单副本的 CPU 与发布能力可以承担稳态负载，另一个覆盖故障与滚动发布；只剩单副本时，单个租户的透传超出一个进程名额的部分（单条 1.2 ms 时约 720 条/秒以上）经 SCRIPT_RETRY 延后处理（第 6.8 节）。
- **扩缩容**：KEDA 按 `processor-uplink` 积压扩缩，2～4 个副本（MQ-74）。`processor-timer` 与 SCRIPT_RETRY 的积压不参与扩容判断：暂停期间增加副本没有作用。
- **首个瓶颈**：预计是 CPU，其次是单分区的 PubAck 往返。单个租户的脚本处理能力以 4 个在途调用为限，超出后按第 6.8 节处理。

## 13. 可靠性

**提交点**：事件全部 PubAck，且防抖已登记或已降级，之后才确认上行。任何时刻崩溃，消息由 AckWait（30 s）后重投。

| 崩溃时刻 | 重投后的结果 |
|---|---|
| 发布事件之前 | 等同首次处理 |
| 部分事件已发布 | 同一 mid 再次发布，内容相同时由 EVENTS 去重窗口或下游覆盖写吸收。P2 兼容模式切换分组规则前须排空，见第 18 节 |
| 事件已确认，去重记录未写 | 同上，应答设备一次 |
| 去重记录已写，未应答（含应答编码失败后转存） | 命中本信封的记录，按首次 code 编码并应答，不再产出事件；`rt` 推送与追踪可能缺失，两者都是尽力发布 |
| 已应答，未 ack | 命中本信封的记录，设备可能收到两次相同应答 |
| 定时器已登记，未 ack | 重投时未到期则 `UNCHANGED`；已到期则直接判定，产出与到期处理相同的事件 |

**失败模式**

| 故障 | 影响 | 处理 | 恢复 |
|---|---|---|---|
| EVENTS 写满或不可用 | 全部上行停止处理 | 三类消费者暂停，积压依次留在 UPLINK、SCRIPT_RETRY、TIMERS，UPLINK 写满后设备收到 0x83 | 探测连续 3 次成功后自动恢复；防抖到期的事件按到期时刻判定，不受延迟影响 |
| 一个 NATS 节点异常退出，部分流分区重新选主（4～8 s） | leader 在该节点上的分区延后处理，其他分区不受影响 | 该分区的消息退避重试，熔断不打开，不进 DLQ（第 7.1 节） | 自动；连同退避约 15 s 内追上 |
| SCRIPT_RETRY 写满 | 全部租户停顿 | 暂停 `processor-uplink`，继续消费 SCRIPT_RETRY | 剩余容量超过 5% 后恢复 |
| product 不可用 | 缓存有效期内无影响；条目陆续过期后停顿 | 熔断打开即暂停；断开事件降级为立即离线 | 自动 |
| 若干产品的配置或物模型损坏 | 这些产品的上报进 DLQ，配置损坏的产品断开后立即显示离线；其他产品不受影响，熔断不打开 | `mq.Permanent`，失败结果缓存 1 分钟（第 7.2 节） | 修复配置或重新发布物模型后重放 |
| 单个脚本池不可用 | 该池租户的脚本消息延后 | 转存 SCRIPT_RETRY | 自动补处理，设备收到迟到的应答（连接未变时） |
| 单个租户的脚本过慢或流量过大 | 该租户的脚本消息延后，超出转存上限的得到 6801 | 旁路并转存（第 6.8 节），转存最多占 SCRIPT_RETRY 的一半，不使其他租户停顿 | 自动；持续过载时告警 |
| 一个池的执行能力不足 | 该池租户的脚本消息延后 | `processor-uplink` 积压时转存（第 6.8 节）；持续不足会写满 SCRIPT_RETRY | 增加 script-runner 副本，或把慢租户迁入专属池 |
| scheduler 不可用 | 短暂断开也显示离线 | 降级为立即 OFFLINE，计数告警 | 自动 |
| Valkey 不可用 | 重发不去重；到期不复核会话 | 放行；降级为立即 OFFLINE | 自动 |
| TRACE 写满或不可用 | 追踪缺失 | 丢弃计数 | 自动 |
| NATS 整体不可用 | 停止处理 | `pkg/mq` 重连 | 自动续订 |
| 遥测日志写满或 NATS 写入失败 | 该分区的常规遥测停止处理，积压留在原始日志 | 原地重试，写入结果不明时重新读取末帧 | 自动 |
| processor 全部停止 | UPLINK 缓冲约 20 分钟，之后设备收到 0x83 | — | 重启后按积压处理 |
| 毒消息（处理 panic） | 单条反复失败 | handler 边界恢复 panic，只让该条退避，达到 MaxDeliver 进 DLQ | 修复后经 data-api 重放 |

- **DLQ**：`dlq.processor.{durable}`。设备报文错误与依赖故障不进 DLQ；进入 DLQ 的只有信封非法、身份不符、单个产品或脚本的数据损坏，以及代码缺陷。重放沿用原 mid，超过 EVENTS 去重窗口时由下游覆盖写吸收。
- **降级开关**：不提供人工开关，降级全部由熔断决定。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 设备身份 | 只取信封中的租户、产品、设备 ID，并核对 `ce-tenant`、Topic 与产品配置；报文内容不能改变身份 |
| 授权 | 三个北向方法只允许平台管理员；没有内部接口 |
| 多租户 | 去重键含租户与设备；脚本按租户分组调用，一次请求只含一个租户；`rt` 的 subject 取信封租户 |
| 脚本 | 不在本进程执行；人工干预只能针对当前已发布版本 |
| 敏感数据 | 报文内容不写日志，不进入 span 属性、DLQ 原因与应答的 `msg`；`MessageTrace.payload` 只在调试或出错时填写 |
| 出站 | 只访问 product、scheduler、script-runner、NATS、Valkey、OTel Collector，由 NetworkPolicy 限制；没有面向租户地址的请求 |
| 容器 | distroless、非 root、只读根文件系统、丢弃全部 capabilities |
| 审计 | 打开与重置在执行前后各写一条业务审计（第 10 节）；读取由 apigw 审计；自动熔断记结构化日志 |

**STRIDE**

| 类别 | 威胁 | 对策 |
|---|---|---|
| S 伪装 | 被攻破的服务伪造上行或状态事件 | `iot.up.*` 发布权只给 connector 与 data-api；device 只能发布 `.sim`，按 subject 强制模拟语义；状态事件发布权只给 processor 与 data-api |
| S 伪装 | 其他服务伪造定时器到期 | `timer.>` 发布权只给 scheduler 与 data-api；到期内容与定时器身份逐项核对 |
| T 篡改 | 设备应答他人的指令 | processor 只复制 `id`，command 按（租户、设备、mid）核对归属 |
| T 篡改 | 设备用超前或过旧的时间覆盖最新值 | 超前 5 分钟以上改用接收时间；过旧的点按采样时间比较，不覆盖新值 |
| R 抵赖 | 否认打开过熔断 | 先写审计再执行 |
| I 信息泄露 | 应答或日志带出报文、脚本或其他租户的信息 | 应答只含标识符与固定文字；脚本错误说明只进日志字段 `script_error`（≤ 256 字节，不含源码与输入） |
| D 拒绝服务 | 深层嵌套、重复键、超多数据点、超大整数、非法 UTF-8 | `protocol/alink` 限制深度与大小，拒绝非法编码；标准化先计数再逐点判定；fuzz 覆盖 |
| D 拒绝服务 | 租户脚本把小报文解码成数千个元素，放大 EVENTS 写入 | 一条信封最多 500 条事件，在逐元素判定之前计数，超出时整条 413（第 6.3 节） |
| D 拒绝服务 | 单租户大量上报占满处理能力 | P2 由 connector 的设备与租户限流控制入口；租户日配额在 P4（[配额与计量](p4-quota.md)第 8 节）。同一分区内没有按租户的公平调度，属剩余风险 |
| D 拒绝服务 | 租户用慢脚本占满批次名额，或填满共用的 SCRIPT_RETRY | 每进程每租户 2 个脚本名额；等不到名额，或 `processor-uplink` 积压不减且名额持续用满时旁路，转存以 15 分钟的补处理量和流容量的一半为限（第 6.8 节） |
| D 拒绝服务 | 频繁触发缓存复核 | 每副本每产品 10 秒至多一次回源 |
| E 权限提升 | 普通租户管理员调用熔断入口 | 权限码平台专用，`biz` 再次核对平台管理员身份，越权矩阵测试（SEC-56） |

## 15. 监控告警

**指标**（标签不含租户、产品、设备；按增量告警的标签组合在启动时预置为 0，含防抖降级的四个 `cause`）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_processor_process_duration_seconds` | histogram | `source` | 数据面契约 §14；桶为 5、10、25、50、100、250、500、750 ms，1、1.5、2.5、5、10、30、60、300 s |
| `iot_processor_messages_total` | counter | `result` | 每条信封一次处理计一次：`ok`、`device_error`、`unsupported`、`duplicate`、`script_error`、`forbidden`、`deferred`（转存）、`retry`、`hold`、`invalid` |
| `iot_processor_points_total` | counter | `kind`（`property` / `event`）、`result`（`accepted` / `dropped`） | 数据点计量 |
| `iot_processor_rule_points_total` | counter | `result` | 已发布点的资格分类，区分 `eligible`、`simulated`、`backfill`、`late`、`future` 和 `missing`。从遥测日志隔离后重放的点计入 `late` |
| `iot_processor_ingest_failures_total` | counter | `stage` | 按 `guard`、`lookup`、`selection`、`verify`、`verify_timeout`、`corrupt`、`receipt`、`pressure` 统计来源证明失败 |
| `iot_processor_ingest_plan_usage_ratio` | gauge | `partition` | 分区计划空间实际用量占比，70% 限流，80% 停止新计划准入 |
| `iot_processor_ingest_plan_memory_bytes` | gauge | `class` | `ordinary` 和 `exclusive` 各自已预留的在途计划字节 |
| `iot_processor_ingest_plan_bytes_total`、`iot_processor_ingest_plan_parts_total` | counter | `partition`、`phase` | 提交计划的字节数和逻辑分片数，内联按一片计算 |
| `iot_processor_ingest_plan_size_bytes` | histogram | `partition`、`phase` | 每次提交的完整计划大小 |
| `iot_processor_ingest_plan_reads_total` | counter | `partition`、`reason` | `restore` 恢复已有选择，`selection` 未获明确创建确认后读回 |
| `iot_processor_ingest_plan_fresh_total` | counter | 无 | 获得分区查空证据并省去精确读取的普通上报数 |
| `iot_processor_ingest_io_seconds` | histogram | `operation`、`stage` | `guard`、`probe`、`read`、`write`、`verify` 分别记录 `wait` 名额等待和 `request` 请求往返，含服务端处理时间 |
| `iot_processor_ingest_io_items_total` | counter | `operation` | 技术请求携带的项数，写入按计划头或片计，除以对应的请求次数得到平均批量 |
| `iot_processor_ingest_verified_total` | counter | `partition` | 获得明确校验确认的计划数 |
| `iot_processor_ingest_verification_seconds` | histogram | `partition`、`result` | 单批校验含排队和退避耗时，`stale` 表示 10071，`conflict` 表示 10164 |
| `iot_processor_ingest_receipts_total`、`iot_processor_ingest_receipt_items_total` | counter | `source` | 获得发布确认的凭证批数和实际序号数 |
| `iot_processor_ingest_receipt_size_bytes` | histogram | `source`、`partition`、`pool` | 已确认凭证的消息大小含头，UPLINK 填分区，SCRIPT_RETRY 填池 |
| `iot_processor_batch_stage_duration_seconds` | histogram | `stage`（`admit` / `open` / `resolve` / `script` / `dedup` / `recheck` / `decide` / `select` / `publish` / `record` / `encode` / `defer` / `receipt`） | 准入、打开计划、选择至校验、转存与凭证确认等耗时，每组每阶段记一次 |
| `iot_processor_dedup_total`、`iot_processor_dedup_errors_total` | counter | `result`（`hit` / `miss`）；— | 去重 |
| `iot_processor_debounce_total` | counter | `result`（`scheduled` / `superseded` / `offline` / `reconnected`） | 防抖登记与到期判定的正常结果，到期时刻已过的直接判定计入后两项 |
| `iot_processor_debounce_degraded_total` | counter | `cause` | 数据面契约 §5.2 |
| `iot_processor_timer_cancel_failures_total` | counter | — | 取消定时器失败 |
| `iot_processor_product_circuit_open` | gauge | — | product 熔断 |
| `iot_processor_circuit_open` | gauge | `dependency`（`events` / `script_retry` / `scheduler` / `valkey`） | 其余熔断，1 为打开 |
| `iot_processor_script_retry_total` | counter | `pool`、`reason`（`platform` / `tenant_overload`） | 转存条数 |
| `iot_processor_script_overload_rejected_total` | counter | `pool` | 租户过载且超出转存上限，按 6801 处理的条数 |
| `iot_processor_best_effort_failures_total` | counter | `target`（`trace` / `realtime` / `reply`） | 至多一次发布的失败 |
| `iot_processor_script_overrides` | gauge | — | 控制表中的人工打开记录数，含脚本版本已更新、不再起作用的记录 |
| `iot_processor_script_override_sync_failures_total` | counter | — | 轮询控制表失败 |
| `iot_processor_audit_result_failures_total` | counter | — | 人工干预执行后的审计没有写入（第 10 节） |

P3 的分区指标按生产分区 0～7 独立记录。额外分区的标签合为 `other`，容量占比取其中最大值。凭证大小按配置中的前 64 个脚本池分别记录，其余标为 `*`。含桶的单实例序列上限为计划大小 648、校验耗时 594、凭证大小 740。来源判定、停止线和凭证始终使用精确分区与池。

`iot_mq_*`、`iot_scriptclient_*`、`iot_productclient_*`、`grpc_*`、`process_*` 由共享库提供。

**日志**：每条信封不写成功日志。设备报文错误为 DEBUG（内容在追踪中查看）；转存、降级、复核后配置有更新按产品每分钟至多一条 WARN；租户过载按租户每分钟至多一条 WARN，带 `tenant_id`、`pool` 与单条平均耗时；熔断打开为 WARN、关闭为 INFO，product 熔断另带最近失败的产品与错误原因；脚本版本被标为疑似、调用方侧熔断打开由 `pkg/scriptclient` 记 WARN，带 `tenant_id`、`product_id`、`script_version`、`pool`，运维据此定位要干预的产品。

**追踪**：每批一个 `processor.HandleBatch` span，以 link 关联各信封的 `traceparent`；事件与应答的 `traceparent` 延续各自的信封。子 span：`processor.Decode`、`processor.Publish`、`processor.ScheduleTimers`。

**看板** `iot-processor.json`：吞吐按结果、处理时延 P50 / P99 按来源、阶段耗时、积压与暂停、各熔断、防抖结果与降级、去重命中率、脚本转存与缓冲时长、尽力发布失败、缓存命中率、CPU 与内存。

**告警**

| 告警 | 条件 | 持续 | 级别 |
|---|---|---|---|
| `IotProcessorLatencyBudgetBurn` | 处理时延 SLO 的多窗口燃烧率（Sloth 生成，OBS-81） | 按规格 | critical / warning |
| `IotProcessorApiAvailabilityBudgetBurn` | 管理接口可用性 SLO 的多窗口燃烧率 | 按规格 | critical / warning |
| `IotProcessorConsumerLagHigh` | `processor-uplink` 单个分区积压 > 100000（约 80 秒流量） | 10m | warning |
| `IotProcessorUplinkPaused` | `iot_mq_consumer_paused{consumer="processor-uplink"} == 1`，或 EVENTS 熔断使其他消费者暂停 | 1m | warning |
| `IotProcessorDebounceDegraded` | `cause` 不为 `session_read` 的降级增长 | 2m | warning |
| `IotProcessorTimerSessionDegraded` | `cause="session_read"` 增长 | 2m | warning |
| `IotProcessorSchedulerCircuitOpen` | `iot_processor_circuit_open{dependency="scheduler"} == 1` | 1m | warning |
| `IotProcessorProductCircuitOpen` | `iot_processor_product_circuit_open == 1` | 1m | warning |
| `IotScriptRunnerUnavailable`（processor 侧） | 任一池熔断打开，或 `reason="platform"` 的转存持续增长 | 2m | warning |
| `IotProcessorScriptTenantOverloaded` | `reason="tenant_overload"` 的转存持续增长 | 10m | warning |
| `IotProcessorScriptRetryBufferLow` | SCRIPT_RETRY 有效缓冲 < 10 分钟，且剩余容量低于 45%（租户过载的转存不会使剩余容量低于一半） | 1m | critical |
| `IotScriptCircuitOpen`（processor 侧） | 调用方侧熔断打开次数在 10 分钟内增长，或疑似标记 10 分钟内增长 ≥ 5 | 0 | warning |
| `IotProcessorDedupUnavailable` | `iot_processor_dedup_errors_total` 增长 | 5m | warning |
| `IotProcessorScriptOverrideStale` | 控制表轮询持续失败 | 5m | warning |
| `IotProcessorAuditResultFailing` | `iot_processor_audit_result_failures_total` 在 10 分钟内增长 | 0 | warning |

- 每条告警在 `docs/ops/runbooks/processor/` 有对应 runbook。`IotScriptCircuitOpen` 的处置：从 WARN 日志取得租户、产品与版本，确认脚本后打开或重置熔断，并通知租户。`IotProcessorScriptTenantOverloaded` 的处置：从 WARN 日志取得租户与单条平均耗时，脚本过慢时通知租户优化，流量过大时迁入专属池并按第 6.8 节重新核算名额，需要立即止损时打开熔断。`IotScriptRunnerUnavailable` 触发而没有池熔断打开时，按执行能力不足处理：增加 script-runner 副本，或迁出慢租户。`IotProcessorAuditResultFailing` 的处置：以 ERROR 日志中的 `request_id` 找到「已请求」记录，与接口返回的当前干预核对，结论记入工单。
- 进入 `dlq.processor.>` 的消息由通用告警 `IotMqDlqMessages` 覆盖。
- `IotDataWriterCircuitOpen` 触发时，Alertmanager 抑制 `IotProcessorUplinkPaused`；`IotProcessorUplinkPaused` 触发时抑制 `IotProcessorConsumerLagHigh` 与 `IotProcessorLatencyBudgetBurn`（OBS-74）。

**SLO**

| SLI | 目标 | 窗口 |
|---|---|---|
| 处理时延：`iot_processor_process_duration_seconds` < 1 s 的占比 | 99% | 30d |
| 管理接口可用性：`grpc_server_handled_total{grpc_service="iot.processor.v1.ProcessorScriptCircuitService"}` 中，`grpc_code` 不为 `Unknown`、`Internal`、`Unavailable`、`DataLoss`、`DeadlineExceeded` 的占比 | 99.5% | 30d |

**健康检查**：`/healthz` 反映进程存活；`/readyz` 检查 NATS 已连接、消费者已启动。暂停与熔断打开不影响就绪：摘除副本不能恢复依赖，还会减少恢复后的处理能力。

## 16. 包结构

```text
services/processor/
├── cmd/processor/main.go          # serve、version、probe
├── conf/conf.go                   # 配置、默认值、校验
├── server/                        # 组合根：Serve、Register（供 allinone）
└── internal/
    ├── service/
    │   ├── uplink.go              # BatchHandler：信封 → biz，逐条结果 → ack / Hold / Retry / Permanent
    │   ├── timer.go               # TimerFired
    │   └── scriptcircuit.go       # ProcessorScriptCircuitService
    ├── biz/
    │   ├── types.go ports.go errors.go
    │   ├── pipeline.go            # 分组与各阶段编排、按失败复核
    │   ├── route.go               # Topic 与 kind 分派、501 / 412 / 403
    │   ├── normalize.go           # 请求、应答的标准化（纯函数）
    │   ├── batch.go               # batch/post 拆分
    │   ├── raw.go                 # 解码输出判定、应答聚合
    │   ├── scriptload.go          # 过载旁路与转存上限
    │   ├── status.go              # 原因表、登记决策、到期判定
    │   ├── reply.go trace.go      # 应答与追踪内容
    │   ├── gate.go                # 暂停门
    │   └── override.go            # 人工干预用例与应用
    └── data/
        ├── codec.go               # proto ↔ biz
        ├── product.go             # 配置与校验器缓存、复核、熔断
        ├── script.go              # pkg/scriptclient 与错误分类
        ├── scheduler.go session.go dedup.go
        ├── publish.go             # EVENTS、SCRIPT_RETRY、TRACE、rt、应答，两组发布名额
        ├── breaker.go             # gobreaker、观察期与探测循环
        ├── override.go            # 控制表 Lua 与轮询
        ├── audit.go               # 同步审计
        └── metrics.go
```

`biz` 的主要端口（在 PR-1 中先行合入，供后续任务并行）：

```go
// Products 提供产品配置与编译后的物模型。两者各自可能取不到（第 7.2 节）：错误只说明取不到产品配置，
// 取得配置的产品总在结果中，物模型的状态由 Product.Model 给出。不可用为 ErrProductUnavailable，
// 数据损坏为 ErrProductCorrupted，产品不存在为 ErrProductNotFound（只用于配置）。
type Products interface {
    Resolve(ctx context.Context, productKeys []string) (map[string]Product, map[string]error)
    // Recheck 限速绕过缓存回源，changed 表示取得更新的配置或物模型，err 只说明取不到产品配置。
    Recheck(ctx context.Context, productKey string) (p Product, changed bool, err error)
}

// Product 是一个产品的配置与物模型。
type Product struct {
    Config ProductConfig
    Model  Model
}

// Model 是编译后的物模型。Err 不为 nil 时取不到；Err 为 nil 而 Validator 为 nil 时没有已发布版本（6100）。
type Model struct {
    Validator Validator
    Err       error
}

// Scripts 执行一次脚本调用（同一脚本版本，≤ 16 条），返回与输入同序的结果。平台侧故障返回 ErrPoolUnavailable，
// 等不到本租户名额或得到 SCRIPT_TENANT_BUSY 返回 ErrTenantOverloaded，重试不会成功返回 ErrScriptCorrupted。
// 其余租户侧错误在逐条结果中表达，ScriptOutput 带设备码与追踪 reason（第 6.8 节）。
type Scripts interface {
    Pool(tenantID uuid.UUID) string
    PoolAvailable(pool string) bool
    Decode(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error)
    Encode(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error)
    Transform(ctx context.Context, ref ScriptRef, in []ScriptInput) ([]ScriptOutput, error)
}

// Timers 批量登记与取消防抖定时器，结果与输入同序。
type Timers interface {
    Schedule(ctx context.Context, timers []DebounceTimer) ([]ScheduleOutcome, error)
    Cancel(ctx context.Context, refs []DebounceRef) error
}

// Sessions 读取会话注册表；未找到以 Found 为 false 表示。Nodes 返回租约尚未到期的接入节点。
type Sessions interface {
    Lookup(ctx context.Context, devices []DeviceRef) ([]SessionResult, error)
    Nodes(ctx context.Context) ([]string, error)
}

// DedupWindow 是设备重发的去重窗口。DedupHit 含首次的 code，以及记录是否由本信封写入。
type DedupWindow interface {
    Lookup(ctx context.Context, keys []DedupKey) ([]DedupHit, error)
    Record(ctx context.Context, entries []DedupEntry) error
}

// Publisher 发布事件与转存信封，返回与输入同序的错误。是否为流的整体故障由 data 层判断并登记暂停原因（第 7.1 节），
// biz 不区分；事件无法序列化返回 ErrEventInvalid。
type Publisher interface {
    PublishEvents(ctx context.Context, events []Event) []error
    Defer(ctx context.Context, envs []Envelope, pool string) []error
}

// Notifier 是至多一次的发布，失败只计数。
type Notifier interface {
    Trace(ctx context.Context, traces []MessageTrace)
    Realtime(ctx context.Context, e Event)
    Reply(ctx context.Context, r Reply)
}
```

- `biz` 不引用 proto、nats、redis、grpc、gobreaker（LAY-22）。`Event` 是领域类型，`data/codec.go` 转为 `iot.event.v1.DeviceEvent`；同一事件只序列化一次，EVENTS 与 `rt` 复用字节。
- goroutine 的所有者：消费者归 `pkg/mq`，异步发布的等待与完成回调同样归它，连接关闭时全部结束；探测循环、控制表轮询各注册为 `pkg/app` 组件，随进程退出；流水线内用 `errgroup`，不留下脱离批次的 goroutine。

## 17. 测试策略

| 层次 | 内容 |
|---|---|
| 单元（`biz` ≥ 70%） | 表驱动覆盖第 6.2 节全部 Topic、第 6.3 节每条规则、协议 §5 的示例报文；严格与宽松模式；批内去重；原因表全部取值；第 6.7 节流程图的每条路径；`down_raw_reply` 解码失败、应答元素不合法与租户侧整批错误时只有追踪、没有应答；第 6.6 节的追踪条件逐项单独成立与都不成立，命中本信封的去重记录时不产生追踪；暂停门的多原因组合；熔断观察期；第 7.2 节每一格 |
| 单元：时间与复核 | 报文 `ts` 为 0 ×（严格、宽松）×（属性、事件、批量）×（数据点自带与不带 `time`）；漏收广播后，新属性、`get_reply` 中的新属性、新 Topic 类各经一次复核生效 |
| 单元：产品配置与物模型 | 配置可用而物模型不可用、损坏时：断开取得防抖时长，自定义 Topic 与 `set_reply` 照常处理，`get_reply` 先发 REPLY，其余需要物模型的报文按第 7.2 节重试或进 DLQ；没有已发布物模型时回 6100 |
| 单元：脚本负载 | 可控时钟下旁路的进入与恢复，两个积压条件（调用数等于名额、名额用满不足 1 s 后回落、积压不足 500 ms、积压正在快速缩短、只有重投的旧消息时都不触发），两项转存上限（流用量过半后平台侧故障照常转存），等不到名额与 `SCRIPT_TENANT_BUSY` 在两个消费者上的处理，设备码与 `reason` 的来源表逐行；一批含 5 个以上脚本租户且其中 4 个很慢时，其余租户的调用仍有完整的 2 s 超时，结果不受影响 |
| 单元（性质） | 同一信封处理两次产出的事件字节相同；一条信封内 mid 互不相同；产出的事件、应答与 `MessageTrace` 全部通过 `protovalidate`，含未知标识符超过 500 个的 `get_reply`、超长标识符、空字符串键（`property/post`、`batch/post`、`get_reply`），以及 `receive_time` 晚于本机时钟的信封 |
| fuzz（TEST-32～34） | `FuzzNormalize`：任意报文 × 含标量、带浮点字段的结构体、结构体数组与 16 个 512 元整数数组的固定物模型（含严格、宽松模式与亚毫秒接收时刻）不 panic，只有接受与错误两类结果，事件数 ≤ 500，产出的事件与追踪都能 `proto.Marshal`，且满足规则服务三条接收条件（同事件及同批量上报同毫秒不重复属性、结构化 JSON 合法可展开、单条属性事件展开字段 ≤ 8,192）；语料含 GBK 字符串、空结构体合并、校时同毫秒合组、超出 int64 的浮点数与超限边界种子；`FuzzRawElements`：任意解码输出，使用相同的物模型和超限种子，只用严格模式，不核对同批同毫秒重复；`FuzzTimerPayload`：任意 `payload` |
| 基准（TEST-17） | 属性上报与 500 点批量报文的单条处理耗时与分配 |
| 集成 | testcontainers 的 NATS、Valkey，加进程内 gRPC 的 product、scheduler、script-runner 替身 |
| 集成：幂等 | 在第 13 节表中的每个时刻中断处理后重投，比较事件集合；DLQ 重放；设备重发先于原消息处理且跨分桶边界时不产出新事件；应答编码阶段池故障超过 2 分钟、短于 15 分钟，恢复后 EVENTS 没有新增消息，设备收到应答 |
| 集成：报文追踪 | 默认产品的成功报文不进入 TRACE，以上行确认后再发的一条异常报文的追踪作为屏障；开启调试的产品的成功报文进入 TRACE 并带原文 |
| 集成：熔断 | EVENTS 写满、product 停止、池停止各开合 10 次：最大 NumDelivered 符合 G6，DLQ 为空，恢复后全部处理；删除一个 EVENTS 分区的流 5 s 后重建，熔断不打开，其他分区照常处理，删除超过 10 s 时熔断打开，两种情形 NumDelivered 都不超过 6、DLQ 为空；健康检查正常而脚本调用持续返回 `UNAVAILABLE` 10 分钟时，`processor-script-{pool}` 的 DLQ 同样为空；SCRIPT_RETRY 写满时 `processor-script-{pool}` 仍在消费；TRACE 不返回 PubAck 时 EVENTS 发布不受影响；PubAck 停顿超过 5 s、反复 10 次后，两组发布名额恢复为 3072 与 1024；一个租户的脚本持续把小报文解码成约 4000 个元素时，每条得到 413，EVENTS 熔断不打开 |
| 集成：product 故障的分类 | 4 个产品的物模型返回带 `cause=data_corrupted` 的 `INTERNAL`、其余正常：熔断保持关闭，只有这些产品的消息进 DLQ；全部产品返回不带 `cause` 的 `INTERNAL`：熔断打开，DLQ 为空，恢复后自动关闭；最近失败的产品持续失败、其余产品已恢复时，探测经最近成功的产品关闭熔断；物模型取不到（不可用、损坏）时收到 `get_reply`，REPLY 立即产出，恢复或修复后重放补出 PROPERTY，REPLY 不重复 |
| 集成：大报文过载 | 缩小 SCRIPT_RETRY 容量，一个租户以 64 KiB 报文、单条 45 ms 的脚本持续过载：流用量不超过一半（允许一个查询周期的偏差），超出部分得到 6801，SCRIPT_RETRY 熔断不打开，其他租户不停顿，此时另一个池故障仍能转存 |
| 集成：时限 | 以下情形整批都在 10 s 内返回，同批其他消息正常确认：product 响应延迟 3 s 时上报不存在的标识符；前面各阶段接近上限、编码调用挂起到超时，且 SCRIPT_RETRY 不返回 PubAck，该信封重新处理后 EVENTS 没有新增消息，设备收到应答 |
| 集成：永久错误（TEST-28） | 三个消费者分别收到信封非法、`ce-tenant` 或配置身份不符、`TimerFired` 非法、物模型损坏、脚本调用返回带 `cause=source_mismatch` 的 `INTERNAL` 的消息：进入对应的 `dlq.processor.{durable}`，不写入 SCRIPT_RETRY，同批其他消息照常产出 |
| 集成：优雅退出（TEST-28） | 批次处理中且本地有未处理消息时收到 SIGTERM，重启后事件集合与不中断时一致，DLQ 为空 |
| 集成：防抖 | 到期时刻已过且设备已重连、在防抖内重连、在防抖内重连后又断开再重投（多一条 OFFLINE，mid 不重复）、定时器到期未投递时重连（仍产出 OFFLINE）、scheduler 超时但登记已成功、配额超限、同名设备重建、会话所在节点已宕机（产出 OFFLINE，不计降级）；配置接口对该产品返回 `INTERNAL`（带与不带 `cause`）时产出 OFFLINE，计 `cause="product_config"`，DLQ 为空 |
| 集成：调试注入反例 | `.sim` 上的 `up_raw` 解码出应答元素时，该元素为 403，EVENTS 中没有 REPLY；`.sim` 上的连接事件、真实 subject 上的 `simulated` 信封被拒绝 |
| 集成：人工干预 | 两个副本 10 秒内生效；新副本启动后生效；重置后恢复；控制表丢失后已打开的保持打开；执行前的审计发布失败时不执行并返回 `UNAVAILABLE`；执行后的审计记录与接口结果一致，失败与超时为 `RESULT_FAILED`；执行后的审计发布失败时接口返回值不变，`iot_processor_audit_result_failures_total` 加 1；重复打开不产生审计；控制表已满时先清理，仍满则拒绝且没有审计，核实挂起时在 3 s 内完成前置检查；写入超时返回 `TIMEOUT`；写入后客户端断开，第二条审计仍记录实际结果；AUDIT 停顿或请求剩余时间不足时不写控制表 |
| 安全 | 三个方法 ×（平台管理员带与不带 `X-Tenant-Id`、租户管理员、应用、服务主体、他租户产品）（TEST-48） |
| e2e | 上报 → 最新值与应答；透传产品的上报与应答；异常断开 → 防抖后离线；调试注入在调试页面可见、不写时序库；打开熔断后设备收到 6801 |
| 压测与混沌（TEST-43、TEST-44） | 数据面契约 §12.7 全部 processor 相关项；G5 的慢脚本场景（1% 流量、单条 45 ms），以及第 6.8 节核算表中 10% 流量单条 2 ms、5% 流量单条 5 ms、只剩 1 个 processor 副本三个场景各持续 5 分钟，其他租户与积压符合 G5；透传全部属于一个单条 1.2 ms 的租户时，2 个副本的稳态没有 `tenant_overload` 转存，积压恢复与 script-runner 滚动发布期间 `SCRIPT_TENANT_BUSY` 与因过载产生的 6801 为 0；三节点 NATS 中 kill 一个承担 EVENTS leader 的节点，结果符合 G6，恢复后事件齐全 |

## 18. 发布与回滚

- **属性事件的字段上限**：升级前先核对设备、属性获取应答和脚本的输出。旧处理计划和去重结果仍可能返回 200。P2 兼容模式升级、回滚均须排空，透传数组删除一个超限元素的产出也可能改变后续事件的派生 mid。操作及限制见 [ADR-0078](../adr/0078-batch-field-budget.md)。
- **前置**：第 6.11 节第 1 步列出的流已建；NATS、Valkey 用户 `processor` 与授权已配置，含这些流的 `$JS.API.STREAM.INFO` 与 `audit.processor.>`；product、scheduler、script-runner 登记 `processordev1`（生产为正式 kid）与 `internal.callers`；product 已注明单个产品的数据损坏（第 7.2 节），否则几个损坏的产品就会打开熔断；script-runner 两个池可用。
- **次序**：product、scheduler、script-runner → processor → connector。connector 先上线时消息积压在 UPLINK，不丢失。管理入口：先在 iam 目录登记权限码，再升级 apigw。
- **节点只读授权**：到期判定读取 `iot:node:index`，先为 Valkey 用户 `processor` 增加 `%R~iot:node:index`，再升级 processor。次序颠倒时读取得到 `NOPERM`，防抖期内重连的设备各多一条旧 epoch 的 OFFLINE，并触发 `IotProcessorTimerSessionDegraded`，设备当前状态不受影响，补上授权后恢复。多出的授权不影响旧版本，回滚不需要收回。
- **分组规则变化**：未设置 `ingest.source_epoch` 的 P2 兼容模式在部分发布后重投时会再次规范化。新旧版本若把同一信封拆成不同数量的事件，相同的派生 mid 可能对应不同内容。升级和回滚前先暂停新增上行、调试注入和重放，保持当前版本消费，排空各分区 UPLINK、各池 SCRIPT_RETRY 和在途 EVENTS 发布。逐个核对待投与未确认数均为零、发布结果已确定。清点 DLQ 与待重放记录，按原信封和已发布的事件核对处理结果，未结清时保留原版本处理能力并停止切换。确认原副本退出后再换版放流。启用第 6.12 节处理计划后，已选结果按原字节恢复。
- **滚动发布**：满足前述换版条件后，先停止拉取再退出，留在本地的消息 30 秒后由其他副本重投。连续重启不会使消息进入 DLQ：MaxDeliver 为 8。
- **契约变更**：事件新增字段时先升级消费者；新增上行类别时先升级 processor。不认识的 `ce-type` 确认并计数（MQ-51）。
- **回滚**：先核对前述换版条件及目标版本对已选计划的读取能力，确认兼容后再回退镜像。保留去重记录与控制表。
- **增加脚本池**：先部署池，再增加 `processor-script-{pool}` 的授权并发布 processor，最后与 command、product 一起切换池列表。
- **移除脚本池**：三个调用方的池列表移除该池，processor 同时把它加入 `script.draining_pools` → `iot.scriptretry.{pool}` 清空后从 `script.draining_pools` 移除，删除 durable 与授权 → 删除池。移除期间，剩余消息由租户的新池执行，池名只决定从哪个 subject 读取。

## 19. 实现任务拆分

```mermaid
flowchart LR
  T1["T2-1、0102"] --> P1["PR-1 骨架与端口"]
  P1 --> P2["PR-2 标准化"]
  P1 --> P3["PR-3 防抖判定与客户端"]
  P1 --> P6["PR-6 熔断人工干预"]
  TN["T2-2、T2-11、<br/>T2-12、T2-14"] --> P2
  TS["T2-3、scheduler proto"] --> P3
  P2 --> P4["PR-4 流水线、发布与防抖集成"]
  P3 --> P4
  TD["T2-4、T2-6"] --> P4
  P4 --> P5["PR-5 脚本与转存"]
  TC["T2-8"] --> P5
  TC --> P6
  P5 --> P7["PR-7 部署与可观测"]
  P6 --> P7
  T17["T2-17 授权基线"] --> P7
  SC5["scheduler S5"] --> P7
  P7 --> P8["PR-8 e2e、压测与混沌"]
  EXT["product P-N-10、push 与<br/>其他 P2 服务"] --> P8
```

| 任务 | 依赖 | 内容 | 验收 |
|---|---|---|---|
| PR-1 骨架与端口 | T2-1、0102 | 模块、`go.work`、archcheck 登记、`conf`、`server`、领域类型与端口、proto 转换、暂停门、熔断与探测循环（`data/breaker.go`，登记 gobreaker）、`configs/processor.yaml`、`processordev1` | `make ci` 通过；空流水线能消费并确认信封；熔断（含流停顿的计时）与暂停门、配置校验单测 |
| PR-2 标准化 | PR-1、T2-2、T2-11、T2-12、T2-14 | `route`、`normalize`、`batch`、应答与追踪内容 | 第 6.2、6.3 节规则全部有用例；fuzz 各运行 5 分钟无失败；基准数据写入改动记录 |
| PR-3 防抖判定与客户端 | PR-1、T2-3、scheduler proto | `status`（登记决策与到期判定）、scheduler 与会话客户端及其熔断 | 第 6.7 节每条路径的单测；客户端对替身的集成测试 |
| PR-4 流水线、发布与防抖集成 | PR-2、PR-3、T2-4、T2-6 | 分组与各阶段、配置解析与复核、去重、发布、应答、`rt`、TRACE、`processor-uplink` 与 `processor-timer`、流与 product 熔断的接入 | 集成：幂等、熔断、product 故障的分类、时限、永久错误、优雅退出、防抖、调试注入各行（脚本与 `processor-script-{pool}` 部分除外） |
| PR-5 脚本与转存 | PR-4、T2-8 | 解码、编码、转换、`scriptload`、SCRIPT_RETRY、`processor-script-{pool}` | 解码输出处理表逐行用例；上一行各项中的脚本部分与 `processor-script-{pool}`；大报文过载；调试注入的应答元素反例 |
| PR-6 熔断人工干预 | PR-1、T2-8 | gRPC 服务与中英文错误消息、控制表、轮询、审计；iam 权限目录（`menus.yaml`、`catalog_version`）；其后登记 apigw 后端 | 集成：人工干预一行；越权矩阵；单测核对错误哨兵与 `ProcessorErrorReason` 一一对应，并都有英文模板 |
| PR-7 部署与可观测 | PR-5、PR-6、T2-17、scheduler S5 | compose 与 Makefile（镜像、口令文件、e2e 就绪检查）、Prometheus 抓取、看板、告警与规则测试、SLO、runbook（含两条燃烧率告警）、Helm（工作负载、凭据、签发方、NetworkPolicy）、KEDA；在 T2-17 的 `processor` 用户上增加 `audit.processor.>`、`AUDIT` 与 `DLQ` 的 `STREAM.INFO`，以及实际池名 | `make up` 后冒烟通过，含「processor 不能发布其他服务的 `audit.{svc}.>`」（ADR-0043）；`promtool test rules`、`make lint-helm` 通过 |
| PR-8 e2e、压测与混沌 | PR-7，connector、data、device、command、scheduler、script-runner、push、product 的 P-N-10（没有已发布脚本时透传与 G5 无法验证）、SDK 与 simulator | 第 17 节后两行 | G1～G8 全部达标，第 12 节回填实测值 |

PR-2、PR-3、PR-6 可以并行。各任务需要修改的共享配置与代码见附录 D。

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | processor 与 command 各有一个熔断入口，运维需要操作两次 | P2 按数据面契约分别提供。若使用频率高于预期，可改为由 product 保存干预并随产品配置分发，一处操作对两个服务生效，同时省去本服务的 gRPC 端口、控制表与同步审计；需要修改产品配置契约 | 仓库所有者，P2 验收后 |
| Q2 | 去重窗口在百万设备下约 1.7 GB（数据面契约 Q5 的 1.3 GB 加记录来源标记） | P5 按实测重发率决定 | P5 |
| Q3 | 同一分区内没有按租户的公平调度（MQ-57 为推荐项），租户过载的隔离只覆盖脚本 | P4 设计评估后不增加调度，理由与剩余风险见 [P4 数据面](p4-dataplane.md)第 7.5 节。由 P5 的多租户压测复核 | P5 |

## 21. 评审记录

待评审。

## 附录 A 接手事项对应关系

数据面契约 §17.1、§15.3 交给本设计的事项：

| 事项 | 本文位置 |
|---|---|
| 流水线与并发；MaxBatch、MaxWait、并发批数 | §6.1、§10 |
| 编译校验器缓存容量 | §8 |
| 去重窗口实现 | §6.4、§8 |
| 防抖登记与到期复核，配额与取不到配置的降级 | §6.7 |
| product、EVENTS、脚本池、Valkey、scheduler 熔断的阈值、探测与滞回 | §7.1、§11 |
| `get_reply` 派生 PROPERTY 的产出条件 | §6.3 |
| `productclient` 按失败复核（§15.3）；漏收广播后新属性与新 Topic 类生效（product P-N-18） | §6.3、§17 |
| 消费者的幂等类别与依据（MQ-32、ADR-0041 约定 4） | §10 |
| 脚本调用切批、错误映射、转存与 `processor-script-{pool}` | §6.8 |
| `processor-script-{pool}` 的 MaxDeliver 与 NAK 余量 | §10 |
| 模拟 `up_raw` 丢弃应答元素的反例测试 | §6.9、§17 |
| 501 / 412 应答表 | §6.2 |
| `MessageTrace` 的产生条件与 payload 取舍 | §6.6 |
| `rt` 发布 | §6.5 |
| 数字 ID 兼容与布尔的上行处理 | §6.3 |
| `IotProcessorTimerSessionDegraded` 等告警 | §15 |
| 调用方侧脚本熔断的管理入口、权限码与审计；疑似标记告警的处置 | §6.10、§9、§15 |
| 状态事件发布权（D-N-21）与状态事件契约 | §6.7、§10 |
| 在线调试注入（D-N-2） | §6.9 |
| 超长字符串按物模型拒绝（L-51）、6100 与 6109 的产出（P-N-3） | §6.3 |
| `iot:proc:*` 键（L-04） | §8 |

## 附录 B 遗留事项

| 编号 | 事项 | 承接 |
|---|---|---|
| PR-N-1 | 租户日消息配额（6900）与按租户用量统计，接入点见第 3.1 节 | P4，见[配额与计量](p4-quota.md)第 8、9 节，判定位置见 [P4 数据面](p4-dataplane.md)第 7.4 节 |
| PR-N-2 | `history/post`、`pack/post` 拆分：按子设备 ID 计算分区，继续使用全局编号 | P4，见 [P4 数据面](p4-dataplane.md)第 5、6 节，身份核实见[网关与子设备](p4-gateway.md)第 5.13 节 |
| PR-N-3 | NTP 应答（数据面契约 §5.11）、影子、OTA、Job 等 Topic 的分派，取代 501 | P4，见 [P4 数据面](p4-dataplane.md)第 3、4 节 |
| PR-N-4 | `UPLINK_KIND_SLEEP` 与 `lifetime_expired` 防抖 | P6 |
| PR-N-5 | 副本数超过 4 时重新核算各消费者的 MaxAckPending | P5 |

## 附录 C 共享文档中的对应规定

本设计给出依据、写在共享文档中的规定：

| 文档 | 内容 |
|---|---|
| 数据面契约 §5.2、§5.3、§6.4、§12.1、§12.2、§12.7 | 处理断开信封时防抖到期时刻已过的直接判定，及其已知偏差（含回收者重复补发）与验收口径（第 6.7 节） |
| 数据面契约 §5.2、§8.2、§12.5 | 已过到期时刻、尚未投递的定时器在取消或被更高版本覆盖时仍投递一次（第 6.7 节），由 [scheduler 设计](scheduler.md)第 5.3 节实现 |
| 数据面契约 §5.9、§6.1、§6.4、§12.7、§13.2、§14 | 没有执行的脚本调用按原因区分平台侧故障与租户过载（含 `SCRIPT_TENANT_BUSY`）；积压时的转存；SCRIPT_RETRY 承载两类转存，过载转存的上限与对 NAK 余量的影响（第 6.8、10 节） |
| 数据面契约 §5.9、§6.4 | 平台侧故障按 MQ-49 指数退避，不按 `retry_after_ms`（第 6.8 节） |
| 数据面契约 §8.3、§16.8 | 人工打开的熔断不做半开探测；池熔断的参数、观察期、后台探测与状态回调，每池名额，逐条结果的来源（第 6.8、6.10、7.1 节） |
| 数据面契约 §5.2、§6.4、§12.5、§16.1 | 流整体故障的条件（已满，或一个分区停顿 10 s）与发布错误的分类，流用量查询，异步发布的完成回调（第 6.1、6.8、7.1 节） |
| 数据面契约 §9.1、§12.2 | 去重记录的内容与查询的分桶范围（第 6.4 节） |
| 数据面契约 §5.6、§6.4、§16.6，`iot.product.v1` 内部接口注释、product 设计 §5.5、§9.5 | product 以 metadata `cause=data_corrupted` 注明单个产品的数据损坏，它不计入 product 熔断；取不到物模型的 `get_reply`；探测对象；关闭后的观察期（第 7.1、7.2 节） |
| 数据面契约 §9.1、§11.1 | `iot:proc:scriptctl` 与 `audit.processor.>`（第 8、10 节） |
| 数据面契约 §5.9、§7.4、§7.5、§14、§15.3 | 透传解码输出的数量上限，`dropped` 的上限与截断，`ts` 过早时的事件时间，透传信封的追踪取值，时延样本的时刻，复核的触发条件（第 6.3、6.6 节） |
| 设备协议 §4.4、§4.6、§4.7、§5.1、§5.6、§10.3 | 460 与 6109 的划分：批量数据点缺少 `value` 或 `time` 回 460；非法 UTF-8 回 400；透传解码输出合计最多 500 个数据点；`data.dropped` 的截断与空标识符（第 6.3 节） |
| 数据面契约 §16.11 | `protocol/alink` 拒绝非法 UTF-8（第 6.3 节） |
| 观测规范 §2.3 | 新增指标与告警，`IotScriptRunnerUnavailable` 只看平台侧转存，`IotProcessorScriptRetryBufferLow` 增加剩余容量条件（第 15 节） |
| NATS 规范 §3、§4、MQ-54、§9、§13 | `processor-script-{pool}` 的退避方式；SCRIPT_RETRY 的用途；流整体故障的条件；共用账号拒绝 `audit.processor.>` |
| JetStream 容量 §5、总体设计 §5.4、`envelope.proto` 注释 | SCRIPT_RETRY 的用途与容量依据 |
| 安全规范 SEC-55 | `iot:proc:scriptctl` 键中不带租户段 |
| 总体设计 §5.5、§6、§9 | Valkey 键、processor 职责、副本数上限 |
| iam 设计 §9.5、apigw 设计 §8 | 三个平台专用权限码与菜单；后端 `processor` 与 3 条路由 |
| 本机环境文档 §6.3、§8 | SCRIPT_RETRY 的用途；NATS 授权 |

## 附录 D 随实现任务登记的共享配置与代码

以下内容与代码一起提交，按第 19 节的任务排列。规范、总体设计、设备协议与其他服务设计中的对应规定见附录 C，不在此重复。

### D.1 PR-1 骨架与端口

- `go.work` 增加 `./services/processor`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。
- `docs/security/third-party-licenses.md`：`github.com/sony/gobreaker/v2` v2.4.0，MIT。script、processor、command 中先合入的服务新增该行，其余只补使用方。
- `Makefile` 的 `COMPOSE_KEY_IDS` 增加 `processordev1`。
- `configs/product.yaml`、`configs/scheduler.yaml`、`configs/script.yaml` 的 `principal_token.keys` 增加：

  ```yaml
      processordev1:
        service: processor
        principal_types: [service]
  ```

  compose 中这三个服务同时注入对应公钥：环境变量 `IOT_<服务>_PRINCIPAL_TOKEN__KEYS__PROCESSORDEV1__PUBLIC_KEY_FILE`，secret `principal_processordev1_pub`。product 一侧同时修改 `services/product/conf/conf_test.go` 的公钥清单与数量断言、`docs/ops/local-environment.md` 的凭据表（[product 设计](product.md)第 19.2 节）。
- `internal.callers` 按数据面契约 §11.4：

  | 被调方 | processor 的取值 | 说明 |
  |---|---|---|
  | product | `product:productConfig:resolve`、`product:thingModel:resolve` | `services/product/conf/conf.go` 的默认值已包含，不需要修改 |
  | scheduler | `scheduler:timer:schedule`、`scheduler:timer:cancel` | 写入 `configs/scheduler.yaml`，与 [scheduler 设计](scheduler.md)的 S1 为同一处 |
  | script | `script:rawData:decode`、`script:rawData:encode`、`script:payload:transform` | 写入 `configs/script.yaml` |

### D.2 T2-6 与 PR-4 之前：product 注明单个产品的数据损坏

product 的 `INTERNAL` 既可能来自单个产品的数据，也可能来自 panic 与数据库未预期错误。`pkg/grpcx` 已把错误的 metadata 传给调用方，只需 product 在前一种情形带上 `cause=data_corrupted` 与 `product_id`（product 设计第 5.5、9.5 节）：

| 文件 | 修改 |
|---|---|
| `services/product/internal/biz/internal_usecase.go` | `getProduct`（`productKey` 与路由不一致）、`ResolveStorageSchema` 返回的 `INTERNAL` 增加 metadata |
| `services/product/internal/data/thing_model.go` | `checkDoc`（内容与摘要不符）、`GetLedger`（发布台账缺失或与版本不一致）同上 |
| `services/product/internal/data/product.go` | `productFromModel` 的解码错误目前是不带 metadata 的普通错误，改为带 metadata 的 `errorx.Internal` |

测试断言三个读取接口在这些情形下带 `cause`，数据库未预期错误与 panic 不带。

### D.3 PR-6 熔断人工干预

**iam 权限目录**（`services/iam/internal/data/catalog/`，按 iam 设计第 9.5 节，单独小提交）

- `menus.yaml`：「平台管理 `platform`」目录增加上行脚本熔断页签（`processor:scriptCircuit:read`，位于产品详情内，须先代入目标租户），其下的操作为打开（`processor:scriptCircuit:open`）与重置（`processor:scriptCircuit:reset`）。command 的下行脚本熔断页签放在同一处。
- 三个权限码为平台专用，不加入任何租户角色模板；`platform_operator` 也不加入：它不能代租户操作，加入后无法使用。
- 递增 `catalog_version`；`catalog_test.go` 的 `catalogPackages` 追加 `iot.processor.v1`，并空导入其生成代码。节点的编码、路径与排序见 [iam 设计](iam.md)附录 B.3。

**apigw 后端**：`services/apigw/server/backends.go` 增加下列一项；`configs/apigw.yaml` 与 `conf` 默认值增加 `backends.processor.target: dns:///processor:9000`。共 3 条路由。合并后的 OpenAPI 以 `<服务名>_<方法名>` 为 `operationId`，processor 与 command 的服务名各带自己的前缀，不重复。

```go
{
    Name:     "processor",
    Audience: audienceInternal,
    Services: []service.ServiceSpec{
        {FullName: "iot.processor.v1.ProcessorScriptCircuitService", Register: processorv1.RegisterProcessorScriptCircuitServiceHandler},
    },
}
```

**英文消息模板**：第 9 节两个错误原因的模板在装配时注册（ERR-41、ERR-42）。

### D.4 PR-7 部署与可观测

**本机环境文档**（`docs/ops/local-environment.md`）

- 第 5 节端口表增加一行，端口为建议值，与其他 P2 服务的取值不重复；`deploy/compose/.env.example` 增加 `IOT_PROCESSOR_GRPC_PORT=19012`、`IOT_PROCESSOR_ADMIN_PORT=19112`：

  | 服务 | 宿主端口（默认） | 变量 | 容器端口 | 绑定 | 用途 |
  |---|---|---|---|---|---|
  | processor | 19012 / 19112 | `IOT_PROCESSOR_GRPC_PORT` / `IOT_PROCESSOR_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | gRPC（脚本熔断的人工干预，经 apigw）/ 管理端口（`/metrics`、`/readyz`）；没有业务 HTTP 端口 |

- 第 6.2 节 `processor` 行的说明：「读写 `iot:proc:*`（去重窗口、脚本熔断的人工干预）；只读 `iot:sess:*`、`iot:node:index`（`%R~`，离线防抖到期复核）」。
- 第 6.3 节 NATS 账号表与第 8 节生产授权（含 processor 示例）已写明 processor 的发布与订阅，不需要修改。
- 第 6 节增加 processor 的凭据小节，没有数据库凭据：

  | 用途 | 来源 | 挂载 |
  |---|---|---|
  | NATS 用户 `processor` | `IOT_NATS_PROCESSOR_PASSWORD`（T2-17 提供） | `nats_processor_password` |
  | Valkey 用户 `processor` | `IOT_VALKEY_PROCESSOR_PASSWORD`（T2-17 提供） | `valkey_processor_password` |
  | 出站签名 | `make env` | `processordev1` 私钥 |
  | 入站验签 | `make env` | `apigwdev1` 公钥 |

**compose 与 Makefile**

- `deploy/compose/docker-compose.yaml`：服务 `processor`，`read_only`、`cap_drop: [ALL]`、`no-new-privileges`，`mem_limit: 2g`，`GOMEMLIMIT=1600MiB`；`depends_on` nats、valkey、product、scheduler。压测时 2 个副本。
- NATS、Valkey 的 `processor` 用户由 T2-17 建立，PR-7 在其上增加 `audit.processor.>`、`$JS.API.STREAM.INFO.AUDIT` 与 `$JS.API.STREAM.INFO.DLQ` 的发布权，并按实际池名展开 `processor-script-{pool}`。Valkey 用户的 `~iot:proc:*` 已覆盖 `iot:proc:scriptctl`，不需要修改。
- `deploy/compose/smoke.sh` 增加：processor 凭据能查询上述两个流，发布 `audit.iam.>` 被拒绝（ADR-0043 确认方式）。
- `Makefile`：
  - `DEMO_IMAGES` 增加 `processor`；
  - `COMPOSE_SECRET_VARS` 增加 `nats_processor_password=IOT_NATS_PROCESSOR_PASSWORD`、`valkey_processor_password=IOT_VALKEY_PROCESSOR_PASSWORD`；
  - `IOT_E2E_HTTP_CHECKS` 增加 `processor=http://$$h:$${IOT_PROCESSOR_ADMIN_PORT}/readyz`。

**Prometheus**：`deploy/observability/prometheus/prometheus.yaml` 按服务逐个列出抓取任务，缺少本任务时没有任何 `iot_processor_*` 指标，告警不会触发，G1、G4、G6 无法验收。增加：

```yaml
  - job_name: processor
    scrape_protocols: [OpenMetricsText1.0.0, OpenMetricsText0.0.1, PrometheusText0.0.4]
    dns_sd_configs:
      - names: [processor]
        type: A
        port: 9090
        refresh_interval: 15s
    relabel_configs:
      - source_labels: [__meta_dns_name]
        target_label: service
```

同批提交 `rules/processor.rules.yaml` 与 `rules/tests/processor.rules.test.yaml`、`deploy/observability/slo/processor.yaml`、看板 `iot-processor.json`。

**Alertmanager**（`deploy/observability/alertmanager/alertmanager.yaml` 的 `inhibit_rules`）：`IotDataWriterCircuitOpen` 抑制 `IotProcessorUplinkPaused`；`IotProcessorUplinkPaused` 抑制 `IotProcessorConsumerLagHigh`、`IotProcessorLatencyBudgetBurn`。

**Helm**（`deploy/helm/starling`）：服务清单、调用关系与凭据字段都按服务名写在模板中，逐处增加 processor。script-runner 按池展开与按服务覆盖资源的写法与 [script 设计](script.md)的 S5 为同一处修改，由先开工的一方完成。

| 文件 | 修改 |
|---|---|
| `templates/services.yaml`、`external-secrets.yaml` | 服务清单增加 `processor`（没有数据库，不进入 `migrate.yaml`）；端口只有 gRPC 与管理端口。`services.yaml` 对 processor 不生成 HPA，改为 KEDA `ScaledObject`：`minReplicaCount` 2、`maxReplicaCount` 4，触发器只用 `processor-uplink` 的积压 |
| `templates/_pod.tpl` | 资源目前全部服务共用 `resources`（内存限额 1 GiB），需要按服务覆盖；processor 为 2 核、2 GiB，`GOMEMLIMIT=1600MiB` |
| `templates/network.yaml` | `$calls`：`apigw` 的列表增加 `processor`；增加 `"processor" (list "product" "scheduler" "script")`，其中 `script` 展开为各池的名称。`$deps` 增加 `"processor" (list "valkey")`（`otel`、`nats` 由模板统一追加） |
| `templates/_helpers.tpl`（`starling.fields`） | `APP__DEV_SECRET_SHA256`、`NATS__PASSWORD`、`CACHE__PASSWORD`、`SERVICE_TOKEN__KEYS__<processor kid>__PRIVATE_KEY`、`PRINCIPAL_TOKEN__KEYS__<apigw kid>__PUBLIC_KEY`；没有数据库、`KMS__TRANSIT__TOKEN` 与 `PAGINATION__KEY`。`$issuers`：增加 `"processor" (list "apigw")`，`product`、`scheduler`、`script` 的列表增加 `processor`，否则它们没有 processor 的公钥，会拒绝全部调用 |
| `values.yaml`、`values.schema.json` | `keyIDs.processor`（与 scheduler 的 S5 共用，先开工的一方增加）；`image.digests.processor`；按服务覆盖的资源 |
| `README.md`、`test/helm` | 工作负载表与服务数量；测试中的服务清单与配置样例，断言 NetworkPolicy 覆盖上述入站与出站，凭据字段与本表一致 |
