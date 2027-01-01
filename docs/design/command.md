# command 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/command`（部署单元：1 个，`command serve`；一次性子命令 `migrate`） |
| 负责人 | command 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 草稿（待评审） |
| 日期 | 2026-12-22 |
| 实施阶段 | P2「command 基础」；第 3 节逐项标注 P2 实现与后移阶段 |
| 关联 ADR | [ADR-0040 定时器登记与 TIMERS 流](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041 以状态条件更新代替 inbox](../adr/0041-state-conditional-update-idempotency.md)、[ADR-0033 产品配置分发](../adr/0033-product-config-distribution-and-cache-invalidation.md)、[ADR-0020 下行回执](../adr/0020-mochi-jetstream-puback-verification.md)、[ADR-0023 GCRA 限流](../adr/0023-ratelimit-self-implemented-gcra.md)、[ADR-0042 脚本执行子进程](../adr/0042-script-execution-subprocess.md)、[ADR-0044 定时器配额近似判定](../adr/0044-scheduler-timer-quota-approximation.md)、[ADR-0085 服务调用结果未知后不重发](../adr/0085-unknown-service-call-no-resend.md)；依据 ADR-0006、0008、0010、0012、0014、0017、0027、0028、0029、0032、0035（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0104 P2 command（基础）设计与契约](../0104-command-design.md) |
| 上游设计 | [P2 数据面共享契约](data-plane.md)（以下简称「共享契约」）§5.5～§5.10、§6、§7、§8、§9、§11、§12、§17.1；[总体设计](../architecture/platform-design.md) §2、§5.5、§5.6、§6「command」；[设备协议](../protocol/device-protocol-v1.md) §4.3、§4.9、§5.2、§5.3、§5.5、§10、§11.5 |

跨服务的 subject、消息、消费者参数、状态机的转移来源与错误映射以共享契约为准，本文只引用，并给出 command 内部如何实现。

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §6 覆盖规则控制、回写 Topic、动作幂等和结果因果。首次下发、重试、上线补发与扫尾都要重新校验派发资格。

## 1. 背景

- **业务场景**：用户在控制台或经开放接口设置设备属性、读取设备当前值、调用设备服务、向自定义 Topic 发送报文，或向一个产品的全部在线设备广播。设备可能离线、刚迁移到另一个接入节点、没有订阅 Topic，或者收到了指令却没有应答；用户需要知道每条指令最终成功、失败还是过期。
- **与其他服务的关系**：
  - connector 写出下行并返回回执，不缓存下行；离线排队与补发只在 command（协议 §11.5）。
  - processor 把设备应答与「已送达」转成事件；command 消费后推进状态。
  - scheduler 提供一次性定时器；device 提供设备可见性；product 提供物模型与运行配置；script-runner 编码透传报文。
  - data-writer 把指令流水写入 TDengine，push 把状态变化推给浏览器，两者都只读 command 发布的事件。
- **难点**：一条指令的推进来自六个并发来源（请求副本、应答、送达、上线补发、重试、超时与扫描），其中任一进程都可能在「已写出下行」与「已记录结果」之间崩溃。设计的重点是让 PostgreSQL 中的指令行成为唯一的裁决者。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 指令不丢失：接口返回成功的异步指令一定进入终态 | 在创建、下发、入队、补发的每一步 `kill -9` command，恢复后全部指令进入终态，没有指令停留超过「截止时间 + 90 秒」 |
| G2 | 不重复执行：服务调用（含透传产品）至多写入设备连接一次；属性设置与属性获取可以重发，设备按报文 `id` 判重，记录已丢失时重复执行的结果相同；自定义下行没有 `id`，为至少一次 | 注入回执超时、进程崩溃、消息重投与 DLQ 重放，simulator 对每条服务调用只收到一次，不依赖设备的去重记录；在设备保有记录的条件下，对每个报文 `id` 的执行计数不超过 1（透传产品须能从帧中取得 `id`）；首次下发超过 10 分钟仍无结果的指令不再下发；command 返回 `UNAVAILABLE`、`RATE_LIMITED`、`COMMAND_QUEUE_FULL` 的请求，设备没有收到过报文（连接中断时调用方在本地得到的 `UNAVAILABLE` 不在此列，第 9.5 节） |
| G3 | 离线补发完整且有序 | 设备离线期间创建 100 条指令，上线后按创建顺序以每秒不超过 5 条全部写出；`FLUSHALL` 之后、以及只丢失部分队列条目之后，结果相同 |
| G4 | 同步调用低时延 | 100 次/秒、设备立即应答时，从收到请求到返回的 P99 < 300 ms；超时误差 < 200 ms |
| G5 | 结果一致 | 同步调用返回的结果总与记录的终态一致；指令终态、`cmd_log` 中 `revision` 最大的一行与最后一条 `cmd` 事件三者一致 |
| G6 | 依赖故障时行为确定 | scheduler、script-runner、Valkey、NATS 分别不可用时，第 13 节的每一行都有对应用例 |
| G7 | 越权被拒 | 第 9.4 节的越权矩阵逐项通过；被拒的请求不产生任何 `iot.down.*` 消息 |
| G8 | 支撑基线 | 本机稳态 100 条/秒下行、10 万设备 60 秒内重连（1700 次上线/秒）时，`command-status` 积压在 60 秒内清空 |

**G2 的边界。** G2 约束同一条指令。调用方在结果未知后再次调用，得到的是新指令和新的 `id`，平台不判断两者是否为同一次业务操作。需要安全重试的服务把业务操作号定义为输入参数，由设备持久判重（[设备 SDK](device-sdk.md)第 6.4 节）。G2 以已提交的 PostgreSQL 事务不丢失为前提。执行次数在设备侧核对，不能用指令终态或 `cmd` 事件代替。

## 3. 范围与非目标

### 3.1 总体设计 §6 command 职责的阶段归属

| 职责 | 阶段 | 说明 |
|---|---|---|
| 属性设置（异步）、属性获取（同步） | **P2 实现** | 第 6.1、6.3 节 |
| 服务调用：同步（RRPC）与异步 | **P2 实现** | 调用方式由物模型决定 |
| 透传产品的下行编码 | **P2 实现** | 与 JSON 产品共用接口，经 `EncodeRaw` 编码 |
| 自定义 Topic 下行 | **P2 实现** | 第 5.4 节 |
| 按产品广播 | **P2 实现** | 第 6.6 节 |
| 离线队列：有效期、长度上限、覆盖策略、上线补发限速 | **P2 实现** | 第 6.2 节 |
| 取消、QoS 回执、结果事件与实时推送 | **P2 实现** | 第 7、10 节 |
| 通用 Jobs 引擎（设备群批量操作） | P4，与 OTA 同批 | 见 [Jobs 设计](p4-jobs.md)，附录 A C-N-1 |
| 规则引擎的下发动作 | P3，随 rule | 新增内部接口，附录 A C-N-2 |
| 网关子设备下行 | P4 | 会话条目的 `gw` 决定 `gateway_id`，见[网关与子设备](p4-gateway.md)第 5.14 节，附录 A C-N-3 |
| HTTP 长轮询拉取、LwM2M 唤醒补发 | P6 | 附录 A C-N-4 |
| 租户级排队指令配额 | P4，见[配额与计量](p4-quota.md)第 6.4 节 | P2 只有单设备队列上限与同步并发上限 |

### 3.2 非目标

- 不判断设备是否「真正执行」：设备应答 200 只表示接受，属性的最新值以上报为准（协议 §5.2）。
- 不按物模型校验服务输出：应答的 `data` 原样返回和归档，是否成功只看应答码。设备已经执行完毕，把输出不合法记为失败会诱导调用方重试。
- 不提供直接下发任意二进制到 `down_raw` 的接口：透传产品经脚本编码；需要自由格式时使用自定义 Topic。
- 不向其他服务提供通用的下发接口。内部方法只有登记过的几种：规则动作（第 9.7 节），以及 P4 的 OTA 结果回报与用量查询（[Jobs 设计](p4-jobs.md)第 7.2 节）。
- 不保存长期历史：PostgreSQL 只保留 30 天左右，更早的流水在 `cmd_log`。

## 4. 架构

```mermaid
flowchart LR
  GW["apigw<br/>（USER / APP 主体）"]
  subgraph cmd["services/command（command serve）"]
    direction TB
    SRV["service 传输层<br/>CommandService · BroadcastService<br/>CommandScriptCircuitService<br/>四个消费者 handler"]
    BIZ["biz 领域层<br/>状态机 · 下发 · 离线队列 · 同步等待<br/>广播 · 定时器意图 · 终结"]
    DATA["data 数据层<br/>GORM 仓储 · 队列 Lua · 下行 · 会话<br/>scheduler / device / product / script / iam 客户端"]
    BG["后台组件<br/>outbox relay（outbox.command）<br/>终结扫描 · 定时器登记者 · 分区维护（finalize.command）<br/>离线队列核对 · 运行统计（cq-rebuild.command）"]
    SRV --> BIZ
    DATA --> BIZ
    BG --> BIZ
  end
  PG[("PostgreSQL<br/>iot_command")]
  VK[("Valkey<br/>iot:cq:* 读写<br/>iot:sess / iot:node 只读")]
  EV[["EVENTS_p"]]
  TM[["TIMERS"]]
  AU[["AUDIT"]]
  CORE[["core<br/>iot.down · iot.rpc.reply · rt"]]
  DEP["device · product · scheduler<br/>script-runner · iam"]
  GW -->|gRPC| SRV
  DATA --> PG
  DATA --> VK
  DATA -->|gRPC| DEP
  EV -->|"reply · delivery · status"| SRV
  TM -->|"timer.command.>"| SRV
  BG -->|"outbox → cmd 事件"| EV
  BG -->|outbox| AU
  DATA <-->|"请求-应答、发布"| CORE
```

**组件说明**

| 组件 | 职责 | 运行方式 |
|---|---|---|
| service | proto 与领域模型转换、过滤与游标、主体解析；消费者解码与错误分类 | 每副本 |
| biz | 指令状态机、下发决策、队列规则、同步等待、广播、终结规则；定义全部端口 | 每副本；不依赖基础设施包（LAY-22） |
| data | 仓储、队列 Lua、`pkg/downlink`、`pkg/session`、各服务客户端 | 每副本 |
| outbox relay | 发布 `cmd` 事件与审计 | leader `outbox.command` |
| 终结与登记 | 终结扫描、定时器登记者、分区维护、过期幂等记录清理、中断广播的收尾 | leader `finalize.command`，一个租约下的多个循环 |
| 离线队列核对与运行统计 | 代标记检查、重建与周期核对；第 6.5 节的运行统计 | leader `cq-rebuild.command` |

**关键设计决策**

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 指令行是唯一裁决者：任何状态变化都是「按当前状态条件更新一行」，与 `cmd` 事件、定时器意图同一事务；Valkey 队列只保存指令 mid | 六个并发来源不需要相互协调，胜出者由行锁决定（ADR-0041 第一类）。报文只在 PG 保存一份，队列丢失可重建，也不会让大报文占满与会话注册表共用的 Valkey |
| D2 | 每次下发依次查会话、占用、写出：占用在 PG 中写入下发租约，查到会话时另写「首次下发时间」；写出后再记录结果并释放租约 | 进程在写出与记录之间崩溃时，记录仍表明「可能已下发」，服务调用据此停止重发，其他指令据此计算 10 分钟期限；没有会话的指令不带这一标记，设备离线再久，上线后也照常补发；租约防止重试与补发并发下发同一条指令 |
| D3 | 同一设备的属性设置在写出前复核，并按属性标识符是否相交判断是否被取代 | 另一种做法是队列非空时新指令一律排队，会让一条长期没有订阅者的指令挡住后面全部指令。只有存在相同属性时补发旧值才有害，标识符不相交的设置照常补发 |
| D4 | 补发每轮最多 5 条，余下的登记 1 秒后的续批定时器，处理函数内不等待 | 每设备 5 条/秒的限速由定时器间隔实现，不占用 `command-timer` 的处理名额；一轮的耗时有上界，满足 10 秒的处理超时 |
| D5 | 队列按指令创建时间排序，而不是按写入队列的先后 | 下发失败后放回队列的指令保持原位置；从 PG 重建得到相同顺序 |
| D6 | 主键为 UUIDv7，`created_at` 取 mid 自带的毫秒时间 | 由 mid 直接推出分区键，按 mid 查询只访问一个分区；设备伪造的 mid 落在没有分区的时间时不访问任何分区 |
| D7 | 同步调用的失败以错误返回，metadata 带指令资源名；异步指令只有在请求内已经写入 FAILED 时才返回错误 | 共享契约 §5.6；调用方既能用状态码判断，也能读取完整记录。异步指令提交后总会被继续推进，没有确定失败就返回错误会让调用方重复创建 |
| D8 | `request_id` 由 command 去重，记录在独立的表中 | API-83 要求服务间重试带 `request_id`；重复下发会让设备执行两次，不能只接受不处理。P3 规则动作另加跨月约束，见第 9.7 节 |
| D9 | 定时器登记者与终结扫描共用 `finalize.command` 租约 | 都是全局单例、负载很小，不增加新的租约键与授权 |
| D10 | 脚本熔断的人工干预存 PG，各副本在编码前按产品读取（进程内缓存 10 秒，第 6.9 节） | 只有透传下行会读，没有跨租户轮询；重启与扩容后的副本自动生效 |
| D11 | 数字 ID 与 mid 的映射就是指令行的 `numeric_id` 列，Valkey 只保存用于分配的计数器 | 处理应答本来就要更新指令行，多一份映射只增加丢失与重建的问题 |

## 5. 领域模型

### 5.1 概念

| 概念 | 说明 | 存储 |
|---|---|---|
| 指令 Command | 发给一台设备的一次操作及其结果；ID 即 mid，也是报文 `id` | `command` |
| 下发 Dispatch | 一次把指令写到设备连接的尝试：查会话 → 占用 → 编码 → 写出 → 记录结果 | `command` 的 `dispatch_until`、`unconfirmed_at`、`attempts` |
| 离线队列 | 某设备处于 QUEUED 的指令集合，按创建时间排序 | PG 的 QUEUED 行为准；Valkey 为索引 |
| 定时器意图 | 尚未在 scheduler 登记或取消成功的定时器操作 | `command_timer_intent` |
| 幂等请求 | `request_id` 到指令或广播的映射 | `command_request` |
| 广播 Broadcast | 一次按产品的扇出及投递统计 | `broadcast` |

### 5.2 指令类型与报文

| 接口 | 产品数据格式 | `type` | `method` | Topic | 调用方式 | 需要应答 |
|---|---|---|---|---|---|---|
| 设置属性 | Alink JSON | PROPERTY_SET | `thing.property.set` | `S/thing/property/set` | 异步 | 是 |
| 获取属性 | Alink JSON | PROPERTY_GET | `thing.property.get` | `S/thing/property/get` | 同步 | 是 |
| 调用服务 | Alink JSON | SERVICE_INVOKE | `thing.service.{sid}` | `S/thing/service/{sid}` | 按物模型 | 是 |
| 以上三种 | 透传 | RAW | 同上 | `S/thing/model/down_raw` | 同上 | 是 |
| 发送自定义报文 | 任意 | CUSTOM | 空 | `/{pk}/{dn}/user/{path}` | 异步 | 否 |

- JSON 请求由 `protocol/alink` 生成：`id`、`version = 1.0`、`ts`（创建时间）、`method`、`params`。QoS 固定为 1；自定义下行可选 0 或 1，默认 1。
- 报文 `id` 默认等于指令 mid。产品开启数字 ID 兼容时另行分配（第 8.3 节）。
- 属性操作结果未知时以同一 `id` 重发，由设备去重（协议 §4.9）。服务调用不重发，不依赖设备去重（第 5.5 节）：
  - 透传产品须由脚本把 `id` 编入帧，设备才能识别重发的属性操作，平台才能匹配应答。
  - 自定义下行的内容由业务决定，没有 `id`，投递语义为至少一次：回执丢失后仍按同一规则重发，设备可能收到多次。需要去重的业务在报文中自带标识，接口注释写明这一点。
- 透传下行承载属性设置、获取与服务调用，按 `down_raw_reply` 解码出的应答终结，写出或已送达都不算成功。设备不应答时，异步指令到有效期置 EXPIRED，同步调用置 TIMEOUT。
- 透传产品的 JSON 请求原样保存在记录中，每次下发时才编码，因此补发使用当时已发布的脚本版本；报文 `id` 不变，设备去重不受影响。
- 报文不超过 261120 字节（255 KiB），加上最长 Topic 与 MQTT 头后不超过协议 §4.7 的 256 KB。组装好的 JSON 在创建指令之前检查，超过时返回 `COMMAND_PAYLOAD_TOO_LARGE`，不创建指令；透传编码后的字节在每次下发时检查（第 5.5 节）。

### 5.3 参数校验

1. 产品配置经 `pkg/productclient` 按产品 ID 读取。`thing_model_version = 0` 时返回 `COMMAND_THING_MODEL_NOT_PUBLISHED`。
2. 校验器由 `productclient.CompiledCache` 按（租户, 产品, 版本）缓存 `protocol/tsl` 的编译结果，容量见第 11 节。
3. 数量由 `protovalidate` 在入口拦截：属性设置 1～200 个，属性获取至多 200 个，服务参数至多 50 个（物模型的上限）。
4. 属性设置逐个校验标识符、可写性与取值；属性获取校验标识符与可读性；服务调用校验服务标识符与输入参数对象。失败返回 `COMMAND_PARAMETER_INVALID`，metadata 的 `code` 为设备码 6101～6104、6107、6108，`identifier` 为出错的标识符。
5. 校验因「标识符不存在」「物模型未发布」「没有已发布脚本」失败时，按 ADR-0033 约定 2 触发一次限速复核，版本确有更新时重新校验一次。
6. 下发使用规范化取值；产品开启 `bool_as_int` 时，布尔值（含 struct 与数组内的）按物模型类型编码为 0 / 1。
7. 物模型在校验之后、补发之前可能变化：排队中的指令不重新校验，由设备按自己的版本应答。

### 5.4 自定义 Topic 与广播路径

- 自定义下行的 `path` 必须匹配该产品某个 `ACCESS_SUB` 或 `ACCESS_ALL` 的 Topic 类（`protocol/topic.MatchFilter`，类中可含通配符），否则返回 `COMMAND_TOPIC_NOT_ALLOWED`。connector 写出时再按 ACL 核对一次。
- 广播的 `path` 只校验格式，不要求登记 Topic 类（协议 §10.1）。

### 5.5 下发

下发是一段公共流程，由请求路径、上线补发、重试到期与终结扫描共用：

```mermaid
flowchart TD
  C["查会话（pkg/session）"] --> A["占用（一个 PG 事务）<br/>有会话时写入首次下发时间"]
  A --> B{"条件是否满足"}
  B -->|状态已变化| Z["结束，不做任何事"]
  B -->|正由他人下发| Y["不下发，定时器消息稍后重投"]
  B -->|"结果未知且距首次下发满 10 分钟"| U["FAILED：COMMAND_DELIVERY_UNKNOWN"]
  B -->|"服务调用结果未知，未满 10 分钟"| W["不下发，等待回证或期满"]
  B -->|"满足，没有会话"| R["记录结果，释放租约"]
  B -->|"满足，有会话"| D{"透传产品"}
  D -->|是| E["EncodeRaw"]
  E -->|"编码失败或结果超过上限"| R
  E -->|成功| P{"属性设置已被取代"}
  D -->|否| P
  P -->|是| S["FAILED：COMMAND_SUPERSEDED"]
  P -->|否| F["pkg/downlink.Send，2 秒"]
  F -->|"回执，或服务调用超时"| R
  F -->|"确定没有发送，或其他指令超时，只再发一次"| G["重新查会话，沿用同一 mid"]
  G -->|有会话| P
  G -->|无会话| R
```

**占用**：条件更新 `state IN (CREATED, QUEUED)` 且没有未过期的下发租约，写入 `dispatch_until = 现在 + 10 秒`；查到会话时另写 `unconfirmed_at = COALESCE(unconfirmed_at, 现在)`。请求路径在创建事务之前查会话，创建时直接写入这两列，不需要单独占用；读会话失败时照常创建，按没有会话写入。上线补发每轮只在开始时查一次会话。补发、重试与重新投递读会话失败时不占用。

- `unconfirmed_at` 表示「从这个时刻起可能有一次下发已到达设备」。没有会话时不写，因此离线指令无论在创建、入队的哪一步遇到崩溃或 PG 故障，都不会被当作结果未知。整次下发确定未写出时，如果这一列由本次占用写入则清空，否则保留更早的值；得到 WRITTEN、应答或送达时清空。接口字段 `delivery_unconfirmed` 即这一列不为空。
- 进程在这一列写入之后、结果记录之前崩溃时，无法得知是否已写出，租约到期后由后续来源接手，按「结果未知」处理。
- 下行消息的 `expire_time` 取「指令截止时间、现在 + 30 秒、`unconfirmed_at` + 10 分钟」中最早的一个。command 在发送前检查，connector 在开始处理时检查。此后等待连接锁、入队、写出、传输、设备分派都可能跨过截止时间。[connector §6.11](connector.md) 的 `WRITTEN` 只表示进入连接写队列。

**结果未知后能否再次下发**按 `method` 判断，与产品的数据格式无关（[ADR-0085](../adr/0085-unknown-service-call-no-resend.md)）。判断依据是 `unconfirmed_at` 已有值，它先于写出提交，进程在写出后崩溃也同样有效。

| 操作 | 结果未知后 | 理由 |
|---|---|---|
| 服务调用 | 不再下发。送达回执与应答照常推进。仍没有回证时，有效期先到置 EXPIRED，距 `unconfirmed_at` 先满 10 分钟置 FAILED（`COMMAND_DELIVERY_UNKNOWN`） | 可能有不可重复的副作用。设备的去重记录可能已过期、被淘汰或随重启丢失，报文到达时间也没有上界 |
| 属性设置、属性获取 | 以同一 `id` 重发，至多 10 分钟 | 重复执行的结果相同，较早的设置由下文「被取代的判断」拦截 |
| 自定义下行 | 同上 | 接口约定为至少一次，也没有业务应答可供核实 |

- 请求路径上结果未知的服务调用保持 CREATED，不入队，也不能取消。补发时结果未知的仍为 QUEUED，`retry` 定时器只用于期满终结（第 5.6 节）。上线补发与重新投递跳过这两种指令，不阻塞同一设备后面的指令。
- 两种指令在 `delivery_unconfirmed` 仍为 true 时终结，说明设备可能已经执行。之后到达的首次应答照常补记（第 6.4 节），供调用方核实。
- P3 规则指令另按第 9.7 节复核，各种方法在结果未知时都不自动重发。

**发送前检查连接**：NATS 客户端在断线期间缓存请求，调用返回超时后仍会在重连时发出。`pkg/downlink` 在未连接时不发送，按确定未写出处理。检查通过之后才断线的请求无法撤回，仍为结果未知。

**释放租约**：

- 记录任何结果（包括读会话失败等没有写出的情况）都在同一事务清空 `dispatch_until`，刚结束的下发不会挡住 5 秒后的 `retry`、消息重投、取消与淘汰。
- WRITTEN 总要记录；其他结果只在 `dispatch_until` 仍为本次占用写入的值时记录，已被他人接手的以接手者的结果为准。
- `retry`、`resend` 消息遇到有效租约时不 ack，用 `mq.Retry` 按租约剩余时间重投；`resend` 先处理完本轮其余指令。记录结果时 PG 出错的消息重投后遇到自己留下的租约，处理方式相同。

**合并两次请求的结果**：无响应者、NATS 未连接，或属性操作与自定义下行的第一次请求超时，才发第二次请求。依次按以下规则得到一个结果。

1. 有一次得到 WRITTEN，结果为 WRITTEN。
2. 有一次超时，结果未知，不论另一次得到什么回执：超时的请求可能已写到设备，只是回执丢失。
3. 两次都确定未写出，取最后一次的结果。无响应者表示没有节点收到请求，未连接时没有发送，都是确定未写出。

**被取代的判断**（用于 `method = thing.property.set`，含透传产品）：每次写出前查询同一设备是否存在 mid 更大、`property_ids` 与本指令相交，且 `sent_at`、`unconfirmed_at`、`delivered_at`、`replied_at` 任一不为空的属性设置。存在则置 FAILED，不再写出。只有 JSON 产品首次下发的第一次写出不查询，它紧接在创建事务之后。

- 四列都要检查：较晚的设置回执丢失、但已收到应答时，前两列为空；结果未知时可能已经执行，它的重试又会被设备去重，若此时写出旧值，设备会停在旧值上。
- 第二次写出前重新判断，因为等待编码或超时的 2 秒内可能已有更晚的设置写出，设备迁移节点时尤其常见。
- 部分属性相交时整条不补发，不拆分报文；记录的 `error_reason` 告诉调用方需要重新设置其余属性。
- 判断与写出之间的毫秒级交错，以及两条设置几乎同时创建时，谁先到达设备不作保证，与直接并发调用相同。

**结果处理**（回执语义见共享契约 §5.5、§5.6、§7.3）。`result` 列是 `iot_command_dispatch_total` 的标签值，每次下发计一次；不满足占用条件的不计。

| 合并后的结果 | `result` | 同步 | 异步，CREATED（首次下发、重新投递） | 异步，QUEUED（补发、重试） |
|---|---|---|---|---|
| WRITTEN | `written` | SENT，继续等待应答 | SENT；无需应答且 QoS 0、`qos0_or_downgraded` 或 `written_without_receipt` 时再转为 SUCCEEDED | 同左，并出队 |
| NOT_SUBSCRIBED | `not_subscribed` | FAILED，`DEVICE_NOT_SUBSCRIBED` | 入队，登记 `retry` | 留在队列，登记 `retry` |
| RATE_LIMITED | `rate_limited` | FAILED，`RATE_LIMITED` | 同上 | 同上 |
| ERROR：`send_quota_exhausted`、`publish_failed`；会话还在，但无响应者或 NATS 未连接 | `transient_error` | FAILED，`UNAVAILABLE` | 同上 | 同上 |
| 无会话、NO_SESSION | `no_session` | FAILED，`DEVICE_OFFLINE` | 入队，复核会话 | 留在队列，停止本轮，复核会话 |
| ERROR：`node_draining` | `node_draining` | FAILED，`UNAVAILABLE` | 同上 | 同上 |
| EXPIRED | `expired` | FAILED，`COMMAND_DELIVERY_REJECTED` | EXPIRED；因 10 分钟期限而过期时为 FAILED，`COMMAND_DELIVERY_UNKNOWN` | 同左，并出队 |
| ERROR：`topic_not_allowed`、`request_invalid` | `rejected` | FAILED，`COMMAND_DELIVERY_REJECTED` | 同左 | 同左，并出队 |
| 结果未知 | `unknown` | 保持 CREATED，由等待方在应答或截止时间到达时终结 | 服务调用：保持 CREATED，期满时由终结扫描置 FAILED。其他：入队，登记 `retry` | 留在队列，登记 `retry`。服务调用的到期时间为期满时刻，到期置 FAILED |
| 属性设置已被取代 | `superseded` | — | FAILED，`COMMAND_SUPERSEDED` | 同左，并出队 |
| 脚本错误（6800～6802、租户熔断） | `script_error` | FAILED，`COMMAND_SCRIPT_FAILED` | 同左 | 同左，并出队 |
| 脚本请求被永久拒绝：`ErrScriptCorrupted`（源码摘要或版本不符）、`INVALID_ARGUMENT` | `script_rejected` | FAILED，`COMMAND_SCRIPT_FAILED`（`code` 为 6801） | 同左 | 同左，并出队 |
| 编码后的报文超过 261120 字节 | `payload_too_large` | FAILED，`COMMAND_PAYLOAD_TOO_LARGE` | 同左 | 同左，并出队 |
| 脚本平台侧故障（含在途中断）、按池熔断打开、调用没有发出 | `script_unavailable` | FAILED，`UNAVAILABLE` | 保持 CREATED，由终结扫描重新投递 | 留在队列，登记 `retry` |
| 读会话失败（Valkey 不可用） | `session_error` | FAILED，`UNAVAILABLE` | 保持 CREATED，由终结扫描重新投递 | `resend` 与 `retry` 消息 NAK 退避 |

- 重新查会话后会话还在、请求仍无响应者时，接入节点与 NATS 的连接可能正在重建：会话与 epoch 不变，不会有新的 ONLINE，只能由 `retry` 触发。节点已经宕机时，会话条目回收之后的重试得到「无会话」，转为等待 ONLINE。
- 脚本相关的四种结果按 `pkg/scriptclient` 返回的错误类型区分，不按 gRPC 状态码：`INTERNAL` 只有带 metadata `cause=source_mismatch` 时才是 `ErrScriptCorrupted`，其余（服务端 panic、流被重置）都是平台侧故障。「没有发出」指脚本没有执行：每个副本对每个租户最多保持 2 个在途调用，等待 1 秒仍没有名额；script-runner 返回 `SCRIPT_TENANT_BUSY`；或剩余时间容不下一次执行（共享契约 §8.3）。指令因此保留并重新投递，不以 `COMMAND_SCRIPT_FAILED` 结束。
- `attempts` 在发出下行、调用 `EncodeRaw` 或登记 `retry` 时加 1（一次下发只加一次）。登记 `retry` 必须加 1：它是定时器版本，沿用旧版本会得到 `SUPERSEDED` 而不再触发。
- 仍为 CREATED 的指令在无会话、读会话失败、池熔断打开、脚本调用没有发出时不加，因此依赖长时间不可用不会耗尽重新投递的次数上限；次数上限只用于 CREATED，QUEUED 的指令重试到有效期或 10 分钟期限为止。
- 入队时 Valkey 不可用，与读会话失败的处理相同：指令保持 CREATED，由终结扫描重新投递。
- 写出与记录结果使用与请求解耦的 ctx（上限 10 秒）：客户端断开后，已写出的下行仍会被记录。

**请求路径的返回**：apigw 收到 `UNAVAILABLE`、`RESOURCE_EXHAUSTED`、`ABORTED` 类错误会释放幂等占位（API-82），调用方重试就会创建另一条指令。因此只在设备确定没有收到、以后也不会收到本指令时才返回这些错误。

- 创建事务提交后，异步指令只在 FAILED 已经写入时返回对应错误，其余返回当时的记录。此后 PG、Valkey 出错，或服务调用结果未知时，返回 `STATE_CREATED` 的记录，由终结扫描继续推进。
- 同步指令不会被终结扫描重新投递，确定未写出时即使 FAILED 没有写入成功也照常返回错误。
- 创建事务在提交阶段出错时，无法确认是否已提交（以 COMMIT 已发出、收到结果前连接中断或超时来区分），返回 `TIMEOUT`，metadata 带 `command` 供查询。不用 `INTERNAL`，它的 metadata 不会返回给调用方。

### 5.6 定时器

定时器的种类、键、版本与到期时间见共享契约 §8.2。command 的补充规则：

| 种类 | 登记途径 | 到期处理（`command-timer`） |
|---|---|---|
| `rrpc` | 创建事务写意图；提交后请求副本直接登记一次，失败则不下发 | 未终结的同步指令置 TIMEOUT |
| `expire` | 创建事务写意图；终态事务写取消意图 | 未终结的异步指令置 EXPIRED，出队 |
| `retry` | 与 `attempts`、`retry_step` 同一事务写意图；请求路径提交后直接登记一次 | 状态仍为 QUEUED 且 `attempts` 等于定时器版本时下发本指令。结果未知的服务调用不下发，期满时终结 |
| `resend` | `command-status`、复核会话与续批直接登记，失败写意图 | 第 6.2 节 |

- `retry` 的间隔按本次会话内的步数取 5、10、20、40 秒，之后每次 60 秒（协议 §11.5）。结果未知的服务调用除外，到期时间固定为 `unconfirmed_at` + 10 分钟。它的 `retry` 提前到达时，剩余不超过 10 秒的视为主机时钟偏差，按剩余时间 NAK。更早的由旧版本按重试间隔登记，在同一事务把 `attempts` 加 1、重新登记到期满时刻，然后确认消息。10 秒与下发租约相同，远大于 scheduler 停止竞争分片的 1 秒偏差，因此 scheduler 的时钟偏差不会引起重新登记。command 主机的时钟慢 10 秒以上时，会约每秒重新登记一次，直到剩余不超过 10 秒，次数有界，终结时刻不受影响。`retry_step` 在每次上线补发时归零，`attempts` 只增不减，用作定时器版本。一个租户等待重试的指令过多时，间隔因限速而变长（第 6.5 节）。
- `resend` 的键有两种形式：`<设备 ID>` 表示从队首开始；`<设备 ID>.<指令 mid>` 表示从该指令开始。版本都是会话 epoch。第二种形式用于续批，以及同一会话的首个 `resend` 已经到期之后又有指令入队的情况。

## 6. 关键流程

### 6.1 异步指令

```mermaid
sequenceDiagram
  autonumber
  participant G as apigw
  participant M as command（请求副本）
  participant D as device
  participant P as PostgreSQL
  participant V as Valkey
  participant C as connector
  participant S as scheduler
  G->>M: SetDeviceProperties（request_id 可选）
  opt 带 request_id
    M->>P: 查幂等记录，命中则返回首次的结果（第 9.6 节）
  end
  M->>D: ResolveDeviceTargets（缓存 10 秒）
  M->>M: 产品配置、物模型校验，组装报文
  M->>V: 查会话
  M->>P: 一个事务：command（CREATED，含下发租约，有会话时含首次下发时间）、<br/>幂等记录、expire 意图、cmd 事件与审计（outbox）
  alt 有会话
    M->>C: iot.down.node，请求-应答
    C-->>M: DeliveryAck
  end
  alt WRITTEN
    M->>P: 一个事务：SENT、cmd 事件
  else 服务调用结果未知
    M->>P: 一个事务：保持 CREATED，释放租约，保留首次下发时间
  else 需要排队
    M->>V: 入队 Lua（检查长度上限）
    M->>P: 一个事务：QUEUED、cmd 事件、retry 意图（需要重试时）
    M->>S: 直接登记 retry（需要重试时，失败不影响返回）
    M->>V: 复核会话，设备可能在线时登记 resend
  end
  M-->>G: Command（SENT、QUEUED 或 CREATED）
```

- 提交点是第一个事务：提交之前失败，不会有任何下行；提交之后，即使本副本崩溃，终结扫描也会接手。
- 入队先写 Valkey、后更新 PG。两步之间崩溃时，指令仍为 CREATED，由终结扫描重新投递；队列中多出的成员在下一次补发时与 PG 核对，不会造成重复下发。
- 不登记 `retry` 的入队（结果处理表中的 `no_session`、`node_draining`）在写入 Valkey 之后复核会话：
  - `no_session`：读到任意会话都登记 `resend`，包括下发时的同一会话。connector 先写注册表、再完成上线，期间按没有会话回执；该会话的 ONLINE 也可能在入队之前已被处理。
  - `node_draining`：原会话正在断开，只在读到更大的 epoch 时登记。
  - 登记以 `<设备 ID>` 为键、会话 epoch 为版本，到期时间为上线时间 + 5 秒。返回 `UNCHANGED` 说明队首的补发还没有到期，届时会读到这条指令。返回 `SUPERSEDED` 说明它已到期，可能已经执行过，改以 `<设备 ID>.<指令 mid>` 为键、1 秒后到期再登记一次。同一会话内每个键只触发一次，不会反复登记。
  - 已知边界：队首定时器已到期但投递停顿（scheduler 分片正在接管或发布退避）时，指令键可能先触发，这条指令会先于离线期间的指令写出。直接登记失败而写入意图表的队首键，补登记得到 `SUPERSEDED` 时不会换键，由周期核对（第 6.7 节）补登记。
- 队列已满时，先用全部成员到 PG 核对，移除不再处于 CREATED、QUEUED 的成员（出队时 Valkey 不可用留下的），再入队一次。仍然已满才按策略处理：
  - `REJECT_NEWEST`：指令置 FAILED（`COMMAND_QUEUE_FULL`），接口返回同名错误。结果未知的指令设备可能已经收到，不能这样返回：保持 CREATED，接口返回当时的记录，由终结扫描重新投递。
  - `DROP_OLDEST`：在 PG 中选出该设备最早的、没有正在下发的 QUEUED 指令，条件更新为 FAILED（`COMMAND_QUEUE_EVICTED`），提交后从 Valkey 移除，再重试入队。没有可淘汰的指令时保持 CREATED，由终结扫描重新投递。

### 6.2 上线补发

```mermaid
sequenceDiagram
  autonumber
  participant E as EVENTS_p
  participant M as command
  participant V as Valkey
  participant S as scheduler
  participant T as TIMERS
  participant P as PostgreSQL
  participant C as connector
  E->>M: command-status：ONLINE（epoch e）
  M->>V: 队列是否存在，所在 slot 的代标记是否有效
  opt 队列存在或代标记无效
    M->>S: ScheduleTimers（resend，键 = 设备，版本 = e，上线时间 + 5 秒）
    Note over M,S: 失败时写 resend 意图后 ack
  end
  T->>M: resend 到期
  M->>P: 读取该设备的 QUEUED 指令（按 mid 排序）
  M->>V: 补齐缺失的队列成员，移除不再处于 CREATED、QUEUED 的成员
  M->>V: 查会话，epoch 仍为 e 才继续
  loop 最多 5 条，开始超过 2 秒后不再取下一条
    M->>P: 占用（写入首次下发时间，含 10 分钟期限检查，跳过结果未知的服务调用）；属性设置另查是否已被取代
    M->>C: iot.down.node
    C-->>M: 回执
    M->>P: 记录结果
    M->>V: 已离开 QUEUED 的指令出队
  end
  opt 还有未处理的指令
    M->>S: ScheduleTimers（resend，键 = 设备.下一条 mid，版本 = e，现在 + 1 秒）
  end
```

- 补发内容以 PG 的 QUEUED 行为准，因此队列部分丢失不影响补发，队列键只决定是否需要登记 `resend`。上图展示纯人工队列。含规则动作的设备交由第 9.7 节的专用任务按同一顺序分批执行。
- 每条指令的失败不阻塞后面的指令；`no_session` 与 `node_draining` 停止本轮，并按第 6.1 节复核会话，键中的 mid 取停止时的那条指令。
- 续批登记失败时写意图，由登记者补登记。一轮最坏耗时为 2 秒 + 编码 2 秒（含等待名额，第 13 节）+ 两次写出 4 秒 + 登记续批 1 秒 = 9 秒，小于处理超时 10 秒。
- 100 条的满队列需要 20 轮、约 20 秒；典型的几条指令在一轮内完成。

### 6.3 同步调用

```mermaid
sequenceDiagram
  autonumber
  participant G as apigw
  participant M as command（请求副本）
  participant S as scheduler
  participant P as PostgreSQL
  participant N as NATS core
  participant C as connector
  participant R as command-reply（任一副本）
  G->>M: InvokeDeviceService（同步服务，timeout）
  opt 带 request_id
    M->>P: 查幂等记录，命中则返回首次的结果（第 9.6 节）
  end
  M->>M: 检查剩余截止时间与同步并发名额，授权与参数校验，查会话
  M->>M: 再次检查剩余时间，不足时返回 UNAVAILABLE
  M->>P: 一个事务：command（CREATED）、rrpc 意图、cmd 事件、审计
  M->>S: ScheduleTimers（rrpc）
  alt 登记失败
    M->>P: FAILED（UNAVAILABLE），删除幂等记录
    M-->>G: UNAVAILABLE
  end
  M->>N: 订阅 iot.rpc.reply.mid，并确认订阅已到达服务器
  par 下发流程（第 5.5 节）
    M->>C: iot.down.node
    C-->>M: WRITTEN
    M->>P: SENT
  and 应答
    R->>P: 应答到达：条件更新为 SUCCEEDED 或 FAILED，cmd 事件
    R-)N: 发布 iot.rpc.reply.mid
    R->>S: CancelTimers（rrpc）
    N-)M: 应答通知
  end
  Note over M: 等待方在三者中取先到的一个
  alt 应答通知
    M->>P: 读取记录
    M-->>G: Command，或 COMMAND_REPLY_FAILED
  else 下发确定失败（已置 FAILED）
    M-->>G: 对应的错误
  else 截止时间
    M->>P: 条件更新为 TIMEOUT，cmd 事件
    M-->>G: 更新成功返回 TIMEOUT；落空则返回已记录的结果
  end
```

- **下发与等待并行**：订阅确认后，下发流程在单独的 goroutine 中执行，它最长可达编码 2 秒加两次写出 4 秒，不能占用等待时间。
  - 应答或截止时间先到时立即返回，下发流程继续到记录结果为止，迟到的 WRITTEN 按第 6.4 节补记。截止时间之后不再发出新的请求。
  - 下发流程由同步等待组件持有：并发名额在返回且下发流程结束后才释放，优雅退出时一并等待。
- 截止时间 = 创建时间 + `timeout`。它晚于请求 ctx 的截止时间时，调用方会得到结果未知的 504，因此检查两次，剩余时间小于 `timeout` + 1 秒时都不创建指令：
  - 进入方法时就不足，返回 `INVALID_ARGUMENT`（`field.timeout`）：入口的截止时间配置过小，应当立即暴露。
  - 授权、参数校验与查会话之后、创建事务之前不足，返回 `UNAVAILABLE`：余量被变慢的依赖耗尽。这里返回 `INVALID_ARGUMENT` 时，apigw 会把它当作确定结果保存 24 小时。
- 订阅没有得到服务器确认（NATS 连接中断）时不下发，指令置 FAILED 并返回 `UNAVAILABLE`。
- 同步并发：每副本上限 2000，每副本每租户上限 200，超出返回 `RATE_LIMITED`，同样不创建指令。
- 客户端提前断开时停止等待，记录由应答、定时器或终结扫描终结。
- 等待副本收到通知后读取记录再返回，不使用消息中的内容，因此返回值与记录一致。通知丢失时，超时分支的条件更新落空并读到已记录的结果。
- 优雅退出：停止接收新请求，在途同步调用继续等待到各自的截止时间（最长 30 秒），`shutdown.timeout` 取 40 秒。

### 6.4 应答与送达

`command-reply` 与 `command-delivery` 逐条处理：

1. `simulated = true` 的事件计数后 ack。
2. 解析 mid：取 `command_mid`，为空时取 `device_message_id`。合法 UUID 直接使用；1～4294967295 的十进制数按（`tenant_id`, `device_id`, `numeric_id`）在最近 8 天内创建的指令中查找，有多条时取最新的一条；其他情况或查不到，按不存在处理。产品切换数字 ID 兼容期间，两种形式都能识别。
3. 由 mid 推出 `created_at`，以（`tenant_id`, `device_id`, `id`, `created_at`）定位，在租户事务内取得行锁，按当前状态判断后写回（第 7 节）。自定义下行不接受应答。应答码为 200 即成功，`output_json` 按第 10.1 节归一后保存，不校验内容。
4. 更新命中：同一事务写 `cmd` 事件；进入终态的异步指令另写 `expire` 取消意图并清空保存的报文。提交后发布 `rt.{tenant}.cmd`；原状态为 QUEUED 的出队；同步指令发布 `iot.rpc.reply.{mid}` 并取消 `rrpc`。
5. 更新未命中：记录不存在时计 `iot_command_reply_unmatched_total`；已终结时按下表补记，其余为重复消息，直接 ack。

| 迟到的消息 | 记录状态 | 处理 |
|---|---|---|
| 应答 | 任一终态，且 `replied_at` 为空 | 只写 `reply_code`、`reply_message`、`output_json`、`replied_at`，状态、原因与完成时间不变，发 `cmd` 事件。从未写出的规则指令不接受应答 |
| 送达 | 终态或 DELIVERED，且 `delivered_at` 为空 | 只写 `delivered_at`，发 `cmd` 事件 |
| WRITTEN 回执晚于应答、送达或同步超时 | 已离开 CREATED、QUEUED，且 `sent_at` 为空 | 只写 `sent_at`，发 `cmd` 事件 |

三种补记都同时清空 `unconfirmed_at`（第 5.5 节）。

### 6.5 终结扫描与定时器登记

`finalize.command` 的 leader 并行运行以下循环，每批操作前校验 fencing token：

| 循环 | 周期 | 内容 |
|---|---|---|
| 到期终结 | 30 秒 | 找出 `deadline_at` 早于「现在 − 30 秒」的未终结指令，同步置 TIMEOUT，异步置 EXPIRED 并出队 |
| 重新投递 | 30 秒 | 找出创建超过 5 秒、仍为 CREATED、没有有效下发租约的异步指令，执行第 5.5 节的下发；`attempts` 达到 10 时置 FAILED（`COMMAND_ATTEMPTS_EXHAUSTED`）。结果未知的服务调用未满 10 分钟时不查出，期满时置 FAILED（`COMMAND_DELIVERY_UNKNOWN`）。每秒不超过 200 条，依赖恢复时不冲击下游 |
| 定时器登记 | 200 毫秒，空闲时退避到 2 秒 | `retry` 以外的意图，见下文「定时器登记者」 |
| `retry` 登记 | 1 秒 | 每个租户最早的至多 200 条 `retry` 意图，见下文「`retry` 限速」 |
| 广播收尾 | 1 分钟 | 创建超过 1 分钟仍没有审计的广播，补写「结果未知」的审计，不重发 |
| 幂等记录清理 | 10 分钟 | 删除超过 24 小时的 `command_request` |
| 分区维护 | 1 小时 | `pkg/db.Partman` |

终结扫描每批最多取 500 条，处理到没有剩余为止；跨租户只读取 ID，更新在各租户的事务内执行，每个事务不超过 100 条。

**定时器登记者**每批读取最多 500 条到期应处理的意图，跨租户组批，先登记后取消：

| 结果 | 处理 |
|---|---|
| `CREATED`、`REPLACED`、`UNCHANGED`、`SUPERSEDED`；`CANCELED`、`NOT_FOUND`、`KEPT_NEWER` | 删除意图（完成） |
| 条目 `QUOTA_EXCEEDED` | 该租户的登记意图在 1 分钟起、上限 10 分钟的退避期内不参与组批，计 `iot_command_timer_quota_exceeded_total`；同批其他租户照常完成。取消意图不受退避影响，配额靠它们释放。scheduler 按近似计数判定（ADR-0044），释放后最多约 3.2 秒内仍可能返回本结果，1 分钟起的退避已覆盖 |
| 整批 `INVALID_ARGUMENT` | 按 `field.timers[i]` 隔离出错的意图（`quarantined_at`）并告警，其余重新组批 |
| 整批 `UNAVAILABLE`、超时、熔断打开 | 保留，按 1～30 秒退避；期间指令由到期终结兜底 |

取消意图完成时，同一事务删除同一定时器尚未登记的登记意图，避免之后为已终结的指令登记定时器、占用配额。

**`retry` 限速**：设备在线却没有订阅时，它排队的每条指令每 60 秒重试一次。一个租户有 1000 台这样的设备、每台排满 100 条，就是约 1700 次/秒，足以占满全部租户共用的 `command-timer`。因此 `retry` 意图单独读取，每个租户每秒至多登记 200 条，组批与结果处理同上表：

- `retry` 每次触发之后都要重新登记，登记速率就是触发速率的上限。只有请求路径的直接登记不受此限，它受北向限流约束。
- 超出的意图留在表中按先后等待，该租户的重试间隔相应变长，指令仍在队列中，有效期不变。其他租户，以及该租户的 `resend`、`expire`、`rrpc` 不受影响，设备重新上线时照常补发。
- 有租户的 `retry` 意图等待超过 60 秒时，登记者每分钟写一条 WARN 日志，列出积压最多的租户。

**运行统计**由 `cq-rebuild.command` 的 leader 每分钟执行一次，用平台账号统计排队指令数、超过截止时间 90 秒仍未终结的指令数，以及定时器意图的条数与各种类的最长等待时间。它与终结扫描使用不同的租约，终结扫描停摆时仍能发现逾期的指令。这些指标只在持有租约且最近一次统计成功时输出，换主后不留旧值；指标缺失由 `IotCommandStatsMissing` 告警。

### 6.6 广播

```mermaid
sequenceDiagram
  autonumber
  participant G as apigw
  participant M as command
  participant P as PostgreSQL
  participant V as Valkey
  participant C as 各 connector 节点
  G->>M: CreateBroadcast（product_key、path、payload、qos）
  M->>M: 权限码；数据范围必须为全部数据
  opt 带 request_id
    M->>P: 查幂等记录，命中则返回首次的结果（第 9.6 节）
  end
  M->>M: 按 productKey 解析产品，租户必须一致
  M->>V: 每产品 1 次/秒（GCRA）
  M->>V: pkg/session 列出存活节点
  M->>P: 一个事务：broadcast（未完成）、幂等记录
  par 每个节点
    M->>C: iot.down.node（CUSTOM，device_id 为空）
    C-->>M: WRITTEN（recipient_count）
  end
  M->>P: 一个事务：汇总结果与审计
  M-->>G: Broadcast
```

- 授权检查全部在任何写入与发布之前；没有权限码、数据范围不是全部数据、产品属于他租户的请求都不会产生 `iot.down.*` 消息。
- 频率限制直接使用 `ratelimit.Valkey`，不组合 `Fallback`（ADR-0023 约定 5）：Valkey 出错或超时（第 13 节）时返回 `UNAVAILABLE`。没有节点列表也无法扇出，降级为进程内限速没有意义。
- 只有 `WRITTEN` 计入 `responded_node_count`，并累加它的 `recipient_count`，没有写出任何连接（`recipient_count` 为 0）时同样计入。其他回执（广播队列已满的 `publish_failed`、`request_invalid`、`EXPIRED`）与超时、无响应者一样不计入，也不重试；收到这些回执时记一条 WARN 日志，含节点与 `detail`。`responded_node_count` 小于 `node_count` 的广播，指标结果为 `partial`。
- 创建事务的提交结果未知，或汇总事务失败时，返回 `TIMEOUT`，metadata 带 `broadcast`：下行可能已发出，不能让调用方当作未执行而重试。审计由广播收尾循环补写。
- 审计在汇总时写入，含 `recipient_count`。

### 6.7 离线队列的丢失检测与重建

- **代标记**：每个 hash slot 一个键 `iot:cq:gen:{<slottag>}`，值为 `ready:<重建 ID>`。标签与 connector 的代标记使用同一张 16384 项的表。标记缺失或不是 `ready` 时，`command-status` 对每个 ONLINE 都登记 `resend`，不看队列是否存在。
- **检查**：leader 每 30 秒用 pipeline 读取全部标记。只要有标记不是 `ready`（缺失，或前任 leader、上一轮失败留下的 `rebuilding`），就把这些标记写为 `rebuilding:<新的重建 ID>`，执行一轮完整核对，成功后用 Lua 把仍为同一重建 ID 的标记改为 `ready`。核对失败时标记不变，下一次检查重新开始。重建期间再次丢失数据时标记随之丢失，不会被误标为完成。
- **核对**：按（租户, 设备, mid）分页读取 PG 中的 QUEUED 指令，每秒不超过 2000 台设备。对每台设备：
  1. 补齐队列成员与过期时间。
  2. 为缺少触发点的指令补登记 `retry`。设备当前会话已上线超过 3 分钟，而指令超过 3 分钟没有更新、没有有效租约、也没有待登记的 `retry` 意图时，说明它的定时器已经丢失：条件更新 `attempts` 加 1，同一事务写 `retry` 意图，到期时间在同一设备内按创建顺序间隔 200 毫秒。重试间隔最长 60 秒，每次尝试都会更新指令行，正常重试与补发中的指令不会命中。
  3. 结果未知且满 10 分钟的指令（规则指令除外，见第 9.7 节）只差终结，不要求设备在线，满足其余条件即补登记。结果未知的服务调用期满之前不补登记。补发写出后没有记下结果（进程退出或 PG 中断）、设备随后离线时，既没有 `retry` 也没有新会话，由这一步终结，比期满最多晚一个核对周期。终结扫描不查 QUEUED：没有索引能直接找出期满的排队指令，每 30 秒都要读完全部未终结的行，核对本来就会逐行读取。
- **周期核对**：标记完好时每 10 分钟执行一轮。它覆盖标记无法发现的情况：主从切换丢失最近约 1 秒的写入；入队之后、复核会话之前进程崩溃；依赖故障使 ONLINE 事件或定时器消息进入 DLQ；补发写出后没有记下结果。

### 6.8 查询与取消

- `GetCommand`：按租户读取；数据范围不是全部数据的调用方再经 `ResolveDeviceTargets` 核实设备可见，不可见返回 `COMMAND_NOT_FOUND`。
- `ListCommands`：数据范围不是全部数据的调用方必须给出 `device`。按（`created_at`, `id`）倒序的键集游标，`created_at` 的下界取 filter 与保留期中较晚者，保证分区裁剪。一页的响应大小有上限（第 9.2 节），`ListBroadcasts` 相同。
  - 没有给出 `device` 时限定时间窗：`create_time` 的上下界都缺省时查最近 24 小时，只给下界时上界为现在，只给上界时下界为上界 − 24 小时；跨度不超过 7 天（指令的最长有效期），超出返回 `INVALID_ARGUMENT`（`field.filter`）。`state`、`type`、`mode` 没有索引，时间窗限定了一次查询扫描的行数。首页解析出的绝对窗口写入游标，翻页时不变。
  - 两个列表使用独立的查询池，语句超时 3 秒，`ListCommands` 每副本每租户至多 2 个并发，超出返回 `RATE_LIMITED`；池满时排队。慢查询因此不占用下发事务与消费者的连接，也不会让其他租户被拒。
- `CancelCommand`：条件更新 `state = QUEUED` 且没有有效下发租约 → CANCELED，提交后出队。正在下发时返回 `CONFLICT`。

### 6.9 脚本熔断的人工干预

脚本超时、抛出异常或内存超限由 script-runner 在执行子进程中隔离并自行熔断（ADR-0042）。command 侧的自动熔断由 `pkg/scriptclient` 在每个副本内维护，只针对反复造成 script-runner 服务进程退出的脚本（共享契约 §8.3），本节的人工干预作用于它。人工干预每个产品一行，每次写入 `revision` 加 1。各副本在调用 `EncodeRaw` 之前经 10 秒的进程内缓存读取该行，`script_version` 不是产品当前已发布版本时忽略：

- **打开**：不调用 script-runner，直接按 `COMMAND_SCRIPT_FAILED`（6801）处理。判断只依赖这一行，因此不做半开探测，新启动的副本同样生效。
- **重置**：副本在进程内记住每个产品已处理的 `revision`，读到更大的值时调用一次 `ResetCircuit`，清除打开、疑似与计数状态；同一次重置不重复执行，否则每次刷新缓存都会清零计数，自动熔断无法打开。首次读取该产品时只记录 `revision`（没有记录为 0）：此前没有编码过，没有可清除的状态。

### 6.10 合并提交

创建、占用、结果记录、应答、送达与到期处理都先并入本租户的写入组，再由一个事务提交：

- 每个副本内，每个租户同时只有一个写入事务。没有事务在执行时，写入立即执行，不为凑批等待；执行期间到达的写入组成下一个事务，每个事务至多 128 个写入。租户之间互不等待，单个租户最多占用一个连接。
- 事务先按 ID 顺序锁定涉及的全部指令，再按到达顺序逐个判断。作用于同一指令的多个写入依次在内存中累积，指令行只写回一次，每个版本仍各写一条 `cmd` 事件。按 ID 顺序加锁使两个副本不会相互等待。
- 单个写入的业务结果（记录不存在、租约未到期、版本不符等）只返回给对应的调用方。某个写入违反数据库约束或发生死锁时，整个事务回滚，再逐个重新执行，只有出错的写入失败。
- 全部写入在同一次提交后才返回，持久化保证与单独提交相同。提交结果未知时，同组的写入都按结果未知处理。
- 调用方的 ctx 结束时，撤回尚未开始的写入；已经开始的写入等待事务结束并返回实际结果，事务时限为 10 秒。

```mermaid
sequenceDiagram
  participant A as 下发记录
  participant B as 送达
  participant C as 应答
  participant P as PostgreSQL
  A->>P: 事务 1：锁定、写回、提交
  B-->>B: 等待
  C-->>C: 等待
  P-->>A: 已提交
  B->>P: 事务 2：锁定 B、C 涉及的指令
  B->>P: 依次判断 B、C，写回并提交
  P-->>B: 已提交
  B-->>C: 返回各自的结果
```

淘汰最早的排队指令（`EvictFirst`）需要跳过被锁定的行，单独执行。

### TLA+ 模型

[CommandRetry](tla/command/CommandRetry.tla) 用一条异步指令和两次占用检查租约、版本、未知结果与窗口内去重，共 328 个状态。[DownlinkWindow](tla/command/DownlinkWindow.tla) 分开平台准入与实际查重。一次执行后丢失回执和应答，再补发一次，16 个状态中检查准入时限和命中记录时的执行次数。禁止跨窗口和容量淘汰的对照为 7 个状态。这两个模型描述可以重发的指令。

[ServiceOnce](tla/command/ServiceOnce.tla) 检查服务调用：两个副本反复占用，穷举回执超时、报文晚到、无响应者、崩溃、停顿与新旧版本混跑，每条指令至多写出一次，结果未知的都会终结。[OperationDedup](tla/command/OperationDedup.tla) 比较停止重发、报文截止时间、设备持久判重与业务标识各自消除哪些反例。未覆盖真实链路延迟、数字 ID 复用与设备业务持久化。

## 7. 状态机

状态与每条转移的触发原因以共享契约 §5.7 为准。下图只标出 command 内部负责写入的组件：

```mermaid
stateDiagram-v2
  state "已创建" as Created
  state "排队中" as Queued
  state "已投递" as Sent
  state "已送达" as Delivered
  state "终态：成功 / 失败 / 超时 / 已过期 / 已取消" as Final
  [*] --> Created : 创建事务
  Created --> Queued : 下发流程（仅异步）
  Created --> Sent : 下发流程
  Queued --> Sent : 补发或重试
  Created --> Delivered : command-delivery
  Queued --> Delivered : command-delivery
  Sent --> Delivered : command-delivery
  Created --> Final : 下发流程、command-reply、等待副本、command-timer、终结扫描
  Queued --> Final : 补发、淘汰、取消、command-reply、command-timer、终结扫描
  Sent --> Final : command-reply、等待副本、command-timer、终结扫描、无需应答
  Delivered --> Final : 同「已投递」
  Final --> [*]
```

所有转移都是同一形式的条件更新：`WHERE tenant_id、device_id（来自消息时）、id、created_at 匹配 AND state IN (允许的来源状态)`，成功后 `revision` 加 1。

| 转移 | 允许的来源状态 | 附加条件 | 同一事务内 |
|---|---|---|---|
| → SENT | CREATED、QUEUED | — | `sent_at`；清空 `unconfirmed_at`、`payload` |
| → QUEUED | CREATED | `mode` 为异步，租约属于本次下发 | `retry` 意图（需要重试时） |
| 保持 CREATED 或 QUEUED | 同左 | 租约属于本次下发 | `attempts`、`retry_step`、`retry` 意图；状态不变，不发 `cmd` 事件 |
| → DELIVERED | CREATED、QUEUED、SENT | — | `delivered_at`；无需应答的指令继续转为 SUCCEEDED |
| → SUCCEEDED / FAILED（应答） | CREATED、QUEUED、SENT、DELIVERED | `type` 不是 CUSTOM | 应答字段、`replied_at` |
| → FAILED（下发） | 同步为 CREATED；异步为 CREATED、QUEUED | 租约属于本次下发 | `error_reason`；请求路径上另写幂等记录（第 9.6 节） |
| → FAILED（淘汰） | QUEUED | 没有有效下发租约 | `error_reason` |
| → TIMEOUT | CREATED、SENT、DELIVERED | `mode` 为同步 | — |
| → EXPIRED | CREATED、QUEUED、SENT、DELIVERED | `mode` 为异步 | — |
| → CANCELED | QUEUED | 没有有效下发租约 | — |

- 下发流程记录结果的每种更新都在同一事务释放本次租约（第 5.5 节）。
- 进入终态时统一写 `finished_at`、清空 `payload` 与 `dispatch_until`；异步指令另写 `expire` 取消意图。
- 一次处理跨越两个状态时（例如 QoS 0 自定义下行写出即成功），同一事务内依次转移，各写一条 `cmd` 事件，`revision` 逐一递增。
- 每条状态变化在事务提交后以相同的消息头与消息体发布到 `rt.{tenant}.cmd`，失败只计数。

## 8. 数据模型

### 8.1 实体关系

```mermaid
erDiagram
  command ||..o{ command_timer_intent : "timer_key 为指令 mid 或设备 ID"
  command ||..o| command_request : "resource_id"
  broadcast ||..o| command_request : "resource_id"
  command {
    uuid id PK "指令 mid（UUIDv7）"
    timestamptz created_at PK "分区键，等于 mid 的毫秒时间"
    uuid tenant_id "租户（RLS）"
    uuid device_id "目标设备"
    text state "状态"
    bigint revision "每次变化加 1"
    timestamptz deadline_at "截止时间"
    timestamptz dispatch_until "下发租约"
    timestamptz unconfirmed_at "可能已写出的首次下发时间"
  }
  command_timer_intent {
    uuid id PK "主键"
    uuid tenant_id "租户（RLS）"
    text operation "登记或取消"
    text kind "rrpc、resend、retry、expire"
    text timer_key "定时器键"
    bigint version "版本或取消上限"
  }
  command_request {
    uuid id PK "主键"
    uuid tenant_id "租户（RLS）"
    text method "方法名"
    uuid request_id "请求 ID"
    uuid resource_id "指令或广播 ID"
    text error_reason "首次请求返回的错误原因"
  }
  broadcast {
    uuid id PK "广播 mid（UUIDv7）"
    timestamptz created_at PK "分区键"
    uuid tenant_id "租户（RLS）"
    uuid product_id "目标产品"
    bigint recipient_count "写出的连接数"
  }
  script_circuit_override {
    uuid id PK "主键"
    uuid tenant_id "租户（RLS）"
    uuid product_id "产品"
    bigint script_version "脚本版本"
    text action "打开或重置"
    bigint revision "每次写入加 1"
  }
```

### 8.2 PostgreSQL

库 `iot_command`。全部业务表带必备列（PG-12：`id`、`tenant_id`、`created_at`、`updated_at`、`created_by`、`updated_by`），启用并强制 RLS，每列写 COMMENT；`mq_outbox` 由 `pkg/mq/outbox` 提供。下列各表省略必备列；文本列的长度与枚举取值都由 `CHECK` 约束限定（PG-16）。

**`command`**：按 `created_at` 月分区（PG-58），主键 `pk_command (id, created_at)`。

| 列 | 类型 | 可空 | 说明 |
|---|---|---|---|
| `product_id`、`device_id` | uuid | 否 | 目标产品与设备 |
| `product_key` | text | 否 | ≤ 32，组装 Topic 与查会话 |
| `device_name` | text | 否 | ≤ 64，同上，创建时的副本 |
| `type` | text | 否 | `property_set`、`property_get`、`service_invoke`、`raw`、`custom` |
| `mode` | text | 否 | `sync`、`async` |
| `state` | text | 否 | `created`、`queued`、`sent`、`delivered`、`succeeded`、`failed`、`timeout`、`expired`、`canceled` |
| `revision` | bigint | 否 | 从 1 起，每次发 `cmd` 事件的变化加 1 |
| `method` | text | 否 | ≤ 128，自定义下行为空串 |
| `topic` | text | 否 | ≤ 256 字节，下行 Topic |
| `qos` | smallint | 否 | 0 或 1 |
| `numeric_id` | bigint | 是 | 数字 ID 兼容时的报文 `id`，1～4294967295；为空时报文 `id` 就是指令 mid（自定义下行没有报文 `id`）。`CommandRecord.device_message_id` 由此得出 |
| `params_json` | text | 否 | `CommandRecord.params_json` 的内容，≤ 16000 字节，内容规则见第 10.1 节 |
| `property_ids` | text[] | 是 | `method` 为 `thing.property.set`、`thing.property.get` 时涉及的标识符，透传产品同样填写；其他情况为空 |
| `payload` | bytea | 是 | 待下发的报文，透传为编码前的 JSON 请求；只有未写出的异步指令保存 |
| `reply_code` | integer | 否 | 设备应答码（≥ 0，归一规则见第 10.1 节），未应答为 0；是否已应答以 `replied_at` 为准 |
| `reply_message` | text | 否 | ≤ 256 字节，设备应答说明 |
| `output_json` | text | 是 | 设备应答的 `data`，≤ 16000 字节，内容规则同上；空为没有应答 |
| `error_reason` | text | 否 | ≤ 63，只在 `failed` 且为平台侧失败时填写；设备应答失败，以及 `timeout`、`expired`、`canceled` 时为空串 |
| `attempts` | bigint | 否 | 下发尝试次数，兼作 `retry` 定时器版本 |
| `retry_step` | bigint | 否 | 本次会话内的重试步数 |
| `deadline_at` | timestamptz | 否 | 同步为创建时间 + 超时，异步为有效期 |
| `dispatch_until` | timestamptz | 是 | 下发租约到期时间 |
| `unconfirmed_at` | timestamptz | 是 | 可能已写出的首次下发时间（第 5.5 节） |
| `sent_at`、`delivered_at`、`replied_at`、`finished_at` | timestamptz | 是 | 对应事件发生的时间 |

- `params_json`、`output_json` 用 text 而不用 jsonb：内容要按 16000 字节上限原样归档到 `cmd_log`，jsonb 会改写空白、键序与数值，且库内不按其中的键查询。
- 除长度与取值外的检查约束：`ck_command_json_size` 限定两个 JSON 列的 `octet_length`；`ck_command_deadline` 要求 `deadline_at > created_at`。

下表「未终结」指 `state IN ('created', 'queued', 'sent', 'delivered')`。

| 索引 | 列 | 条件 | 用途 |
|---|---|---|---|
| `idx_command_tenant_id_created_at_id` | (`tenant_id`, `created_at` DESC, `id` DESC) | — | 租户内列表 |
| `idx_command_tenant_id_device_id_created_at_id` | (`tenant_id`, `device_id`, `created_at` DESC, `id` DESC) | — | 按设备列表；取代检查 |
| `idx_command_tenant_id_product_id_created_at_id` | (`tenant_id`, `product_id`, `created_at` DESC, `id` DESC) | — | 按产品列表 |
| `idx_command_numeric_id` | (`tenant_id`, `device_id`, `numeric_id`) | `numeric_id IS NOT NULL` | 数字 ID 换 mid；查询另带 `created_at` 下界（现在 − 8 天）裁剪分区 |
| `idx_command_open_device` | (`tenant_id`, `device_id`, `id`) | 未终结 | 补发读取、淘汰、核对 |
| `idx_command_open_deadline_at` | (`deadline_at`) | 未终结 | 到期终结 |
| `idx_command_created_at_undispatched` | (`created_at`) | `state = 'created' AND mode = 'async'` | 重新投递 |

索引共 7 个，不含主键，比 PG-35 推荐的 6 个多 1 个。后四个是部分索引：`idx_command_numeric_id` 只包含开启数字 ID 兼容的产品，其余三个只包含少量未终结的行。`idx_command_open_device` 不与按设备列表的索引合并，避免补发时扫描该设备的全部历史。

**`command_timer_intent`**

| 列 | 类型 | 可空 | 说明 |
|---|---|---|---|
| `operation` | text | 否 | `schedule` 登记，`cancel` 取消 |
| `kind` | text | 否 | `rrpc`、`resend`、`retry`、`expire` |
| `timer_key` | text | 否 | ≤ 128，定时器键 |
| `version` | bigint | 否 | 登记的版本；取消时为 `max_version` |
| `fire_at` | timestamptz | 是 | 到期时间，取消时为空 |
| `attempts` | bigint | 否 | 登记失败次数 |
| `next_attempt_at` | timestamptz | 否 | 下次处理时间 |
| `last_error` | text | 是 | ≤ 256，最近一次失败的 reason；空为没有失败 |
| `quarantined_at` | timestamptz | 是 | 被隔离的时间，非空时不再处理 |

- 唯一约束 `uk_command_timer_intent`（`tenant_id`, `kind`, `timer_key`, `version`, `operation`），写入一律 `ON CONFLICT DO NOTHING`；`resend` 的（设备, epoch）唯一键由此实现。
- 索引 `idx_command_timer_intent_next_attempt_at`（`next_attempt_at`, `id`）`WHERE quarantined_at IS NULL AND kind <> 'retry'`；`idx_command_timer_intent_tenant_id_next_attempt_at`（`tenant_id`, `next_attempt_at`, `id`）`WHERE quarantined_at IS NULL AND kind = 'retry'`，供逐租户读取 `retry` 意图。完成即删除，正常情况下表接近为空；`autovacuum_vacuum_scale_factor` 设为 0.02。

**`command_request`**：`method` text（≤ 64）、`request_id` uuid、`request_hash` bytea（去掉 `request_id` 后确定性序列化的 SHA-256）、`resource_id` uuid、`error_reason` text（≤ 63，异步指令首次请求以错误返回时的 reason，与 FAILED 同一事务写入；其他情况为空串）。唯一约束 `uk_command_request`（`tenant_id`, `method`, `request_id`）；索引 `idx_command_request_created_at` 供清理，`idx_command_request_tenant_id_resource_id` 供按指令反查请求（PG-34）。

**`broadcast`**：按 `created_at` 月分区，主键 `pk_broadcast (id, created_at)`。

| 列 | 类型 | 可空 | 说明 |
|---|---|---|---|
| `product_id`、`product_key` | uuid、text（≤ 32） | 否 | 目标产品，两者一一对应且不可变 |
| `path`、`topic` | text（≤ 150、≤ 256 字节） | 否 | 广播路径与完整 Topic |
| `qos` | smallint | 否 | 0 或 1 |
| `content_json` | text | 否 | ≤ 16000 字节，报文内容，规则同自定义下行的 `params_json` |
| `payload_size` | bigint | 否 | 报文字节数 |
| `node_count`、`responded_node_count` | bigint | 否 | 目标节点数、已执行广播（回执为 WRITTEN）的节点数 |
| `recipient_count` | bigint | 否 | 写出的连接数之和 |
| `finished_at` | timestamptz | 是 | 汇总时间，为空表示未完成或结果未知 |
| `audited_at` | timestamptz | 是 | 审计写入时间；汇总事务与 `finished_at` 一起写入，中断的广播由收尾循环单独写入 |

索引 `idx_broadcast_tenant_id_created_at_id`（`tenant_id`, `created_at` DESC, `id` DESC）、`idx_broadcast_tenant_id_product_id_created_at_id`（`tenant_id`, `product_id`, `created_at` DESC, `id` DESC；filter 中的 `product_key` 经产品缓存换为产品 ID，换不到时返回空列表），以及供收尾循环使用的部分索引 `idx_broadcast_unaudited_created_at`（`created_at`）`WHERE audited_at IS NULL`。结果未知的广播 `finished_at` 始终为空，接口据此返回空的 `finish_time`。

**`script_circuit_override`**：`product_id` uuid、`script_version` bigint、`action` text（`open`、`reset`）、`revision` bigint（从 1 起，每次写入加 1）。唯一约束 `uk_script_circuit_override`（`tenant_id`, `product_id`），每个产品一行，后写覆盖。

**保留与分区**：`command`、`broadcast` 的保留期默认 30 天，按月分区删除，因此实际保留 30～61 天；下限 8 天，必须覆盖 7 天的最长有效期。分区由 `pkg/db.Partman` 预建 3 个月，`migrate` 末尾也执行一次。

`command.job_id` 记录来源任务，单设备指令为空。[批量任务](p4-jobs.md#6-数据模型)的 `job_execution` 按任务创建月份分区，`jobs.retention` 默认 90 天，下限 30 天。只要该月仍有任务，执行分区就保持挂载。

### 8.3 Valkey

| 键 | 结构 | 内容 | 过期 |
|---|---|---|---|
| `iot:cq:<tenant32>:{<device32>}` | 有序集合 | 成员为指令 mid（32 位紧凑形式），分值为创建时间毫秒 | 成员中最晚截止时间 + 1 小时 |
| `iot:cq:<tenant32>:{<device32>}:nid` | 字符串 | 该设备最近分配的数字 ID，只用于分配 | 24 小时 |
| `iot:cq:gen:{<slottag>}` | 字符串 | 代标记（第 6.7 节），与同 slot 的队列键一同丢失 | 无 |
| `iot:rl:command:bc:<tenant32>:<product32>` | GCRA | 广播频率，前缀 `iot:rl:command:` 由 `ratelimit.WithKeyPrefix` 设置（ADR-0023 约定 4） | 按限流周期 |

- 入队用一段 Lua：成员已存在则只续期；成员数达到上限返回「已满」（处理见第 6.1 节）；否则写入并把键的过期时间提升到较晚者。长度上限不超过 128，集合始终使用紧凑编码。
- 数字 ID 用 Lua 分配：取「上次值 + 1」与「当前 Unix 秒数」中的较大者，超过 4294967295 时回到 1。键丢失后从当前秒数继续，只要该设备平均不到每秒 1 条指令，就不会与 10 分钟内用过的 ID 重复。分配结果写入指令行的 `numeric_id`，应答经该列换回 mid（D11）。
- 会话与节点索引经 `pkg/session` 只读访问，读取后核对 `TenantID` 与 `DeviceID`。

### 8.4 平台任务（PG-28）

账号 `command_platform`，经 `db.AsPlatform` 使用独立连接池；`command`、`broadcast` 的平台策略只授予 SELECT。

| 平台任务 | 跨租户的操作 | 审计 |
|---|---|---|
| 终结扫描、重新投递、广播收尾 | 只读取 ID 与租户；更新在租户事务内执行 | 按租约周期汇总：获得与释放 `finalize.command` 时各写一条，含处理与失败条数 |
| 定时器登记 | 读取、更新、删除 `command_timer_intent` | 同上 |
| 幂等记录清理 | 删除 `command_request` | 同上 |
| 任务执行分区维护 | 只按 `job.id` 查询月份内是否仍有任务 | 同上 |
| 离线队列核对 | 只读取 QUEUED 指令；补登记 `retry` 在租户事务内执行 | 按租约周期汇总：获得与释放 `cq-rebuild.command` 时各写一条；另在每次因标记不完整而重建时写一条 |
| 运行统计 | 只读取 `command`、`command_timer_intent` 的条数与最早时间 | 同上，按租约周期汇总 |

command 没有平台级表。TDengine 与对象存储不涉及：指令流水经 `cmd` 事件由 data-writer 写入 `cmd_log`。

## 9. API

### 9.1 proto 文件

位于 `api/proto/iot/command/v1/`，资源类型域名 `command.iot`。

| 文件 | 内容 |
|---|---|
| `command_service.proto` | `CommandService` 与 `Command` |
| `broadcast_service.proto` | `BroadcastService` 与 `Broadcast` |
| `command_script_circuit_service.proto` | `CommandScriptCircuitService` 与 `CommandScriptCircuit` |
| `errors.proto`、`audit.proto` | `CommandErrorReason`；审计摘要 |

### 9.2 方法清单

| RPC | HTTP 映射 | 权限码 | 主体 | 幂等 |
|---|---|---|---|---|
| `GetCommand` | `GET /api/v1/commands/{id}` | `command:command:read` | USER、APP | 只读 |
| `ListCommands` | `GET /api/v1/commands` | `command:command:read` | USER、APP | 只读，游标分页 |
| `CancelCommand` | `POST /api/v1/commands/{id}:cancel` | `command:command:cancel` | USER、APP | 按状态幂等 |
| `SetDeviceProperties` | `POST /api/v1/devices/{id}:setProperties` | `command:property:set` | USER、APP | `request_id` |
| `FetchDeviceProperties` | `POST /api/v1/devices/{id}:fetchProperties` | `command:property:fetch` | USER、APP | `request_id` |
| `InvokeDeviceService` | `POST /api/v1/devices/{id}:invokeService` | `command:service:invoke` | USER、APP | `request_id` |
| `SendDeviceMessage` | `POST /api/v1/devices/{id}:sendMessage` | `command:message:send` | USER、APP | `request_id` |
| `CreateBroadcast` | `POST /api/v1/broadcasts` | `command:broadcast:create` | USER、APP | `request_id` |
| `GetBroadcast`、`ListBroadcasts` | `GET /api/v1/broadcasts/{id}`、`GET /api/v1/broadcasts` | `command:broadcast:read` | USER、APP | 只读 |
| `GetCommandScriptCircuit` | `GET /api/v1/products/{id}/commandScriptCircuit` | `command:scriptCircuit:read` | USER（平台管理员） | 只读 |
| `OpenCommandScriptCircuit`、`ResetCommandScriptCircuit` | `POST …/commandScriptCircuit:open`、`:reset` | `command:scriptCircuit:open`、`:reset` | USER（平台管理员） | 覆盖写 |

- 全部变更方法 `audit: true`。响应不含机密字段，apigw 可以回放。
- **响应大小**：apigw 客户端的接收上限为 4 MiB。`params`、`output`、`content` 每列的 JSON 文本不超过 16000 字节，编码为 `google.protobuf.Value` 后最多约 88 KB（整数数组膨胀 5.5 倍），一条指令最多约 180 KB，100 条会超过上限。两个 List 因此在条目的 protobuf 编码累计达到 3 MiB 时结束本页并返回 `next_page_token`（API-51），响应不超过约 3.2 MiB；内容较小时每页仍为 `page_size` 条。
- **`Command.revision`** 取 `command.revision` 列，与 `CommandRecord.revision` 同源。客户端按它合并实时推送与查询结果（[push 设计](push.md) §9.3）：状态不变时 `revision` 也会增加（第 6.4 节的补记），只比较 `state` 会让较旧的查询结果覆盖较新的推送。
- push 推送 `rt.{tenant}.cmd` 使用 `command:command:read`（共享契约 §5.15）。
- `pkg/authz` 启用 `WithStrictServiceScopes`，SERVICE 主体调用上述方法一律被拒，只能调用登记过的内部方法：现有的规则动作见第 9.7 节，P4 增加的见 [Jobs 设计](p4-jobs.md)第 7.2 节。

### 9.3 授权

- **设备可见性**：下发类方法直接由主体的数据范围、部门与标识构造 `TargetScope`（「本部门及下级」由 device 展开，command 不调用 iam 的 `ExpandDepartments`），以单个 `device_ids` 调用 `ResolveDeviceTargets`，同时取得 `product_id` 与 `device_name`。结果按（租户, 范围摘要, 设备 ID）缓存 10 秒，收到 `dom.iam.permission.changed` 时清空该租户。不可见返回 `COMMAND_DEVICE_NOT_FOUND`；device 返回 `RATE_LIMITED` 时原样返回，返回 `UNAVAILABLE`、`TIMEOUT` 或本地调用超时时返回 `UNAVAILABLE`，都不创建指令。
- **广播**：只允许数据范围为全部数据的主体，否则返回 `PERMISSION_DENIED`（`check = data_scope`）；`product_key` 解析到的租户与主体不同时返回 `COMMAND_PRODUCT_NOT_FOUND`。
- **脚本熔断入口**：要求主体为平台管理员，并以 `X-Tenant-Id` 指定目标租户；产品必须属于该租户，脚本版本必须是当前已发布版本。

### 9.4 越权矩阵

| 调用 | 期望 |
|---|---|
| 他租户的设备、指令、广播、`product_key` | 对应的 `*_NOT_FOUND` |
| 本部门范围的用户操作其他部门的设备，或读取、取消其指令 | `COMMAND_DEVICE_NOT_FOUND`、`COMMAND_NOT_FOUND` |
| 数据范围不是全部数据的用户列出指令而不给出设备，或发起广播 | `PERMISSION_DENIED` |
| 只有读权限的用户下发、取消、广播 | `PERMISSION_DENIED` |
| 有 `property:set`、没有 `service:invoke` 的应用调用服务 | `PERMISSION_DENIED` |
| 租户管理员操作脚本熔断 | `PERMISSION_DENIED` |
| 服务主体调用任一方法 | `PERMISSION_DENIED` |

每一行都断言没有发布 `iot.down.*`、没有新增指令或广播记录。

### 9.5 错误原因

`CommandErrorReason` 的取值、类别与 metadata 见 `errors.proto`。共享契约 §17.1 要求命名的四个原因定为：

| 场景 | reason |
|---|---|
| 队列已满，最旧的被淘汰 | `COMMAND_QUEUE_EVICTED` |
| 队列已满，拒绝新指令 | `COMMAND_QUEUE_FULL` |
| 结果未知，距首次下发满 10 分钟仍没有回证，且未到有效期 | `COMMAND_DELIVERY_UNKNOWN` |
| 属性设置被更晚的设置取代 | `COMMAND_SUPERSEDED` |

- command 返回 `UNAVAILABLE`、`RATE_LIMITED`、`COMMAND_QUEUE_FULL` 时保证本次请求没有下发（判断规则见第 5.5 节），与 API-82「确定未执行」一致，apigw 不保存这类结果。此时留下的 FAILED 记录只用于排查，不会再产生下行；同一事务删除 `request_id` 记录，因此用同一个 `Idempotency-Key` 或 `request_id` 重试会创建新指令。重复请求读不到幂等记录时（例如 PG 不可用）也返回 `UNAVAILABLE`，首次请求可能已经下发，因此重试须沿用同一 `request_id`。
- 下发与广播返回的 `TIMEOUT` 表示结果未知，apigw 记为 `outcome_unknown`，调用方按 metadata 的 `command` 或 `broadcast` 查询记录后再决定是否重试。
- 变更方法在写入之前遇到依赖超时（device、product、Valkey），一律转为 `UNAVAILABLE`，不原样返回 `TIMEOUT`：此时没有记录可查，而 apigw 会记为结果未知，同一个 `Idempotency-Key` 在 24 小时内只能得到 409。
- 副本崩溃、连接中断或网关超时时，请求可能已经下发，调用方得到的 `UNAVAILABLE`、`TIMEOUT` 却由 apigw 或本地 gRPC 库产生：`ErrorInfo.domain` 为 `apigw.iot` 或没有 `ErrorInfo`，也没有 `command`。这时结果未知，按以下方式重试或核实：
  - REST 沿用同一个 `Idempotency-Key` 重试，得到 409（`outcome_unknown`），不会再次下发。
  - 服务间调用沿用同一 `request_id` 重试。
  - 首次请求没有带幂等键的，先用 `ListCommands` 按设备与创建时间查询。
- `COMMAND_DELIVERY_UNKNOWN` 只出现在记录中。有效期短于 10 分钟时先置 EXPIRED，没有 `error_reason`，以 `delivery_unconfirmed` 为 true 表示结果未知。两种情况下平台都不会再下发这条指令，调用方先查看记录是否已补记应答或送达，再核实设备状态，确认未执行或可以重复执行后才创建新指令。
- `DEVICE_OFFLINE` 等确定性失败由 apigw 记录并回放，重试需要换新的幂等键。

### 9.6 幂等

请求带 `request_id` 时，权限检查（广播含数据范围）之后先按（租户, 方法, `request_id`）读取 `command_request`，再做设备授权、参数校验、限流与并发名额检查。因此重复请求不消耗广播额度与同步名额，物模型更新后也能得到首次的结果。

- 没有记录：按首次请求处理，在创建事务内写 `command_request`。唯一键冲突说明同一 `request_id` 并发到达，读取已有记录，按下一条处理。
- 有记录：摘要不同返回 `INVALID_ARGUMENT`（`field.request_id`）。相同时，指令先按第 6.8 节 `GetCommand` 的规则核对目标设备仍可见（不可见返回 `COMMAND_DEVICE_NOT_FOUND`），再按下表返回首次的结果（API-81）：

| 对象 | 已有记录的情况 | 返回 |
|---|---|---|
| 异步指令 | CREATED 且下发租约有效（首次请求仍在处理） | `CONFLICT` |
| 异步指令 | 首次请求以错误返回（`command_request.error_reason` 不为空） | 同一 reason 的错误，metadata 带 `command` |
| 异步指令 | 其他，包括首次成功、之后才失败的指令 | 当前的指令记录 |
| 同步指令 | 未终结 | `CONFLICT` |
| 同步指令 | 已终结 | 由记录得出，与首次相同 |
| 广播 | `audited_at` 为空（仍在处理） | `CONFLICT` |
| 广播 | `audited_at` 不为空 | 广播记录；处理中断、结果未知的广播 `finish_time` 为空，不重发 |

服务间调用重试时带 `request_id`（API-83）。规则动作还必须核对跨月的动作键和摘要。

### 9.7 P3 规则控制

[内部契约](../../api/proto/iot/command/v1/internal_service.proto)的 `IssueRuleCommand` 和 `GetRuleCommand` 仅接受 rule 的独立 SERVICE 身份。北向调用仍使用原有 USER 或 APP 主体。规则指令以 `system:rule` 创建，冻结直接授权用户、权限集合、三项代次和审核清单摘要。跨服务时限与授权依据见 [P3 接入设计](p3-integration.md)第 6 节。

`command_rule_action` 不分区，分别对租户内的动作、请求和指令标识建唯一索引。首次接管与指令、24 小时请求键、截止意图、状态 outbox 及审计在同一事务提交。原请求内容由 `pkg/rulecommand.Digest` 规范化。双键或摘要不符返回冲突。处理中先按动作查询，已结束时返回原快照。执行与规则核销查询按指令、映射顺序核对设备和分区时间，拒绝缺少映射的规则指令。北向单条查询与列表只读指令历史，按相同的保留期和设备可见性授权。映射清理不提前隐藏仍在保留期内的指令，也不暴露其规则或载荷。租约失效本身不能证明投递结果。

```mermaid
stateDiagram-v2
    [*] --> READY
    READY --> SENDING: 锁定租约和旧代次，提交写出证据
    SENDING --> READY: 同代次确认未写出
    SENDING --> WRITTEN: 连接写出或设备回证
    SENDING --> UNKNOWN: 超时、失联或进程中断
    UNKNOWN --> WRITTEN: 核实迟到证据
```

- 规则命令要求租户同时列入 `rollout.internal` 与 `rollout.external`。两份清单默认均为空，外发名单须为内部名单的子集。每次按部署配置编译，在新命令受理、离线领取、领取许可、标记写出和实际网络写出前核对。P2 人工命令与广播继续走原权限链。
- 离线首次入队前和每次写出前都反向核对已提交的规则意图，再由 IAM 强读三代次、控制权限和 ALL 范围，最后强读设备与产品。许可从开始复核起不超过 1 秒，按来源许可、指令截止和租约中的最早时刻收紧。在提交 `SENDING` 后和写出前检查撤权广播及截止时间，等待不会续期。
- 不能确认许可时，保留原动作映射和 `CREATED` 状态，在原截止内按 5、10、20、40、60 秒退避复核，不占队列容量。每次新增成员和淘汰旧指令前再次检查短期许可、撤权广播与截止时间。离线入队得到的许可不复用于上线补发。
- 重试只持久化复核时间。上线提示检查设备队列，发现规则动作时将同设备整轮补发登记到 `command_resend_cursor`。该表按租户和设备唯一，记录会话代次、下一条 mid、独占令牌和下次领取时间。持有 `finalize.command` 租约的专用任务每秒扫描到期定位键，回到单租户事务领取后再查会话、复核和写出。首次发现授权已失效且可证明未写出时以 `COMMAND_RULE_AUTHORIZATION_REVOKED` 失败。遗留 `SENDING` 在租约到期时转为 `UNKNOWN`。未知命令不再投递，保留 `delivery_unconfirmed` 到获取可靠回执。
- 补发任务按指令 mid 排序，混排的人工命令和规则动作逐条领取并结算。单条明确失败继续处理后续指令。每批至多 5 条，处理满 2 秒后停止取下一条，结算后至少间隔 1 秒才可领取下一批。重复提示合并，待处理指令的重试提示退让。跨会话仍保留这段冷却时间，领取者崩溃时等到超时和冷却结束再用新令牌接管，旧令牌不能推进游标。末批冷却结束后清理进度。
- `rule_command_targets` 默认空，拒绝所有未审核操作。审核项绑定租户、产品、模型和脚本版本、操作与精确标识。配置持久去重时，`retry_horizon` 至少覆盖平台从首次尝试起算的 10 分钟，且须覆盖额外的协议和网络重投。`dedup_retention` 不得短于该期限。危险自定义报文须在 JSON 顶层携带原 `action_id`。透传脚本的输出须能核对原 Alink 的消息 ID、方法和参数，编号可采用等值十进制数字。无法提取这些证据的私有二进制格式不能通过规则发布后的写出检查。后续重编码还须逐字节匹配首次报文摘要。
- 所有指令在首次终结时固定 `terminal_revision` 与 `finish_time`。迟到证据增加修订，保留原终态。升级前无法证明的历史值保留 NULL。规则状态事件携带动作标识、原因果链及显式投递证据。`IssueRuleCommand` 与 `GetRuleCommand` 同步给出尝试次数、首次写出时间、送达时间、非零设备应答码是否存在及创建时间。旧响应缺少 `create_time` 时保留待核实状态，不以布尔默认值推断确定未写出。按 `iot_command_rule_dispatch_total{trigger,result}` 监控冲突、代次回退和未知写出。
- `command_platform` 对动作表只读候选定位、时间和过滤状态列，对补发游标仅可读取 `tenant_id`、`id`、`next_at`。复核、清理计入持续租约的起止审计。清理每 10 分钟扫描已终结的到期映射，切回应用账号逐租户复查。默认 `rule_action.retention=720h`，不得短于 30 天或长于指令分区保留期。
- 升级先执行前滚迁移。已应用动作映射及授权的版本可直接前滚至 `20261227145600` 终态修订约束校验、`20261227145700` 补发游标和 `20261227145800` 列授权。待所有实例均可识别规则动作与补发游标后再启用授权清单。回退时先停新动作并核对所有副本配置，保留可复核规则和补记证据的版本。已受理动作仍可按原键查询、核销和核对重投。尚未写出的离线命令保留原待办与期限，暂停期间每 10 秒或到期时复查，可取消或自然过期。恢复后须重新核对原授权才允许写出，已写出或结果未知的命令只补证。

## 10. 事件

### 10.1 生产

| 通道 | subject | ce-type | 时机 |
|---|---|---|---|
| EVENTS（outbox） | `iot.evt.{p}.cmd.{tenant}.{pid}` | `iot.command.command.state_changed.v1` | 每次 `revision` 增加 |
| core | `rt.{tenant}.cmd` | 同上，头与消息体相同 | 事务提交后，尽力发布 |
| core | `iot.rpc.reply.{mid}` | `iot.device.service.replied.v1`，原样转发 | 同步指令的应答记录之后 |
| core 请求-应答 | `iot.down.{node}` | `iot.connector.downlink.requested.v1` | 下发与广播 |
| AUDIT（outbox） | `audit.command.{entity}.{action}` | `iot.audit.record.created.v1` | 第 10.3 节 |

- `DeviceEvent.mid` 为 outbox 记录 ID，分区按设备 ID 计算。内容规则（超长替换为摘要对象、`reply_message` 按字符边界截断）按共享契约 §7.4 在 biz 中统一生成，写入 PG 与事件使用同一份结果；写入 outbox 前执行 `protovalidate`。
- `params_json`、`output_json`、`content_json` 都要以 `google.protobuf.Value` 返回，只检查「合法 JSON」不够：`1e999`、重复键、孤立的代理项（`"\ud800"`）都不能转换，嵌套超过约 5000 层时 gRPC 接收方无法解码，一条这样的记录会使 Get、List 与同步调用一直失败。因此写入前按同一规则判定，读取时不再检查：
  - 判定条件：合法 UTF-8 的单个 JSON 值，任何一层都没有重复键，数值在 double 范围内，字符串是合法 Unicode，嵌套不超过 64 层。用标准库 `encoding/json/jsontext` 逐 token 检查，biz 不依赖 protobuf。
  - 满足时原样保存。不满足时，自定义报文、广播内容与设备应答的 `data` 都把原始字节存为 `{"encoding":"base64","data":"…"}`，结果超过 16000 字节的再替换为摘要对象。这只影响记录的表示，不影响下发的报文与按应答码判定的成败。
  - 读取时统一用 `protojson` 转换。数值按 double 给出，超出 ±(2^53−1) 的整数可能损失精度，原文在 `cmd_log` 中。
- 应答内容由设备控制，另按以下规则归一，使任何应答都能写入并通过校验：
  - 应答码为负数时不符合协议 §4.4 的码表，`reply_code` 记为 400，原值写在 `reply_message` 开头（`code=-1; <原说明>`），指令按应答失败处理。
  - `reply_message` 去掉 U+0000（PostgreSQL 的 text 不接受），再截断。
  - 应答码 0 按原值保存，属于失败；与未应答的区别是 `replied_at` 不为空。
- 不发布领域事件。

### 10.2 消费

消费者参数以共享契约 §6.4 为准。

| durable | 处理 | 幂等类别（MQ-32、ADR-0041）与条件键 | 返回错误（NAK）的情况 |
|---|---|---|---|
| `command-reply` | 第 6.4 节 | 按状态条件更新：`command_mid`（或 `numeric_id`）加指令状态 | PG 不可用 |
| `command-delivery` | 第 6.4 节 | 按状态条件更新：`command_mid` 加指令状态 | PG 不可用 |
| `command-status` | 只处理 `simulated = false` 的 ONLINE，第 6.2 节 | 下游幂等：定时器与意图按（设备, epoch） | Valkey 不可用；意图写入失败 |
| `command-timer` | 第 5.6 节 | 按状态条件更新：指令状态，加 `attempts`（`retry`）或会话 epoch（`resend`） | PG 或 Valkey 不可用；指令正由他人下发，按租约剩余时间重投；同一设备的规则补发尚未结束，1 秒后重投；期满终结的 `retry` 因时钟偏差提前不超过 10 秒，按剩余时间重投。指定的延迟都不超过 10 秒 |

- 消息无法解码、`ce-tenant` 与消息体不一致、`TimerFired.owner` 不是 `command`，返回永久错误进 DLQ；不认识的定时器种类按 MQ-51 计数后 ack。
- 在途核算（MQ-53）：每副本每分区 64 + 8 = 72 条，4 副本 288 条，小于 `command-reply`、`command-delivery`、`command-timer` 的 500 与 `command-status` 的 1000。`command-timer` 为 NAK 留出的 212 条由全部租户共用。租约冲突与设备补发未结束都只影响个别指令。期满终结的提前量等于时钟偏差，scheduler 副本的偏差超过 1 秒就停止竞争分片，按单个租户每秒登记 200 条 `retry` 计算，约占 200 条。提前更久的定时器改登记后立即确认，不占余量。
- core 订阅：`dom.product.product.changed`、`dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`（每副本），`iot.rpc.reply.{mid}`（每次同步调用，待处理上限 1 条）。

### 10.3 审计

| 实体 | 动作 | 内容 | 时机 |
|---|---|---|---|
| `command` | `created`、`canceled` | `CommandAuditSummary` | 与业务变更同一事务 |
| `command` | `settled`、`unconfirmed`、`confirmed` | 规则来源、授权人、原代次、写出代次、状态和失败原因 | 规则命令的终结、首次发现投递不明或迟到回证事务 |
| `broadcast` | `created` | `BroadcastAuditSummary` | 汇总事务；中断时由收尾循环补写 |
| `script_circuit` | `opened`、`reset` | `CommandScriptCircuitAuditSummary` | 与变更同一事务 |
| `platform_task` | `started`、`finished` | `PlatformTaskAuditSummary` | 第 8.4 节 |

属性取值、服务参数与报文不进审计。

## 11. 配置

`services/command/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_COMMAND_`，密钥经 `*_FILE` 注入）。

| 键 | 默认 | 说明与校验 |
|---|---|---|
| `app.shutdown.timeout`、`grpc.graceful_timeout` | 40 s | 覆盖 30 秒的同步调用；K8s `terminationGracePeriodSeconds` 不小于 50（Chart 统一为 60） |
| `grpc` | `:9000`；`max_connection_age_grace` 40 s | 连接到期（默认 5 分钟）后，在途调用超过宽限时间会被强制断开，因此须大于 33 s，即 apigw 对 command 的截止时间；其余同 pkg 默认 |
| `db.max_conns` | 24 | 账号 `command_app`；语句超时 5 s |
| `query_db.max_conns` | 8 | 两个列表接口的查询池，由 `db` 派生（同一账号，`min_conns` 为 0） |
| `query.statement_timeout`、`query.concurrency_per_tenant` | 3 s、2 | 只用于查询池；超时在每个事务内设置，并发为每副本每租户（第 6.8 节） |
| `db_platform.max_conns` | 2 | 账号 `command_platform`，`allow_platform = true` |
| `migrate` | — | 账号 `command_migrator`，直连主库；分区维护共用 |
| `nats`、`leader` | pkg 默认，`nats.user = command` | `nats.partitions` 与 connector 一致 |
| `outbox.batch_size` | 2000 | 每条指令写 5 条记录，峰值每秒约 5000 条；每批固定的租约确认、借用连接与提交开销随批次增大而摊薄 |
| `outbox.retention` | 24 h | 状态变化事件量大且已归档到 `cmd_log`，短于 MQ-42 的 7 天 |
| `cache` | 用户 `command`；`read_timeout`、`write_timeout` 200 ms；`max_retries` −1（不重试） | 每次调用另以 200 ms 的 ctx 限制取连接与建连；ctx 不能中断已开始的读写，因此故障时单次最长约 400 ms |
| `device`、`product`、`scheduler`、`iam` | `dns:///<svc>:9000` | 超时与重试见第 13 节 |
| `script.pools`、`script.dedicated` | — | `pkg/scriptclient` 的池与专属表，须与 processor 一致 |
| `script.max_in_flight_per_tenant`、`script.tenant_wait` | 2、1 s | 每副本每租户的在途编码调用数（1～16）与等待名额的时限（0～1.5 s），等待计入 `EncodeRaw` 的 2 s（第 13 节） |
| `scheduler.breaker` | 连续 5 次失败打开，5 s 后半开 | 打开时按「不可用」处理 |
| `product_cache` | pkg 默认；编译缓存 2000 项、128 MiB | command 的读取量远小于 processor |
| `sync.default_timeout` | 5 s | 1～30 s，上限为协议常量 |
| `sync.max_inflight`、`sync.max_inflight_per_tenant` | 2000、200 | 每副本 |
| `async.default_ttl` | 24 h | 10 s～7 天 |
| `queue.max_length` | 100 | 每设备，1～128 |
| `resend.delay`、`resend.batch`、`resend.interval` | 5 s、5、1 s | 协议 §11.5；`batch` ÷ `interval` 即每设备补发速率 |
| `finalize.interval`、`finalize.grace` | 30 s、30 s | 终结扫描 |
| `finalize.max_attempts`、`finalize.redispatch_rate` | 10、200/s | 重新投递 |
| `timer_register.batch` | 500 | 不超过 `ScheduleTimers` 的上限 |
| `timer_register.retry_rate_per_tenant` | 200/s | 10～1000；`retry` 限速，第 6.5 节 |
| `queue_rebuild.check_interval`、`reconcile_interval`、`devices_per_second` | 30 s、10 min、2000 | 第 6.7 节 |
| `stats.interval` | 1 min | 运行统计，第 6.5 节 |
| `retention` | 30 天 | 8～365 天 |
| `broadcast.rate` | 每秒 1 次，突发 1 | 每产品 |
| `principal_token.keys` | apigw 的 kid | 只接受 USER、APP 与 apigw 的 SERVICE 主体 |
| `service_token` | `commanddev1`（开发） | 调用 device、product、scheduler、script、iam |
| `pagination.key` | — | 机密，至少 32 字节 |

以下为代码常量，不设配置：下发请求超时 2 s、下发租约 10 s、结果未知的期限 10 min（与设备去重窗口相同）、重试间隔 5 / 10 / 20 / 40 / 60 s、报文上限 261120 字节。生产环境按 `conf.CheckSecrets` 拒绝开发密钥。

## 12. 容量评估

以共享契约 §13 的稳态 100 条/秒为峰值，假设异步 80%、同步 20%，参数平均 300 字节、输出平均 200 字节。

| 维度 | 估算 | 依据 |
|---|---|---|
| PG 事务 | 至多约 400/s，同一租户同时到达的写入合并提交；另有约 180/s 的单行只读查询 | 每条指令创建、写出、送达、应答各 1 个；带 `request_id` 的请求查一次幂等记录，数字报文 ID 的应答查一次 mid |
| PG 网络往返 | 每条指令至多约 9 次 | 创建与三次状态变更各 2 次，合并提交时由同组写入分摊；两次只读查询各 1 次（`db.InPipeline`、`db.ReadRow`） |
| PG 写入行 | `command` 插入 100/s、更新约 300/s；outbox 约 500/s（`cmd` 4 条、审计 1 条） | — |
| `command` 存储 | 每行约 1.5 KB（含索引）。峰值持续时 13 GB/天；日均为峰值的 10% 时 1.3 GB/天，保留 30～61 天约 40～80 GB | 长期接近峰值的部署把 `retention` 降到 8 天 |
| outbox 存储 | 24 小时约 4300 万行、65 GB（峰值持续）；日均 10% 时 6.5 GB | 保留 7 天则为 7 倍 |
| scheduler 调用 | 约 220 条/秒，绝大部分由登记者组批 | 异步每条登记与取消各 1，同步每条 3 次 |
| Valkey 命令 | 稳态 < 300/s；重连尖峰 1700 × 2 = 3400/s | 查会话、队列与标记检查 |
| Valkey 内存 | 1% 设备各 5 条约 0.5 MB；代标记约 1.5 MB；全部 10 万设备都排满 100 条时约 450 MB | 有序集合紧凑编码，每成员约 45 字节 |
| `resend` | 约 17 台设备/秒（1% 有积压） | 每台一轮约 50 ms；2 副本 × 8 并发足够 |
| `retry` | 稳态约 8/s（异步指令的 10%）；单个租户至多 200/s | 每条约 10 ms，`command-timer` 在 2 副本 × 8 并发时约 1600 条/秒，一个租户至多占八分之一 |
| 同步等待 | 20/s × 5 s = 100 个并发 | 每副本上限 2000 |
| core 发布 | `rt.cmd` 约 400/s，`iot.down` 约 100/s | — |
| device 回源 | < 100/s | 10 秒缓存，共享契约 §13.3 |
| PG 连接 | 每副本 24 + 查询池 8 + 平台池 2，另加 migrator 2 | 2 副本约 70，经 PgBouncer |
| 列表扫描（没有 `device` 条件） | 平台日均流量全部来自一个租户时，默认的 24 小时窗口约 86 万行，7 天约 600 万行 | 在大窗口内查少见状态可能达到 3 秒超时，由调用方缩小窗口 |
| 部署 | 2 副本，每副本 1 核、512 MiB | KEDA 按 `command-reply`、`command-status`、`command-timer` 积压扩容，上限 4 |

**P2 压测实测**（2 副本，[0184](../0184-p2-acceptance.md) 指令专项完整档，487,920 条指令没有失败，执行、终态与审计全部相符）：

| 项目 | 100 条/秒，30 分钟 | 1000 条/秒，5 分钟 |
|---|---:|---:|
| 请求 P99 | 219 ms | 489 ms |
| 同步请求 P99 | 289 ms（含 10 万设备重连） | 644 ms |
| PG 事务 | 449/s | 1489/s，平均合并 3 次写入 |
| `command` 插入 / 更新 | 100/s / 298/s | 998/s / 2538/s |
| outbox 写入 | 500/s | 4988/s |
| 两个副本合计 CPU / 常驻内存 | 0.4 核 / 250 MiB | 1.1 核 / 320 MiB |

- 设备立即应答时同步请求 P99 201 ms（G4 要求低于 300 ms），等待 30 秒的 1920 条请求最大误差 59 ms（要求低于 200 ms）。
- 10 万台设备 60 秒内重连后，`command-status` 在 0.4 秒内清空（G8 要求 60 秒）。
- 含索引的每行大小：`command` 1.14 KB，outbox 1.68 KB，与估算相近。

**首个瓶颈**是 PG 写入（每条指令 4 次写入）。往返次数决定 PG 的 CPU 与连接占用，因此创建、状态变更与按主键读取都合并往返，同一租户同时等待的写入再合并到一个事务（第 6.10 节）。单机基准（PostgreSQL 17，真实刷盘，8 个租户，9800X3D）中，48 个并发时每条指令占用 PG 约 1.0 ms CPU，192 个并发时约 0.7 ms，持续约 2970 条/秒；每个租户只有一个写入在途、无法合并时约 2.5 ms、1550 条/秒。扩展方式依次为增加副本与连接、把 `command` 独占一个 PG 实例。全部设备排满队列的极端情况会占用 Valkey 近一半的 1 GiB 上限，由 `IotCommandQueueLengthHigh` 告警，租户级排队指令配额在 P4 提供（[配额与计量](p4-quota.md)第 6.4 节）。

## 13. 可靠性

**故障与处理**

| 故障 | 影响 | 处理与恢复 |
|---|---|---|
| PostgreSQL 不可用 | 不能创建指令，状态不推进 | 创建事务确定没有提交时返回 `UNAVAILABLE`，没有下发；提交结果未知时返回 `TIMEOUT`；提交之后出错，异步返回 `STATE_CREATED` 的记录，同步在写出之后返回 TIMEOUT 并计 `iot_command_rrpc_timeout_write_failures_total`（第 5.5 节）。消费者 MaxDeliver 为 8，按 MQ-49 默认退避最短约 63.5 秒、名义约 127 秒，覆盖约 17 秒的停顿与常规主从切换；超出后进 DLQ，恢复后重放；丢失的重试由周期核对补登记 |
| Valkey 不可用 | 查不到会话，不能入队 | 同步返回 `UNAVAILABLE`；异步保持 CREATED，恢复后由终结扫描重新投递，不消耗 `attempts`；数字 ID 产品无法分配 ID，直接返回 `UNAVAILABLE` 且不创建指令；广播返回 `UNAVAILABLE`；查询、取消与应答处理不受影响，期间没有出队的成员在补发或队列已满时清理 |
| Valkey 数据丢失 | 队列与数字 ID 计数器丢失 | 队列见第 6.7 节；计数器从当前秒数继续（第 8.3 节），应答不依赖 Valkey |
| NATS 不可用 | 不能下发，事件积压在 outbox | 同步在订阅阶段发现，不下发并返回 `UNAVAILABLE`，下发之后才中断时返回 TIMEOUT；异步在未连接时不发送，入队并登记 `retry`，恢复后写出。请求发出之后才中断的按结果未知处理（第 5.5 节），满 10 分钟仍没有回证时置 `COMMAND_DELIVERY_UNKNOWN` |
| 单个 connector 节点宕机 | 该节点的请求超时或无响应者 | 无响应者时重新查会话再发一次，仍无响应者时入队并登记 `retry`，设备在其他节点上线后补发。有一次超时的按结果未知处理：服务调用等待回证，其他指令继续重发 |
| connector 节点与 NATS 的连接短时断开 | 该节点的请求无响应者，设备与会话不受影响 | 同步返回 `UNAVAILABLE`；异步入队并登记 `retry`，连接恢复后的下一次重试写出 |
| scheduler 不可用 | 不能登记定时器 | 同步返回 `UNAVAILABLE`，不下发；异步照常，意图留在表中，恢复后补登记；到期由终结扫描兜底 |
| script-runner 不可用或内部出错，或租户的在途名额已满 | 透传产品不能下发 | 同步返回 `UNAVAILABLE`；异步 CREATED 由终结扫描、QUEUED 由 `retry` 重新投递 |
| product 中的脚本内容损坏 | 该脚本版本的下行失败 | 重试不会成功，指令置 FAILED（`COMMAND_SCRIPT_FAILED`），不重新投递；由 script-runner 的 `IotScriptSourceMismatch` 告警，重新发布脚本后恢复 |
| device 不可用或超时 | 缓存未命中的设备不能下发 | 返回 `UNAVAILABLE`（超时同样如此，第 9.5 节），不创建指令；补发不依赖 device |
| product 不可用或超时 | 冷缓存的产品不能下发 | 同上；补发只有透传产品需要读取脚本版本，按 `retry` 退避 |
| iam 不可用 | 权限缓存过期后不能鉴权 | 返回 `UNAVAILABLE` |
| command `kill -9` | 在途请求中断 | 未提交的请求没有副作用；已提交的由终结扫描、应答或定时器终结；leader 循环在租约到期（15 秒）后由其他副本接手 |
| DLQ 重放 | 旧消息再次到达 | 条件更新落空或补记，不改变终态；旧的 `resend` 因 epoch 不同而忽略 |

**超时与重试**

| 调用 | 超时 | 重试 |
|---|---|---|
| `device.ResolveDeviceTargets` | 5 s | `UNAVAILABLE` 最多 3 次 |
| `product.*` | 1 s、2 s | 同上 |
| `scheduler.*` | 总计 1 s | 同上，在 1 s 内；配熔断 |
| `script.EncodeRaw` | 2 s，含等待本租户名额的至多 1 s。等满时剩余 1 s，script-runner 仍有约 550 ms 用于排队与回源，与满批调用相同（[script 设计](script.md) §5.4） | 不重试 |
| `iot.down.{node}` | 2 s | 重新查会话后以同一 mid 重试一次；服务调用只在确定没有发送时重试 |
| Valkey | 读写超时 200 ms，单次最长约 400 ms | 不重试 |

**就绪与退出**

就绪探针检查 PG 与 NATS。首次就绪还要等广播订阅和四个消费者启动。等待期间收到退出信号或应答消费者启动失败时，关闭监听器并回收消费者。Valkey 由全部副本共用，计入就绪会在它故障时摘除所有副本，使查询、取消与异步受理一并中断。它的故障由 `IotInfraValkeyDown` 告警。

收到 SIGTERM 后先将就绪探针置为不可用并等待摘流。随后 gRPC 停止接收新请求，`command-status`、`command-delivery` 和 `command-timer` 停止拉取。为保证单副本或全部副本同时退出时，在途同步调用仍能收到设备应答（§6.3），`command-reply` 继续消费，直到 gRPC 完成优雅停止或达到 `grpc.graceful_timeout`。每个消费者停止拉取时交还排队消息，已开始的处理仍受处理超时约束。后台任务退出时释放三个租约，组件退出后关闭连接。摘流后的组件退出和清理共用 `app.shutdown.timeout`（40 秒），不为应答消费另设等待期。

## 14. 安全

| 威胁 | 场景 | 措施 | 剩余风险 |
|---|---|---|---|
| S 身份伪造 | 设备在应答中填写其他设备的指令 mid | 按事件信封的租户与设备核对归属，不符按不存在处理并计数 | 设备可以伪造发给自己的指令的结果，属设备自身可信范围 |
| S 身份伪造 | 其他服务伪造定时器到期或应答事件 | `timer.>`、`iot.evt.*` 的发布权按服务授予；`command-timer` 每次复核业务状态 | data-api 持有重放发布权；伪造的 `expire` 只能使本就未完成的指令提前过期，须经其审计追查 |
| T 篡改 | 修改排队中的报文 | 报文只在 PG，Valkey 中只有 mid；PG 按服务授权 | — |
| R 抵赖 | 用户否认下发过指令 | 每次下发、取消、广播在业务事务内写审计，含主体与目标，代租户的操作同样如此；代租户的读取由 apigw 审计（ADR-0032） | — |
| I 信息泄露 | 指令参数含口令等敏感内容 | 参数与输出不写日志、不进审计；读取需要独立权限码与设备可见性；超过保留期删除 | 物模型没有敏感标记，参数在 PG、`cmd_log` 中为明文；需要保密的内容由业务加密后经自定义 Topic 下发 |
| I 信息泄露 | 借错误区分他租户的设备或产品是否存在 | 统一返回 `*_NOT_FOUND` | — |
| D 拒绝服务 | 对大量离线设备灌满队列 | 单设备上限 100；apigw 按租户与主体限流；队列总长度告警；P4 增加按套餐限制的租户排队指令数（[配额与计量](p4-quota.md)第 6.4 节） | 极端情况约占 450 MB Valkey。P4 起，租户在达到自己的限额之前仍会占用共享的 PG 与 Valkey |
| D 拒绝服务 | 大量在线设备不订阅下行 Topic，排队的指令反复重试，占满 `command-timer` | 每个租户每秒至多登记 200 条 `retry`（第 6.5 节），其他租户与其他种类的定时器不受影响 | 超限租户自己的重试变慢，结果未知的属性设置与自定义下行可能来不及在 10 分钟内重发而失败；8 个以上租户同时超限时仍会占满，由 `IotCommandRetryBacklog` 发现 |
| D 拒绝服务 | 用少见状态等低选择性的列表查询占满数据库连接 | 时间窗、独立查询池、3 秒语句超时、每副本每租户 2 个并发（第 6.8 节） | 4 个以上租户同时发起时，其他租户的列表排队 |
| D 拒绝服务 | 用不应答的设备占满同步等待 | 每副本每租户 200 个名额 | 同租户的正常调用会受影响 |
| D 拒绝服务 | 租户脚本耗尽执行时间或内存，或反复使 script-runner 退出 | 脚本失控只结束 script-runner 的一个执行子进程，并计入该脚本版本的熔断（ADR-0042）；每副本每租户 2 个在途编码调用；服务进程退出由 `pkg/scriptclient` 的调用方侧熔断与人工入口限制，重新投递最多 10 次 | 共享契约 §8.3 的上界 |
| E 权限提升 | 低范围用户经广播影响全部设备 | 广播要求数据范围为全部数据 | — |
| E 权限提升 | 范围缩小后仍能操作旧设备 | 权限变化广播清空缓存；设备部门变化最长 10 秒后生效 | 10 秒窗口 |

- 出站只有内部服务与中间件，不涉及 SSRF；不执行脚本（SEC-03）。
- 日志只记录指令 mid、类型、方法与结果，不记录参数、输出与报文。
- 数据保护：指令记录可能含个人信息，租户注销时随租户数据删除（附录 A C-N-6）。

## 15. 监控告警

**指标**（标签有界，不含租户、设备、产品与指令；已在共享契约 §14 登记的标 ◆）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_command_rtt_seconds` ◆ | histogram | — | 写出到收到应答 |
| `iot_command_results_total` ◆ | counter | `result`：`succeeded`、`reply_failed`、`failed`、`timeout`、`expired`、`canceled` | 终态 |
| `iot_command_queue_length` ◆ | gauge | — | QUEUED 指令数（运行统计，第 6.5 节） |
| `iot_command_reply_unmatched_total` ◆ | counter | — | 归属不符或不存在 |
| `iot_command_status_resend_degraded_total` ◆ | counter | — | `command-status` 改写意图 |
| `iot_command_timer_quota_exceeded_total` ◆ | counter | — | 登记者收到 `QUOTA_EXCEEDED` |
| `iot_command_rrpc_timeout_write_failures_total` ◆ | counter | — | 等待副本写 TIMEOUT 失败 |
| `iot_command_dispatch_total` | counter | `trigger`：`request`、`resend`、`retry`、`sweep`；`result`：第 5.5 节结果处理表的 15 个取值 | 每次下发的结果 |
| `iot_command_dispatch_duration_seconds` | histogram | — | 收到请求到写出：只在请求路径（`trigger="request"`）的下发得到 WRITTEN 时记录。补发、重试与重新投递的耗时取决于设备何时上线，不记录 |
| `iot_command_failures_total` | counter | `reason` | 平台侧失败，取值为指令记录的 `error_reason`：`DEVICE_OFFLINE`、`DEVICE_NOT_SUBSCRIBED`、`RATE_LIMITED`、`UNAVAILABLE`、`COMMAND_DELIVERY_REJECTED`、`COMMAND_DELIVERY_UNKNOWN`、`COMMAND_SUPERSEDED`、`COMMAND_SCRIPT_FAILED`、`COMMAND_PAYLOAD_TOO_LARGE`、`COMMAND_QUEUE_FULL`、`COMMAND_QUEUE_EVICTED`、`COMMAND_ATTEMPTS_EXHAUSTED` |
| `iot_command_write_group_size` | histogram | — | 一个事务合并的写入数（第 6.10 节） |
| `iot_command_overdue` | gauge | — | 超过截止时间 90 秒仍未终结的指令数（运行统计） |
| `iot_command_sync_inflight` | gauge | — | 本副本等待中的同步调用 |
| `iot_command_timer_intents` | gauge | `state`：`pending`、`quarantined` | 意图数（运行统计） |
| `iot_command_timer_intent_lag_seconds` | gauge | `kind`：`rrpc`、`resend`、`retry`、`expire` | 该种类最早一条待处理意图的等待时长，没有时为 0（运行统计） |
| `iot_command_queue_rebuilds_total` | counter | `cause`：`marker_missing`、`periodic`；`result`：`success`、`error` | 重建与核对轮次 |
| `iot_command_queue_markers_not_ready` | gauge | — | 不是 `ready` 的代标记数，每次检查后更新，只由 leader 输出 |
| `iot_command_queue_repaired_total` | counter | `kind`：`member`、`trigger` | 核对时补齐的队列成员数、补登记的 `retry` 数 |
| `iot_command_broadcasts_total` | counter | `result`：`complete`、`partial`、`unknown` | 广播；`partial` 为有节点没有返回 WRITTEN，`unknown` 为处理中断、结果未知 |
| `iot_command_publish_failures_total` | counter | `target`：`rt`、`rpc_reply` | core 发布失败 |

告警与看板按增长判断的标签组合在启动时预置为 0：`iot_command_queue_rebuilds_total` 的 4 个组合、`iot_command_failures_total` 的 12 个 `reason`、`iot_command_publish_failures_total` 的 2 个 `target`。否则第一次失败时序列从无到 1，`increase()` 看不到增长。没有标签的计数器注册后即输出 0。

`pkg` 提供的 `grpc_server_*`、`iot_db_*`、`iot_mq_*`、`iot_cache_*`、`iot_productclient_*`、`iot_scriptclient_*`、`iot_authz_*`、`iot_leader_*` 注册到 `app.Metrics()`。

**告警**（`deploy/observability/prometheus/rules/command.rules.yaml`，runbook 在 `docs/ops/runbooks/command/`；已登记的标 ◆）

| 告警 | 条件 | 级别 |
|---|---|---|
| `IotCommandApiAvailabilityBudgetBurn` | 可用性 SLO 多窗口燃烧率 | critical / warning |
| `IotCommandOverdue` | `iot_command_overdue > 0` 持续 2 分钟 | critical |
| `IotCommandStatsMissing` | `absent(iot_command_overdue)` 持续 5 分钟：运行统计没有执行，本表依赖它的告警失效 | warning |
| `IotCommandResendDegraded` ◆ | 降级计数增长，或 `iot_command_timer_intent_lag_seconds{kind!="retry"} > 60` 持续 2 分钟 | warning |
| `IotCommandRetryBacklog` | `iot_command_timer_intent_lag_seconds{kind="retry"} > 60` 持续 10 分钟：有租户超过 `retry` 限速，从登记者的 WARN 日志取得租户，检查其设备的订阅。scheduler 不可用时同样触发，此时 `IotCommandResendDegraded` 也在触发 | warning |
| `IotCommandTimerQuotaExceeded` ◆ | 计数增长 | warning |
| `IotCommandTimerIntentQuarantined` | `iot_command_timer_intents{state="quarantined"} > 0` | warning |
| `IotCommandRrpcTimeoutWriteFailed` ◆ | 计数增长 | warning |
| `IotCommandQueueLengthHigh` | `iot_command_queue_length > 1000000` 持续 10 分钟 | warning |
| `IotCommandQueueRebuildFailing` | `iot_command_queue_rebuilds_total{result="error"}` 增长，或 `iot_command_queue_markers_not_ready > 0` 持续 5 分钟 | warning |
| `IotCommandDeliveryUnknown` | `reason="COMMAND_DELIVERY_UNKNOWN"` 10 分钟内增加超过 100 | warning |
| `IotCommandReplyUnmatchedSpike` | 10 分钟内不匹配占应答的 20% 以上且超过 100 条；simulator 以无对应指令的应答补足流量的压测期间静默 | warning |
| `IotCommandConsumerLagHigh` | 四个 durable 任一积压超过 10000 持续 5 分钟 | warning |
| `IotCommandOutboxLagHigh` | `iot_mq_outbox_lag_seconds{svc="command"} > 60` 持续 5 分钟 | warning |
| `IotCommandOutboxQuarantined` | `iot_mq_outbox_dead_records{svc="command"} > 0`：`cmd` 事件或审计没有发出，修复原因后以 `iotctl outbox requeue` 放回 | warning |
| `IotCommandPartitionShortage` | `command`、`broadcast`、`job_execution` 任一的 `iot_db_partman_future_partitions < 2` 持续 1 小时 | critical |
| `IotCommandPartmanStalled` | 上述任一表 3 小时内没有成功的分区维护，持续 2 小时 | warning |
| `IotCommandDlqMessages` | `dlq.command.>` 有新消息 | warning |
| `IotScriptRunnerUnavailable`、`IotScriptCircuitOpen` ◆ | 已定义的跨服务告警，规则覆盖 command 的 `iot_scriptclient_*` | warning |

**SLO**（30 天；`deploy/observability/slo/command.yaml`）

| SLO | 目标 | SLI |
|---|---|---|
| 可用性 | 99.9% | 北向方法未返回服务端错误码的比例；`TIMEOUT` 由设备或过宽的列表条件造成，不计为失败 |
| 下发时延 | 99% | `iot_command_dispatch_duration_seconds` ≤ 500 ms 的比例，即请求时设备在线并写出的指令；离线排队的时间不计入 |
| 终结及时 | 99.99% 的时间 | `iot_command_overdue == 0` |

同步等待设备的两条路由（`:fetchProperties`、`:invokeService`）的耗时与 504 由设备决定，因此 apigw 的可用性 SLI 不把它们的 504 计为失败，耗时直方图不记录它们；其他 5xx 照常计入。

**看板** `iot-command.json`：RED 与燃烧率；按触发来源与结果的下发；终态分布与失败原因；RTT；队列长度、补发与重建；意图积压；同步等待；广播；脚本客户端；消费者、outbox 与选主；依赖。

**日志与追踪**：每次下发一条 INFO（mid、触发来源、结果、耗时），消费者正常处理不打 INFO。span：`command.<RPC>`、`command.dispatch`；`traceparent` 随 `iot.down.*` 与 `cmd` 事件传递，补发的 span 以链接关联创建指令的 trace。

## 16. 包结构

```text
services/command/
├── cmd/command/main.go            serve / migrate / version
├── server/                        装配（wire.go、infra.go、components.go、register_*.go、migrate.go）
├── conf/                          Config、默认值、校验
└── internal/
    ├── biz/
    │   ├── command.go             实体、状态机与允许的转移
    │   ├── record.go              CommandRecord 内容规则（摘要、截断、应答归一）
    │   ├── create.go              下发类用例：授权、校验、组装、创建
    │   ├── dispatch.go            占用、写出、结果合并与处理、复核会话
    │   ├── queue.go               入队、淘汰、补发、重试
    │   ├── sync.go                同步等待与并发名额
    │   ├── reply.go               应答与送达
    │   ├── timer.go               意图与到期处理
    │   ├── finalize.go            终结扫描、重新投递、清理
    │   ├── rebuild.go             代标记与核对
    │   ├── stats.go               运行统计
    │   ├── broadcast.go、circuit.go、query.go
    │   ├── ports.go               全部端口：仓储、队列、下行、会话、定时器、设备、产品、脚本
    │   └── errors.go
    ├── service/                   三个 gRPC 服务、四个消费者、转换、过滤字段白名单
    └── data/
        ├── command_repo.go、intent_repo.go、request_repo.go、broadcast_repo.go、circuit_repo.go
        ├── queue.go、queue.lua、numeric_id.lua、marker.go
        ├── downlink.go、session.go、scheduler.go、device.go、product.go、script.go
        ├── publisher.go           cmd 事件、rt、rpc 应答
        └── migrations/
```

- biz 只依赖 `pkg/errorx`、`pkg/clock`、`pkg/idgen`、`pkg/principal`、`pkg/listing` 与 `protocol`；`protocol/tsl` 的校验器在 biz 中使用，编译结果由 data 层的缓存端口提供。
- 依赖的共享库任务：T2-1（TIMERS、事件常量）、T2-3、T2-4、T2-6、T2-8、T2-11、T2-12、T2-14（共享契约 §16）。
- 新增第三方依赖：`github.com/sony/gobreaker/v2`（MIT，scheduler 客户端熔断，LAY-44 指定），与 processor、script-runner 使用同一版本。

## 17. 测试策略

| 层 | 内容 | 门禁 |
|---|---|---|
| biz 单测 | 状态机：9 个状态 × 全部触发的转移表，非法转移不产生事件；结果表逐行（同步、首次、补发三列），其中 `EncodeRaw` 返回的 `INTERNAL` 分带与不带 `cause=source_mismatch` 两例，返回 `SCRIPT_TENANT_BUSY` 时按没有发出处理；两次请求的合并（第一次超时 × 第二次的每种回执，含第一次超时且队列已满）；`unconfirmed_at` 与租约的写入（有会话、没有会话、读会话失败）、保留与清空；服务调用（含透传产品）在回执超时、记录前崩溃、补发超时之后，经重新投递、上线补发和早到的定时器都不再写出，期满终结；旧版本登记的短间隔 `retry` 改登记到期满时刻，提前 10 秒以内的只推迟；有效期先到时置 EXPIRED；各种终态下首次应答只补记；设备离线时周期核对在期满后登记终结；10 分钟期限的 9 分 59 秒与 10 分；取代判断（相交、不相交、部分相交、透传产品；较晚的设置结果未知、回执丢失但已应答、未写出；第二次写出前被取代）；重试间隔与上线归零；补发、重试与重新投递得到 WRITTEN 时不记录下发时延；`CommandRecord` 内容规则与应答归一；同步超时与应答的先后；device 返回 `TIMEOUT`、product 本地超时、前置步骤耗尽剩余时间，都返回 `UNAVAILABLE`，没有新增指令，也没有发布 `iot.down.*`；第 9.6 节表格逐行；重复请求在限流、名额与校验之前返回（广播成功后 1 秒内以同一 `request_id` 重试返回原记录且不消耗额度；同步名额已满、物模型已更新时仍返回首次的结果）；重置干预只执行一次；`clock.NewFake` | biz ≥ 70% |
| service 单测 | 每个 RPC 的鉴权结果；属性与参数数量（0、200、201 与 51 个）；`timeout` 与 `ttl` 用错；过滤字段白名单；没有 `device` 时的缺省时间窗、超过 7 天的跨度与翻页时窗口不变；100 条参数与输出都是约 16000 字节整数数组的指令，以及同样内容的广播，每页响应小于 4 MiB 且能翻完；错误 reason 与 proto 一致；消费者的永久错误分类 | 变更行 ≥ 80% |
| 契约测试 | 共享契约 §7.4 列出的每种 `CommandRecord`，以及应答码为负数、0、int32 边界和 `msg` 含 U+0000 的应答，都通过 `protovalidate` 并能写入 PG；第 10.1 节列出的不能转换的内容（自定义报文、广播与应答各一组）写入后，Get、List 与同步调用都能返回；`rt.cmd` 与 EVENTS 的头和消息体逐字节相同；`GetCommand` 的 `revision` 等于最后一条 `cmd` 事件的 `revision`，TIMEOUT 后补记应答时同样如此 | 同上 |
| fuzz | 应答的 mid 解析；`params_json`、`output_json`、`content_json` 与应答的归一（任意字节输入，输出不超过 16000 字节，能转换为 `google.protobuf.Value`，且 protobuf 编码后可以解码）；列表 filter | `make test` |
| data 集成 | 迁移、COMMENT、RLS 隔离与未设置租户时报错；平台账号只能执行登记的操作；条件更新并发只有一个胜出；队列 Lua 的上限、续期与顺序；数字 ID 的分配、键丢失后的续用与换回 mid；分区裁剪与部分索引的执行计划 | `make test-integration` |
| 装配集成 | testcontainers 起 PG、NATS、Valkey，connector 与 scheduler 用替身：见下表 | 同上 |
| e2e | `test/e2e/command_test.go`，设备由测试进程内的 `sdk/device-go` 实现：经 apigw 完成属性设置、获取、同步与异步服务、透传、自定义报文、广播、离线补发、取消、超时、数字 ID 兼容 | `make e2e` |
| 压测 | 100 条/秒稳态 30 分钟与 1000 条/秒 5 分钟；10 万设备重连；记录 G4、G8 与 PG 写入。冒烟和各故障场景由模拟器核对，非透传设备的同一条服务调用至多收到一次，重复收到即失败 | P2 验收 |

**装配集成的关键用例**

| 用例 | 断言 |
|---|---|
| 四个消费者各自重复投递、乱序与 DLQ 重放 | 终态、`cmd` 事件数与只处理一次相同 |
| 在创建后、写出后、入队后、记录结果前分别终止进程 | G1、G2；客户端在本地得到的 `UNAVAILABLE` 没有 `ErrorInfo`，不据此判断没有下发 |
| 设备离线，两条属性相同的设置分别在创建后、写入 Valkey 后终止进程（另测记录结果时断开 PG），设备 15 分钟后上线 | 两条都按创建顺序写出，期间 `delivery_unconfirmed` 为 false |
| connector 写出后不回执即退出；connector 延迟写出首次请求并以 `RATE_LIMITED` 回复第二次 | 指令按结果未知处理，设备 10 分钟后才上线时不再下发；同步调用不返回 `UNAVAILABLE` 或 `RATE_LIMITED` |
| 写出后、记录结果前断开 PG；创建事务提交时断开 PG | 异步返回 `STATE_CREATED` 的记录或 `TIMEOUT`；带同一 `Idempotency-Key` 重试不产生第二条指令 |
| 首次得到 `NOT_SUBSCRIBED`；重试占用后 Valkey 超时一次；记录结果时 PG 失败一次 | 5 秒后的重试与消息重投都能重新下发，指令在当前会话内写出；入队后立即可以取消 |
| 补发服务调用后丢弃回执，设备换新会话上线，队列中另有后面的指令 | 服务调用只写出一次，后面的指令照常写出，设备应答使服务调用成功 |
| 结果未知的服务调用，`retry` 提前约 10 分钟到达 | 消息立即确认，不停留在途；以新版本重新登记，到期时刻不变 |
| 断开 command 与 NATS 的连接，调用服务后恢复 | 断开期间的请求不会在重连后发出，`delivery_unconfirmed` 为 false，`retry` 到期后写出一次 |
| 节点的 `iot.down` 订阅中断 5 秒后恢复，会话不变 | 异步指令在下一次 `retry` 时写出；同步调用返回 `UNAVAILABLE`，设备没有收到报文 |
| 新会话的 ONLINE 先于旧节点的 `NO_SESSION`、`node_draining` 回执被处理；目标节点的会话待定而回 `NO_SESSION`，该会话的 ONLINE 先于入队被处理 | 指令在当前会话内补发，每个会话的登记次数有上限 |
| 同一会话的首个 `resend` 到期之后再入队 | 经续批键补发 |
| 设备长时间在线，已核对过一轮后指令的 `retry` 消息进入 DLQ | 下一轮核对补登记并写出；正常退避中的指令不受影响 |
| `FLUSHALL` 之后，以及只删除部分队列成员之后设备上线 | 全部有效的 QUEUED 指令按序补发 |
| 数字 ID 产品的指令处于 SENT 时 `FLUSHALL`，随后设备应答 | 指令正常终结 |
| 重建进行中再次 `FLUSHALL`、终止 leader、核对中途 PG 出错 | 标记不会被误标为 `ready`，之后的检查重新重建并最终恢复 |
| 较早的设置结果未知，较晚的设置成功；较早的设置首次请求超时期间设备迁移节点，较晚的设置已写出 | 旧值不再写出，记录 `COMMAND_SUPERSEDED` |
| 队列满时的两种策略；淘汰与补发并发 | 正在下发的指令不被淘汰；重建不会放回被淘汰的指令 |
| 设备离线且队列已满，Valkey 不可用期间取消其中一部分指令（另测取消全部），恢复后继续创建 | 两种策略下，空出的名额都能入队，没有有效指令被淘汰 |
| scheduler 停止 5 分钟 | 异步照常，恢复后意图清空；同步返回 `UNAVAILABLE` 且没有下行 |
| Valkey 保持连接但不响应 | 单次调用不超过约 400 ms；同步调用与广播返回 `UNAVAILABLE`，异步返回 `STATE_CREATED` 的记录，恢复后重新投递 |
| 广播到两个节点，其中一个回 `ERROR` / `publish_failed`（另测 `EXPIRED` 与不回执）；两个节点都回 `WRITTEN` 而没有订阅者 | 前者 `responded_node_count` 为 1，`recipient_count` 只含另一个节点，指标为 `partial`；后者 `responded_node_count` 为 2，指标为 `complete` |
| 一个租户 `QUOTA_EXCEEDED` | 同批其他租户在 1 秒内完成；该租户的取消意图照常执行，释放配额后登记恢复 |
| 一个租户的 1000 台设备在线但不订阅，每台排满 100 条 | 该租户每秒触发的 `retry` 不超过 200 条；另一个租户的上线补发与过期时延不变；设备订阅后全部写出 |
| 阻塞 `finalize.command` 的全部循环 | `iot_command_overdue` 仍由 `cq-rebuild.command` 的 leader 更新并触发告警；该租约也无人持有时触发 `IotCommandStatsMissing` |
| script 替身每次耗时 1.5 秒，同一租户在一个副本上同时下发 4 条透传指令，另有一轮补发含透传指令 | 任一时刻只有 2 个在途调用，其余约 1 秒后按没有发出处理：同步返回 `UNAVAILABLE`，异步保持 CREATED 或登记 `retry`，之后写出；补发一轮不超过 10 秒；其他租户的编码不受影响 |
| `max_connection_age` 设为 5 秒，`timeout` 为 30 秒的同步调用跨过连接到期，设备不应答 | 约 30 秒后返回 TIMEOUT，而不是连接中断的 `UNAVAILABLE` |
| 同步调用，connector 不回执：设备不应答且 `timeout` 为 1 秒；设备立即应答 | 前者在 1.2 秒内返回 TIMEOUT，后者收到应答即返回，都不等待下发流程结束；迟到的 WRITTEN 只补记 `sent_at` |
| core 应答通知丢失 | 超时返回已记录的结果 |
| 多个租户的慢列表占满查询池 | 下发、应答处理与 `GetCommand` 的时延不变；排队的列表在慢查询超时后完成 |
| 第 9.4 节越权矩阵 | 全部被拒且没有副作用 |

## 18. 发布与回滚

- **迁移**：首次发布一次性建全部表；之后只做 expand / contract。
- **发布顺序**：
  1. device、product、scheduler、script、iam 登记 command 的公钥与调用方白名单。
  2. 部署 NATS、Valkey 的 `command` 用户。
  3. `command migrate`，然后 `command serve`。消费者先于北向流量就绪，没有指令时只是空转。
  4. iam 权限目录加入 command 权限码，apigw 登记后端，设置该后端的截止时间，并按第 15 节调整 SLI 口径。
- **滚动升级**：新旧副本可以同时运行，状态由 PG 条件更新裁决。新增状态、定时器种类或意图类型时，先发布能识别它的版本，再开始写入。
- **回滚**：回滚应用版本，不执行 down 迁移。回滚期间 QUEUED 指令与意图留在 PG，旧版本继续处理。
- **停用**：从 apigw 移除后端即停止接收新指令；保留服务运行到未终结指令数为 0。

## 19. 实现任务拆分

```mermaid
flowchart LR
  T2["T2 共享库<br/>T2-1、3、4、6、8、11、12、14"] --> C1["C1 骨架、迁移、配置"]
  C1 --> C2["C2 状态机、仓储与事件"]
  C2 --> C3["C3 异步下发与查询"]
  C2 --> C4["C4 应答、送达与同步调用"]
  C2 --> C5["C5 定时器意图与终结"]
  C3 --> C6["C6 离线队列与补发"]
  C5 --> C6
  C2 --> C7["C7 广播与脚本熔断入口"]
  C3 --> C8["C8 接入、部署与可观测"]
  C4 --> C8
  C6 --> C8
  C7 --> C8
  DEP["T2-17 授权基线<br/>scheduler S5"] --> C8
  C8 --> C9["C9 端到端与压测"]
  EXT["connector C10、processor PR-7、<br/>script S5、product P-N-10、<br/>SDK-4、SIM-6"] --> C9
```

| 任务 | 内容 | 文件归属 | 验收 |
|---|---|---|---|
| C1 | 模块与 `go.work`、archcheck 登记；`conf`；`server` 装配与桩；全部迁移、RLS、平台策略、分区；outbox relay | `cmd/`、`conf/`、`server/`、`internal/data/migrations/` | 空库迁移与重复执行成功；COMMENT 与 RLS 检查通过；`serve` 就绪并完成优雅退出 |
| C2 | 实体与转移表、`CommandRecord` 规则、条件更新仓储、`cmd` 事件与 `rt` 发布、`request_id` | `biz/{command,record,ports,errors}.go`、`data/{command_repo,request_repo,publisher}.go` | 转移表全覆盖；并发更新只有一个胜出；契约测试通过 |
| C3 | 设备授权与缓存、产品配置与校验、报文组装与数字 ID 分配、透传编码、下发流程、四个下发接口、Get / List / Cancel、审计 | `biz/{create,dispatch,query}.go`、`data/{device,product,script,session,downlink}.go`、`data/numeric_id*`、`service/command_service.go` | 结果表逐行与两次请求的合并；请求路径的返回；越权矩阵中指令相关各行；协议 §5 示例报文一致 |
| C4 | `command-reply`、`command-delivery`、数字 ID 换 mid、应答归一、同步等待与名额 | `biz/{reply,sync}.go`、两个消费者 | G5；迟到消息补记；通知丢失与 connector 不回执用例 |
| C5 | 意图仓储、登记者、scheduler 客户端与熔断、`command-timer` 的 `rrpc` 与 `expire`、终结循环、分区维护、平台任务审计 | `biz/{timer,finalize}.go`、`data/{intent_repo,scheduler}.go` | scheduler 故障、配额、`retry` 限速、非法条目用例；G1 的终结时限 |
| C6 | 队列 Lua、入队与淘汰、`command-status`、`resend` 与 `retry`、复核会话、代标记、重建与核对、运行统计 | `biz/{queue,rebuild,stats}.go`、`data/{queue*,marker}.go` | G2、G3；第 17 节中队列、重试、重建与运行统计的用例 |
| C7 | 广播接口与收尾；脚本熔断三个接口与第 6.9 节的应用规则 | `biz/{broadcast,circuit}.go`、对应 service 与 data | 越权矩阵中广播各行；第 17 节的广播回执用例；全部副本 10 秒内应用干预；重置后，该脚本版本的调用再次连续在途中断时，自动熔断仍能打开（script 替身在处理期间断开连接） |
| C8 | iam 目录、apigw 后端、按后端截止时间与 SLI 口径（第 15 节）、NATS 与 Valkey 用户、compose、Prometheus 抓取任务、Helm（含 NetworkPolicy 与各角色凭据）、指标、告警、看板、SLO、runbook；`iotctl outbox requeue` 支持 command | `deploy/**`、`test/helm`、`docs/ops/runbooks/{command,apigw}/`、`services/apigw/{conf,server}`、`services/iam/internal/data/catalog`、`pkg/httpx`、`apps/iotctl/internal/{outboxops,cli}` | `make up` 后 command 就绪、`make smoke` 通过；附录 C.4 的单测与规则测试通过，其中等待 30 秒的同步调用得到后端的结果，设备不应答不触发 apigw 的燃烧率告警；`iotctl outbox requeue --service command` 能预览并放回一条隔离记录；`promtool test rules`、`make lint-helm` 通过；Prometheus 中 command 目标为 up；`test/helm` 断言渲染出的 NetworkPolicy 与凭据覆盖 command 的全部调用方与依赖 |
| C9 | 第 17 节 e2e 与压测两行；压测使用 SIM-6 的压测环境，第 12 节回填实测值 | `test/e2e/command_test.go`、`test/load/command/**` | `make e2e` 中 command 的用例通过；G4、G8 |

C3、C4、C5、C7 可以并行；C6 依赖 C3 的下发流程与 C5 的意图仓储。C8 的 compose 服务 `depends_on` scheduler，因此在 scheduler 的 S5 之后；[device-sdk 设计](device-sdk.md)的 SIM-4、SIM-6 使用 C8 开放的北向接口，C9 在它们之后。各任务需要修改的共享配置与代码见附录 C。

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 每次下发写一条业务审计。应用主体持续 100 条/秒时，iam 每天增加约 860 万行，按 365 天保留难以承受 | 已决定：P2 全量审计。P5 按实测数据量复核，应用主体的下发是否改以指令记录与 `cmd_log`（含创建者）作为审计依据，改变时需要调整 SEC-120 | 仓库所有者（0123） |
| Q2 | outbox 已发布记录只保留 24 小时，短于 MQ-42 的 7 天 | 已决定：保留 24 小时，MQ-42 已登记例外。内容在指令表与 `cmd_log` 中各有一份；保留 7 天时峰值持续约 450 GB，日均 10% 时约 45 GB（第 12 节） | 仓库所有者（0123） |
| Q3 | `pkg/db.Partman` 只支持按月分区，持续高速下发的部署无法把保留期控制到 8 天左右 | P5 按压测数据决定是否增加按周或按日分区 | P5 |
| Q4 | apigw 对全部后端使用同一个 5 秒截止时间，无法承载最长 30 秒的同步调用 | 已决定：apigw 支持按后端设置截止时间，command 取 33 秒（最长等待 30 秒加 3 秒处理余量）；API-70 已注明同步指令按 30 秒上限设计，apigw 设计已写明按后端设置的方式，实现随 C8（附录 C.4） | 仓库所有者（0123） |
| Q5 | `params_json`、`output_json`、`content_json` 用 text，PG-17 要求 JSON 只用 jsonb | 已决定：使用 text 并限制字节数，PG-17 已登记例外（第 8.2 节）。使用 jsonb 时长度只能在应用层校验，且 PG 与 `cmd_log` 的内容在空白、键序与数值写法上不再逐字节一致 | 仓库所有者（0123） |
| Q6 | 指令创建之后、下发之前失败时返回 `UNAVAILABLE` 并保留 FAILED 记录，API-82 要求这类返回不留下部分提交的副作用 | 已决定：返回 `UNAVAILABLE` 并保留记录，API-82 已注明该记录只供排查、不会产生下行。返回 `FAILED_PRECONDITION` 类错误会要求调用方换新的幂等键重试 | 仓库所有者（0123） |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 主要意见 |
|---|---|---|---|
| 2026-12-22 | — | 待评审 | — |

## 附录 A 遗留事项

| 编号 | 事项 | 接口与约束 | 承接 |
|---|---|---|---|
| C-N-1 | 通用 Jobs 引擎 | 见 [Jobs 设计](p4-jobs.md)、[ADR-0061](../adr/0061-command-jobs-engine.md)。每台设备的执行由执行行的唯一约束保证不重复，不派生 `request_id`，`command` 表增加可空列 `job_id` | P4 |
| C-N-2 | 规则动作下发 | 第 9.7 节和 [0249](../0249-p3-actions.md) | P3 已接入 |
| C-N-3 | 网关子设备 | 会话条目 `gw` 非空时填写 `DownlinkMessage.gateway_id`；补发触发与归属校验不变。见[网关与子设备](p4-gateway.md)第 5.14 节，任务 GW-9 | P4 |
| C-N-4 | HTTP 长轮询 `PullPendingDownlinks` 与 LwM2M 唤醒 | 拉取按创建顺序占用并置 SENT；LwM2M 的 `resend.delay` 为 0，按协议判断 | P6 |
| C-N-5 | 设备删除后清理排队指令（device D-N-5） | 参与设备清理，向 device 核实后先取消未结束的任务执行，再把 CREATED、QUEUED 指令置 FAILED，见[清理与注销](p4-purge.md)第 7.1 节、[Jobs 设计](p4-jobs.md)第 5.15 节。P2 期间这些指令因没有会话而保持排队，到有效期过期 | P4 |
| C-N-6 | 租户注销 | 删除全部业务表中该租户的行与 `iot:cq:<tenant32>:*`，见[清理与注销](p4-purge.md)第 7.3 节，任务相关的四张表见 [Jobs 设计](p4-jobs.md)第 5.15 节 | P4 |
| C-N-7 | 租户级排队指令配额 | 与平台配额一起设计 | P4，见[配额与计量](p4-quota.md)第 6.4 节 |
| C-N-8 | 超过 PG 保留期的指令历史列表 | data-api 按设备分页查询 `cmd_log` | data，随状态分析 |

## 附录 B 共享契约要求的对应位置

| 共享契约 §17.1 的要求 | 本文位置 |
|---|---|
| 指令表与状态机 | 第 7、8.2 节 |
| 离线队列的键布局与数字 ID 映射 | D11、第 8.2、8.3 节 |
| 补发、重试、结果未知与去重窗口 | 第 5.5、5.6、6.2 节 |
| 属性设置后写者生效 | D3、第 5.5 节 |
| 同步等待与超时 | 第 6.3 节 |
| 广播的授权、审计与越权用例 | 第 6.6、9.3、9.4 节 |
| 透传编码、脚本熔断入口 | 第 5.2、5.5、6.9、9.2、9.3 节 |
| 服务间 `request_id` | D8、第 9.6 节 |
| 定时器意图与登记者 | 第 5.6、6.5、8.2 节 |
| `command-status` 降级与复核会话 | 第 6.1、6.2 节 |
| 队列丢失检测与重建 | 第 6.7 节 |
| 终结扫描 | 第 6.5 节 |
| 指令读取权限码 | 第 9.2 节 |
| 错误原因命名 | 第 9.5 节 |
| `CommandRecord` 契约测试 | 第 10.1、17 节 |
| `iot_scriptclient_*` 指标与告警 | 第 15 节 |

## 附录 C 随实现任务登记的共享配置与代码

以下内容与代码一起提交，按第 19 节的任务排列。规范、总体设计、设备协议、iam 与 apigw 等设计中的对应规定已写入各自文档，不在此重复。

### C.1 C1 模块、许可证与调用方登记

- `go.work` 增加 `./services/command`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。
- `docs/security/third-party-licenses.md`：`github.com/sony/gobreaker/v2` v2.4.0，MIT，与 processor、script-runner 使用同一版本。三个服务中先合入的新增该行，其余只补使用方。
- `Makefile` 的 `COMPOSE_KEY_IDS` 增加 `commanddev1`（与 [scheduler 设计](scheduler.md)的 S1、[script 设计](script.md)的 S1 为同一处，先开工的一方增加）。
- `configs/iam.yaml`、`configs/device.yaml`、`configs/product.yaml`、`configs/scheduler.yaml`、`configs/script.yaml` 的 `principal_token.keys` 增加：

  ```yaml
      commanddev1:
        service: command
        principal_types: [service]
  ```

  去掉 device、product 配置中「command 的 kid 随其接入登记」与「command 有本地密钥对后在此登记」的注释。compose 中这五个服务同时注入对应公钥：环境变量 `IOT_<服务>_PRINCIPAL_TOKEN__KEYS__COMMANDDEV1__PUBLIC_KEY_FILE`，secret `principal_commanddev1_pub`。product 一侧同时修改 `services/product/conf/conf_test.go` 的公钥清单与数量断言、`docs/ops/local-environment.md` 的凭据表（[product 设计](product.md)第 19.2 节）。
- `internal.callers`：

  | 被调方 | command 的取值 | 说明 |
  |---|---|---|
  | iam | `iam:rolePermission:resolve` | 在 `services/iam/conf/conf.go` 的默认值中新增 |
  | device | `device:deviceTarget:resolve` | 默认值已包含，不需要修改 |
  | product | `product:productConfig:resolve`、`product:thingModel:resolve` | 默认值已包含，不需要修改 |
  | scheduler | `scheduler:timer:schedule`、`scheduler:timer:cancel` | 写入 `configs/scheduler.yaml` |
  | script | `script:rawData:encode` | 写入 `configs/script.yaml` |

- 20 个错误原因的英文消息模板在装配时注册（ERR-41）。

### C.2 C6 hash slot 标签表

`pkg/cache` 增加每个 hash slot 的固定短标签。command 的代标记 `iot:cq:gen:{<slottag>}` 与 connector 的 `iot:sess:gen:{<slottag>}` 共用它，由 C6 与 [connector 设计](connector.md)的 C2 中先开工的一方实现，避免两个服务各算一份：

```go
// SlotCount 是 Valkey Cluster 的 hash slot 数。
const SlotCount = 16384

// SlotTag 返回满足 CRC16(tag) mod SlotCount = slot 的最短标签，结果固定，可作为键的 hash tag。
func SlotTag(slot int) string
```

验收：16384 个标签互不相同，每个标签的 CRC16 对 16384 取余等于它的 slot；标签长度不超过 4 字节；结果与版本无关，以固定样例校验，写入后不可更换。

### C.3 C8 iam 权限目录

`services/iam/internal/data/catalog/`，按 iam 设计第 9.5 节，单独小提交：

- `role_templates.yaml`：递增 `catalog_version`，在 `templateDigests` 登记新摘要。
  - `tenant_admin` 增加 `command:command:*`、`command:property:*`、`command:service:*`、`command:message:*`、`command:broadcast:*`。逐资源列举：`command:*:*` 会匹配平台专用的 `command:scriptCircuit:*`。
  - `tenant_viewer` 增加 `command:command:read`。不加 `command:broadcast:read`：广播只对数据范围为全部数据的主体开放，该模板的范围是本部门及下级，加入后页面始终报错。
- `menus.yaml`：
  - 「设备管理 `device`」目录增加指令记录页签（`command:command:read`，位于设备详情内；没有设备条件的全局列表只对数据范围为全部数据的主体可用），其下的操作为设置属性（`command:property:set`）、读取属性（`command:property:fetch`）、调用服务（`command:service:invoke`）、发送自定义报文（`command:message:send`）、取消（`command:command:cancel`）；增加广播页面（`command:broadcast:read`），其下的操作为发起广播（`command:broadcast:create`）。
  - 「平台管理 `platform`」目录增加下行脚本熔断页签（`command:scriptCircuit:read`，位于产品详情内，须先代入目标租户），其下的操作为打开（`command:scriptCircuit:open`）与重置（`command:scriptCircuit:reset`）。processor 的上行脚本熔断页签放在同一处。
- `catalog_test.go`：`catalogPackages` 追加 `iot.command.v1`，并空导入其生成代码；「任何普通租户模板都不匹配平台专用权限码」的单测覆盖 `command:scriptCircuit:*`。
- 缺少这些权限的自定义管理角色不能再分配 `tenant_admin`、`tenant_viewer`，写入发布说明。
- 节点的编码、路径与排序，以及需要同时修改的测试夹具，见 [iam 设计](iam.md)附录 B.3、B.4。

### C.4 C8 apigw

以下各项在 command 北向开放之前完成。apigw 设计已写明对应的行为。

**后端登记**：`services/apigw/server/backends.go` 增加下列一项，共 13 条路由，响应不含机密字段，都可以回放。

```go
{
    Name:     "command",
    Audience: audienceInternal,
    Services: []service.ServiceSpec{
        {FullName: "iot.command.v1.CommandService", Register: commandv1.RegisterCommandServiceHandler},
        {FullName: "iot.command.v1.BroadcastService", Register: commandv1.RegisterBroadcastServiceHandler},
        {FullName: "iot.command.v1.CommandScriptCircuitService", Register: commandv1.RegisterCommandScriptCircuitServiceHandler},
    },
}
```

**按后端的截止时间**：不完成时，超时超过约 4 秒的同步调用，包括默认的 5 秒，都会被 command 直接拒绝。

- HTTP 链的 `service.Deadline` 删除 `Grpc-Timeout`，设置全部后端中最长的截止时间；`httpx` 路由回填之后增加中间件 `service.BackendDeadline`（`runtime.WithMiddlewares`），按路由表查到后端，把截止时间收紧为该后端的取值，幂等占位的租期随之计算。
- `services/apigw/conf` 增加 `backends.<名>.request_timeout`（duration，默认同 `gateway.request_timeout`，1s～35s）；退出时限写在 `DefaultConfig`：`http.shutdown_timeout` 36s、`app.shutdown.timeout` 40s；校验 `http.write_timeout` 大于全部后端截止时间的最大值，且该最大值 < `http.shutdown_timeout` < `app.shutdown.timeout`。
- `configs/apigw.yaml`：`backends.command.target: dns:///command:9000`、`backends.command.request_timeout: 33s`，删除其中的 `app.shutdown.timeout`，不覆盖上述默认值。compose 的 apigw 设置 `stop_grace_period: 50s`，否则 Docker 在 10 秒后强制结束，中断同步等待的请求。
- 单测：慢后端在 33 秒内返回不超时，其他后端仍在 5 秒返回 `TIMEOUT`；幂等租期大于该后端的截止时间。

**SLI 排除同步等待设备的两条路由**：`:fetchProperties` 与 `:invokeService` 最长等待设备 30 秒。不排除时，设备应答超过 1 秒即计为慢请求，不应答即计为 5xx，少量这样的设备就会触发 apigw 的两条燃烧率告警。

- 可用性：`deploy/observability/slo/apigw.yaml` 的 `error_query`，以及 `apigw.rules.yaml` 中 7 条 `service:apigw_api_errors:ratio_rate*` 的分子改为以下表达式，窗口各自不变，分母不变。两条路由的其他 5xx 照常计入。

  ```promql
  sum(
    rate(iot_http_requests_total{service="apigw", server="api", code=~"5.."}[5m])
    unless
    rate(iot_http_requests_total{service="apigw", server="api", code="504", route=~".+:(fetchProperties|invokeService)"}[5m])
  )
  ```

- 延迟：耗时直方图的 `route` 固定为 `*`，查询时无法剔除，因此不记录这两条路由，记录规则不变。`pkg/httpx` 增加以下选项，`services/apigw/server/http.go` 以两条路由的模板（`/api/v1/{device=devices/*}:fetchProperties`、`/api/v1/{device=devices/*}:invokeService`）启用：

  ```go
  // WithDurationSkipRoutes 指定不计入 iot_http_request_duration_seconds 的路由模板，用于耗时由外部设备决定的路由；
  // iot_http_requests_total 照常计数。
  func WithDurationSkipRoutes(routes ...string) MetricsOption
  ```

- `http.go` 中 `northboundBuckets` 的注释改为：「除 command 外的后端截止时间为 5 秒（G10），command 同步等待设备的两条路由不计入本直方图，因此不设 10s / 30s 两个桶」。
- runbook `iot-apigw-availability-budget-burn.md`、`iot-apigw-latency-budget-burn.md` 的指标口径同步；前者 504 一行的原因改为「后端处理超过其截止时间（默认 5s）；command 两条同步路由的 504 由设备不应答造成，不计入」。
- 规则与代码排除的路由必须相同：`services/apigw/server` 的单测取出规则与 SLO 规格中排除 504 的 `route` 正则，对完整路由表逐条匹配，命中的集合恰好等于传给 `WithDurationSkipRoutes` 的模板（apigw 设计附录 B.4）。
- 规则单测：只有这两条路由返回 504 时可用性告警不触发，返回 503 时照常触发。`server_integration_test.go`：对这两条路由的请求只增加 `iot_http_requests_total`，不增加耗时直方图。

### C.5 C8 本机环境文档与凭据

`docs/ops/local-environment.md`，`deploy/compose/.env.example` 同步变量：

- 第 5 节端口表增加一行，端口为建议值，与其他 P2 服务的取值不重复：

  | 服务 | 宿主端口（默认） | 变量 | 容器端口 | 绑定 | 用途 |
  |---|---|---|---|---|---|
  | command | 19013 / 19113 | `IOT_COMMAND_GRPC_PORT` / `IOT_COMMAND_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | gRPC（北向经 apigw）/ 管理端口（`/metrics`、`/readyz`）；没有业务 HTTP 端口 |

- 第 6 节增加 command 的凭据小节：

  | 用途 | 来源 |
  |---|---|
  | PostgreSQL | `command_app`、`command_platform`、`command_migrator` 三个账号，口令与其他服务共用现有变量 |
  | NATS 用户 `command` | `IOT_NATS_COMMAND_PASSWORD`（T2-17 提供） |
  | Valkey 用户 `command` | `IOT_VALKEY_COMMAND_PASSWORD`（已有） |
  | 出站签名 | `commanddev1` 私钥（`make env`） |
  | 入站验签 | `apigwdev1` 公钥（`make env`） |
  | 分页游标密钥 | `IOT_COMMAND_PAGINATION_KEY` |

- 第 6.2 节 `command` 行的说明：「读写 `iot:cq:*`（离线队列、数字 ID 计数、代标记）、`iot:rl:command:*`（广播频率）；只读 `iot:sess:*`、`iot:node:*`」。
- 故障排查表增加：「同步调用返回 `field.timeout` 错误」对应 apigw 的 `backends.command.request_timeout` 小于请求的超时加处理余量。

### C.6 C8 compose、中间件授权与 Makefile

- compose：一次性服务 `command-migrate` 与服务 `command`；`read_only`、`cap_drop: [ALL]`、`no-new-privileges`，`mem_limit: 512m`，`GOMEMLIMIT=400MiB`，`stop_grace_period: 50s`；`depends_on` postgres、nats、valkey、iam、product、device、scheduler。压测时 2 个副本。
- NATS：`COMMAND_PERMISSIONS` 按共享契约 §11.1 展开分区；`command` 用户改用独立口令。
- Valkey：`deploy/valkey/start.sh` 的 `command` 用户增加 `~iot:rl:command:*`（现有只有 `iot:cq:*` 与两个只读前缀）。
- `Makefile`：`DEMO_IMAGES` 增加 `command`；`COMPOSE_SECRET_VARS` 增加 `nats_command_password=IOT_NATS_COMMAND_PASSWORD`、`valkey_command_password=IOT_VALKEY_COMMAND_PASSWORD`、`command_pagination_key=IOT_COMMAND_PAGINATION_KEY`；`IOT_E2E_HTTP_CHECKS` 增加 `command=http://$$h:$${IOT_COMMAND_ADMIN_PORT}/readyz`。
- Ingress：`/api/` 的上游读超时不小于 40 秒。

### C.7 C8 Prometheus 与 Alertmanager

`deploy/observability/prometheus/prometheus.yaml` 增加抓取任务，否则没有任何 command 指标，`IotCommandStatsMissing` 会一直触发：

```yaml
  - job_name: command
    scrape_protocols: [OpenMetricsText1.0.0, OpenMetricsText0.0.1, PrometheusText0.0.4]
    dns_sd_configs:
      - names: [command]
        type: A
        port: 9090
        refresh_interval: 15s
    relabel_configs:
      - source_labels: [__meta_dns_name]
        target_label: service
```

- 同批提交 `command.rules.yaml` 及规则测试、`deploy/observability/slo/command.yaml` 与看板 `iot-command.json`。
- Alertmanager `inhibit_rules`：`IotSchedulerDispatchStalled` 抑制 `IotCommandResendDegraded` 与 `IotCommandRetryBacklog`。

### C.8 C8 Helm

`deploy/helm/starling` 的服务清单、调用关系与凭据字段都按服务名写在模板中，逐处增加 command。script-runner 按池展开与 [script 设计](script.md)的 S5 为同一处修改，由先开工的一方完成。

| 文件 | 修改 |
|---|---|
| `templates/services.yaml`、`migrate.yaml`、`external-secrets.yaml` | 服务清单增加 `command`；端口只有 gRPC 与管理端口。`services.yaml` 对 command 不生成 HPA，改为 KEDA `ScaledObject`：`minReplicaCount` 2、`maxReplicaCount` 4，触发器为 `command-reply`、`command-status` 与 `command-timer` 的积压。PDB、ServiceMonitor、60 秒的终止宽限期与迁移 Job 沿用模板 |
| `templates/network.yaml` | `$calls`：`apigw` 的列表增加 `command`；增加 `"command" (list "iam" "device" "product" "scheduler" "script")`，其中 `script` 展开为各池的名称。`$deps` 增加 `"command" (list "pool" "postgres" "valkey")`：serve 进程的分区维护以 `command_migrator` 直连主库，因此与 iam 一样需要 `postgres` |
| `templates/_helpers.tpl`（`starling.fields`） | serve 角色：`APP__DEV_SECRET_SHA256`、`NATS__PASSWORD`、`CACHE__PASSWORD`、`DB__PASSWORD`、`DB_PLATFORM__PASSWORD`、`MIGRATE__PASSWORD`、`PAGINATION__KEY`、`SERVICE_TOKEN__KEYS__<command kid>__PRIVATE_KEY`、`PRINCIPAL_TOKEN__KEYS__<apigw kid>__PUBLIC_KEY`；没有 `KMS__TRANSIT__TOKEN`。migrate 角色沿用现有字段。`$issuers`：增加 `"command" (list "apigw")`，`iam`、`device`、`product`、`scheduler`、`script` 的列表增加 `command` |
| `values.yaml`、`values.schema.json` | `keyIDs.command`（与 scheduler 的 S5 共用，先开工的一方增加）；`image.digests.command` |
| `README.md`、`test/helm` | 工作负载表与服务、迁移作业数量；「运行期的迁移口令只对 iam 同步」改为「只对 iam 与 command 同步」；测试中的服务清单与配置样例，断言 NetworkPolicy 覆盖 `apigw → command` 与上述全部出站，凭据字段与本表一致 |

### C.9 C8 iotctl：放回隔离的 outbox 记录

`IotCommandOutboxQuarantined` 的处置依赖 `iotctl outbox requeue --service command`，该命令目前只接受四个 P1 服务。scheduler、data 同样使用 outbox，以下各处由先开工的一方一次加入全部 P2 服务，或逐个追加：

- `apps/iotctl/internal/outboxops/config.go`：`Request.validate` 的服务名加入 `command`，错误文案同步；`config_test.go` 的服务列表同步。数据库名、账号与权限的复核规则（`iot_<服务>`、`<服务>_app`）不变。
- `apps/iotctl/internal/cli/outbox.go`：`--service` 参数说明加入 `command`。
- `docs/ops/iotctl.md` 第 14.1 节第一条「每次只选 `iam`、`product`、`device` 或 `pki` 中的一个服务」加入 `command`。
- runbook `docs/ops/runbooks/command/iot-command-outbox-quarantined.md` 按 pki 的同名 runbook 编写。
