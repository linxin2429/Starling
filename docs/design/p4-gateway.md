# P4 网关与子设备设计

| 项目 | 内容 |
|---|---|
| 范围 | `services/connector`、`services/device`、`services/processor`（子设备身份与登录核实）、`services/command`、`services/alarm`，共享库 `pkg/session`、`pkg/downlink`、`pkg/deviceclient`，`sdk/device-go`、`apps/simulator` |
| 负责人 / 评审人 | 接入组 / 架构组 |
| 状态与日期 | 设计已确定，2026-12-28，实施阶段 P4。同刻归属请求的判定来自 [0300](../0300-tla-findings.md)，由 [0382](../0382-adr-review.md) 确认，GW-4 待实施 |
| 代码基线 | `main` 的 `62fcc7b9`。批次 1 交付见[GW-1](../0272-p4-gateway-contracts.md)，服务实现与部署见后续任务 |
| 决策 | [ADR-0055](../adr/0055-gateway-topology-and-sub-sessions.md)，设备请求走事件见 [ADR-0056](../adr/0056-device-request-events.md) |
| 上游 | [共享契约](p4-contracts.md)、[设备接入协议](../protocol/device-protocol-v1.md) §3.4、§5.7、§9，[P2 数据面契约](data-plane.md) §5.12、§7.2、§7.3 |
| 改动记录 | [0265](../0265-p4-detailed-design.md) |

## 1. 背景

车间、楼宇里的仪表大多走 Modbus、BACnet 或无线短距协议，自己不能连 MQTT。一台网关把几十到上千台仪表接进平台，仪表在平台上仍是独立的设备：有自己的物模型、告警、影子和指令。

当前代码只做了一半。协议 §9 已经写明网关的全部报文，`protocol/topic` 有完整的代理 ACL，processor 能把 `SUB_LOGIN`、`SUB_LOGOUT` 变成上下线状态。但 connector 对 `combine/*` 一律回 501，对带 `gateway_id` 的下行一律回 `NO_SESSION`，device 没有归属数据，alarm 只支持手工填写父子设备。

本文补齐这条链路，并定义 device 向设备发通知的公共机制。影子推送使用同一套机制，见[设备数据与文件](p4-device-ops.md)。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 协议 §9 全部可用 | 每条规则至少一个 e2e 或集成用例，错误码逐一核对 |
| G2 | 单网关 1500 台子设备 | 已挂载的 1500 台冷登录 ≤ 10 s（单节点空闲时）。稳态 500 条/秒上行，PUBACK P99 不高于直连设备门槛 |
| G3 | 网关断线不误报 | 网关在子设备产品的离线防抖期内重连并完成登录，不产出子设备 `OFFLINE`。`kill -9` 节点后同样成立 |
| G4 | 吊销只影响目标 | 禁用、重置密钥、删除、解除归属一台子设备，网关与其他子设备保持在线。漏收广播的 connector 副本拒绝旧上下文登录 |
| G5 | 数量上限精确 | 并发挂载时已挂载数从不超过 `sub_devices_per_gateway` |
| G6 | 网关离线只告一次警 | 启用自动父子抑制后，网关离线期间子设备离线告警记录为「父告警抑制」，不发通知 |
| G7 | 断网数据不丢 | SDK 断网 24 小时并重启进程后，按时间顺序补传，逐点核对无缺失 |

## 3. 非目标

- 不支持网关下再挂网关。子设备产品的节点类型必须是「子设备」，因此不存在多级和成环。
- 不在平台之间搬迁子设备会话。网关换节点后重新登录，登录需要设备签名，平台不能代替。
- `history/post`、`pack/post` 的拆分、多身份处理计划归[数据面](p4-dataplane.md)。本文只规定子设备身份与登录状态怎样核实。
- 动态注册的资格、限速与密钥生成规则归[设备凭据](p4-credentials.md)。本文只写 `sub/register` 的归属建立与应答。
- 套餐数值归[配额与计量](p4-quota.md)。
- 规则引擎不增加「某网关的子设备」选择器。没有任何已确认的功能需要它，规则可用产品、分组、标签选择子设备。
- 不提供网关下线时自动解除归属，也不自动删除子设备。

## 4. 架构

下图标出各服务持有的事实。实线为同步调用或主数据流，虚线为异步事件。

```mermaid
flowchart LR
  GWD["网关<br/>SDK Gateway"]
  subgraph conn["connector"]
    LINK["网关连接<br/>及其子设备会话"]
    COMB["combine 处理"]
    DOWN["下行投递"]
    REAP["回收者"]
  end
  subgraph dev["device"]
    TOPO["归属用例<br/>topo 与 sub/register"]
    CTX["认证上下文<br/>与内部查询"]
    NOTI["通知派发器"]
    PG[("iot_device<br/>device.gateway_id<br/>device_notice")]
  end
  PROC["processor"]
  CMD["command"]
  ALM["alarm"]
  VK[("Valkey<br/>iot:sess")]
  UP[["UPLINK"]]
  EVT[["EVENTS req.topo"]]
  DOM[["DOMAIN"]]
  GWD -->|"MQTT"| LINK
  LINK --> COMB
  COMB -->|"ResolveDeviceAuthContext"| CTX
  COMB -->|"登记、释放"| VK
  LINK -->|"SUB_LOGIN、SUB_LOGOUT、PUBLISH"| UP
  UP --> PROC
  PROC -->|"BatchResolveSubDevices"| CTX
  PROC --> EVT
  EVT --> TOPO
  TOPO --> PG
  CTX --> PG
  NOTI --> PG
  NOTI -->|"iot.down.{node}"| DOWN
  CMD -->|"iot.down.{node}"| DOWN
  DOWN --> LINK
  TOPO -.->|"changed、access_revoked"| DOM
  DOM -.-> LINK
  REAP --> VK
  ALM -->|"BatchGetDeviceGateways"| CTX
```

### 4.1 关键决定

| 决定 | 理由 |
|---|---|
| 归属存在子设备行的 `gateway_id`，不建关系表 | 一台子设备最多属于一个网关，由列结构直接保证。登录本来就要读子设备行，归属随认证上下文返回，不增加调用 |
| 归属变化提升子设备的 `revision`，沿用 ADR-0035 的广播、水位与踢线 | 广播丢失时水位仍能拒绝旧上下文，不需要第二套吊销 |
| 子设备会话使用同一张注册表、同一组脚本，只多传网关 ID 与网关连接 | command、processor、对账、回收者和吊销全部复用，条目格式与 `pkg/session` 已兼容 |
| connector 内把子设备会话做成挂在网关连接下的一个会话对象，而不是另写一套状态机 | 接管、撤销、复核、事件次序都已按「一个设备一个会话」实现并测过 |
| 同一网关重新登录时，旧会话的结束原因记 `gateway_offline` | 这个原因带防抖。记 `session_taken_over` 会立即判离线，网关每次换节点都产生一轮离线告警 |
| 签名有效的 `topo/add` 可以把子设备从旧网关移走，平台 API 和 `sub/register` 不能 | 网关损坏换新机时无需人工解除。平台 API 没有子设备签名，先解除再挂载可避免误操作切断现场设备 |
| 通知写入 `device_notice` 表后由派发器发送，不经 DOMAIN 发给自己 | 通知要与归属变更同事务写入，又要按过期时间丢弃。自己订阅自己的事件会多一条 durable，且无法合并影子推送 |

## 5. 关键流程

### 5.1 挂载与改挂

**同刻冲突以先提交的为准。** 两个网关的请求来自不同连接和分区，接收时刻精确到微秒后仍相同时，没有可以还原先后的序号。同一网关收到 409 后换新的 `id` 重试即可收敛，因此不为它引入流序号。评审依据见 [0382](../0382-adr-review.md)。

`thing/topo/add`、`delete`、`get` 与 `thing/sub/register` 由 processor 转成 `req.topo` 事件（[契约 §3](p4-contracts.md)），device 的 `device-request` 消费并应答。

```mermaid
sequenceDiagram
  autonumber
  participant G as 新网关
  participant P as processor
  participant D as device
  participant O as outbox 与 DOMAIN
  participant C as connector
  participant H as 旧网关
  G->>P: topo/add（子设备签名）
  P->>D: req.topo
  D->>D: 事务外取产品配置，核对节点类型与租户，验签
  D->>D: 事务内按 id 升序锁网关与子设备行，计数并复核
  D->>D: 写 gateway_id 与两个时刻、revision 加 1，写 outbox 与旧网关通知
  D-->>G: topo/add_reply 200
  O->>C: access_revoked（topo_removed）
  C->>C: 写水位，踢掉旧网关上的子设备会话
  D->>H: topo/change（delete）
  G->>C: combine/login
  C-->>G: 200
```

`topo/add` 的处理步骤：

1. 事件带 `simulated=true` 时直接确认。网关设备不存在、已删除或已禁用时只确认，不变更、不应答，它的连接正在被断开。发布者的产品节点类型不是「网关」时回 403，因为 connector 的 ACL 允许任何设备在自己的 Topic 上发布 `topo/*` 与 `sub/register`。
2. 按网关限速：`iot:rl:device:topo:<tenant32>:{<gateway32>}`，5 次/秒、突发 40，超限回 429。只判定首次投递且接入未超过 30 s 的消息，与同一消费者的其他请求相同。突发 40 足够一台 1500 台的网关连续提交 30 批。Valkey 不可用时改用进程内限流，参数相同。
3. 校验 `params`：1～50 个签名对象，字段齐全，`clientId = {productKey}.{deviceName}`，`(productKey, deviceName)` 不重复。不合法回 460，超过 50 个回 413。
4. 事务外经产品缓存取发布者与每个子设备产品的配置。产品不存在、属于其他租户、节点类型不是「子设备」都回 6206，不区分原因，避免探测其他租户的产品。产品服务不可用时返回错误，消息重投。
5. 事务外读取子设备行，解密密钥并验签，记下 `credential_revision`。`et` 与事件的 `receive_time` 比较，积压和重投不改变结论。解密可能访问 KMS，不能在持有行锁时进行。
6. 开启租户事务，按第 5.3 节的次序加锁。密钥在此期间已重置则放弃本次处理并重投。
7. 逐台判定，全部通过才写入：

| 次序 | 条件 | 结果码 |
|---|---|---|
| 1 | 设备不存在或已删除 | 6200 |
| 2 | 签名错误，`et` 早于 `receive_time` 或超过产品允许的最长有效期 | 6201 |
| 3 | 已属于本网关 | 200，归属不变，只记录本次请求的时刻 |
| 4 | 已有 `topology_request_at`，本次事件的 `receive_time` 不晚于它 | 409，不修改 |
| 5 | 新增后本网关的已挂载数超过限额 | 6205 |
| 6 | 未挂载或属于其他网关 | 写入本网关 |

任何一台失败，整条不写入，顶层 `code` 取请求次序中第一个失败项的码，`data` 只列失败项 `[{"productKey","deviceName","code"}]`。禁用的子设备可以挂载，仍不能登录。

**请求的先后**由子设备行的两个时刻决定。`topology_request_at` 是最近一次已处理的归属请求的接收时刻，只用于比较先后，只增不减。`gateway_changed_at` 是归属最近一次变化的时刻，挂载期间就是挂载时间。设备请求取事件的 `receive_time`，平台挂载、解除与删除网关取 device 的当前时间。

比较和存储均先统一为 UTC，截断至 PostgreSQL 的微秒精度。设备请求同刻时无法还原跨节点的到达次序，以子设备行锁内首个成功提交为准。后处理的同刻请求按当前归属判定，目标已经满足时回 200，仍需改变归属时回 409。新的接收时刻已生效后，旧请求重投也要复读当前归属，不能照搬上次的 200。平台操作在持锁时执行，写入水位取原值与操作时刻的较大值。

| 处理结果 | `topology_request_at` | `gateway_changed_at` | `revision`、事件、通知、审计 |
|---|---|---|---|
| 归属改变 | 更新 | 更新 | `revision` 加 1，事件与通知见下表，写审计 |
| 200，归属没有改变 | 更新 | 不变 | 都没有 |
| 整条失败 | 不变 | 不变 | 都没有 |

没有改变归属的请求也要记录时刻，否则网关收到 200 之后，更早的反向请求晚到时仍会生效。以下三种情况中，`m1` 都回 409，归属与网关最后收到的 200 一致：

- `add(m1)` 已执行但确认丢失，网关随后执行 `delete(m2)`，`m1` 再次投递。
- 子设备未挂载，`add(m1)` 因依赖故障等待重投，网关改发 `delete(m2)` 并得到 200。
- 子设备已挂载，网关先发 `delete(m1)` 再发 `add(m2)`，`m2` 先处理完。

节点时钟偏差可能使刚被平台解除的子设备在几十毫秒内得到 409，网关重试即可。

第 1～3 步同样适用于 `topo/delete` 与 `topo/get`，前者的成员只有身份、没有签名，后者不校验成员。`topo/delete` 逐台判定：

| 子设备的情况 | 结果 |
|---|---|
| 不存在或已删除 | 视为已解除，200，不写入 |
| 未挂载，或属于其他网关 | 视为已解除，200，只更新 `topology_request_at` |
| 属于本网关，`receive_time` 不晚于已有的 `topology_request_at` | 409，整条不写入 |
| 属于本网关 | 解除，200 |

`topo/get` 返回按 `id` 升序的全部子设备，1500 台、最长标识时约 198 KB，低于 256 KB 报文上限。网关在 CONNECT 中声明更小的 Maximum Packet Size 时，超出的应答会被丢弃并计数。

归属改变时，每台子设备产生的事件：

| 变化 | `device.changed` | `device.access_revoked` | 通知 |
|---|---|---|---|
| 首次挂载 | `CHANGE_TOPOLOGY` | 无，没有旧会话 | 平台操作时向网关发 `topo/change(add)` |
| 改挂 | `CHANGE_TOPOLOGY` | `REASON_TOPO_REMOVED` | 向旧网关发 `topo/change(delete)` |
| 解除 | `CHANGE_TOPOLOGY` | `REASON_TOPO_REMOVED` | 平台操作时向网关发 `topo/change(delete)` |

网关自己发起的请求只收应答，不再收内容相同的 `topo/change`。

### 5.2 子设备动态注册

**同刻代注册至多更换一次密钥。** 同一网关先后发出不同 `id` 的 R1、R2，平台分配不同的 `mid`，记录的接收时间相同。若 R2 先提交，R1 在此后才准备，即使旧规则复核了修订号，仍能再次更换密钥，导致网关按 R2 应答保存的密钥失效。第 5 步只允许该时刻换一次密钥，其余请求回 409 后重试，不推断哪个请求先发出。

`sub/register` 每批 1～50 台，整批成功或整批失败。模拟消息、发布者节点类型、网关限速与格式检查和 `topo/add` 第 1～3 步相同，两者共用限速名额。产品资格（同租户、节点类型、动态注册开关，不满足回 6600）、产品限速（6602）和密钥生成使用[设备凭据](p4-credentials.md)第 5.7 节的 `PrepareRegistration`、`RegisterInTx` 与 `LoadPendingSecrets`，本节规定其余部分：

1. 处理时刻晚于 `receive_time` 30 秒的消息只确认，不注册、不应答，积压与死信重放都按此处理。超过 30 秒后应答已经送不到网关，继续注册只会生成没有人知道的密钥，并使平台刚生成、重置或已经下发的密钥失效。网关没有收到应答时用新的 `id` 重新注册。
2. 重投的消息先查 inbox，已处理的转到第 9 步，不再扣减限速。其余在开启事务前调用 `PrepareRegistration`，取得产品配置、限额与会话，生成并封装密钥，记下已存在设备的 `revision`。
3. 开启租户事务，先写 `mq_inbox(consumer='device-request', mid)`。首次插入成功才执行注册与挂载。
4. 按第 5.3 节加锁：各产品的排队锁与状态行按 `product_id` 升序，然后网关行与已存在的设备行合并按 `id` 升序。加锁由本用例完成，`RegisterInTx` 使用已锁定的行，不再另取更强的行锁。取得行锁后再核对一次第 1 步的时刻，已超过时回滚并确认。
5. 设备已挂在其他网关时回 6202，不改挂。请求中没有子设备签名，不能证明网关持有该设备。在锁内以第 5.1 节的精度比较已有时刻。`receive_time` 早于 `topology_request_at`，或等于它且仍需挂载时回 409。新注册还必须严格晚于 `registered_at`，即使设备仍属于本网关。任一冲突回 409，整批回滚，丢弃预生成的密钥。原消息重投命中 inbox 按第 9 步处理。
6. 调用 `RegisterInTx`。它返回「需要重做」时回滚整个事务，从第 2 步重新开始，最多 3 次，仍不成功则返回错误，消息重投。
7. 按第 5.1 节的计数规则挂载到本网关，超限回 6205，整个事务回滚，不留下没有归属的设备。两个时刻按第 5.1 节写入，设备原来就属于本网关时只更新 `topology_request_at`。
8. 提交后应答 `data`，包含每台的 `deviceSecret`。
9. 重投命中 inbox 时调用 `LoadPendingSecrets`，读取仍属于本网关、尚未激活的设备的当前密钥并再次应答，不重新生成。任何一台不满足时不返回密钥：已激活回 6601，已删除或归属已变回 409。
10. 注册成功后旧密钥失效。SDK 只处理最后一次请求的应答，成功时保存密钥，收到 409 时用新的 `id` 重新注册，忽略旧请求迟到的成功或失败应答。注册更换密钥不写 `thing/credential_reset` 通知。

`deviceSecret` 不写日志、追踪与 `msg_log`。应答经 `pkg/downlink.Reply` 走 core NATS，不落盘。

### 5.3 加锁次序与数量上限

全部写事务沿用 device 现有次序：产品排队锁与产品状态行（多个产品按 `product_id` 升序）→ 设备行按 `id` 升序 → 插入新设备 → 分组行 → 成员行与连接状态行 → 影子行、配置行、文件行 → `device_product_usage` → 租户用量行 → 注册来源与异常窗口行 → 通知行（影子行按 `device_id` 升序合并，其余只新增）→ 规则范围时钟行。

网关与子设备同属设备行，**合并后按 `id` 升序加锁**，不分先后两组。各事务对设备行的加锁方式：

| 事务 | 设备行的锁 |
|---|---|
| 挂载、改挂、`sub/register` | 新网关与子设备合并，一条 `SELECT … ORDER BY id FOR NO KEY UPDATE`。只有增加挂载数的事务锁网关行 |
| 平台解除、`topo/delete` | 子设备，同样的语句 |
| 删除网关 | 网关 `FOR UPDATE`，子设备 `FOR NO KEY UPDATE`，仍按 `id` 升序，见第 5.4 节 |
| 修改、启用、禁用、重置密钥、删除子设备，上报标签 | 单台 `FOR UPDATE` |
| 影子批次、任务写影子、分组成员增删、状态落库 | 按 `id` 升序 `FOR KEY SHARE` |
| 含首次激活的状态批次 | 整批按 `id` 升序 `FOR NO KEY UPDATE`，见下文 |
| 固件版本写入（`device-ota`） | 按 `id` 升序加锁后更新 |

不会死锁的理由：

- 多台加锁一律按 `id` 升序，持有者只会等待 `id` 更大的行，不能形成环。
- 同一事务不升级已经持有的设备行锁。
- 设备行之后的各表按上面的固定次序加锁。
- `FOR KEY SHARE` 与 `FOR NO KEY UPDATE` 相容，挂载、解除不会与影子、状态、分组写入互相等待。`FOR UPDATE` 只用于被操作的那一台设备，它必须等待正在写这台设备的事务结束。

**状态落库需要修改。** 现有 `ConnectivityUsecase.Apply`（`services/device/internal/biz/connectivity.go`）对整批取 `FOR KEY SHARE`，再由 `SetActivateTimes` 更新首次激活的设备行，这是在升级行锁。子设备成批首次上线时恰好遇到删除网关，就会互相等待。改为：事务内先不加锁读出 `activate_time`，批内有设备需要写激活时间时，整批直接按 `id` 升序取 `FOR NO KEY UPDATE`，否则仍取 `FOR KEY SHARE`。激活时间只会由空变为有值或提前，预读得出「不需要写」之后不会再变。

`device-request` 的批内，每条 `topo/*`、`sub/register` 单独开事务，不与同批的配置、标签请求合并。一条请求整批成败，不能因同批其他请求回滚。

上限判定在取得全部行锁之后执行：

```sql
SELECT count(*) FROM device
WHERE tenant_id = $1 AND gateway_id = $2 AND deleted_at IS NULL;
```

`当前数量 + 本次新增 > 限额` 时拒绝。不设计数列：1500 行的索引计数实测 0.23 ms，网关行锁已保证两次挂载串行，而计数列需要解除、改挂、删除、产品清理四条路径同步维护。这不是 PG-46 禁止的「先查后改」，条目随实施任务写入规范。

限额取自 `sub_devices_per_gateway`，在事务外经限额缓存取得。从未取到限额时 `topo/add` 与 `sub/register` 返回错误并重投，平台 API 返回 `UNAVAILABLE`。超过 30 秒后，`topo/add` 不再应答，`sub/register` 不再执行。限额下调后已挂载的关系保留，只拒绝新增。

**实测**（PostgreSQL 17.11 容器，100 个租户共 20 万行设备，含本设计的 6 个二级索引，网关与子设备分两条语句加锁）：挂载 50 台的四条语句与提交合计约 11 ms。两个会话同时向已有 1499 台的网关各加 1 台，先取得锁的成功，后者看到 1500 后被拒绝，最终 1500 台。持锁期间另一会话的 `FOR KEY SHARE` 立即取得。

加锁次序实测（同版本容器，400 台设备、300 台已挂载，16 个并发会话混合执行挂载、删除网关、影子批次与首次激活批次，每批 30 台子设备加网关，各 20 秒）：按上表加锁完成约 7300 个事务，没有死锁。状态批次先取 `FOR KEY SHARE` 再按序升级时死锁 182 次。删除网关先锁网关、再锁子设备时死锁 151 次。

### 5.4 删除网关与删除子设备

- **删除网关**（用户删除或产品删除流程）：先不加锁读出已挂载的子设备 ID，再按 `id` 升序分段加锁：`id` 小于网关的子设备 `FOR NO KEY UPDATE`，网关 `FOR UPDATE`，`id` 大于网关的子设备 `FOR NO KEY UPDATE`。取得网关锁后不会再有新的挂载，此时复查一次，出现未锁定的子设备则回滚重来。然后一条 `UPDATE` 把它们的 `gateway_id` 置空、`gateway_changed_at` 置为当前时间、`topology_request_at` 按第 5.1 节取大、`revision` 加 1。不逐台发事件。实测锁定、更新并提交 1500 台约 31 ms。
  - 网关用 `FOR UPDATE`，与现有删除设备一致，用来等待正在写它的影子、状态与分组成员事务。子设备没有被删除，只需要 `FOR NO KEY UPDATE`，它们的影子与状态写入不受阻塞。
  - 产品删除流程清理网关产品时，每个事务只删除一台网关，避免一批网关同时锁住上万台子设备。
  - 不需要逐台吊销：网关自身的 `access_revoked(REASON_DELETED)` 断开连接，子设备随之级联下线。已删除网关的设备 ID 不会再出现在任何连接上，仍持有旧归属的认证上下文无法登录。
  - 子设备之后挂到新网关时，登录发现缓存的上下文归属不符，会按第 5.5 节对否定结论的要求重新回源。
  - 审计记一条，附解除的子设备数量。
  - 判断归属时，`gateway_id` 指向的网关已被删除则按未挂载处理。正常流程不会留下这种行，它只在滚动升级期间由旧版本 device 删除网关时产生。
- **删除子设备**：软删除时清空 `gateway_id`，事件沿用现有的 `CHANGE_DELETED` 与 `REASON_DELETED`。删除前挂载的网关收到 `thing/delete` 与 `topo/change(delete)`。
- 不可逆的数据清理归[清理与注销](p4-purge.md)。

### 5.5 子设备登录

```mermaid
sequenceDiagram
  autonumber
  participant G as 网关
  participant R as connector 读循环
  participant W as 该连接的 combine 任务
  participant D as device
  participant V as Valkey
  participant U as UPLINK
  participant O as 旧节点
  G->>R: combine/batch_login（≤ 50 台）
  R-->>G: PUBACK
  R->>W: 入队（每连接最多 32 条）
  par 批内最多 8 台并行
    W->>D: 取认证上下文（缓存命中则不调用）
    W->>W: 核对产品、签名、归属、启用状态
    W->>V: SADD 节点索引
    W->>V: claim（conn 为网关连接，gw 为网关 ID）
    V-->>W: epoch 与旧条目的 node、gw
    W-)O: 旧会话在其他节点时发 KICK_SESSION
    W->>W: 挂到网关连接
    W->>U: SUB_LOGIN
  end
  W-->>G: batch_login_reply（QoS0，逐台结果）
```

**接收**

- 报文在读循环内完成大小检查（64 KiB）、确认与入队，随后由该连接的一个串行任务处理。一批 50 台需要多次回源，放在读循环会让心跳和上行停顿。
- 确认只表示已收到。`combine/*` 不写 UPLINK，节点崩溃后设备等待应答超时，用新的 `id` 重发，登录按状态判断，重复执行结果相同。
- 队列已满回 429。节点全部连接同时处理的子设备数上限 512，排队等待计入批次时限。
- 批次时限 8 s，从收到报文起算，早于 SDK 的应答超时 10 s。到期仍未完成的成员回 503。
- 单台 `login`、`logout` 走同一流程，结果写在顶层 `code`。批量接口顶层回 200，逐台结果写在 `data`。

**格式检查**：JSON 非法或缺少 `id` 回 400，成员为空、字段缺失或成员重复回 460，超过 50 台或超过 64 KiB 回 413。

**逐台处理**

| 步骤 | 条件 | 结果 |
|---|---|---|
| 1 | 本连接 60 秒内子设备登录失败（6200、6201、6202）累计达到 300 次；子设备命中接入黑名单 | 前者 429，后者 403，都不查询 |
| 2 | 产品不存在、属于其他租户、节点类型不是「子设备」 | 6206 |
| 3 | 设备不存在 | 6200 |
| 4 | 签名错误、`et` 越界或产品未启用设备密钥认证 | 6201 |
| 5 | 归属不是本网关 | 6202 |
| 6 | 设备已禁用 | 6204 |
| 7 | 已在本连接登录，设备 ID 与 `revision` 未变 | 200，不重新登记 |
| 8 | 节点会话总数已满（`mqtt.max_sessions`） | 503 |
| 9 | 子设备登录频率超过每分钟 10 次，或租户建会话速率超限 | 429 |
| 10 | 建会话令牌、UPLINK 分区名额 5 s 内未取得，或分区不可提交 | 503 |
| 11 | 登记失败或 Valkey 不可用 | 503 |
| 12 | 登记成功但网关连接已在关闭 | 以 `gateway_offline` 结束并释放条目，不应答 |

- 步骤 2～6 的否定结论必须来自本次请求收到之后的读取，用 `deviceclient.LoadedAfter(接收时刻)` 强制回源一次，回源占用每产品的回源名额，取不到名额回 503。这样「刚挂载就登录」不会被旧缓存拒绝。先判定签名再判定归属，未持有密钥的网关不能探测归属。
- 步骤 9、10 复用现有 `Admission.Device`、`Pending.Reserve`，步骤 11 复用 `auth.attempt` 的三次循环，包括水位下调与代标记处理。不使用来源 IP 限速，来源 IP 是网关的。
- 签名失败计入租户安全采样，与直连设备相同。
- 登记顺序不变：先 `SADD` 节点索引，再执行 `claim`。崩溃发生在两者之间时，索引多出的成员由回收者或对账移除。
- 不检查在线数量上限。登录要求归属成立，在线数不会超过已挂载数。子设备会话不计入 `online_connections_per_tenant`。

**接管**：`claim` 返回旧条目的 `node` 与 `gw`。

| 旧条目 | 旧会话的处理 | 结束原因 |
|---|---|---|
| 不存在 | 无 | — |
| 同一网关，本节点或其他节点 | 本节点直接结束，其他节点发 `KICK_SESSION`（`epoch` 为新值） | `gateway_offline` |
| 不同网关 | 同上 | `session_taken_over` |

`KICK_SESSION` 对子设备会话只结束该会话，不断开网关连接。控制消息丢失时由旧节点的周期对账发现条目已被取代，再结束本地会话。

**登录后的事件**：`SUB_LOGIN` 信封经连接事件通道提交，按设备排队，保证同一设备的 `SUB_LOGOUT(e1)` 先于 `SUB_LOGIN(e2)` 提交。提交失败时会话保持在线，沿用现有连接事件的重试（100 ms 起、上限 5 s），直到确认或节点退出。直连设备提交超时会断开连接以触发重连，子设备没有自己的连接，断开网关又会影响其余子设备，因此只重试，不断开。

### 5.6 登出、级联下线与摘流

- `combine/logout`、`batch_logout`：只查本连接的子设备表。未在本连接登录回 6203，已登录则结束会话，原因 `sub_logout`，应答不等待 `SUB_LOGOUT` 提交。
- **级联**：网关连接结束时，先停止接受新的登录，取下全部子设备会话，逐个以 `gateway_offline` 结束。`receive_time` 取网关连接的关闭时刻，防抖从同一时刻起算。
- 释放条目仍按 epoch 比较删除。实测 1500 台、并发 32 的逐台释放共 167～176 ms，不需要改成批量命令。
- `SUB_LOGOUT` 受连接事件速率限制：每节点 1700 ÷ 存活节点数，4 节点时 425 条/秒，1500 台约 3.5 s 提交完。
- **摘流**：每秒断开的名额按会话计算，一台网关占 `1 + 子设备数`，超过当秒名额时单独占用后续数秒。租户停用、摘流、按租户踢线只作用于网关连接，子设备随级联下线。

加锁规则：子设备会话的锁先于网关会话的锁。级联先在网关锁内取下子设备表，放开网关锁后再逐个结束。

**防抖与登录耗时的关系**。网关断线重连后要在子设备产品的离线防抖期内完成全部登录，才不产出离线事件。4 节点、每节点建会话令牌 425 条/秒时，1500 台登录约 3.5 s，加上重连约 2 s，合计已超过默认防抖 5 s。因此：

- 子设备多于 500 台的网关，应把子设备产品的离线防抖设为 30 s。
- 大量网关同时重连时耗时更长，单节点 5 万个会话需要约 118 s，此时会产生真实的短暂离线，由告警的父子抑制与风暴合并处理。

### 5.7 上行发布

- `CanPublish` 传入 `Subs`：子设备在本连接在线时，按协议 §3.4 的代理表放行。自定义 Topic 类取子设备产品的配置。
- 信封的 `device_id`、`product_*`、`epoch` 取子设备会话，`gateway_id`、`connection_id`、`remote_addr` 取网关连接，分区按子设备 ID。
- 流量限额、在途窗口、确认次序都属于网关连接：500 条/秒、突发 1000，2 MB/秒。
- 子设备合法但**未在本连接登录**时的拒绝不同于越权：先扣网关的上行配额，再拒绝。MQTT 5 回 PUBACK 0x87，MQTT 3.1.1 回普通 PUBACK，丢弃报文并在 `_reply` 应答 6203。两者都不计入「60 秒 100 次即断开」的窗口。超出上行配额的部分按限流处理并计入限流窗口，因此不会被用来绕过保护。原因是平台禁用一台子设备后，网关仍可能发出几条在途数据，不能因此断开其余 1499 台。

### 5.8 订阅

**数量**。协议推荐每台子设备订阅 `/sys/{subPk}/{subDn}/#` 和 `/ota/device/upgrade/{subPk}/{subDn}`，1500 台加网关自身约 3010 条。新增 `mqtt.max_gateway_subscriptions`，默认 3200，只对网关产品生效，直连设备仍为 100。

**归属判定**。子设备未登录也可以预先订阅，条件是归属本网关：

1. 在本连接在线的子设备直接放行。
2. 其余的从认证上下文缓存取归属，否定结论同样需要本次请求之后的读取。
3. 一个 SUBSCRIBE 报文中需要回源的子设备最多 50 台，8 台并行，合计 5 s。超出数量的过滤器回 0x97，回源失败或超时的回 0x83，MQTT 3.1.1 一律 0x80。
4. 解除归属后不主动移除订阅，投递前重新核对，与协议 §3.4 一致。

**匹配**。当前 `peer.match` 每次下行都复制全部订阅再逐条匹配。改为每条连接维护一份索引：不含通配符的过滤器按全文查找，含通配符的按第一个通配符之前的前缀分组，投递时只检查 Topic 各级前缀对应的分组。索引在 `OnSubscribed`、`OnUnsubscribed` 中更新，直连设备使用同一实现。

| 过滤器数 | 现有实现 | 索引 |
|---:|---|---|
| 100 | 24.9 µs，21 KB 分配 | 0.18 µs，112 字节 |
| 3010 | 925 µs，723 KB 分配 | 0.37 µs，112 字节 |

以上为本机基准实测（Ryzen 7 9800X3D，Go 1.27.5）。按网关下行 500 条/秒推算，现有实现每台网关占用 0.46 个核并产生 345 MB/秒的分配。

`OnACLCheck(write=false)` 在每次投递时被 mochi 再调用一次，改为只检查连接是否可用。权限已在订阅时和投递入口各判定一次。

**广播**。`/broadcast/{subPk}/…` 要求网关至少有一台该产品的子设备。订阅时调用 `CheckAttachedProducts`，通过的产品记入连接，每 5 分钟随会话复核刷新，每次最多核对 50 个产品，超过时分批。刷新失败时保留原集合并在下一轮重试。投递时只对记录中的产品放行。解除最后一台后，最迟 5 分钟停止收到该产品的广播。广播内容不针对具体设备，这个延迟可以接受。

### 5.9 下行与送达回执

| 类别 | 投递目标 | 额外条件 |
|---|---|---|
| 指令、影子推送、`topo/change` 等其他 `NOTIFY` | 本节点上目标设备的当前会话 | 会话的 `device_id`、租户都与消息一致，目标是子设备时 `gateway_id` 也须一致 |
| `SYSTEM_REPLY` | `connection_id` 对应的网关连接 | 目标是子设备时，该子设备仍在这条连接上登录。`combine`、`topo`、`sub/register`、`pack` 的应答目标是网关自身 |
| `thing/disable`、`enable`、`credential_reset`、`delete` | `gateway_id` 对应网关的当前会话 | 不要求子设备在线，跳过订阅权限复核，仍要求连接上有匹配的订阅 |

- 不满足时回 `NO_SESSION`，不匹配订阅时回 `NOT_SUBSCRIBED`。
- 生命周期通知的 Topic 必须是上述四种之一且 `kind = NOTIFY`、来源为 device，否则按 `topic_not_allowed` 拒绝。
- **速率**：每台子设备 50 条/秒不变，网关连接合计 500 条/秒（新增 `downlink.gateway_rate`）。网关自身的下行同时受两者约束。
- **在途**：每连接 64 条 QoS1 不变。往返 128 ms 以内时足以达到 500 条/秒，更慢的网关得到 `RATE_LIMITED`，由发送方重试。
- **回执**：连接的回执表增加目标子设备的键与 epoch。收到 PUBACK 时子设备已下线或以新 epoch 登录，则不产出 `DELIVERED`。来源不是 command 的下行不登记回执。

### 5.10 平台向网关发通知

协议要求平台在归属和子设备状态变化时通知网关，网关不在线时不补发。通知与变更同事务写入 `device_notice`，提交后由派发器发送。

```mermaid
sequenceDiagram
  autonumber
  participant A as 管理员
  participant D as device
  participant T as device_notice
  participant C as connector
  participant V as Valkey
  participant G as 网关
  A->>D: DisableDevice（子设备）
  D->>T: 同事务写状态、outbox、两条通知
  D-->>A: 200
  par 吊销
    D-)C: access_revoked（disabled）
    C->>V: 写水位并踢线
    C->>C: 结束子设备会话，提交 SUB_LOGOUT
  and 通知
    D->>T: 领取该网关最早的通知
    D->>V: 旧会话是否已消失
    D->>C: NOTIFY thing/disable
    C-->>D: WRITTEN
    C->>G: thing/disable
    D->>T: 删除已完成的行
  end
```

| 变化 | 写入的通知，按发送次序 |
|---|---|
| 平台挂载 | `topo/change(add)`，一次操作一条，`subList` ≤ 100 |
| 平台解除、改挂离开旧网关 | `topo/change(delete)` |
| 禁用 | `thing/disable`、`topo/change(disable)` |
| 启用 | `thing/enable`、`topo/change(enable)` |
| 重置密钥 | `thing/credential_reset` |
| 删除 | `thing/delete`、`topo/change(delete)` |

未挂载的子设备和直连设备不写入通知。报文 `id` 与下行 `mid` 相同，重试时不变，设备按 `id` 去重。`topo/change` 的 Topic 属于网关，四种 `thing/*` 的 Topic 属于子设备。

**派发器**（影子推送共用）：

1. 每个 device 副本运行，不选主，使用 `request_db` 连接池。提交后在进程内唤醒，另每 1 s 扫描一次。
2. 用只读平台连接枚举有到期行的租户，每次最多 100 个，再逐租户开事务领取。它在每个副本持续轮询，登记到 PG-28 清单，按入口每 15 s 汇总一次审计。
3. 领取条件：到期且没有有效租约。拓扑与生命周期行另要求同一 `order_key` 没有更早的未完成行。影子行每台设备只有一行，单独领取，既不等待同一设备的其他通知，也不阻塞它们。领取用 `FOR UPDATE SKIP LOCKED`，每次最多 100 个次序键或影子行，每个次序键连续取最多 50 行，写入租约 30 s。
4. 提交后在事务外批量读会话条目，再逐条发送，发送期间不占用数据库连接。同一 `order_key` 的拓扑与生命周期行串行，不同键和影子行之间并行，每个副本并行上限 16、合计 500 条/秒。每次发送的 `DownlinkMessage.expire_time` 取当前时间加 10 s 与 `expire_at` 中较早的一个。租约剩余不足 3 s 时停止发送，放回未发送的行。
5. 结束后按 `id`、`lease_token`、`generation` 条件删除或改期。一次结束多条影子行时先按 `device_id` 升序锁行，与影子写入事务合并通知行的次序一致。

| 结果 | 处理 |
|---|---|
| `WRITTEN` | 删除 |
| 没有会话、`NO_SESSION`、`NOT_SUBSCRIBED` | 删除并按结果计数，不补发 |
| `topic_not_allowed`、`request_invalid` | 删除，计 `error` 并记一次失败日志 |
| 节点无响应者、`EXPIRED`、`RATE_LIMITED`、`node_draining`、`send_quota_exhausted`、`publish_failed`、回执超时、Valkey 不可用 | 1 s 后重新读会话并重试，直到 `expire_at` |
| 内容函数返回「推迟」 | `due_at` 改为给出的时刻，清除租约 |
| 内容函数返回「删除」 | 删除并计 `not_needed` |
| 到达 `expire_at` | 删除并计 `expired` |

- 拓扑与生命周期通知的有效期 60 s，只用于度过限流、摘流与短时故障。网关不在线时第一次派发即删除，重连后由网关自行 `topo/get`。影子行的 `due_at` 与 `expire_at` 由[设备数据与文件](p4-device-ops.md)规定。
- 节点无响应者表示节点刚退出而条目尚未回收。重试时条目或已指向新节点，或已被回收者删除，后者按没有会话处理。
- `thing/disable`、`credential_reset`、`delete` 带 `await_revision`：子设备条目仍在且 `rev` 小于该值时每 500 ms 重查，自写入起 5 s 后仍未消失也照常发送。这样通知通常晚于会话结束，吊销受阻时也不会丢失。
- 发送后、删除前崩溃，租约到期后重发同一 `id`，网关去重。
- `generation` 只用于可合并的影子行：发送期间内容又变化时，条件删除不命中，改为清除租约并立即再次发送。

影子行由[设备数据与文件](p4-device-ops.md)按 `(tenant_id, device_id)` 合并写入：`generation` 加 1，更换 `message_id`，按该文规则更新 `shadow_method`、`due_at` 与 `expire_at`。报文不存在行内。派发器按 `kind` 调用登记的内容函数，传入该行与刚读到的会话条目，没有会话时条目为空。函数返回「发送这份 Topic 与报文」「推迟到某时刻」或「删除」三者之一。拓扑与生命周期通知的内容在写入时已确定，不需要内容函数。

### 5.11 吊销的批量处理

一次解除 100 台或一轮改挂会产生上百条 `access_revoked`。当前 `connector-dom-device` 逐条处理，每条单独等待 AOF 落盘。实测（`appendfsync everysec`）单条约 54 ms，1500 条需要约 81 s，期间其他租户的吊销排队。

改为 `BatchHandler`：最多 50 条、凑批 20 ms。一批按主节点分组，在一条连接上依次执行水位脚本，最后执行一次 `WAITAOF`，再按目标节点并行踢线（上限 32）。实测 50 条共用一次 `WAITAOF` 约 60 ms，1500 条推算约 1.8 s。

- 仍是先持久化水位，再踢线，最后确认。`WAITAOF` 不达标时整批返回错误。
- 单个节点踢线失败只影响对应的消息。最坏情况两轮、每轮 2 s，低于 `HandlerTimeout` 10 s。
- `BatchSize` 50、`MaxAckPending` 600，按 5 个副本、每副本在途 100 计算并留 100 条余量。
- `NodeControl.reason` 先识别 `gateway_offline`、`topo_removed`。旧版本收到未知原因会把消息送入死信并改写全部代标记，因此 connector 必须先于 device 升级。

### 5.12 复核、对账与回收

| 机制 | 对子设备会话的行为 |
|---|---|
| 主动复核 | 每 5 分钟 ± 10% 回源一次，沿用节点 500 次/秒限速。不存在、禁用、凭据版本变化、归属不再是本网关时结束会话，原因依次为 `deleted`、`disabled`、`credential_reset`、`topo_removed` |
| 收到 `device.changed` | 立即复核本节点上对应的子设备会话 |
| 周期对账 | 子设备会话参与索引与条目比较。条目丢失时用本地的 `conn`、`gw` 恢复。条目已被更高 epoch 取代时结束本地会话，新条目的 `gw` 相同记 `gateway_offline`，不同记 `session_taken_over`。条目不存在而 epoch 计数器更大时不知道新会话的网关，记带防抖的 `gateway_offline` |
| 登记结果未知的核对 | `claim` 应答丢失时沿用现有核对表。条目属于本节点而本地没有对应会话，且 `gw` 非空时，补发 `SUB_LOGOUT(gateway_offline)` 并释放条目 |
| 连接已关闭检查 | 只检查网关连接，子设备由级联处理 |
| 回收者 | 条目 `gw` 非空时发 `SUB_LOGOUT(gateway_offline)`，`gateway_id` 取条目，`receive_time` 取节点租约到期时刻，然后按 epoch 删除。没有条目的索引成员只 `SREM` |

网关与其子设备的信封按各自设备 ID 分区，不保证先后。processor 分别处理两者，不依赖次序。

`pkg/session` 解析条目时，`gw` 为空要求 `conn` 等于自身的 `clientId#epoch`。`gw` 非空要求 `conn` 为**其他** ClientId 加 `#` 和正整数，否则视为损坏并保留，不按缺失处理。

### 5.13 processor 核实子设备

`history/post`、`pack/post` 的信封来自网关自身，报文里的子设备身份需要向 device 核实。

1. 收集报文中除发布者外的 `(productKey, deviceName)`，去重后最多 50 个，调用一次 `BatchResolveSubDevices(tenant_id, 信封 device_id, …)`。
2. 发布者不是网关时，报文中出现任何其他身份即回 6202，两个 Topic 相同。connector 的 ACL 允许直连设备在自己的 `pack/post` 上发布，不能以此认定发布者是网关。
3. 逐项判定，任一不通过整条拒绝，不产出事件：

   | 条件 | `history/post` | `pack/post` |
   |---|---|---|
   | 不存在或未挂载到本网关 | 6202 | 6202 |
   | 已禁用 | 6204 | 6204 |
   | 未登录 | 不检查 | 按第 4 步 |

4. `pack/post` 读取子设备与网关的会话条目：
   - 子设备条目的 `gw` 为本网关，`conn` 等于信封的 `connection_id`，`did` 一致：通过。
   - 不满足，且网关当前条目的连接仍是信封的 `connection_id`：确认子设备未登录，回 6203。
   - 不满足，但网关条目已变化或不存在：报文在网关断线前已被接收，处理时无法判断当时的登录状态，按归属成立接受。
   - Valkey 不可用：按第 6 步。
5. 否定结论不缓存。肯定结论放入 `pkg/deviceclient` 新增的子设备缓存：键 `(productKey, deviceName)`，值含网关 ID、设备与产品 ID、启用状态、`revision`。容量与有效期由调用方在构造时给出，processor 的取值见[数据面](p4-dataplane.md)第 11 节，默认 10 万项、5 分钟。收到 `dom.device.device.changed` 时按 `revision` 失效，NATS 重连后清空。回源期间收到更高 `revision` 的广播时，本次结果只用于当前请求，不写入缓存。只有网关 ID 与请求一致才算命中。
6. 依赖不可用时先重投，再给出确定的结论。`processor-uplink` 最多投递 8 次，之后进入死信，而死信中的 UPLINK 位置无法证明，会使来源检查点停止推进，因此不能一直重投：

   | 不可用的依赖 | 第 1～3 次投递 | 第 4 次及以后投递 |
   |---|---|---|
   | device，且缓存未命中 | 不确认，退避后重投，不回否定应答 | 回 503，不产出事件。网关以同一 `id` 重发 |
   | Valkey 会话（仅 `pack/post`） | 同上 | 不核对登录状态，以归属成立且设备启用为准接受 |

   处理第 4 次投递的进程中途退出时，由第 5 次投递得出同样的结论。

广播丢失时，已解除归属的子设备最多在缓存有效期内仍能被旧网关补传历史数据。`pack/post` 另查会话条目，只要 Valkey 可用就不受此影响。

processor 在处理时固定产品与模型版本，拆分结果的一致性由[数据面](p4-dataplane.md)保证。

### 5.14 command 与 alarm

**command**：`biz.Session` 增加 `GatewayID`，发送、补发、取消时从会话条目写入 `DownlinkMessage.gateway_id`。离线队列、去重、应答归属按子设备 ID，不变。

**alarm 自动父子**：离线类子策略可以选择「按网关归属」，只填父策略，不再列出设备。

1. 发布检查：父策略为离线策略、无分组维度、自身没有父策略，沿用现有规则。不再逐台核对父设备。
2. 信号处理和通知派发在事务外调用 `BatchGetDeviceGateways`，得到每台设备的网关 ID 与网关的产品 ID。
3. 在事务内以「父策略 + 该网关」查找活动告警。网关产品不是父策略的产品，或不在父策略的设备清单中，按没有父告警处理。同一批成员可以有不同的网关。
4. 查询失败时按现有 `SUPPRESSION_UNKNOWN` 处理：保留候选，30 s 内重查，仍无法确认则发送。
5. 子设备未挂载时没有父告警，正常通知。
6. 被抑制的候选每 30 s 重新判定，每次重新取归属，因此改挂后最迟 30 s 按新网关判定。父告警恢复时沿用现有唤醒，立即重判。

子设备离线告警可能先于网关离线告警产生。这时沿用现有规则：处于风暴窗口内的在封桶前重新判定，已提交的通知不撤回。网关产品的离线防抖和持续时间应不大于子设备产品，写入告警使用说明。

## 6. 状态机

### 6.1 归属

```mermaid
stateDiagram-v2
  state "未挂载" as Free
  state "已挂载" as Attached
  [*] --> Free: 创建子设备
  Free --> Attached: topo/add、平台挂载、sub/register
  Attached --> Attached: topo/add 改挂到另一网关
  Attached --> Free: topo/delete、平台解除、删除网关
  Free --> [*]: 删除子设备
  Attached --> [*]: 删除子设备
```

| 迁移 | 触发者与条件 | 副作用 |
|---|---|---|
| 未挂载 → 已挂载 | 网关提交有效签名，或平台用户对双方都有权限，或动态注册成功。限额未满 | `CHANGE_TOPOLOGY`，平台操作时通知网关 |
| 改挂 | 只有新网关的 `topo/add` | 另发 `REASON_TOPO_REMOVED`，通知旧网关 |
| 已挂载 → 未挂载 | 归属网关或平台用户解除 | `CHANGE_TOPOLOGY`、`REASON_TOPO_REMOVED`，平台操作时通知网关 |
| 网关删除导致解除 | 删除事务 | 只提升 `revision`，见第 5.4 节 |

禁用不改变归属。`receive_time` 不晚于已有 `topology_request_at` 的设备请求不改变归属。得到 200 而归属没有改变的请求不产生迁移，只按第 5.1 节对 `topology_request_at` 取大。

### 6.2 connector 内的子设备会话

```mermaid
stateDiagram-v2
  state "登记中" as Pending
  state "在线" as Online
  state "已结束" as Finished
  [*] --> Pending: 签名与归属通过
  Pending --> Online: claim 成功并挂到网关连接
  Pending --> Finished: claim 失败、网关已关闭或等待中被踢
  Online --> Finished: 登出、级联、接管、吊销、复核、对账
  Finished --> [*]
```

| 结束原因 | 触发者 | 是否防抖 |
|---|---|---|
| `sub_logout` | 网关 `combine/logout` | 否 |
| `gateway_offline` | 网关断开、摘流、同一网关重新登录、节点回收 | 是 |
| `session_taken_over` | 在另一网关登录 | 否 |
| `topo_removed`、`disabled`、`credential_reset`、`deleted` | 吊销事件或主动复核 | 否 |
| `kicked` | 管理员断开子设备会话 | 否 |

结束只执行一次。每次结束都提交 `SUB_LOGOUT`，确认后按 epoch 释放条目。`pending` 期间收到的踢线记录在会话上，登记完成时立即结束。

### 6.3 通知

```mermaid
stateDiagram-v2
  state "待发送" as Due
  state "发送中" as Leased
  [*] --> Due: 与业务变更同事务写入
  Due --> Leased: 领取，写入租约
  Leased --> Due: 可重试的失败、推迟、租约到期、内容已更新
  Leased --> [*]: 已写出或确定不需要
  Due --> [*]: 到达 expire_at
```

## 7. 数据模型

### 7.1 PostgreSQL（`iot_device`）

```mermaid
erDiagram
  device ||--o{ device : "逻辑关联 gateway_id，一台网关多台子设备"
  device ||--o{ device_notice : "逻辑关联 device_id"
  device {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户"
    uuid gateway_id "新增，当前网关，空为未挂载"
    timestamptz gateway_changed_at "新增，归属最近一次变化时刻"
    timestamptz topology_request_at "新增，最近一次归属请求的接收时刻"
    bigint revision "归属变化时加 1"
  }
  device_notice {
    uuid id PK "主键 UUIDv7"
    uuid tenant_id "租户"
    text kind "topology、lifecycle、shadow"
    bigint seq "写入次序"
    uuid device_id "Topic 所属设备"
    uuid gateway_id "固定投递的网关"
    uuid order_key "次序键，生成列"
    text method "报文 method，影子为空"
    text shadow_method "control、delta，仅影子"
    text topic "影子为空"
    bytea payload "影子为空"
    uuid message_id "报文 id 与下行 mid"
    bigint await_revision "等旧会话消失"
    bigint generation "合并写入时加 1"
    timestamptz due_at "可发送时刻"
    timestamptz expire_at "过期即删除"
    uuid lease_token "领取者"
    timestamptz lease_until "租约到期"
  }
```

**`device` 增加三列**

| 列 | 类型 | 说明 |
|---|---|---|
| `gateway_id` | `uuid NULL` | 逻辑关联 `device.id`。只有子设备产品的设备可以非空 |
| `gateway_changed_at` | `timestamptz NULL` | 归属最近一次变化时刻。`gateway_id` 非空时即挂载时间，北向 `attach_time` 取它 |
| `topology_request_at` | `timestamptz NULL` | 最近一次已处理的归属请求的接收时刻，含结果为 200 但没有改变归属的请求。只用于比较请求先后，写入时取原值与新值中较大的一个 |

- `ck_device_gateway`：`gateway_id IS NULL OR (gateway_changed_at IS NOT NULL AND gateway_id <> id)`，先 `NOT VALID` 再 `VALIDATE`。
- `idx_device_tenant_id_gateway_id`：`(tenant_id, gateway_id, id) WHERE gateway_id IS NOT NULL AND deleted_at IS NULL`，`CREATE INDEX CONCURRENTLY`。用于计数、列表和解除。它是 `device` 的第 7 个索引（含主键），超过 PG-35 推荐的 6 个，理由是挂载计数在事务内执行，没有它需要扫描租户全部设备。[OTA](ota.md) 的版本索引与[清理与注销](p4-purge.md)的两个索引另加，P4 全部建立后为 10 个，一并写入改动记录。
- `topology_request_at` 没有索引，不出现在北向接口。归属没有改变时只写这一列，不递增 `revision`，因此不影响 `etag`、认证上下文缓存与在线会话。
- 节点类型不在本表，写入前经产品缓存核对。产品的节点类型创建后不可修改。

**`device_notice`（新增）**：租户表，启用并强制 RLS，应用角色读写，平台角色只读 `tenant_id`、`due_at`。

| 列 | 类型与约束 | 说明 |
|---|---|---|
| `id` | `uuid` 主键 | UUIDv7 |
| `tenant_id` | `uuid NOT NULL` | 租户 |
| `kind` | `text NOT NULL`，`topology` / `lifecycle` / `shadow` | 类别 |
| `seq` | `bigint GENERATED ALWAYS AS IDENTITY` | 同一次序键内的发送次序。同一台子设备的变更由设备行锁串行，取号次序与提交次序一致 |
| `device_id`、`product_key`、`device_name` | `uuid`、`text`、`text`，均 `NOT NULL` | Topic 所属设备 |
| `gateway_id`、`gateway_product_key`、`gateway_device_name` | `uuid`、`text`、`text`，可空，同时为空或同时非空 | 固定投递的网关，只有 `lifecycle` 填写 |
| `order_key` | `uuid GENERATED ALWAYS AS (coalesce(gateway_id, device_id)) STORED` | 次序键 |
| `method` | `text`，可空 | `thing.topo.change`、`thing.disable`、`thing.enable`、`thing.credential_reset`、`thing.delete`。`shadow` 必须为空，其余必须非空 |
| `shadow_method` | `text`，可空，`control` / `delta` | 约束 `(kind = 'shadow') = (shadow_method IS NOT NULL)`。写入与合并规则见[设备数据与文件](p4-device-ops.md) |
| `topic`、`payload` | `text`、`bytea`，可空 | `shadow` 必须为空，其余必须非空，`payload` ≤ 64 KiB |
| `message_id` | `uuid NOT NULL` | 报文 `id` 与下行 `mid`。影子合并写入时更换 |
| `await_revision` | `bigint NULL` | 子设备条目 `rev` 小于该值时暂缓 |
| `generation` | `bigint NOT NULL DEFAULT 1` | 合并写入时加 1 |
| `due_at`、`expire_at` | `timestamptz NOT NULL` | 可发送时刻、过期时刻 |
| `lease_token`、`lease_until` | `uuid`、`timestamptz`，同时为空或同时非空 | 租约 |
| `attempts` | `integer NOT NULL DEFAULT 0` | 领取次数 |
| `created_at`、`updated_at`、`created_by`、`updated_by` | 必备列 | — |

| 索引 | 列与条件 |
|---|---|
| `uk_device_notice_tenant_id_device_id` | 唯一 `(tenant_id, device_id) WHERE kind = 'shadow'` |
| `idx_device_notice_tenant_id_due_at` | `(tenant_id, due_at)` |
| `idx_device_notice_tenant_id_order_key_seq` | `(tenant_id, order_key, seq) WHERE kind <> 'shadow'` |

不分区。行在发送或过期后删除，没有历史保留，结果由指标和下行链路日志查询。建表时设 `autovacuum_vacuum_scale_factor = 0.02`，避免频繁增删造成膨胀。实测 5.1 万行时，枚举 50 个到期租户 2.2 ms，领取 100 行 2.0 ms。

### 7.2 PostgreSQL（`iot_alarm`）

`alarm_inhibition` 的 `parent_device_id`、`device_id` 改为可空，约束 `(parent_device_id IS NULL) = (device_id IS NULL)`。自动模式每个策略修订写一行，两列为空，供「父策略恢复时唤醒」和「父策略被引用」的既有查询使用。另加部分唯一索引 `(tenant_id, policy_id, revision) WHERE device_id IS NULL`。

### 7.3 Valkey

| 键 | 变化 |
|---|---|
| `iot:sess:{<subPk>.<subDn>}` | 新条目。字段与直连相同，`conn` 为网关连接，`gw` 为网关设备 ID |
| `iot:node:{<node>}:sess` | 子设备 ClientId 与直连设备一样加入节点索引 |
| `iot:rl:device:topo:<tenant32>:{<gateway32>}` | device 新增，拓扑请求限速 |

`claim.lua` 增加两个参数：`conn` 为空时由脚本生成 `clientId#epoch`，非空时直接写入，另一个为 `gw`。返回值追加旧条目的 `gw`。`reconcile.lua` 的字段由调用方传入，只需在返回 `superseded` 时附带当前 `gw`。`release.lua`、`watermark.lua`、`lower_watermark.lua` 不变。

实测（Valkey 8.1.11，真实脚本）：子设备条目能被 `pkg/session` 解析。同一网关重复登录返回旧节点与旧网关，旧节点按旧 epoch 释放不影响新条目。水位为 6 时 `rev = 5` 的登录得到 `revoked`，`rev = 6` 成功。参数为空时直连设备的行为与原脚本一致。

TDengine 与对象存储不涉及。`conn_log`、`msg_log` 的 `gateway_id` 列归[数据面](p4-dataplane.md)。

## 8. API

### 8.1 北向接口（`iot.device.v1`）

| RPC | HTTP | 权限码 | 幂等 |
|---|---|---|---|
| `ListSubDevices` | `GET /api/v1/{parent=devices/*}/subDevices?page_size=&page_token=` | `device:topology:read` | 只读 |
| `AttachSubDevices` | `POST /api/v1/{name=devices/*}:attachSubDevices` | `device:topology:update` | 按关系状态 |
| `DetachSubDevices` | `POST /api/v1/{name=devices/*}:detachSubDevices` | `device:topology:update` | 按关系状态 |

- `ListSubDevices`：`page_size` 默认 50、最大 500，按 `id` 升序，返回 `Device` 列表与 `total_size`。只列出调用者数据范围内的子设备。
- `AttachSubDevices`：请求体 `sub_devices[1..100]`，资源名 `devices/{id}`，不可重复。整批成功或失败，返回更新后的 `Device` 列表。已属于本网关的项归属不变，只更新 `topology_request_at`。
- `DetachSubDevices`：请求体相同。不属于本网关的项视为已解除，只更新 `topology_request_at`。返回 `google.protobuf.Empty`。
- 网关与每台子设备都做对象级校验。任何一台不可见返回 `DEVICE_NOT_FOUND`，metadata 给出请求中第一台，不说明是否存在。`ListSubDevices` 按动作 `READ` 计入[资源授权](p4-iam.md)，挂载与解除只按数据范围判断，不参与资源授权。
- 禁用的子设备可以挂载和解除，仍不能登录。
- `Device` 追加只读字段 `gateway`（`devices/{id}`，调用者看不到该网关时为空）、`attach_time`（未挂载时为空）。`connector.v1.DeviceSession` 追加 `gateway`。字段编号见[契约 §7.1](p4-contracts.md)。
- 断开子设备会话沿用 `DisconnectDeviceSession`，只结束该子设备会话，网关保持在线。

| reason | gRPC / HTTP | 场景 |
|---|---|---|
| `DEVICE_NOT_GATEWAY = 33` | `FAILED_PRECONDITION` / 400 | 路径中的设备不属于网关产品 |
| `DEVICE_NOT_SUB_DEVICE = 34` | `FAILED_PRECONDITION` / 400 | 成员的产品节点类型不是「子设备」，metadata `device` |
| `DEVICE_ALREADY_ATTACHED = 35` | `FAILED_PRECONDITION` / 400 | 成员属于其他网关，metadata `device`，不返回网关 ID |
| `QUOTA_EXCEEDED` | `RESOURCE_EXHAUSTED` / 429 | 超过 `sub_devices_per_gateway`，metadata `quota`、`limit` |
| `DEVICE_NOT_FOUND`、`UNAVAILABLE` | 沿用 | 对象不可见，产品、限额服务不可用 |

`iot.alarm.v1.AlarmInhibition` 追加 `bool by_gateway`。为真时 `parent_device_id` 与 `child_device_ids` 必须为空，为假时沿用原要求，由消息级 CEL 校验。

### 8.2 内部接口

字段与权限码见[契约 §4.1](p4-contracts.md)，实现规则：

| 方法 | 实现 |
|---|---|
| `ResolveDeviceAuthContext` | 追加 `gateway_id`，与其余字段同一次读取，保证归属和 `revision` 一致 |
| `BatchResolveSubDevices` | 先按 `product_key` 从 `device_product_state` 取产品 ID，再按产品内名称唯一索引一次查出全部设备。`attached` 为 `gateway_id` 等于请求值。`found=false` 时其余字段为空 |
| `CheckAttachedProducts` | 每个产品一次 `EXISTS`，合并为一条语句 |
| `BatchGetDeviceGateways` | 按主键批量读取，再按网关 ID 取得 `gateway_product_id`，两次读取在同一条语句内完成。未挂载返回 `found=true` 和空 `gateway_id` |

三个新方法只接受表中登记的调用方，读主库，超时 500 ms，不缓存于服务端。

### 8.3 设备侧应答码

`topo/*`、`sub/register` 由 device 应答，`combine/*` 由 connector 应答，`history/post`、`pack/post` 由 processor 应答。除第 5 节的领域码外：

| 情况 | 应答 |
|---|---|
| 平台依赖不可用，仍在 30 s 内 | 不应答，消息重投，恢复后应答 |
| `topo/*` 已超过 30 s | 照常执行，不应答，网关重发得到结果 |
| `sub/register` 已超过 30 s | 不执行，不应答，直接确认。网关用新的 `id` 重新注册 |
| `sys.ack = 0` | 执行，不应答 |

## 9. 事件

**生产**

| subject | 变化 | 生产者 |
|---|---|---|
| `iot.up.{p}`，`SUB_LOGIN` / `SUB_LOGOUT` | 首次产出。`auth.method = sub`，`connection_id` 为网关连接，`gateway_id` 非空 | connector |
| `dom.device.device.changed` | `CHANGE_TOPOLOGY = 6` | device |
| `dom.device.device.access_revoked` | `REASON_TOPO_REMOVED = 4` | device |
| `iot.trace.{p}`，`ConnectionTrace` | 追加 `gateway_id = 18`，直连设备为空。子设备上下线写 `CONNECTED` / `DISCONNECTED`，`auth_method = sub`，`gateway_id` 取网关设备 ID，代理发布与订阅被拒绝的记录同样填写 | connector |

**消费**

| durable 或订阅 | 过滤 | 幂等依据 | 参数 |
|---|---|---|---|
| `device-request`（新增） | `iot.evt.*.req.topo.>`，另两类见[设备数据与文件](p4-device-ops.md) | `topo/*` 比较归属与 `topology_request_at`。`sub/register` 用 inbox，并比较 `topology_request_at` 与 `registered_at`，超过 30 秒的不执行 | 与配置、标签请求共用一组参数，见[设备数据与文件](p4-device-ops.md)第 9 节。逐条处理，每分区并发 8，MaxDeliver 8 |
| `connector-dom-device`（既有） | `access_revoked` | 水位取大，踢线比较 `did` 与 `rev` | 改为批量，见第 5.11 节 |
| processor 的 core 订阅（新增） | `dom.device.device.changed` | 缓存按 `revision` 失效 | 重连后清空子设备缓存 |

**拓扑请求在各处崩溃的结果**

| 崩溃位置 | 结果 |
|---|---|
| 事务提交前 | 没有变化，重投后完整执行 |
| 提交后、应答前 | 重投时归属已符合，不再产生事件与通知，30 s 内补发应答 |
| 应答后、确认前 | 同上，网关收到两次相同 `id` 的应答，忽略第二次 |
| 重投晚于同一子设备的更新操作 | `receive_time` 较早或相同，请求仍需改变归属时回 409 |
| `sub/register` 重投已超过 30 s | 直接确认，不生成密钥，不应答 |

子设备上下线经 processor 产出带 epoch 的 `STATUS` 事件，与直连设备相同。command 的离线补发、[Jobs](p4-jobs.md) 等待上线的执行和影子补发都由它触发。

**乱序**由第 5.1 节裁决。两个网关争抢同一台子设备，接收时刻较晚的有效挂载胜出。同刻只有先提交者能成功挂载。

## 10. 容量评估

基线取 M1（10 万连接、1 万条/秒、4 个接入节点）。

| 维度 | 数值 | 依据 |
|---|---|---|
| 单网关登录 1500 台 | 约 3.5 s | 推算：受每节点建会话令牌 425 条/秒限制。登记本身实测 1.04～1.13 s（每台 5 次往返、并发 8）。认证上下文未缓存时按每产品 600 次/秒回源，约 2.3 s，与登记同时进行，不是瓶颈 |
| 单网关级联下线 | 条目释放 0.18 s，`SUB_LOGOUT` 提交约 3.5 s | 前者实测，后者按 425 条/秒推算 |
| 节点会话总数 | 50,000，直连与子设备合计 | 回收者实测 5 万条 29.5 s，低于 30 s 目标 |
| 子设备会话的 Valkey 内存 | 589 字节/台，100 万台约 560 MiB | 实测 3 万条，含条目、epoch 计数与索引成员 |
| 订阅树内存 | 每条过滤器 1.94 KB，索引另加 124 字节 | 实测约 10 万条共 196 MiB。节点 5 万台子设备、每台 2 条时即为此规模 |
| 网关下行匹配 | 0.37 µs/条 | 实测，见第 5.8 节 |
| 主动复核 | 5 万会话 ÷ 300 s = 167 次/秒 | 低于节点限速 500 次/秒 |
| 吊销 | 约 800 条/秒/副本 | 按实测 50 条 60 ms 推算 |
| `device_notice` | 稳态接近空表。整个 M1 每日 1 万次归属或状态变更时，日增删 2 万行 | 假设 |
| 归属索引 | 100 万台约 70 MB | 推算，每项约 70 字节 |

节点内存：子设备会话没有套接字和协程，单个开销低于直连连接的 52.7 KiB。会话总数不变时，增加的主要是上表 196 MiB 的订阅，仍在 4 GiB 容器限额内。

**瓶颈**：首先到达的是建会话令牌。它由 UPLINK 连接事件预算决定，提高前须先修订 P2 契约。其次是节点会话总数，扩容方式是增加节点。

实测环境为同机 WSL2 容器，宿主负载约 10，不能作为生产吞吐承诺。1500 台登录、5 万混合会话的回收与内存由 GW-15 复测。

## 11. 可靠性

| 故障 | 结果 | 恢复 |
|---|---|---|
| connector 节点 `kill -9` | 已登录会话由回收者以 `gateway_offline` 下线。正在处理的 `combine` 没有应答 | 网关重连后重新登录。防抖期内完成则没有离线事件 |
| device 不可用 | 认证上下文命中且无需否定结论的登录仍成功，其余回 503。`topo/*` 留在 EVENTS。`history/post`、`pack/post` 在子设备缓存未命中时，前 3 次投递重投，从第 4 次起回 503 | SDK 退避重试，消费者继续 |
| Valkey 不可用 | 登录 503。在线子设备的上行不受影响，指令无法寻址。`pack/post` 在前 3 次投递时重投，从第 4 次起以归属成立且设备启用为准接受 | 对账恢复条目 |
| Valkey 数据丢失 | 条目由周期对账从本地会话恢复，含 `conn` 与 `gw` | 一个对账周期内 |
| UPLINK 分区不可提交 | 该分区的子设备登录 503，已有子设备的 `SUB_LOGOUT` 重试 | 分区恢复 |
| 吊销控制消息丢失 | 水位拒绝旧上下文，`access_revoked` 重投，主动复核 5 分钟内发现 | 自动 |
| 派发器崩溃 | 租约 30 s 后由其他副本继续，可能重复一次 | 自动 |
| `claim` 应答丢失 | 是否登记成功未知，该子设备回 503，网关重发登录 | 核对表按实际条目补发下线并释放，见第 5.12 节 |
| 通知过期 | 网关没有收到变更通知。登录得到 6202、6204 或 6201，代理上报被拒绝 | 网关按结果码处理，或 `topo/get` |
| processor 缓存过期前广播丢失 | 历史补传最多多接受一个缓存有效期，默认 5 分钟 | 到期后重新核实 |

**超时与重试**

| 调用 | 超时 | 重试 |
|---|---|---|
| connector → device 认证上下文 | 沿用 `deviceclient` | 批次时限内不重试，由网关重发 |
| connector → device `CheckAttachedProducts` | 500 ms | 订阅时不重试，回 0x83 |
| processor → device `BatchResolveSubDevices` | 500 ms | 前 3 次投递 NAK 退避，从第 4 次起得出结论，见第 5.13 节 |
| device → connector `iot.down.{node}` | 2 s | 派发器 1 s 后重试 |
| alarm → device `BatchGetDeviceGateways` | 500 ms | 当次记为未知，30 s 内重查 |

**提交点**：归属以 PG 事务提交为准。子设备在线以 `claim` 成功为准，应答在此之后。通知以 `device_notice` 写入为准，送达不作保证。

**一致性检查**：归属数量由查询得出，没有可能漂移的计数。会话与归属的偏差由复核发现，按原因计入 `iot_connector_sub_logouts_total`。

## 12. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 子设备登录和挂载都验证子设备签名。网关只能证明自己持有子设备密钥，不能凭网关身份登录任意子设备 |
| 授权 | 代理发布要求本连接在线，代理订阅要求归属成立。平台 API 对网关和子设备分别校验对象权限 |
| 多租户 | 产品租户与网关租户不同时，挂载与登录回 6206，注册回 6600，都不说明原因。内部方法用 `tenant_id` 开事务并受 RLS 约束。下行核对租户、设备、网关三者 |
| 敏感字段 | 子设备签名、`deviceSecret` 不写日志、追踪、`msg_log` 与审计 |
| 审计 | 平台挂载、解除各一条，附设备列表。设备侧每个改变归属的请求一条，操作者 `system:device`，附网关与子设备 |

| 威胁 | 场景 | 对策 |
|---|---|---|
| 伪装 | 用截获的签名对象登录 | 登录还要求归属本网关，`et` 限制有效期。重置密钥立即失效 |
| 伪装 | 用截获的签名对象 `topo/add` 抢走子设备 | 限同一租户内的已认证网关。旧网关收到通知，操作有审计。彻底阻断需要重置密钥 |
| 篡改 | 网关在 `pack/post`、`history/post` 中填写他人设备 | 逐个核实归属，任一不符整条拒绝 |
| 伪装 | 直连设备在自己的 Topic 上发布 `topo/add` 或 `sub/register`，给自己挂载子设备 | device 核对发布者的产品节点类型，不是网关回 403。connector 的 ACL 只校验 Topic 属于发布者 |
| 篡改 | 重放积压的旧 `sub/register`，使新密钥失效 | 超过 30 秒的只确认，不注册。30 秒内早于最近一次注册或归属请求的回 409 |
| 抵赖 | 否认改挂 | 审计含新旧网关 |
| 信息泄露 | 用登录错误码枚举设备 | 只在同一租户内可区分 6200 与 6201。每连接 60 秒 300 次失败后不再查询 |
| 信息泄露 | 解除归属后继续收到数据 | 投递前核对会话，解除后子设备会话已结束 |
| 拒绝服务 | 大批量登录或拓扑请求 | 每连接串行、队列 32、节点并行 512、报文 64 KiB、拓扑每网关 5 次/秒 |
| 拒绝服务 | 大量订阅 | 单网关 3200 条，匹配耗时与数量无关 |
| 权限提升 | 其他服务伪造生命周期通知 | connector 按类别核对 `ce-source`，NATS 只授权 device、command 等发布 `iot.down.*` |

不访问外部地址，不执行租户脚本。

## 13. 监控告警

| 指标 | 类型与标签 | 说明 |
|---|---|---|
| `iot_connector_sub_sessions` | Gauge | 本节点在线子设备会话 |
| `iot_connector_sub_logins_total` | Counter，`result` | `ok`、`unchanged`、`product`、`not_found`、`signature`、`not_attached`、`disabled`、`limited`、`unavailable` |
| `iot_connector_sub_logouts_total` | Counter，`reason` | 第 6.2 节的原因 |
| `iot_connector_combine_duration_seconds` | Histogram，`action` | 从收到到应答 |
| `iot_connector_combine_rejected_total` | Counter，`reason` | `too_large`、`malformed`、`queue_full` |
| `iot_device_topology_changes_total` | Counter，`action`、`source` | `attach`、`move`、`detach`；`device`、`platform`、`register`、`gateway_deleted` |
| `iot_device_notices_total` | Counter，`kind`、`result` | `written`、`no_session`、`not_subscribed`、`not_needed`、`expired`、`error`，每条通知只计最终结果 |
| `iot_device_notice_oldest_due_seconds` | Gauge，`kind` | 最早到期未发送行的等待时长，每 15 s 采样 |

拓扑与注册请求的次数、耗时、应答结果和积压告警 `IotDeviceRequestLagHigh` 使用[设备数据与文件](p4-device-ops.md)第 14 节的定义，标签 `method` 取 `thing.topo.add`、`thing.topo.delete`、`thing.topo.get`、`thing.sub.register`。

标签不含设备、网关、租户标识。日志在消费者和派发器边界各记一次失败，带 `tenant_id`、`gateway_id`、`method`、`mid`。追踪增加 span `connector.combine`、`device.topology`、`device.notice.send`。

| 告警 | 条件 | 级别 | runbook |
|---|---|---|---|
| `IotConnectorSessionsNearLimit` | （直连连接 + 子设备会话）÷ `max_sessions` > 85%，10 分钟 | warning | `docs/ops/runbooks/connector/iot-connector-sessions-near-limit.md` |
| `IotConnectorSubLoginFailureBurst` | `signature`、`not_attached` 合计占比 > 50% 且 > 10 次/秒，10 分钟 | warning | `docs/ops/runbooks/connector/iot-connector-sub-login-failure-burst.md` |
| `IotConnectorSubLoginUnavailable` | `unavailable` 占比 > 5%，5 分钟 | critical | `docs/ops/runbooks/connector/iot-connector-sub-login-unavailable.md` |
| `IotDeviceNoticeBacklog` | `iot_device_notice_oldest_due_seconds` > 30，5 分钟 | warning | `docs/ops/runbooks/device/iot-device-notice-backlog.md` |

看板：`iot-connector.json` 增加「子设备会话、登录结果、下线原因、combine 耗时」一行，`iot-device.json` 增加「拓扑请求、通知结果与积压」一行。

| SLI | 目标 | 窗口 |
|---|---|---|
| 子设备登录中结果不是 `unavailable` 的占比 | 99.9% | 30 天 |
| `combine/batch_login` 在 5 s 内应答的占比 | 99% | 30 天 |

就绪检查：device 的派发器在 Valkey 或 NATS 不可用时重试，不影响就绪。connector 的就绪条件把「会话总数未达上限」加入现有的连接数条件。

## 14. 配置

| 服务与键 | 默认 | 范围 | 说明 |
|---|---|---|---|
| connector `features.sub_devices` | `false` | — | 关闭时 `combine/*` 回 501。修改后滚动重启生效，重启时网关连接断开，子设备以 `gateway_offline` 下线 |
| connector `mqtt.max_sessions` | 50000 | 1～`reaper.rate × 30` | 直连与子设备会话合计，且不小于 `mqtt.max_connections`。到达上限时直连 CONNACK 0x89，子设备 503 |
| connector `mqtt.max_gateway_subscriptions` | 3200 | `max_subscriptions`～5000 | 网关连接的订阅数 |
| connector `downlink.gateway_rate` | 500 | `downlink.rate`～2000 | 网关连接的下行合计，条/秒 |

- connector 的认证上下文缓存（`deviceclient`）容量由 `max_connections` 改为 `max_sessions`。证书缓存仍为 `max_connections`，子设备不使用证书。
- 每连接队列 32、批内并行 8、节点并行 512、批次 8 s、失败窗口 300 次、派发器的扫描间隔、租约与并行度都是代码常量。它们由协议上限和上文容量推导，没有需要按环境调整的依据。
- `sub_devices_per_gateway` 不得高于 1500。订阅上限与 `topo/get` 的应答大小按 1500 推导。

## 15. SDK 与 simulator

### 15.1 Go SDK

`sdk/device-go` 增加 `Gateway`，内部持有一个 `Client` 作为网关自身的连接。现有 `Client` 的公开方法不变。

```go
// Gateway 管理一条网关连接及其代理的子设备。
func NewGateway(cfg Config, opts ...Option) (*Gateway, error)

func (g *Gateway) Client() *Client
func (g *Gateway) Run(ctx context.Context) error
func (g *Gateway) Add(cfg SubConfig) (*SubDevice, error)          // 本地加入，在线时立即登录
func (g *Gateway) Remove(productKey, deviceName string) error      // 登出并停止代理
func (g *Gateway) Attach(ctx context.Context, subs ...SubIdentity) error
func (g *Gateway) Detach(ctx context.Context, subs ...SubID) error
func (g *Gateway) Topology(ctx context.Context) ([]SubID, error)
func (g *Gateway) RegisterSubs(ctx context.Context, ids ...SubID) ([]SubIdentity, error)
func (g *Gateway) ReportPack(ctx context.Context, p *Pack, opts ...ReportOption) (*Receipt, error)
func (g *Gateway) OnTopologyChange(func(TopologyChange))

// SubDevice 提供与 Client 相同的上报与下行处理方法。
func (s *SubDevice) State() SubState
func (s *SubDevice) WaitOnline(ctx context.Context) error
```

- `SubDevice` 与 `Client` 共用 Topic 拼接、物模型校验、下行路由和去重的内部实现。全部子设备共用网关的待发队列与流量配额。
- **连接后的次序**：网关自身订阅成功 → 每批 50 台依次执行 `batch_login`、订阅成功成员的两个过滤器 → 该批恢复上报。前一批的应答返回后才发下一批。
- 子设备未在线时，上报返回 `ErrSubOffline`，启用离线缓存时写入缓存。
- 代理上报收到 PUBACK 0x87 或应答 6203 时，重新登录该子设备后再发送。平台吊销与重新挂载交错时，这一步让会话自行恢复。
- 登录结果处理：6202 在最近 60 秒内挂载成功的子设备按 1、2、4 s 重试三次。6200、6201、6204、6206 停止重试并回调。429、503 与应答超时按 1～30 s 退避。501 表示平台未启用子设备，本次连接内不再登录，下次连接时重试。连续 3 批全部成员 503 时断开重连，以便换到其他节点。
- `thing/disable`、`topo/change(disable、delete)` 停止代理。`enable` 恢复登录。`credential_reset` 丢弃密钥并回调应用。`delete` 移除子设备。
- `RegisterSubs` 对同一批并发调用只保留最后一次请求的应答中的密钥。收到 409 或没有收到应答时用新的 `id` 重新注册。

**离线缓存**（直连与网关通用）：新增包 `sdk/device-go/history`，只用标准库，`WithHistory(store)` 启用。

- 目录下为只追加的分段文件，每段 8 MiB。每条记录含长度、CRC32 和一组「身份、属性点、事件点」。单独的位置文件记录已确认的段与偏移，用临时文件改名更新。
- 默认上限 512 MiB，可设 8 MiB～64 GiB。写满时删除最旧的一段并回调丢失的条数和时间范围，不静默丢弃。
- 离线时提交的 QoS1 上报写入文件并同步到磁盘后返回，`Receipt.Buffered = true`。在线时已写出但连接断开、未确认的上报也转入文件。
- 恢复在线后，按写入次序合并为 `history/post`，每条 ≤ 500 点、≤ 50 台、≤ 200 KiB。一次只发一条，收到 200 后推进位置。速率不超过 `SendRate` 的一半，实时上报优先。
- 429、503、应答超时以相同内容重试。6202 表示某台子设备已解除归属，把该条拆成单台分别发送，被拒绝的回调应用后跳过，其余继续。
- 打开时遇到末尾不完整的记录截断并继续，中间的 CRC 错误返回错误，由应用决定是否放弃该文件。
- 确认丢失时会重复补传。属性按时间戳覆盖，事件可能重复一条，与协议的至少一次语义一致。

### 15.2 simulator

- 场景文件的 `groups[]` 增加 `gateway: {subs, sub_product, login_batch, pack}`。`count` 仍为网关数，子设备凭据由 `provision` 创建、挂载并写入凭据文件。
- 上行账本、在线核对、指令核对按子设备 ID 统计，与直连设备使用同一套检查。
- 新动作 `prefill_history`：按时间片把过去一段时间的数据直接写入离线缓存，用来在几分钟内验证 24 小时补传。

| 场景 | 内容 | 通过条件 |
|---|---|---|
| `p4-gateway-steady` | 1 台网关 1500 台、30 台网关各 50 台，合计 500 条/秒，`pack/post` 与单条混合，30 分钟 | 无丢失，PUBACK P99 达到 P2 门槛，登录 ≤ 10 s |
| `p4-gateway-node-kill` | `kill -9` 网关所在节点。A 组防抖 60 s 并立即重连，B 组停止重连 | A 组零 `OFFLINE`。B 组每台一次 `OFFLINE`，时刻符合租约加防抖 |
| `p4-gateway-revoke` | 稳态下禁用、重置、解除各 100 台 | 目标 5 s 内下线，网关连接与其他子设备零中断 |
| `p4-gateway-backfill` | 预填 24 小时数据，重启进程后补传 | 逐点核对无缺失，实时上报延迟达标 |

## 16. 测试

| 层 | 用例 |
|---|---|
| `protocol` 单测与 fuzz | 签名对象转 `Password` 与 TV-3 向量一致。非法 `clientId`、`et`、大小写签名。`topo`、`combine`、`sub/register` 报文解析 fuzz |
| `pkg/session` | `gw` 与 `conn` 的四种组合，损坏条目不按缺失处理 |
| `pkg/downlink` | 每个类别的允许来源与拒绝来源，处理函数能取得来源 |
| device biz | 第 5.1 节 `topo/add`、`topo/delete` 两张判定表逐行，一批中第 1 台 6201、第 2 台 6200 时顶层 `code` 为 6201。第 5.1 节三种次序中 `m1` 都得到 409，归属与 `m2` 的 200 一致。结果为 200 而归属没有改变时，只有 `topology_request_at` 变化，`revision` 与 `gateway_changed_at` 不变，不产生事件、通知与审计。改挂的两份事件。整批失败不写入，两个时刻也不变。直连设备在自己的 Topic 上发布 `topo/*`、`sub/register` 得到 403 |
| device 注册 | 重投命中 inbox 时不扣限速、不生成新密钥，四种结果各一例（返回密钥、已激活、已删除、归属已变）。30 秒内早于后一次注册或拓扑请求的消息得到 409，新密钥仍有效。平台创建子设备或重置密钥之后重放超过 30 秒的死信，密钥不变，没有应答。等待行锁期间超过 30 秒时回滚。超过子设备数时没有留下设备与计数 |
| device 集成 | 1499 台时两个请求并发各加 1 台。挂载、改挂、删除网关、影子批次、首次激活批次并发执行，死锁计数为 0 且归属唯一。RLS 隔离 |
| 通知派发 | 同一次序键的次序、租约到期接管、合并写入与过期。影子行不等待也不阻塞同一设备的其他通知。内容函数的三种返回值。节点无响应者重试，条目回收后按没有会话删除 |
| connector biz | 第 5.5 节判定表逐行。批内重复。网关关闭与登录并发。`pending` 期间踢线。级联只结束一次。同网关与跨网关接管的原因。摘流名额。`claim` 结果未知时回 503 且不留下在线状态 |
| connector 集成（真实 Valkey） | 新 `claim` 与 `reconcile` 参数。FLUSHALL 后恢复 `conn` 与 `gw`。条目缺失而 epoch 计数更高时按第 5.12 节处理。回收者对混合条目产出正确的信封 |
| connector 集成（MQTT） | 3010 条订阅的登录与下行。解除归属后不再投递指令、仍投递生命周期通知。5.0 与 3.1.1 下未登录子设备的上行 |
| 吊销 | 50 条一批中单个节点无响应只重投对应消息。漏收广播的副本用旧上下文登录被水位拒绝，回源后回 6202 |
| processor | 第 5.13 节全部分支，含网关已断线后处理的 `pack/post`。device 或 Valkey 不可用时，第 3 次投递仍重投，第 4 次投递得出表中的结论。`SUB_LOGOUT(e1)` 晚于 `SUB_LOGIN(e2)` 到达时不产出 `OFFLINE` |
| command | 子设备在线、离线补发、换网关后 `gateway_id` 随会话更新 |
| alarm | 网关离线抑制、改挂、归属查询失败 30 s 后放行、同桶多个网关、父恢复唤醒 |
| SDK | 断网、重启、段轮转、写满、尾部损坏、6202 拆分。`credential_reset` 后停止代理 |
| e2e（`test/e2e/gateway_test.go`） | 注册 → 挂载 → 登录 → 打包上报 → 指令 → 禁用与通知 → 启用 → 改挂 → 删除，全程经 apigw 与 SDK |

### TLA+ 模型

[TopologyOrder](tla/edge/TopologyOrder.tla) 用 2 个网关、1 台子设备、3 个可反复投递的请求检查成功请求的归属与同刻水位。接收时刻不同、挂载与解除同刻各探索 5 个不同状态。模型不含平台操作、密钥、签名或批次。其他模型和故障场景见[验证附录](tla/edge/README.md#网关与子设备)。

GW-4 集成测试令挂载、解除的原始时间不同但截断后相同。两种提交顺序都要覆盖，包括首次 200 没有改变归属、同刻重投、另一网关以更晚时刻改挂后旧挂载重投。另测同刻的代注册与解除冲突，整批回滚且密钥不变。

[Registration](tla/edge/Registration.tla) 用同一未激活子设备、2 个注册请求和 1 次上线检查代注册。接收时刻依次增加时 132 个状态，同刻时 96 个状态。R2 已提交后 R1 不能再次换代，未覆盖发送与接收先后相反、整批提交与 SDK 应答处理。GW-4 验证同刻的两种提交次序，只有首次提交成功，另一请求回 409。验证 R2 先成功时晚到的 R1 结果被忽略，R1 先成功时 R2 冲突后网关以新 `id` 重试。原消息重投命中 inbox 不再换密钥。

## 17. 发布与回滚

次序是[契约第 10 节](p4-contracts.md#10-上线顺序与开关)的一部分，本专题涉及：

1. **契约与共享库**：追加 proto 字段、`pkg/session`、`pkg/downlink`。旧版本忽略新字段。
2. **data-writer、alarm**：data-writer 先识别 `ConnectionTrace.gateway_id`。alarm 全部升级后才使用 `by_gateway`。device 升级之前归属查询失败，按 `SUPPRESSION_UNKNOWN` 处理，子设备离线通知最多推迟 30 s，不会丢失。
3. **connector 全部副本**，开关关闭。新版本能处理子设备条目和新的控制原因。必须先于 device，否则旧 connector 收到 `REASON_TOPO_REMOVED` 会把消息送入死信。
4. **device、command**：device 先执行迁移（三列、约束、并发建索引、`device_notice`），再发布服务。旧版本不认识新列，写入不受影响。滚动期间旧版本删除网关不会清空子设备的归属，新版本把它视为未挂载，见第 5.4 节。
5. **processor 全部副本**。
6. 核对 `device-request` 已建立，打开 processor `features.device_requests` 与 `features.split_uplink`，再打开 connector `features.sub_devices`。
7. 先在一个试点租户接入一台网关，观察登录失败率、下线原因和通知积压 24 小时，再开放。

**回滚**：回退 alarm 前先停用使用 `by_gateway` 的策略，旧版本不认识设备列为空的抑制关系。其余部分按下列次序，各单元的完整前置条件见[部署与运维第 5.5 节](p4-operations.md#55-回退矩阵)：

1. 关闭 command 的 `features.jobs`，再关闭 connector 的 `features.sub_devices` 并滚动重启全部 connector，等 `iot_connector_sub_sessions` 归零、回收者没有待处理节点。旧版本 connector 把 `gw` 非空的条目判为损坏并保留，残留会造成幽灵在线。旧版本 device 不返回归属，子设备会话若仍在线，会在复核时以 `topo_removed` 结束并立即产生离线事件。
2. 关闭 processor 的 `features.split_uplink` 与 `features.device_requests`，等 `device-request` 没有积压。
3. 回退 device。新列与新表保留，不执行 down 迁移，`device_notice` 残留行可直接清空。
4. 等 `connector-dom-device` 没有积压，最后回退 connector。旧版本 connector 只接受来源为 processor 的系统应答和来源为 command 的下行，会丢弃 device 的应答与通知；收到 `REASON_TOPO_REMOVED` 时会把消息送入死信。因此不能在前三步完成之前回退它。

## 18. 实施任务

| 编号 | 内容 | 依赖 | 完成条件 |
|---|---|---|---|
| GW-1 | proto 追加字段、枚举与 `ListSubDevices`、`AttachSubDevices`、`DetachSubDevices` 三个北向方法的声明（含 `ConnectionTrace.gateway_id`）、错误 reason，`pkg/session` 条目一致性，`pkg/downlink` 来源与服务名，`devicesign` 从签名对象构造 `Password` | 契约冻结 | `buf breaking` 通过，对应单测与 fuzz 通过，旧条目仍可解析 |
| GW-2 | device 归属：迁移、加锁次序、首次激活批次的加锁方式、限额、三个内部方法、认证上下文、删除网关与子设备、北向接口与审计 | GW-1，配额缓存 | 第 16 节 device biz 与集成用例通过，1499 并发用例通过，混合并发用例死锁计数为 0，PG-46 例外写入规范 |
| GW-3 | `device_notice`（含 `shadow_method`）与派发器，拓扑与生命周期通知，内容函数的登记接口。device 发布 `iot.down.*` 的 NATS 授权与 Valkey 用户 `device` 在 DO-3、CR-2 已建立时沿用，否则随本任务提交 | GW-1、GW-2 | 第 16 节通知派发用例通过，在全栈中由 device 的账号发出并收到 `WRITTEN`。影子专题可直接使用 |
| GW-4 | `device-request` 中的 `topo/*` 与 `sub/register` | GW-2、GW-3，processor 转发，凭据注册用例，消费者骨架（[设备数据与文件](p4-device-ops.md) DO-3） | 每个崩溃位置的重投用例与第 16 节 device 注册用例通过，日志与追踪中无密钥 |
| GW-5 | connector 子设备会话：`claim`、`reconcile`、combine、接管、级联、复核、摘流、`max_sessions`，填写 `ConnectionTrace.gateway_id` | GW-1、GW-2 | 第 5.5、5.6、5.12 节用例通过，`-race` 通过 |
| GW-6 | 回收者处理子设备条目，`connector-dom-device` 改批量，登记两份参数表 | GW-5 | 混合 5 万条回收 ≤ 30 s，1500 条吊销 ≤ 5 s |
| GW-7 | 代理 ACL、订阅归属与上限、匹配索引、广播产品集合、下行路由与回执。device 的 `internal.callers` 增加 connector 的 `device:subDevice:check` | GW-5 | 3010 条订阅的匹配 ≤ 2 µs，ACL 表逐行用例通过 |
| GW-8 | `pkg/deviceclient` 子设备缓存（容量与有效期由调用方给出）与 processor 核实规则，含第 4 次投递的结论。同时提交 processor 到 device 的调用方向、device 侧的验签公钥与 `device:subDevice:resolve`，以及 processor 订阅 `dom.device.device.changed` 的 NATS 授权 | GW-2 | 第 5.13 节全部分支通过，全栈中 processor 以自己的身份调用 `BatchResolveSubDevices` 并收到失效广播。供数据面专题调用 |
| GW-9 | command 填写 `gateway_id` | GW-1 | C-N-3 用例通过 |
| GW-10 | alarm 自动父子。device 的 `internal.callers` 增加 alarm 的 `device:deviceGateway:read` | GW-2 | 第 5.14 节六条规则各有用例 |
| GW-11 | SDK `Gateway` 与 `SubDevice` | GW-4、GW-7 | 接口示例、断线重登与通知处理用例通过，覆盖率 ≥ 80% |
| GW-12 | SDK 离线缓存 | 数据面 `history/post` | G7 通过，段文件 fuzz 通过 |
| GW-13 | simulator 网关组、`prefill_history`、四个场景 | GW-11、GW-12 | `make load SCENARIO=<场景名>` 可运行并给出判定 |
| GW-14 | 指标、看板、告警、SLO、runbook。本专题各任务已提交的 NATS、Valkey 授权与调用方向的 Helm 渲染、越权反例与汇总核对，规范登记表核对 | GW-3～GW-10 | 告警规则测试通过，每个告警有 runbook。Compose 与 Chart 的授权一致，未授权的发布、订阅与调用全部被拒绝 |
| GW-15 | e2e 与容量、故障验收 | 全部 | G1～G7 逐条留证，实测值写回第 10 节 |

NATS 与 Valkey 授权、调用方向与验签公钥、durable 登记随首次使用它们的任务提交，不等到 GW-14，否则全栈联调会被拒绝访问。`device-request` 的授权与五处登记由 DO-3 完成，见[总览第 5.1 节](p4.md#51-批次)。

规范修改随任务进行：`messaging-nats.md`（durable、`connector-dom-device` 参数、processor 的 `changed` 订阅、MQ-32 分类）随 GW-4、GW-6、GW-8；`database-postgresql.md` 的 PG-46（父行锁内计数）随 GW-2，PG-28 清单（派发器枚举到期租户）随 GW-3；`testing.md` 随验收专题。

### 18.1 移交项归宿

| 移交项 | 归宿 |
|---|---|
| CN-N-1、共享契约 D8 与 §5.12、§7.2、§7.3 | 第 5.5～5.9、5.12 节，GW-5～GW-7 |
| CN-N-2 | 第 5.12 节，GW-6，场景 `p4-gateway-node-kill` |
| D-N-7 | 第 5.1～5.4、5.10 节，GW-2～GW-4。存储由「拓扑表」改为子设备行的列 |
| D-N-11（子设备数） | 第 5.3 节，GW-2。限额数值归[配额与计量](p4-quota.md) |
| D-N-10（公共部分） | 第 5.2 节，注册规则归[设备凭据](p4-credentials.md) |
| D-N-5（拓扑部分） | 第 5.4 节，其余归[清理与注销](p4-purge.md) |
| D-N-25（衔接） | 第 5.14 节。归属不进入规则范围日志，规则不提供网关选择器 |
| PR-N-2（身份核实） | 第 5.13 节，GW-8。拆分归[数据面](p4-dataplane.md) |
| C-N-3 | 第 5.14 节，GW-9 |
| AL-N-2、告警 Q3 | 第 5.14 节，GW-10。多级环不存在，见第 3 节 |
| S-N-1 | 第 15.1 节离线缓存，GW-12 |
| S-N-2（网关部分） | 第 15 节，GW-11、GW-13 |
| data 设计 §8.1 的网关列（`msg_log`、`conn_log`） | 列与查询归[数据面](p4-dataplane.md)第 9 节，connector 填写 `ConnectionTrace.gateway_id` 见第 9 节，GW-5 |
| 规则设计中的「网关拓扑联动」 | 移出范围，理由见第 3 节。属性、上下线与消息触发对子设备照常可用 |
| ADR-0035 的子设备验证项 | 第 5.11、16 节，GW-5、GW-6 |
| 总体设计中 simulator 的网关子设备、告警的自动父子抑制 | 第 15.2 节与 GW-13，第 5.14 节与 GW-10 |
| 总体设计 §11 场景 2（子设备）、TEST-41 | GW-15 |

## 19. 开放问题

| 编号 | 问题 | 建议 | 影响 |
|---|---|---|---|
| GQ1 | 签名有效的 `topo/add` 是否允许直接改挂，即[契约第 13 节](p4-contracts.md)的 Q13 | 已定：允许，并通知旧网关 | 协议不需要「已挂载到其他网关」的错误码 |
| GQ2 | 子设备多的网关需要更长的离线防抖。是否由平台在创建子设备产品时给出 30 s 建议值 | 只在文档与控制台提示，不改默认 5 s | 默认值改变会推迟所有新产品的离线判定 |

## 20. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |
