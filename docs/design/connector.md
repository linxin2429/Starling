# connector 服务设计（connector-mqtt）

| 项目 | 内容 |
|---|---|
| 服务 | `services/connector`（一个模块、一个 `cmd/connector`；P2 部署单元 `connector-mqtt`，P6 按配置增加 http、coap、tcp，LAY-11） |
| 负责人 | connector 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | **待评审** |
| 日期 | 2026-12-24 |
| 实施阶段 | P2「connector-mqtt」；第 3 节逐项标注 P2 实现与后移到 P4、P5、P6 的部分 |
| 关联 ADR | 已接受：ADR-0007（嵌入 mochi）、ADR-0008（提交点与 epoch）、ADR-0017（Valkey 与按服务 ACL）、[ADR-0020](../adr/0020-mochi-jetstream-puback-verification.md)（提交方式、会话接管、mochi fork）、[ADR-0023](../adr/0023-ratelimit-self-implemented-gcra.md)（GCRA 限流）、ADR-0026（core 广播例外）、ADR-0027（服务身份）、ADR-0033（产品配置缓存）、[ADR-0035](../adr/0035-device-auth-context-distribution-and-revocation.md)（认证上下文与吊销）、[ADR-0039](../adr/0039-pki-device-certificate-binding.md)（证书绑定与吊销）、[ADR-0032](../adr/0032-apigw-delegation-read-audit.md)（代租户读审计）、[ADR-0043](../adr/0043-synchronous-audit-without-postgresql.md)（没有 PostgreSQL 的服务同步审计）。索引见 [ADR 索引](../adr/README.md) |
| 关联改动记录 | [0101 P2 connector-mqtt 设计与契约](../0101-connector-mqtt-design.md) |
| 上游设计 | [P2 数据面共享契约](data-plane.md)（下文称「共享契约」，跨服务契约以它为准）；[总体设计](../architecture/platform-design.md) §2、§5.1、§5.5～§5.8、§6「connector」；[设备协议](../protocol/device-protocol-v1.md) §2、§3、§4.7、§4.8、§10.1、§11、§14；[device 设计](device.md) §6.7、附录 A D-N-23；[pki 设计](pki.md) §5.3 |

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §3 规定按租户上报认证失败和连接抖动窗口。无法验证租户归属的事件只计入平台运维指标。

[0248](../0248-p3-scope.md) 在最终凭证校验失败时记录认证失败，在已认证会话异常断开且持续不超过 30 秒时记录短连接。缓存密钥首次不匹配后若回源验证成功，则不增加失败数。未知设备、限流、依赖失败、正常退出、计划排空与主动踢线均不计入对应业务样本。

每次启动生成独立 `boot_id`，认证与会话路径只更新分片内存计数。UTC 分钟结束时，8 个后台工作协程从容量为 4096 的队列取走封口窗口，使用稳定的 UUIDv4 请求号向 device 上报，每次最多 2 秒，最多 5 次且不超过窗口结束后 30 秒。首次参与、丢桶或未收到前桶确认都打断完整性。连续 4 个已确认的完整空闲零桶后，第 5 桶封口时仍无活动且无会话才一并上报 `retired=true`。收到确认后停止采样。退场请求在途时发生的活动从下一桶重建基线。用 `iot_connector_security_reports_total` 区分成功、重试与丢弃。

## 1. 背景

- **业务场景**：设备用 MQTT 3.1.1 或 5.0 连接平台，用一机一密签名或 X.509 证书认证，上报属性、事件与透传数据，接收属性设置、服务调用与广播。connector 是设备数据进入平台的第一站：把协议报文归一为 `UplinkEnvelope` 写入 UPLINK，把 `DownlinkMessage` 写给设备，并维护「哪台设备在哪个节点上、以第几代会话在线」这一事实。
- **现状与问题**：`services/connector` 不存在。ADR-0020 用原型验证了 mochi 与 JetStream 的组合，并列出必须由适配层或 fork 处理的上游缺陷；ADR-0035 规定了吊销协议；共享契约冻结了信封、注册表条目、subject 与消费者。以下问题由本设计给出答案：
  - 注册表、吊销水位、代标记的键布局与 Lua，对账与上线复核的具体规则；
  - UPLINK 不可提交时何时停止准入，积压的连接事件以什么速率恢复；
  - 节点租约丢失、Valkey 故障恢复时，如何不把健康节点当成宕机节点回收；
  - X.509 绑定与 CRL 的缓存，以及吊销的生效时限；
  - 每节点 NATS 凭据如何限定到自身节点；
  - mochi v2.7.9 的行为与协议不一致之处如何逐项处理。
- **与其他服务的关系**：上游是设备与四层负载均衡；同步依赖 device、product、pki、iam 的内部接口（均有进程内缓存）；异步下游是 processor（UPLINK）与 data-writer（TRACE）；command、processor 经 `pkg/downlink` 请求下发、经 `pkg/session` 读注册表。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 接入：MQTT 3.1.1 / 5.0，TCP、TLS、WS、WSS，QoS 0 / 1 / 2，PROXY protocol v1 / v2 | Paho 3.1.1、Paho 5.0 与 Paho Embedded C 在四种传输上完成连接、订阅、上下行与断开；协议 §2.10、§11.7 原因码表逐行有用例（5.0 与 3.1.1 各一） |
| G2 | 提交点：QoS1 / QoS2 的肯定确认只在 UPLINK PubAck 之后写出；失败时显式否定确认或断开 | 压测与故障注入中，收到成功确认的报文 100% 出现在 UPLINK（按 mid 核对）；NATS 停止 30 s 期间没有成功确认；单节点 1 万条/秒下提交时延 P99 < 100 ms |
| G3 | 会话唯一：同一设备任何时刻只有一个有效会话，epoch 单调（含 Valkey 数据丢失之后） | 同一 ClientId 在 4 个节点上并发连接 1000 次，最终只剩 epoch 最大的连接，注册表没有残留条目；删除计数器与条目后新 epoch 仍大于旧值；接管时延 P99 < 50 ms（本机，不含认证回源） |
| G4 | 无幽灵在线：节点 `kill -9` 后，未重连的设备按共享契约第 12.5 节的时限离线 | 单节点 5 万会话在租约过期后 35 s 内全部补发 `DISCONNECT(node_down)`；默认防抖 5 s 的产品 60 s 内离线；已在其他节点重连的设备没有离线事件 |
| G5 | 吊销：禁用、重置密钥、删除、租户停用、证书吊销后，已有会话断开且不能用旧凭证上线 | ADR-0035、ADR-0039 确认方式中 connector（MQTT）各项通过；正常路径 5 s 内断开；durable 停止、广播与踢线信号都丢失时，三类吊销各由主动复核、租户周期对账、CRL 周期复核在 5.5 分钟内断开（取不到 CRL 时的时限见第 6.5 节）；device、iam 或 pki 不可用时顺延到恢复后的首次复核 |
| G6 | 下行：只写给身份一致的当前会话，回执与实际写出一致，QoS1 指令产生「已送达」 | 第 6.11 节判定表的每个 `DeliveryResult` 与 `detail` 有用例；回 `RATE_LIMITED`、`ERROR`、`NO_SESSION` 的下行没有到达设备；共享契约第 7.3 节的同名重建用例通过 |
| G7 | 容量：P2 本机 10 万连接、1 万 msg/s 持续 30 分钟；单节点 5 万连接 | 4 个节点承载 10 万连接，零丢失，任一节点宕机或摘流时其余节点能接纳全部设备；单节点 5 万连接单独压测，常驻内存 ≤ 3 GiB；每轮对账在 30 s 周期内完成，其中 Valkey 读取累计 ≤ 10 s；重连恢复时限按第 12 节的三种口径分别达到 |
| G8 | 过载自保：限流、黑名单、在途上限、准入控制 | 协议 §11.6 每个维度有用例；单设备 1000 条/秒洪泛时，同节点其他设备提交时延 P99 增量 < 50 ms；一个 UPLINK 分区不可写时，其他分区的设备上下线与上报不受影响 |
| G9 | 优雅摘流：每秒断开不超过节点连接数的 1% | 滚动重启期间没有 `node_down` 信封；在途 QoS1 上行全部得到确认或由设备在新连接上重发 |
| G10 | 运维：会话查询与踢线 API、连接日志、指标、追踪、看板、告警、SLO、runbook | 越权矩阵覆盖两个 RPC；`IotConnector*` 告警规则测试通过；每条告警有 runbook |

## 3. 范围与非目标

### 3.1 职责的阶段归属

以总体设计 §6「connector」的职责清单为准：

| 职责 | 归属 | 说明 |
|---|---|---|
| MQTT 3.1.1 / 5.0，TCP / TLS / WS / WSS，QoS 0 / 1 / 2 | **P2 实现** | 第 6.1～6.3 节 |
| 一机一密签名认证 | **P2 实现** | 第 6.2 节 |
| X.509 认证（平台中间 CA 签发），指纹绑定与 CRL | **P2 实现** | 第 6.5 节，device 设计 D-N-23 |
| 发布与订阅 ACL：系统 Topic、自定义 Topic 类 | **P2 实现** | 第 6.7 节；网关代理子设备的规则随 P4，见[网关与子设备](p4-gateway.md)第 5.7、5.8 节 |
| 会话注册表、epoch、跨节点踢线、对账 | **P2 实现** | 第 6.1、6.3、6.9 节 |
| 吊销（设备、租户、证书）与主动复核 | **P2 实现** | 第 6.4～6.6 节 |
| 节点租约、回收者 | **P2 实现** | 第 6.10 节 |
| 上行提交点、下行、「已送达」回执、广播扇出 | **P2 实现** | 第 6.7、6.11 节 |
| 遗嘱转上行、上下行的 MQTT 5 属性映射 | **P2 实现** | 第 6.7、6.8、6.11 节 |
| 限流、连接频率、黑名单（部署文件）、PROXY protocol、优雅摘流、连接日志 | **P2 实现** | 第 6.12、6.13 节 |
| 管理 API：会话查询、踢线 | **P2 实现** | 第 9 节 |
| 管理 API：节点列表、连接统计、黑名单管理 | P5 | P2 由指标、看板与部署文件覆盖 |
| `combine/*` 子设备上下线 | **P2 冻结契约**，P4 实现 | P2 对网关直接回 `_reply` 501（协议 §3.2）。P4 设计见[网关与子设备](p4-gateway.md) |
| 动态注册（`register`） | P4 | P2 拒绝注册方式的连接：CONNACK 0x87（3.1.1 为 0x05）。P4 设计见[设备凭据](p4-credentials.md)第 5 节，`features.registration` 关闭时行为不变 |
| 租户 CA 与 JITP、证书轮换 | P4 | P2 只信任平台设备 CA。P4 设计见[设备凭据](p4-credentials.md)第 6～9 节，`features.jitp` 关闭时仍只信任平台设备 CA |
| 租户在线连接数配额 | P4，见[配额与计量](p4-quota.md)第 7 节 | P2 不计数、不检查（总体设计 §10「P2 范围边界」） |
| 国密 TLCP 监听 | P10 | — |
| HTTP、CoAP / LwM2M、泛化 TCP / UDP、云云对接 | P6 | 扩展点见第 4.3 节 |

### 3.2 非目标

- 不解析业务报文：物模型校验、去重、应答、防抖由 processor 完成；connector 只在 `combine/*` 上解析 `id` 用于回 501。
- 不缓存下行：离线排队与补发只在 command（协议 §11.5）。
- 不跨连接、不跨节点保持 MQTT 会话；不支持 retained 消息、共享订阅与设备间 broker 内通信。
- 不提供在线设备列表：注册表没有租户索引，使用 device 的 `ListDevices`（`state = STATE_ONLINE`）。
- 不执行租户脚本，不访问 PostgreSQL 与 TDengine。

## 4. 架构

### 4.1 组件与依赖

下图为 connector-mqtt 的内部组件与外部依赖，箭头为调用或数据方向。

```mermaid
flowchart LR
  DEV["设备"] -->|"MQTT / TLS / WS"| LB["四层负载均衡<br/>PROXY protocol"]
  subgraph svc["services/connector"]
    direction LR
    ENG["service/mqtt<br/>监听器 + mochi 引擎适配"]
    RPC["service<br/>gRPC 管理 API<br/>durable / core 订阅"]
    BIZ["biz<br/>认证 准入 会话 ACL<br/>上行 下行 事件 回收"]
    DAT["data<br/>注册表 限流 发布<br/>各服务客户端"]
    ENG --> BIZ
    RPC --> BIZ
    DAT --> BIZ
  end
  LB --> ENG
  APIGW["apigw"] -->|"gRPC"| RPC
  DAT --> VK[("Valkey<br/>会话 租约 限流")]
  DAT --> UP[["UPLINK_p / TRACE_p / AUDIT"]]
  DAT -->|"gRPC"| SVC["device product pki iam"]
  DOM[["DOMAIN"]] -->|"三个 durable"| RPC
  CORE[["core<br/>iot.down iot.node 广播"]] --> RPC
```

- `service → biz ← data`，`server` 是组合根。mochi 与 WebSocket、PROXY protocol 库只出现在 `internal/service/mqtt`；`biz` 只使用自己定义的接口与值类型。
- 监听与引擎属于传输层：把协议动作翻译为 `biz` 用例，把用例结果翻译为 MQTT 报文与原因码。原因码映射（第 6.2.3 节）只存在于这一层。
- 一个进程对外有四类端口：MQTT 1883（TCP）、8883（TLS）、8083（WS）、8084（WSS）；gRPC 9000 只供 apigw；管理端口 9090。

### 4.2 关键设计决策

| 编号 | 决策 | 理由与被否决的做法 |
|---|---|---|
| D1 | 上线登记用一段 Lua 完成：核对代标记、比较吊销水位、生成 epoch、写条目、返回旧会话；登记脚本不修改水位 | 一次往返，且「水位写入之后不能再基于旧上下文建立会话」由单线程执行保证。分两段执行会在两段之间留下竞态窗口。水位过高时由单独的脚本下调并更换代标记（第 6.4 节） |
| D2 | 节点 ID 为「节点名 + 每次启动的随机后缀」 | 进程在 15 s 租约内重启时，若复用旧 ID，旧进程的会话会被当作仍由存活节点持有，既不会被回收也不会被对账 |
| D3 | 回收节点前先写墓碑；目标节点的租约键连续 15 s 可读且仍不存在时才写 | 生产 Valkey 为 Cluster，各节点的租约键分散在不同分片。任一分片中断超过租约 TTL 后，其中的租约同时过期；恢复后必须等健康节点重写租约，否则会把它们的在线设备判为离线。回收者自己的续约正常，不能说明其他分片没有中断 |
| D4 | UPLINK 可提交状态按分区维护 | 设备固定映射到一个分区。按节点维护时，一个分区写满会让其他 7 个分区的设备也无法上线 |
| D5 | 连接频率在签名校验前后分别计数 | ClientId 不是秘密。只按 ClientId 计数时，攻击者用错误口令反复连接即可让合法设备在 60 s 内无法上线 |
| D6 | 下行直接写目标连接，不经 mochi 的主题扇出 | 目标是「当前会话」而不是「订阅了该主题的所有连接」；直接写能给出准确回执，并去掉按主题扇出时的全局串行 |
| D7 | 认证上下文是否可信，以「回源开始时间不早于本节点观测到该 slot 代号的时间」判断 | 与 ADR-0035「条目记录最近一次比较的代号」等价，缓存库不需要了解代标记；每个 slot 在本节点只存一个代号 |
| D8 | X.509 与口令使用同一 TLS 端口，服务端要求但不强制客户端证书 | 设备不必按认证方式区分端口；带有效证书的连接一律按 X.509 认证 |
| D9 | 每节点 NATS 凭据由进程启动时自签：scoped signing key 的权限模板把订阅限定到自身节点 ID | 节点 ID 每次启动变化，无法预先生成 `.creds`；auth callout 需要额外的在线组件 |
| D10 | 踢线的审计同步发布到 AUDIT 并等待 PubAck：执行前写「已请求」，执行后写实际结果（ADR-0043） | connector 没有 PostgreSQL，无法使用 outbox。只在执行前写一条时，没有执行的操作也会记为成功；只在执行后写时，发布失败就没有记录 |
| D11 | 登记成功后一定以 `DISCONNECT` 信封收尾，不论 CONNACK 是否写出 | 新条目可能覆盖了宕机节点上的旧会话，回收者不会再为旧会话补发离线信封。直接删除条目会使不再重连的设备一直显示在线 |

### 4.3 多协议扩展点

P6 的 HTTP、CoAP、TCP 部署单元复用同一模块，P2 只保证以下边界，不实现也不预留空代码：

- `biz` 的认证、会话登记、上行提交、连接事件、限流与 MQTT 无关：输入是 `ClientIdentity`、`SessionSpec`、`Uplink`，输出是带 `result` 的值，不含原因码。
- 新协议在 `internal/service/<protocol>` 增加传输实现，并实现 `biz.Conn` 接口（`Write`、`Close(reason)`）。
- `conf.Units` 决定本进程装配哪些部署单元；P2 只接受 `mqtt`。

## 5. 领域模型

| 概念 | 含义 | 关键字段与不变量 |
|---|---|---|
| 节点 `Node` | 一个 connector 进程实例 | `ID`（`^[a-z0-9_-]{1,64}$`）、租约状态。ID 不复用；被回收后不能继续登记会话 |
| 会话 `Session` | 一个已认证连接在本节点的状态 | `ClientID`（`{pk}.{dn}`）、租户、产品、设备 ID、认证所用 `revision` 与 `credential_revision`、认证方式、叶证书的指纹、序列号、签发者与到期时间（X.509）、`epoch`、连接 ID `{clientId}#{epoch}`、来源地址、协议版本、生效的 Keep Alive、上线时间、状态（第 7.1 节） |
| 注册表条目 | 会话在 Valkey 中的登记，字段见共享契约第 9.1 节，另有产品 ID `pid` | 每个 ClientId 至多一条；只有 connector 写入 |
| 吊销水位 | 某设备最近一次吊销的 `revision` | 事件只提升；高于同一设备的权威 `revision` 时下调并更换代标记；按（租户，设备 ID）存键 |
| 代标记 | 某 slot 的水位是否完整的凭据 | 随机代号；缺失或变化即视为水位可能丢失 |
| 连接事件 | `CONNECT` / `DISCONNECT` 信封 | 不丢、不合并；同一 ClientId 在本节点按连接顺序发布 |
| 分区状态 | 某 UPLINK 分区能否提交 | 停顿、积压两个条件（第 7.2 节） |
| 在途上行 | 已接收、尚未得出提交结果的 QoS1 / QoS2 上行、遗嘱与 `DELIVERED` | 单连接的 QoS1 ≤ 256，节点合计 ≤ 2048，单个分区 ≤ 512；PUBACK 按接收顺序写出。QoS0 另有节点级上限 512 |
| 在途下行 | 该连接上全部已写出、等待 PUBACK 的 QoS1 下行，含指令、通知与广播 | 单连接 ≤ min(64, 设备 Receive Maximum)；只有带 `device_id` 的指令类登记「报文标识符 → mid」，用于 `DELIVERED` |

**本地会话表**：分 256 片的并发表，按 ClientId 索引当前会话与待定会话，另有设备 ID、租户、证书指纹三个二级索引供踢线与复核使用。待定会话在取得认证上下文之后、任何状态检查之前登记，因此踢线指令要么命中待定会话，要么早于检查所读的状态。同一 ClientId 对 Valkey 的操作（`SADD`、登记、对账与复核 Lua、按 epoch 删除、`SREM`）在本节点串行调用。对账与复核执行前确认会话仍为「在线」，断开中与等待离线确认的会话一律跳过。调用超时后，原命令仍可晚于下一次调用生效。旧 `SREM` 可能删掉新会话刚登记的成员，见第 6.10 节修订。

## 6. 关键流程

端到端时序（跨服务）见共享契约第 5.1～5.3、5.8 节，本节只写 connector 内部的步骤与规则。

### 6.1 上线

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant E as 引擎适配层
  participant B as biz 会话用例
  participant DV as 认证上下文缓存
  participant V as Valkey
  participant O as 旧会话所在节点
  participant Q as 连接事件发布器
  D->>E: CONNECT
  E->>B: 格式、版本、遗嘱格式、黑名单、来源 IP 限速
  B->>DV: 取上下文与产品配置（未缓存时先取回源名额）
  B->>B: 登记待定会话，验签，再查状态、租户与遗嘱权限
  B->>B: 设备与租户频率、分区可提交状态、节点建会话速率
  alt 任一检查不通过
    E-->>D: CONNACK 拒绝（第 6.2.3 节）
  end
  B->>V: SADD 节点会话索引
  B->>V: 登记 Lua（代标记、水位、epoch、写条目）
  alt 返回 stale 或 revoked
    B->>DV: 绕过缓存回源，重新验签与检查，再登记（合计至多 3 次）
  else 返回 ok 且存在旧会话
    B->>O: 踢线（本节点直接断开；跨节点 KICK_SESSION，等待不超过 2 s）
  end
  E-->>D: CONNACK 0x00
  B->>Q: CONNECT 信封（5 s 内未确认则断开）
  B->>V: 复核条目（对账 Lua）
  B-)Q: ConnectionTrace（CONNECTED）
```

检查顺序固定，先做不访问外部依赖的检查，需要识别设备状态的检查一律在验签之后：

| 步骤 | 检查 | 依赖 |
|---|---|---|
| 1 | 节点未在摘流；连接数低于 `mqtt.max_connections`，同时处理中的 CONNECT 不超过 `mqtt.max_pending_connects` | 本地 |
| 2 | 协议级别与 CONNECT 报文格式、ClientId 与 Username 相等且符合协议 §2.1、无增强认证、不是注册方式的口令；遗嘱 Topic 的格式、长度、层级与 Will Retain | 本地（`protocol/topic`、`protocol/devicesign`） |
| 3 | 黑名单（来源地址、ClientId） | 本地文件 |
| 4 | 来源 IP 连接速率；（ClientId，来源 IP）的失败次数 | 本地令牌桶 + Valkey GCRA |
| 5 | 产品配置（`pkg/productclient`，确认 `productKey` 存在）与认证上下文（`pkg/deviceclient`）；本节点没有可用缓存时先取回源名额（第 6.12 节）；取得租户后登记待定会话 | 缓存，未命中时 product、device |
| 6 | 验签与 `et` 窗口，或 X.509 核对（第 6.5 节） | 本地；X.509 另有 pki |
| 7 | 设备未禁用、节点类型允许直连、产品启用了该认证方式、租户未停用（第 6.6 节）、遗嘱 Topic 符合发布 ACL（第 6.7.2 节） | 缓存 |
| 8 | 单设备连接频率与封禁、租户连接速率 | Valkey |
| 9 | 设备所在分区可提交（第 7.2 节）；节点建会话速率令牌（与第 5 步的等待合计不超过 `mqtt.session_wait`，5 s） | 本地 |
| 10 | `SADD` 与登记 Lua | Valkey |

- 整个过程的总时限 10 s（`mqtt.connect_timeout`），从 TCP 建立起算，覆盖 TLS 握手与首个报文；mochi 在首个 CONNECT 之前没有读超时，由监听器设置。
- 第 5 步取上下文失败为 `UNAVAILABLE` 时回 0x88，`DEVICE_NOT_FOUND` 时按签名错误回 0x86，且不记连接日志，只计指标（ConnectionTrace 需要设备 ID）。
- 用缓存的密钥验签失败时，经 `Recheck` 限速回源一次再验（覆盖重置密钥的广播丢失）。
- **登记之后一定有下线**（D11）：登记脚本返回 `ok` 之后，不论因何没有进入「在线」（CONNACK 写失败、超过总时限、收到更大 epoch 的踢线），都走第 6.8 节的下线流程：以新 epoch 发 `DISCONNECT`（`connection_lost`，被取代时为 `session_taken_over`），确认后才删除条目。mochi 在 CONNACK 写失败时不回调断开，因此监听器在引擎处理函数返回后检查本地会话表，会话仍在表中时立即触发这一流程。
- **登记结果未知**：写节点会话索引或执行登记脚本时超时，或返回应答之前连接中断时，按注册表不可用拒绝，并把 ClientId 放入核对表。登记脚本不重发（第 8.2 节）：重发会把上一次写入的条目当作旧会话返回，真正的旧会话因此得不到踢线。每轮对账读取核对表中的条目：条目属于本节点且没有对应的本地会话时，按条目内容走同一下线流程；条目不存在或属于其他节点时，移除本节点的索引成员。两种情况处理后都移出核对表。
- 复核：CONNACK 写出后执行一次对账 Lua（第 6.9 节），覆盖「登记之后、CONNACK 之前被更大 epoch 取代而踢线指令丢失」。

### 6.2 认证

#### 6.2.1 一机一密

- 口令解析、签名比较与 `et` 判定使用 `protocol/devicesign`；`et` 上限取产品配置 `password_max_ttl`，缺省 30 天，最大 3650 天（协议 §2.4）。
- 产品 `auth_types` 不含一机一密时，在验签通过后回 0x87。
- 验签失败计入（ClientId，来源 IP）的失败计数，不计入该设备的连接频率（D5）。

#### 6.2.2 认证上下文的可信判断

- `pkg/deviceclient` 返回条目时带「回源开始时间」`LoadTime`；以 `LoadedAfter(t)` 读取时，`LoadTime` 早于 t 的条目不使用，绕过缓存回源。
- 本节点为 16384 个 slot 各保存一个（代号，观测时间）。启动时用 pipeline 读取全部代标记，缺失的以 `SET NX` 初始化，完成后才就绪。
- 登记前，条目的 `LoadTime` 早于该 slot 代号的观测时间时先回源（`LoadedAfter`）；然后把已观测的代号作为期望代号传给登记 Lua。Lua 发现代号不同或代标记缺失时返回 `stale` 与当前代号，本节点更新（代号，观测时间）后回源重试。返回 `revoked` 时同样回源重试，水位高于权威 `revision` 的处理见第 6.4 节。
- 每次回源后先以新上下文更新待定会话的设备 ID 与 `revision`，再重新执行第 6.1 节第 6、7 步。一次 CONNECT 的登记合计至多 3 次，用尽后回 0x88（`registry_unavailable`）。
- 由此，写入会话的上下文一定是在「当前代号已经存在」之后从权威库读到的；代号存在期间写入的水位没有丢失，低于水位的上下文会被拒绝。

#### 6.2.3 原因码映射

| 结果（`result` 标签） | 场景 | MQTT 5 | MQTT 3.1.1 |
|---|---|---|---|
| `accepted` | 上线成功 | 0x00 | 0x00 |
| `bad_protocol` | 协议级别不是 4、5；CONNECT 无法解码或违反报文格式 | 0x84；直接关闭 | 0x01；直接关闭 |
| `bad_client_id` | ClientId、Username 格式不合法或不一致；证书 CN 与 ClientId 不一致 | 0x85 | 0x02 |
| `auth_failed` | 设备不存在、签名错误、`et` 越界；证书没有有效绑定，或绑定的不是当前设备 | 0x86 | 0x04 |
| `not_authorized` | 设备禁用、认证方式未启用、子设备直连、证书已吊销、注册方式的连接、遗嘱 Topic 格式不合法或无发布权限 | 0x87 | 0x05 |
| `unsupported` | 增强认证；Will Retain = 1（仅 MQTT 5） | 0x8C；0x9A | —；清除标志后接受 |
| `banned` | 黑名单 | 0x8A | 0x05 |
| `rate_limited` | 来源 IP、设备、租户的连接速率；60 s 封禁期内 | 0x9F | 0x03 |
| `tenant_suspended` | 租户停用 | 0x97 | 0x03 |
| `uplink_unavailable` | 设备所在分区不可提交 | 0x88 | 0x03 |
| `dependency_unavailable` | device、product 不可用；租户状态无法确定；证书绑定无法核实（pki 不可用，或签发者的 CRL 编号倒退） | 0x88 | 0x03 |
| `registry_unavailable` | Valkey 出错或超时；本节点租约未续上；登记次数用尽 | 0x88 | 0x03 |
| `superseded` | 条目中已有更大的 epoch | 0x88 | 0x03 |
| `overloaded` | 连接数或处理中的 CONNECT 达到上限，或在等待上限内取不到回源名额或建会话令牌 | 0x89 | 0x03 |
| `draining` | 摘流开始时仍在处理的 CONNECT | 0x89 | 0x03 |
| `aborted` | 写出 CONNACK 之前客户端已断开，或超过总时限 | 直接关闭 | 直接关闭 |

协议级别大于 5 时按 MQTT 5 的格式应答，小于 4 时按 3.1.1 的格式应答。表中未列出的 MQTT 5 原因码在 3.1.1 下统一写 0x05，不写出大于 5 的返回码。

### 6.3 会话接管与跨节点踢线

- 登记 Lua 返回旧条目的节点与 epoch。旧会话在本节点时，直接标记为已取代并断开；在其他节点时发 `KICK_SESSION`（`pkg/mq` 请求-应答，2 s），没有得到执行结果也继续上线。
- 收到 `KICK_SESSION` 时，断开该 ClientId 下 epoch 小于请求值的会话。待定会话还没有 epoch，记录 `kicked_below = 请求值`；登记 Lua 返回后若自身 epoch 小于它，按已取代处理，不写 CONNACK 0x00。
- 已取代、尚未断开的连接按 ADR-0020 约定 4 隔离：上行不提交、不确认，新订阅与下行一律拒绝。

**服务端主动断开**分四步，适用于踢线、吊销、限流与摘流：

1. 标记会话为已取代或断开中，停止上下行。此时即可应答节点控制请求。
2. 启动 1 s 定时器，到期直接关闭底层连接。关闭不需要取得 mochi 的连接锁，因此对端不读数据、写缓冲区已满时也能按时断开。
3. MQTT 5 在该连接自己的协程中写 DISCONNECT 与原因码，写完即关闭；3.1.1 直接关闭。
4. 连接关闭后进入第 6.8 节的下线流程。

**节点控制**按动作处理：

| 动作 | 匹配规则 | 发起方等待与未完成时的处理 |
|---|---|---|
| `KICK_SESSION` | ClientId 相同且 epoch 更小 | 2 s；只计数，由对账兜底 |
| `KICK_DEVICE` | `device_id` 相同，且会话 `revision` 小于请求值；请求值为 0 时不比较 | 2 s；吊销来源 NAK 重投，管理员踢线见第 9.3 节 |
| `KICK_TENANT` | 租户相同；先使本地租户状态缓存失效（第 6.6 节） | 向全部存活节点并发发送，合计 2 s；任一节点未完成则 NAK 重投 |
| `KICK_CERTIFICATE` | `device_id` 与叶证书指纹都相同；先失效绑定缓存并记墓碑 | 向全部存活节点并发发送，合计 2 s；只计数，应答或超时后 ack，由第 6.5 节的周期复核兜底 |
| `DRAIN` | 本节点开始摘流（第 6.13 节） | 2 s |

- 「未完成」指超时、收到 `REJECTED`，或没有响应者而该节点重新读取后仍在存活节点列表中。已不在列表中的节点由回收者处理。
- 摘流中的节点照常执行全部 `KICK_*`，控制订阅在全部连接断开之后才停止。`REJECTED` 只用于请求校验失败，或进程已停止处理。
- `KICK_TENANT` 命中大量会话时，先全部标记为断开中（立即停止上下行），再分批断开，应答不等待断开完成。

### 6.4 设备吊销与主动复核

`connector-dom-device` 对每条 `access_revoked` 依次执行：

1. 执行水位 Lua：水位取 `max(已有值, 事件 revision)`，刷新 TTL，并在同一脚本中返回该 ClientId 的会话条目。
2. 等待持久化（见下文），失败则返回错误，NAK 退避。
3. 条目的 `did` 与事件相同且 `rev` 小于事件值时踢线：本节点直接断开，其他节点发 `KICK_DEVICE`（`reason` 取 `disabled`、`credential_reset` 或 `deleted`）。条目不存在或不满足条件时不踢。
4. ack。

- **持久化写入**（水位、代标记、租户状态）使用单独的 Valkey 客户端，读超时为普通读超时加 `registry.waitaof_timeout`。脚本与 `WAITAOF 1 <registry.wait_replicas> <registry.waitaof_timeout>` 在同一条连接的一个 pipeline 中发送，计数不足即失败。Cluster 下经 `MasterForKey` 发往键所在的主节点。
- **代标记改写**：把 16384 个代标记改为新代号，使全部旧上下文必须回源。按主节点分组，每个主节点在一条连接上写入该节点的全部标记后执行一次 `WAITAOF`，全部主节点达标才算成功。
  - `OnGap`（durable 新建或序号缺口）同步执行，失败时返回错误，`pkg/mq` 不创建、不拉取并退避重试。缺口按 [apigw 设计](apigw.md)第 9 节判定，`CoveredUntil` 取当前时间 − 10 分钟：更早的吊销事件，已由认证上下文缓存的到期（5 分钟 ± 10%）与主动复核覆盖。不设置时，DOMAIN 中 7 天没有 `access_revoked` 事件后，每次重启都会改写全部代标记。P6 引入长有效期令牌时重新核定。
  - `OnDeadLetter` 只置标记，由后台组件按 1～30 s 退避重试到成功。进程在成功前退出会丢失标记，由 DLQ 告警要求的立即重放兜底；也可以用子命令 `connector reset-generations` 手工改写。
- **主动复核**：每个会话上线后的首次复核均匀分布在 5 分钟的 10%～110% 之间，之后每 5 分钟 ± 10% 由本节点回源一次。设备集中上线后，回源仍保持稳态速率，不会在一个周期后再次集中。节点限速 500 次/秒，另在收到 `device.changed` 广播时立即复核。结果为已禁用、`credential_revision` 变化、`device_id` 变化或不存在时断开；`UNAVAILABLE` 时保留会话并退避重试。复核结果替换认证缓存的条目：口令会话连同密钥一起刷新，断线重连直接命中缓存；证书会话不取密钥。
  - 每个待复核的连接在最小堆中只有一个到期时间。每秒从堆顶取到期项，最多取本轮工作队列的空位数。即时通知与周期复核共用工作者和限速器，队列满则将连接标为立即到期。同一时刻到期按入堆序号先后处理，重复通知不延后已有的复核。复核期间收到多次通知只追加一次重查。
  - 修改时先锁连接再锁堆，取到期项后释放堆锁再复核连接状态。断开时移除堆项，晚到的回源结果不能重新排入已关闭的连接。
- **水位纠偏**：登记返回 `revoked` 后回源，按 `device_id` 处理：
  - 与本次登记所用上下文不同（同名重建）时，是另一台设备，两者的 `revision` 不可比较：不下调、不计数，以新上下文重新验签与检查，通过后按它自己的水位键登记。
  - 相同且 `revision` 仍低于该水位时，执行下调脚本：当前水位仍等于刚才返回的值，才改为权威 `revision`，并在同一脚本中更换该 slot 的代标记。随后按 `stale` 的规则再回源一次并登记，设备在同一次 CONNECT 内完成上线。过高的水位可能掩盖了一次真实吊销；更换代标记使所有节点在下调之后重新回源，被掩盖的吊销一定会被读到。下调时计 `iot_connector_revocation_watermark_regressions_total` 并告警。

### 6.5 X.509 认证与证书吊销

规则依据 ADR-0039 约定 3～7，本节给出数值与实现方式。连接时的核对顺序：

1. TLS 层以 `VerifyClientCertIfGiven` 校验链与有效期，信任锚为部署提供的平台设备 CA 链。CONNECT 阶段再次检查叶证书未过期，覆盖 TLS 会话恢复。
2. 叶证书 CN、ClientId、Username 三者相等，否则回 0x85；忽略口令。
3. 取认证上下文，不保留 `device_secret`（ADR-0035 约定 6）。设备不存在回 0x86，产品未启用 X.509 回 0x87。
4. 本节点持有签发者的 CRL，且叶证书序列号在其中：回 0x87。
5. 以 DER 的 SHA-256 指纹取绑定。没有绑定，或绑定的不是上下文中的 `device_id`：回 0x86（与签名错误相同，device 设计 D-N-23）。无法核实：回 0x88。

- 签发者按验证链中的签发证书识别，`issuer_id` 取自该签发者的首个绑定应答，此后按它拉取 CRL。pki 对已吊销与不存在的指纹返回同一结果，本节点尚未持有该签发者的 CRL 时，已吊销的证书得到 0x86；两个原因码的设备侧退避相同。

第 5 步能否使用绑定缓存，由**签发者状态**决定：

| 签发者状态 | 条件 | 新连接 | 已有会话的周期复核 |
|---|---|---|---|
| 正常 | 最近一次拉取成功，CRL 验签通过且未过 `next_update_time` | 绑定缓存命中即放行，未命中查询 pki 主库 | 用新 CRL 核对全部会话与绑定缓存 |
| 取不到新 CRL | 尚未取得，最近一次拉取失败，或已过期 | 逐次查询 pki 主库；查询不可用时回 0x88 | 清除该签发者的绑定缓存，对会话逐个查询绑定；查询不可用时保留会话 |
| 编号倒退 | 新 CRL 的编号低于拉取前已接受的最高编号、编号相同而内容不同，或缺少已接受 CRL 中的序列号 | 一律回 0x88 | 保留会话，不复核 |

- 编号倒退时忽略新 CRL 并告警。之后拉取到的 CRL 编号大于已接受的最高编号，且包含已接受 CRL 的全部序列号时，恢复为正常。「缺少序列号」比 ADR-0039 更严格：pki 出具的是不裁剪的完整列表，每次出具都递增编号，数据回退之后编号可能很快超过旧值。已接受的最高编号只在节点内存中，倒退期间重启 connector 会丢失它，runbook 要求先恢复 pki。

**缓存**

| 对象 | 键 | 有效期 | 失效 |
|---|---|---|---|
| 绑定（正） | （租户，指纹） | min(5 分钟 ± 10%, 证书到期时间)；LRU，容量等于连接上限 | 吊销事件、`KICK_CERTIFICATE`、周期复核发现吊销 |
| 绑定（负） | 同上 | 30 s，容量 1 万 | 到期 |
| 吊销墓碑 | 指纹 | 10 分钟，容量 1 万 | 到期。开始时间早于墓碑的绑定查询结果既不使用也不写入缓存，重新查询 |
| CRL | 签发者 | 每 5 分钟 ± 10% 拉取，失败时按 1～30 s 退避重试 | 收到吊销事件立即拉取（同一签发者 1 s 内合并）；同一签发者的拉取串行执行 |

- pki 每次出具 CRL 都要签名并写审计，因此周期不短于 5 分钟。每个节点拉取本地 X.509 会话与绑定缓存涉及的全部签发者。

**周期复核**：每个节点在每次 CRL 周期内按上表核对一次，不依赖事件到达。发现吊销时断开会话（`certificate_revoked`）、失效绑定并写墓碑。逐个查询绑定时节点限速 500 次/秒；叶证书已过期的会话跳过，因为过期同样返回 `PKI_CERTIFICATE_NOT_FOUND`，等 CRL 恢复后再核对。

**吊销事件**：`connector-dom-pki` 收到事件后依次失效本节点绑定并写墓碑、断开本节点匹配的会话、向其余存活节点并发发送 `KICK_CERTIFICATE`，同时重新拉取该签发者的 CRL；全部节点应答或超时后 ack（共享契约第 8.5 节）。CRL 拉取失败只改变签发者状态，不影响断开与通知。

**生效时限**：正常路径为秒级；事件与踢线都丢失而 pki 可用时不超过 5.5 分钟，该周期取不到 CRL 时另加逐个查询的时间（5 万会话约 100 s）；pki 不可用或编号倒退时，顺延到恢复后的首次复核。

### 6.6 租户停用

- 状态存于 `iot:node:tenants`（共享契约第 9.1 节），另有字段 `_synced` 表示已完成过一次全量对账。连接时用 `HMGET` 读取该租户与 `_synced`，结果在本节点缓存 5 s。
- 租户字段存在且 `_synced` 存在时按状态判定。任一缺失（首次部署、Valkey 数据丢失，或对账之后新建的租户）表示状态未知：触发一次全量对账，在总时限内等待至多 3 s 后重新判定，仍未知则回 0x88，不默认放行。
- **全量对账**：分页读取 iam `ListTenantStates`，按 `aggregate_version` 取大合并，完成后更新 `_synced`。节点内单飞，按需触发的最小间隔 5 s。除状态未知外，另有三个触发点：
  - 每个节点每 5 分钟 ± 10% 一次（`tenant_state.resync_interval`）；
  - `connector-dom-tenant` 的 `OnGap`，同步执行，失败时返回错误；`CoveredUntil` 取 `iot:node:tenants` 的 `_synced` − 1 小时，缺失时为零值，读取失败时返回错误；
  - `connector-dom-tenant` 的 `OnDeadLetter`，以及版本跳变超过上限的事件：只置标记，由后台组件按 1～30 s 退避重试到成功。不删除 `_synced`，其他租户不受影响。
- 每次对账完成后，本节点使本地租户状态缓存失效，并用会话表的租户索引断开停用租户的会话。由 `connector-dom-tenant` 触发的对账另向全部存活节点发送 `KICK_TENANT`。
- `connector-dom-tenant` 按 `(tenant, aggregate_version)` 取大写入，等待持久化后：合并结果为停用时向全部存活节点发送 `KICK_TENANT`（`tenant_suspended`）再 ack；为启用时直接 ack。
- **版本跳变上限**：事件的版本大于「已存版本 + `tenant_state.max_version_jump`」（默认 1000，没有条目时以 0 为基准）时不写入，计数、触发全量对账后 ack。`ListTenantStates` 的结果直接来自 iam，不设上限。data-api 可以经 DLQ 重放发布 `dom.iam.tenant.*`；没有上限时，一条伪造的极大版本会使之后的真实事件与对账结果都被当作旧版本丢弃。做法与 apigw 相同（ADR-0031 约定 5）。
- **本地缓存失效**：收到 `KICK_TENANT` 或对账完成时，先清空本地缓存并递增节点内的代次，再断开会话。`HMGET` 发出之后代次已变化的，其结果既不使用也不写入缓存，重新读取。因此并发上线的连接要么读到停用状态，要么已登记为待定会话而被断开。
- 事件进入 DLQ、durable 停止或踢线信号丢失时，停用由各节点的周期对账在 5.5 分钟内生效；iam 不可用时顺延到恢复后的首次对账。

### 6.7 上行与订阅

#### 6.7.1 上行提交

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant E as 引擎适配层
  participant B as biz 上行用例
  participant U as UPLINK_p
  D->>E: PUBLISH QoS1
  E->>B: 固定头校验后按剩余长度取得分区字节额度
  E->>E: 解析入站别名，核对用户属性与 Topic 限制
  E->>B: ACL
  E->>B: 是否已取代，限流
  alt 拒绝
    E-->>D: PUBACK 否定原因码（第 6.7.3 节，3.1.1 断开，QoS0 丢弃）
  end
  B->>B: 取得单连接、分区与节点在途名额（满则阻塞读循环）
  B->>U: 异步发布信封（Nats-Msg-Id = mid）
  alt 提交时限 5 s 内收到 PubAck（单次尝试 1 s，退避 100 ms，同一 mid 重试）
    U-->>B: PubAck
    B-->>E: 按接收顺序写 PUBACK 0x00
  else 超时或流满，直到提交时限到期
    B-->>E: PUBACK 0x83（3.1.1 断开，uplink_unavailable）
  end
```

- **提交方式**按 ADR-0020 约定 1、2：QoS1 异步，QoS2 在钩子内同步，QoS0 发布后不等待。钩子只返回 `ErrRejectPacket` 或 `CodeSuccessIgnore`，任何上行都不进入 mochi 的订阅者路由。
- **读取正文前的背压**：QoS1/2 按设备所属 UPLINK 分区预留 PUBLISH 的 Remaining Length，再分配正文缓冲。每节点共 256 MiB，按分区均分。8 分区时每分区 32 MiB，可同时接收 512 个剩余长度 64 KiB 的报文；1024 分区时仍能容纳最大报文。等待期间仅占用连接原有的读缓冲和等待状态，关闭连接可取消等待。QoS0 不等待这份额度。
  - 等待沿用本轮读固定头之前设置的 Keep Alive 截止时间，不重新计时。读错、解码失败、重复包和同步处理由读循环归还。已排队的 QoS1 等待读循环处理返回及有序回调开始，两者中较晚到达的一方归还额度。这样在同步拒绝时，即使写 PUBACK 阻塞，读循环持有的正文仍有额度覆盖。提交超时后迟到的总线确认只释放在途名额。慢读和前序确认阻塞会延长同分区的额度占用。
  - 上限只计已准入的报文剩余长度。连接缓冲、解码对象、QoS0、序列化后的总线消息和 GC 余量需另外核算。保留现有的提交时限和确认顺序。
- **节点在途名额**：同一 NATS 连接上的异步发布共用 `nats.async_max_pending`（4096，MQ-55），按用途分配名额，其和不超过它，因此发布不会撞上 nats.go 的上限。

  | 名额 | 使用方 | 取不到时 |
  |---|---|---|
  | 上行 2048 | QoS1、QoS2、遗嘱、`DELIVERED` | 阻塞该连接的协程 |
  | QoS0 512 | QoS0 上行 | 丢弃并计 `unavailable` |
  | 连接事件 512 | `CONNECT`、`DISCONNECT` | 在发布器中排队 |
  | 回收者 512 | `DISCONNECT(node_down)` | 等待上一批确认 |
  | 追踪 512 | ConnectionTrace | 丢弃并计数 |

  - 前三项中，单个分区最多占用四分之一，因此一个分区停顿时其他分区照常提交。
  - 上行从首次发布持有名额到得出最终结果，重试不重复占用；其余用途只在每次尝试期间占用。单次尝试的超时由 `pkg/mq` 的异步发布超时实现，nats.go 同时释放它的在途项。
- **确认顺序**：每个连接一个按接收顺序的确认队列。队首完成后由完成回调所在的协程写出连续已完成的确认；写出使用该连接自己的锁，写不动的连接只阻塞自己的回调，不占用共享协程。
- **分区停顿**（第 7.2 节）：在提交时限内结束的停顿由重试与背压吸收，不产生 0x83 与 3.1.1 断开。判为停顿后，新上行的提交时限缩短为一次尝试（1 s），任一次提交成功即恢复 5 s，因此长时间故障时设备较快得到失败应答，读循环不会长时间阻塞。
- **信封**按共享契约第 7.2 节填写，发布前经 protovalidate 校验；校验失败属于实现缺陷，按提交失败应答并告警（`IotConnectorUplinkInvalid`），ERROR 日志记录未通过的规则，不记录报文正文。用户属性键名映射是独立的纯函数，有契约测试与 fuzz。
- **超限**：报文大于 256 KB 时断开（0x95）；Topic 与用户属性超限按第 6.7.3 节处理。
- 入站 Topic Alias Maximum 通告 8；平台出站不使用别名。

#### 6.7.2 发布与订阅 ACL

判定使用 `protocol/topic`，规则见协议 §3.4。自定义 Topic 按产品配置的 Topic 类与权限判定，未命中时经 `productclient.Recheck` 限速回源一次再判定。

- **发布**：自定义 Topic 需要 `ACCESS_PUB` 或 `ACCESS_ALL`。协议 §3.2 中 P4 才处理的上行 Topic 照常放行，由 processor 应答 501。`combine/*` 只对网关开放，由 connector 解析 `id` 后直接回 `_reply` 501，并以 0x00 确认该 PUBLISH，不写 UPLINK。
- **订阅**：每个 filter 按下表顺序判定，同一 SUBSCRIBE 中的各项互不影响。

  | 判定 | 拒绝时的 SUBACK 原因码（3.1.1 一律 0x80） |
  |---|---|
  | 不是共享订阅 | 0x9E |
  | `CanSubscribe`：系统 Topic 与广播按协议 §3.4；自定义 Topic 需要 `ACCESS_SUB` 或 `ACCESS_ALL`；网关另可订阅 4 个 `combine` 应答 Topic 或 `/ext/session/{pk}/{dn}/#`；通配范围超出允许集合即拒绝；P2 拒绝子设备 Topic | 0x87 |
  | 该连接已有的不同 filter 不超过 100 个；重复订阅已有的 filter 不计数 | 0x97 |

  被拒绝的 filter 不进入 mochi 的订阅表（第 16.2 节），因此不占用名额，也不会匹配下行。

#### 6.7.3 拒绝与丢弃的分类

每条 PUBLISH 恰好计一次 `iot_connector_uplink_results_total`，成功提交为 `committed`，其余按下表。`reason` 写入连接日志并经 data-api 对外返回，取值只增不改。

| 场景 | MQTT 5 应答 | 上行 `result` | 连接日志 `reason` |
|---|---|---|---|
| 发布被 ACL 拒绝 | 0x87 | `denied` | `acl_denied` |
| 上行限流 | 0x97 | `rate_limited` | `rate_limited` |
| Topic 超过 256 字节或 12 级 | 0x90 | `malformed` | `topic_too_long` |
| 用户属性超过 16 对或 4 KB | 0x99 | `malformed` | `user_property_too_large` |
| 提交失败，或 QoS0 取不到在途名额 | 0x83 | `unavailable` | 不记录 |
| 信封校验失败 | 0x83 | `invalid` | 不记录 |
| 会话已取代或正在断开 | 不应答 | `superseded` | 不记录 |
| 网关的 `combine/*` | 0x00 | `unsupported` | 不记录 |
| 订阅被 ACL 拒绝 | 0x87 | — | `acl_denied` |
| 共享订阅 | 0x9E | — | `shared_subscription` |
| 订阅数超过上限 | 0x97 | — | `subscription_limit` |

- 否定应答在 QoS0 时不发送，报文丢弃。3.1.1 的 QoS1 / 2 直接断开，原因依次为：限流 `rate_limited`，0x83 `uplink_unavailable`，其余 `protocol_error`；SUBACK 一律为 0x80。
- 有 `reason` 的拒绝除限流外合并计数，60 s 内累计超过 100 次时断开（第 6.12 节）。订阅的拒绝另计 `iot_connector_subscribe_rejections_total`。
- 平台原因造成的失败不写连接日志，由指标与告警反映。报文过大与协议错误由 mochi 直接断开，只产生 `DISCONNECTED`，不计入上行 `result`。

### 6.8 下线、遗嘱与连接事件

```mermaid
sequenceDiagram
  autonumber
  participant E as 引擎适配层
  participant B as biz 会话用例
  participant Q as 连接事件发布器
  participant U as UPLINK_p
  participant V as Valkey
  E->>B: 连接关闭（原因）
  B->>B: 归并原因，移出本地会话表，释放在途下行
  opt 异常断开且设有遗嘱
    B->>U: 遗嘱信封（PUBLISH，mqtt.will = 1，提交时限 5 s）
  end
  B->>Q: DISCONNECT 信封
  Q->>U: 按速率发布，以同一 mid 重试到确认为止
  U-->>Q: PubAck
  Q->>V: release：按 epoch 删除条目，返回条目现在所属的节点
  opt 条目不存在或属于其他节点，且本节点没有同名的待定或在线会话
    Q->>V: SREM 节点会话索引
  end
  B-)U: ConnectionTrace（DISCONNECTED）
```

**索引成员的清理**与条目是否由本次删除无关：设备换到其他节点时，条目已被新会话覆盖，旧节点仍要移除自己的成员，否则索引会随接管次数一直增长。条目仍属于本节点时保留成员，由核对表处理（第 6.1 节）。登记失败而拒绝上线时，以 epoch 0 调用 `release`，按同一条件撤销第 6.1 节第 10 步的 `SADD`；登记结果未知的除外。

**断开原因**取第一个触发断开的动作，后到的不覆盖。取值见协议 §11.7，其中 `node_down` 只由回收者使用；mochi 返回的错误按类型归并为 `disconnect`、`keepalive_timeout`、`connection_lost`、`protocol_error`。信封的 `receive_time` 取判定断开的时刻，心跳超时为判定超时的时刻。删除条目失败时退避重试，直到成功或节点退出。

**连接事件发布器**（每节点一个，处理 `CONNECT` 与 `DISCONNECT` 信封）：

- 顺序：同一 ClientId 的信封按连接顺序逐条确认后再发下一条，不合并、不丢弃。设备在本节点重连且前一条 `DISCONNECT` 仍在排队时，把它提到队首，避免新会话的 `CONNECT` 等待积压。
- 速率：上线、下线各一个令牌桶，每节点取 1700 ÷ 存活节点数（条/秒，突发 1 s 的量），存活节点数随租约续约每 5 s 更新。各分区分别排队、轮流放行，放行时同时取得令牌与该分区的在途名额。排队期间不占名额，因此离线事件积压时 `CONNECT` 仍有名额可用；没有名额的分区不消耗令牌，因此停顿的分区不占用其他分区的速率。重试只重新取得名额，不再取令牌。节点建会话令牌（第 6.1 节第 9 步）使用相同的速率，因此正常情况下 `CONNECT` 不会因排队超过 5 s。
- 上限：每个已建立的连接最多一对待发信封，待发数不超过节点连接数的 2 倍。
- `CONNECT` 在 5 s 内未确认时断开连接（MQTT 5 发 0x89，`uplink_unavailable`），其信封仍继续重试，随后的 `DISCONNECT` 排在它之后。
- 重试退避从 100 ms 翻倍到 5 s。重试时长可能超过 UPLINK 的 2 分钟去重窗口，重复的信封由下游按 epoch 与状态吸收。

**遗嘱**：由适配层从 CONNECT 中取出，mochi 不再持有（第 16.2 节），Topic 按发布 ACL 校验（第 6.1 节第 7 步）；只在 `keepalive_timeout`、`connection_lost`、`protocol_error` 时发布，MQTT 5 设备以 0x04 断开时同样发布。忽略 Will Delay。网关以 `combine/*` 作遗嘱时接受连接，断开时丢弃该遗嘱并计数。遗嘱提交失败只计数，不阻塞 `DISCONNECT`。

每节点最多保留 64 MiB 遗嘱内容，按主题、正文和属性键值计量。认证通过后在登记前申请，额度不足按 `overloaded` 拒绝。登记失败、正常断开或遗嘱发布结束时归还。握手原帧、对象头和 map 开销另计。密集连接应控制遗嘱大小和使用比例，例如 10 万条 48 KiB 遗嘱仅正文就需要 4.58 GiB。

**ConnectionTrace**：

| 种类 | 记录规则 |
|---|---|
| `CONNECTED`、`DISCONNECTED` | 每次一条，`id` 等于对应信封的 mid；没有写出 CONNACK 的会话只有 `DISCONNECTED`。`DISCONNECTED` 的 `reason` 取协议 §11.7；忽略了 3.1.1 的 Will Retain 时，`CONNECTED` 的 `detail` 为 `will_retain_ignored` |
| `CONNECT_REJECTED` | 只在取得认证上下文之后记录。`reason` 为第 6.2.3 节的 `result`，`reason_code` 为实际写出的返回码（3.1.1 不大于 5），直接关闭时为 0；同一（设备，原因）在本节点 60 s 内至多一条 |
| `PUBLISH_REJECTED`、`SUBSCRIBE_REJECTED` | `reason` 取第 6.7.3 节，`reason_code` 取同一行的 MQTT 5 原因码，3.1.1 与 QoS0 也填写。按（连接，种类，原因）以 60 s 为窗口合并计数，窗口结束或断开时写出；`detail` 为窗口内第一个被拒的 Topic 或 filter，超过 256 字节时在 UTF-8 字符边界截断 |

`keepalive` 与信封属性 `mqtt.keepalive` 都取截断后的生效值（30～1200 秒，第 16.2 节）。TRACE 发布异步执行、不重试，失败计 `iot_connector_trace_publish_failures_total`。

### 6.9 周期对账

每节点每 30 s 一轮。每批 `SADD` 与每次执行对账 Lua 之前，本地检查距最后一次成功续约的发送时刻不超过 15 s。不满足时停止本轮（记为 `skipped`），续约成功后的下一轮再继续。现有检查能阻止新发起的操作，已发出的操作仍可能晚于回收生效（第 6.10 节）。步骤为：

1. 会话快照按设备串行锁编号排序，分批（每批 500 个成员）`SADD` 到节点会话索引。按编号递增取得本批涉及的锁，同一锁只取一次。锁内重新确认当前连接和登记状态，持锁至 `SADD` 返回，避免把已离线的旧会话写回。任一批失败则跳过本轮。
   索引阶段为每个连接记录是否参与比较，按批复用 500 条键与会话的缓冲区。比较使用原连接的不可变快照，修复前再次核对当前代次。
2. 把「在线」会话均匀分布在本轮的前 20 s 内，用 pipeline 读取条目的 `epoch` 与 `node`。读取出错的批次跳过，不断开任何连接。
3. 与本地不一致的会话按第 5 节的串行规则逐个执行对账 Lua（第 8.2 节）：返回 `superseded` 的断开（`session_taken_over`）；返回 `revoked` 的断开并在下次上线时回源（条目丢失期间到达的吊销找不到会话，由这一比较补上，原因按回源结果取 `disabled`、`credential_reset` 或 `deleted`，回源失败时取 `kicked`）；返回 `restored` 的已由本会话重新登记。脚本超时按读取出错处理，留给下一轮。
4. 读取核对表中的条目（第 6.1 节「登记结果未知」），并清理连接已关闭但仍在本地会话表的会话，两者都走第 6.8 节的下线流程。

对账引起的断开与摘流共用分批断开的速率（每秒不超过节点连接数的 1%）。每轮记录读取累计耗时与结果（`ok`、`partial`、`skipped`），连续多轮没有完整成功时告警（第 15 节）。

### 6.10 节点租约与回收者

**租约**

- 启动时先以 `mq.VerifyStreams` 校验所需的 stream（MQ-11）：`UPLINK_0`～`UPLINK_{P-1}`、`TRACE_0`～`TRACE_{P-1}`、`DOMAIN`、`DLQ`，以及踢线审计所需的 `AUDIT`；P 为 `nats.partitions`。缺失或参数不一致时列出具体的 stream，以非零状态退出，不写租约，不监听端口。
- 随后依次写租约键与节点索引、读取代标记、建立 NATS 订阅，最后监听设备端口并置就绪。
- 每 5 s 执行续约 Lua：键的值为 `reaped`（墓碑）时返回失败；否则重写租约（TTL 15 s）。续约成功后用不带 `XX` 的 `ZADD` 更新节点索引。
- 距上次续约成功超过 15 s 时停止登记新会话（0x88）与对账，已有连接保留；期间上行照常提交。
- 发现墓碑时说明本节点已被回收：停止续约与对账，断开全部连接（`node_drain`，按正常流程发信封），然后以非零状态退出，由编排系统重启并取得新的节点 ID。租约键、索引成员与会话集合留给回收者清理，本节点不删除。
- 正常关闭时，全部会话的信封确认并删除条目后，删除自己的租约、索引成员与会话集合。没有全部确认时保留它们，由回收者处理。

**回收者**（`pkg/leader`，键 `reaper.connector`）

1. **观察**：每个节点不论是否持有领导权，每 5 s 读取节点索引，再用 pipeline 读取其中全部节点的租约键，为每个节点记录租约键连续读取成功的起点。某个租约键读取出错时重置该节点的起点，索引读取出错时重置全部起点。
2. **判定**：领导者处理索引分数小于当前时间的节点。租约键已是墓碑的，由前一位领导者开始回收，直接继续第 3 步；租约键不存在且已连续 15 s 读取成功的，执行墓碑 Lua，脚本发现租约键重新出现时放弃，否则写入墓碑（TTL 24 h）；其余跳过。
3. **回收**：以 `SSCAN` 每批 500 个读取该节点的会话集合，pipeline 读取条目，按共享契约第 5.3 节处理：条目仍属于该节点的，异步发布 `DISCONNECT(node_down)`，批量等待 PubAck 后按 epoch 删除条目，再 `SREM`；其余只 `SREM`。
4. 集合为空后删除会话集合并从节点索引移除该节点。

- 观测到租约分片读取失败时重置观察期。恢复后若健康节点按期在 5 s 内续约，早于 15 s 的观察期，可避免误判。若主从切换未打断读取却丢失了租约，观察期不会重新计时。`kill -9` 的节点租约键一直可读时，观察期不增加回收时间。
- 信封只用注册表中的数据构造，不依赖 device 与 product：租户、产品、设备 ID、epoch 与连接 ID 取自条目，`product_key`、`device_name` 取自索引成员，`mqtt.version` 取条目的 `mv`，`remote_addr` 留空。条目无法解码时保留成员、记 ERROR 日志并继续处理其他成员，由回收积压告警发现。
- 发布速率合计 1700 条/秒，单节点 5 万会话约 30 s 完成。`receive_time` 取节点索引中的到期时间，切换领导者后重复处理得到相同的防抖起点。
- 节点在租约过期后仍能服务设备（例如只与 Valkey 断开）时，它的设备会被判为离线。恢复访问时如果读到墓碑，它就断开设备，设备重连后恢复在线。

#### 回收后禁止回写（设计修订，待实现）

[ADR-0072 提议](../adr/0072-connector-write-lease.md)要求立碑后旧节点不得再取得租约，索引清空并移出节点列表后，任何在途命令都不得重建会话或索引。只要回收者能持续扫描、确认离线并提交清理，已立碑的节点最终应清理完毕。当前第 8.2 节的脚本不满足前两项要求，见[在途登记与长暂停](tla/access/README.md#现行设计反例)。

1. 首次启动用新节点 ID 仅执行一次创建租约的 Lua，键存在即拒绝。与 `claim` 一样禁止在结果未知时重发。租约或首次节点索引未确认就退出，不能用相同 ID 再次创建。迟到的首次创建至多留下一个会自然过期的租约，不能授权已退出的进程。后续只能续约。
2. 租约分片在同一段 Lua 内取 Valkey `TIME` 的毫秒值 `issued_ms`，写入绝对过期时间 `E = issued_ms + 15000`（`PXAT`），返回 `issued_ms`。续约携带上次确认的签发时间，脚本在发放新租约前检查墓碑、实例归属和上次签发时间。墓碑、归属不符或签发已满 12 h 都拒绝并按发现墓碑退出。缺键时也执行时间检查，保留短时分片中断后的重建能力。12 h 取墓碑寿命的一半，给 24 h 到期留足余量。即使旧请求或应答在墓碑消失后才到达，也不能延长上次租约。续约结果未知时只用最后确认值重试。
3. 节点自身的 `ZADD`、`SADD`、`claim`、`reconcile`、`release`、`SREM` 分别在其目标 slot 内用 Lua 校验。命令冻结已确认的 `E`，重定向不延长它。只有当地 `TIME + 1 s < E` 才允许写入。节点索引分数写 `E`，以 `ZADD GT` 防止旧续约覆盖新值，确认后才准入。保持先确认 `SADD` 再登记的顺序。截止被拒时按注册表不可用拒绝登记或跳过对账，未完成清理留待复核。回收者立碑后的清理按目标节点和 epoch 校验，无需旧节点的有效租约。
4. 仍由租约分片原子复核缺键并立碑。租约正常到期时，目标 slot 已无法通过上述检查，因而扫描无需估算在途时长。若回收跨过墓碑到期，索引仍在时按原观察规则重新立碑并继续，不能把墓碑消失当成清理完成。

**同节点重连**也要保护索引。同一租约内旧 `SREM` 仍可能晚于新登记，旧 `claim` 也可能晚于新会话下线。必须保持只要条目指向本节点，它就有索引成员。

- 以 ClientId 为单位，在本地锁内从 `SADD` 到登记、从 `release` 到 `SREM` 分别串行完成。上述会话写入及对账写入都禁止驱动因网络错误重发，只跟随能确定未执行的 MOVED、ASK。发出前为涉及的每个 ClientId 预留有界核对表位置，容量不足就拒绝新登记或推迟该批，不淘汰未决项。
- 任一步结果未知，解锁前记下操作、归属和冻结的 `E`。即使后续续约成功，也先拒绝该设备在本节点的重连（0x88），暂停其对账写入和清理重试。旧调用的迟到应答不能自行清除标记。进程退出有未决项时保留租约与索引，由回收者处理。
- 每次续约成功即通知核对任务，按截止时间分批处理，即使本地已无连接也要处理。取得同一租约分片新签发的 `issued_ms ≥ E` 后，原命令已无法生效。锁内复核未决项，登记唯一的本次核对标记并置为进行中，重新读取会话、核对本地连接。此后仅本次核对及其清理回调可写，其他扫描跳过。
- 需要补发离线时，先记下目标 node 和 epoch，**解锁后**再排队发布并等待确认与回调。回调重新取锁，比对本次核对标记，重新检查条目归属、epoch 及本地连接。旧回调不能解除新标记。按第 6.1、6.8 节补齐索引或完成下线，所有必要写入均已确认才解除本次标记。失败时凭同一标记退到待核对，新写入结果未知时更新截止。任何离线回调或撤销重试都要重新取锁、复核 node 和 epoch，确认没有同节点的新会话才可 `SREM`，禁止直接补发旧索引删除命令。

这里要求 Valkey 各分片与切换后的主库之间时差不超过 1 s，租约时钟不倒退，且租约与墓碑没有提前丢失。时差余量会提前停止不再续约的节点写入。时钟越界或键提前丢失时无法推出上述保证，尤其是丢失墓碑与短时正常缺键无法区分。部署前需验证授时、故障切换及异常时隔离旧实例的措施。键布局与读者不变，混跑或回滚时旧版写者仍可触发原反例。只有旧进程和旧命令均已退出且核对残留条目后，才按新版保证验收。

**异步复制下仍阻断采用。** [三主三从故障验证](../../test/chaos/connector/lease_integration_test.go)先确认对照墓碑已复制，再暂停同一个副本、断开复制连接。在主节点以 `appendfsync always` 写入并读回第二个墓碑后终止主节点，恢复副本参与自动选举。新主保留对照键，已确认的第二个墓碑却消失。此时旧进程符合短时缺键重建条件。允许继续重建之前，必须能在新主接受首次写入前阻断旧实例，或以切换不会丢失的记录核对签发资格。仅在事后发现切换再停写已来不及。测试在同一容器内于换主前后分别用两次租约分片的 `TIME` 夹住另两分片的采样，只给出当次时差区间，不能证明跨主机时差上界或租约时钟单调。

**迟到验证。** [在途登记故障场景](../../services/connector/internal/data/registry/lease_integration_test.go)在真实单机与单主 Cluster 上，以独立连接阻塞已进入 `Write` 的 `claim`。等测试租约（2 s）自然到期、立碑，读得条目为空并回收两级索引，再放行登记。即使没有驱动重发也能写回无索引的旧会话。墓碑尚在时拒绝续约，缩短其 TTL 并确认过期后同 ID 又可续约。此用例记录故障顺序与结果，未模拟实例暂停 24 h。上线验收须验证迟到命令被拒绝，且签发满 12 h 的旧实例不能续租。当前只禁止了第 8.2 节所列操作的网络错误重发，执行时截止、同设备未决写隔离及过旧实例的续约限制仍未实施。

#### TLA+ 模型

一个节点、一个回收者和一次登记。[NodeLease](tla/access/NodeLease.tla) 的现行脚本配置探索 123 个不同状态，原子复核可防止误回收，仍有两条回写反例。[NodeWriteLease](tla/access/NodeWriteLease.tla) 分开观察发出、执行和过期，在 22,044 个不同状态中检查修订后的回写、续约与清理进展。[SessionIndex](tla/access/SessionIndex.tla) 增加同设备第二次连接，192 个不同状态检查旧写入不能覆盖重连或重建已关闭的条目、索引可定位、回收无残留及未决项的收尾。详见[验证附录](tla/access/README.md#回收后禁止回写的验证)。未验证真实时差、Valkey 复制或批量清理时限。

接入压力下的局部并发模型见下表。模型不包含真实网络时延、吞吐量与调度公平性的实测，反例由同目录的 `.violation.cfg` 复现。

| 模型 | 参与者与性质 | 不同状态数与边界 |
|---|---|---|
| [PublishBytes](tla/connector-pressure/PublishBytes.tla) | 同分区两个读循环争用一份额度，读取、移交、重试期间都有额度，完成或异常退出后归还 | 24，假设完成或取消最终发生，省略多分区和编码 |
| [Admission](tla/connector-pressure/Admission.tla) | 读循环、确认回调与读时限，等待最终结束，双方都结束对正文的使用才归还 | 6，省略网络耗时和重试 |
| [Review](tla/connector-pressure/Review.tla) | 单连接、调度者和工作者，关闭后不再入堆，复核中的通知不丢且最终重查或关闭 | 8，假设工作最终完成、紧急项最终有队列空位，省略具体退避时间 |
| [ReviewOrder](tla/connector-pressure/ReviewOrder.tla) | 三个同时到期的连接争用一个空位，复核期间不断收到通知，第二个连接仍可获得复核 | 5，假设每轮都有一个空位，省略回源过程 |
| [Reindex](tla/connector-pressure/Reindex.tla) | 补索引、同设备接管与离线清理，旧快照不能重建已释放的成员 | 10，仅抽取一个键，网络超时后晚到的写仍受第 6.10 节所述限制 |
| [Writer](tla/connector-density/Writer.tla) | 三次投递、两格队列，单写者、顺序、持有额度和退出交接 | 58，假设已开始的写最终返回或超时 |
| [Disconnect](tla/connector-density/Disconnect.tla) | 同步确认、下行和 DISCONNECT 竞争写锁，断开报文最后写出，随后释放等待者 | 20，假设最终调用 Stop，省略编码和传输 |
| [Payload](tla/connector-density/Payload.tla) | 两个连接争用一份额度，写入和确认都结束后才释放，短写后不再写 | 56，假设独立时限能中断写，省略广播共享和内核缓冲 |
| [Will](tla/connector-density/Will.tla) | 两条遗嘱争用一个名额，登记失败和异步提交完成后归还 | 16，假设提交最终结束，省略报文长度和认证过程 |
| [Drain](tla/connector-density/Drain.tla) | 两台设备在摘流、续约、接管、确认超时、崩溃中保持归属，确认且清理完成才主动撤租 | 565，退出可转交回收，未验证回收耗时与跨槽迟到写 |
| [Ping](tla/connector-hotpath/Ping.tla) | 单连接的读循环与断开操作竞争。读钩子拒绝时不响应，DISCONNECT 必须最后写出。发送时启用的完成回调不能遗漏，合法心跳最终响应并发送可投递的暂存消息或终止连接 | 50，一次心跳和一条暂存消息，假设读写最终结束，省略字节、网络调度和时钟 |
| [ReadStack](tla/connector-read/ReadStack.tla) | 读循环同步交接握手和单帧处理。不能超额或提前清理，握手失败不再开始下一帧，停服不遗弃已交接的处理。各次调用最终归还名额，停服后工作协程最终退出 | 3059，两条连接各处理握手和一帧，共享一个工作协程。假定业务调用及网络 I/O 最终返回。模型在读循环接收结果时归还名额，实际工作协程通知完成后已可接手别的连接。错误值与任务复用由 Go 测试核对，省略字节、真实超时和栈大小 |

### 6.11 下行与回执

`pkg/downlink.Serve` 把 `iot.down.{node}` 上的消息按设备哈希分给 16 个有序工作协程，广播使用 4 个独立的协程，因此同一设备的下行有序，大范围广播不阻塞指令与系统应答。处理顺序与回执：

| 步骤 | 条件 | 回执 |
|---|---|---|
| 1 | 消息校验失败，或 `mqtt.correlation_data` 不是合法 Base64 | `ERROR` / `request_invalid` |
| 2 | 超过 `expire_time` | `EXPIRED` |
| 3 | 没有当前会话，会话待定、已取代或已关闭，或 `tenant_id`、`device_id` 不一致 | `NO_SESSION`（不一致另计 `iot_connector_downlink_session_mismatch_total`） |
| 4 | 会话因摘流正在断开 | `ERROR` / `node_draining` |
| 5 | Topic 不在该设备允许订阅的范围内 | `ERROR` / `topic_not_allowed` |
| 6 | 没有匹配的订阅 | `NOT_SUBSCRIBED` |
| 7 | 连同属性编码后超过设备通告的 Maximum Packet Size | `ERROR` / `request_invalid` |
| 8 | 指令类超过 50 条/秒，或实际 QoS 为 1 且在途下行已满（第 5 节） | `RATE_LIMITED` |
| 9 | 连接写队列已满或节点下行预算不足 | `ERROR` / `publish_failed` |
| 10 | mochi 因发送配额不足暂存了报文（正常不会出现，第 8 步已预检）：立即撤回，不会在之后写出 | `ERROR` / `send_quota_exhausted` |
| 11 | 已放入连接写队列 | `WRITTEN`；实际 QoS 为 0 时 `detail = qos0_or_downgraded` |

- 一个连接的多个订阅同时匹配时只写一份报文：实际 QoS 为 min(消息 QoS, 匹配订阅中的最大 QoS)；MQTT 5 连接带上每个匹配订阅的 Subscription Identifier（订阅时没有设置的除外）。单播与系统应答匹配该连接的订阅表，广播使用主题树的结果。
- 在途数的预检、放入写队列与标识符登记在同一把连接锁内完成。取得锁后发现连接已关闭、已取代或正在断开时，不写出也不登记，按第 3、4 步回执。因此凡是写出的 QoS1 指令都跟踪 PUBACK，connector 不产生 `written_without_receipt`。
- 节点下行预算 192 MiB。每次投递计 2 KiB 固定开销、主题、属性和正文，广播仅在第一次获准时复制一次正文，分发者与各接收者共享只读副本。写完仍未收到 PUBACK 或收到 PUBACK 但写入尚未返回时均保留相应额度。关闭时中断写、清空排队与在途记录，最后一个使用者归还额度。编码缓冲和内核套接字另计。
- 同一连接只在有排队下行时启动写者。按入队顺序写出，协议确认与下行共享写锁。每包写时限 5 秒，读循环只刷新读时限，主动断开仍由独立的 1 秒计时器限制。超过 1 KiB 的托管正文与报文头分段写出，共享写锁与绝对截止时间。短写后立即关闭，DISCONNECT 写出后禁止续写。WS/WSS 分别保存 MQTT 和控制帧时限，取最早的非零值。
- `OnQosComplete` 按标识符释放在途名额，只对带 `device_id` 的指令类产生 `DELIVERED` 信封；重复 PUBACK 找不到登记，不再产生。`DELIVERED` 按普通上行提交（时限 5 s），失败只计数，command 按没有「已送达」回执处理（共享契约第 5.7 节）。
- `SYSTEM_REPLY` 按 `connection_id` 投递，不受 50 条/秒限制，不回执；连接已变化时丢弃并计数。
- 广播按本节点订阅该 Topic 的连接扇出，每个连接独立执行第 7～10 步（不受 50 条/秒限制），QoS1 广播同样占用在途名额。任一步不满足时跳过该连接，不写出，计 `iot_connector_broadcast_skipped_total`。回执 `WRITTEN`，`recipient_count` 为实际写出的连接数，可以为 0。

**MQTT 5 属性**：键名与上行相同（协议 §14.3）。3.1.1 连接忽略全部属性。

| `DownlinkMessage` | 写出 |
|---|---|
| `expire_time` | Message Expiry Interval，取剩余有效期 |
| `mqtt.response_topic`、`mqtt.content_type` | Response Topic、Content Type |
| `mqtt.correlation_data` | Correlation Data，由 Base64 解码 |
| `mqtt.user.{key}` | User Property，属性名为 `{key}`，按键名排序 |
| 其他键 | 忽略，按采样记 WARN 日志 |

### 6.12 准入、限流与黑名单

| 维度 | 键与实现 | 默认值 | 超限 |
|---|---|---|---|
| 节点 TCP 接入 | 本地令牌桶 | 2000 条/秒 | 延迟 `accept` |
| 来源 IP（TLS 之前） | 本地 LRU 令牌桶，10 万项 | 100 条/秒，突发 500 | 直接关闭 |
| 来源 IP（CONNECT） | Valkey GCRA `ip:{<ip>}` | 100 条/秒，突发 500 | 0x9F / 0x03 |
| （ClientId，来源 IP）认证失败 | 本地 LRU，10 万项 | 每分钟 10 次 | 0x9F / 0x03，到窗口恢复 |
| 单设备连接频率（验签后） | Valkey GCRA `dev:<tenant32>:{<pk>.<dn>}` | 每分钟 10 次 | 0x9F / 0x03，并写封禁键 60 s |
| 租户连接速率（验签后） | Valkey GCRA `tenant:{<tenant32>}` | 1000 条/秒，突发 5000 | 0x9F / 0x03 |
| 回源名额：节点合计 / 每个 `productKey` | 本地令牌桶；后者为 LRU，10 万项 | 1000 条/秒 / 600 条/秒，突发均为 100 | 等待，超时回 0x89 / 0x03（`overloaded`） |
| 单连接上行条数 / 字节 | 本地令牌桶 | 30 条/秒，突发 60；256 KB/秒，突发 512 KB | 协议 §4.8 |
| 网关上行条数 / 字节 | 同上 | 500 条/秒，突发 1000；2 MB/秒，突发 4 MB | 同上 |
| 单连接下行 | 本地令牌桶 | 50 条/秒，突发 50 | `RATE_LIMITED` |

- Valkey 键的前缀为 `iot:rl:connector:`（ADR-0023 约定 4）。三个 Valkey 维度使用 `ratelimit.Fallback`（ADR-0023 约定 5）：单次判定上限为 `registry.op_timeout`（250 ms），出错或超时时改用进程内计数。读取封禁键失败时视为未封禁。此时会话登记同样因 Valkey 不可用而拒绝，因此放宽限流不会放行连接。
- **回源名额**（ADR-0035 约定 3「容量上限」）限制建立连接引起的 product 与 device 回源。`deviceclient.Cached` 判定本节点没有可用条目（含负缓存）时，在读取产品配置之前取一次；`stale`、`revoked` 与签名失败引起的重新回源各取一次。取不到时不回源，也不写负缓存。主动复核不占用名额，另按 `auth_cache.recheck_rate` 限速。默认值不低于 3 个存活节点时每节点的建会话速率（567 条/秒），正常重连不会因此变慢；以单个合法 `productKey` 加随机 `deviceName` 连接时，至少四成名额留给其他产品。
- 60 s 滑动窗口内上行限流拒绝累计超过 100 条时断开（0x96，`rate_limited`）并封禁 60 s（协议 §11.6）；第 6.7.3 节的其他拒绝累计超过 100 次时断开（0x87，`protocol_error`，协议 §3.4）。这些阈值与封禁时长是协议固定值，实现为代码常量。
- 黑名单为部署文件 `admission.blocklist_path`（YAML：`cidrs`、`client_ids`），每 30 s 检查一次变化。解析失败时保留上一版本并告警。新增命中的已有连接按 `kicked` 分批断开。各节点在一个检查周期内先后生效，回滚方式为恢复上一版文件。封禁单台设备优先使用 device 的禁用接口，黑名单用于来源地址与尚未登记的 ClientId。
- PROXY protocol：`mqtt.proxy_protocol.mode` 取 `off` 或 `require`。`require` 时只接受 `trusted_cidrs` 内的来源，且必须携带 v1 或 v2 头，否则关闭；来源地址用于限流、日志与信封 `remote_addr`。
- WebSocket：只接受路径 `/mqtt` 与子协议 `mqtt`，单帧不超过 256 KB；带 `Origin` 的请求只接受 `allowed_origins` 中的来源，默认为空。

### 6.13 优雅摘流

1. 收到 SIGTERM 或 `DRAIN` 后，就绪探针立即置为不可用，负载均衡停止分配新连接。`app.shutdown.drain_delay`（5 s）内仍正常服务，之后关闭监听，仍在处理的 CONNECT 回 0x89。
2. 每秒断开不超过连接数 1%（按开始时的连接数计算，至少 10 个）的连接：先停止读取新上行，等待该连接在途上行确认（不超过 5 s），再按第 6.3 节断开（MQTT 5 原因码 0x8B），`reason = node_drain`。期间照常续约、对账、处理节点控制与三个 durable，并发布连接事件。这一步约 100 s，远长于 15 s 的租约，续约一旦停止，其他节点就会把尚未断开的会话当作宕机回收。
3. 全部断开后等待连接事件待发数归零，依次停止三个 durable 与 core 订阅、让出领导权、停止续约并删除节点租约，最后关闭 NATS 与 Valkey。
4. 从关闭监听起的总时限为 `app.shutdown.timeout`（150 s）减 10 s，K8s `terminationGracePeriodSeconds` 不小于 180 s。超时未断开的连接直接关闭，保留租约键，由回收者补发离线信封。

主动关停进入摘流（含内部故障触发的关停）后，下线速率取当前均分份额与 `conn_events.drain_rate` 的较大值。续约保留这一规则，不增加上线速率。节点被回收后永久恢复均分。默认 0。提高下限时要额外核算集群流量，隔离验证一次只摘一个节点。

发现墓碑（第 6.10 节）时立即关闭监听并执行第 2、3 步，但不续约、不对账，也不删除租约键；完成或超时后进程以错误退出，它的条目已由或正由回收者处理。`DRAIN` 只由运维场景使用（P2 由 SIGTERM 触发），处理完后进程保持运行、不再接受连接。实现方式见第 16.1 节。

## 7. 状态机

### 7.1 本地会话

```mermaid
stateDiagram-v2
  state "待定" as Pending
  state "在线" as Active
  state "已取代" as Superseded
  state "断开中" as Closing
  state "等待离线确认" as Confirming
  [*] --> Pending : 取得认证上下文
  Pending --> [*] : 检查不通过或登记失败
  Pending --> Active : 登记成功并写出 CONNACK
  Pending --> Confirming : 登记成功但没有写出 CONNACK
  Pending --> Superseded : 登记后发现被更大的 epoch 踢线
  Active --> Superseded : KICK_SESSION 或对账发现被取代
  Active --> Closing : 设备断开、超时、吊销、限流、摘流
  Superseded --> Closing : 写 DISCONNECT 0x8E
  Closing --> Confirming : 连接关闭，DISCONNECT 信封入队
  Confirming --> [*] : 信封确认，按 epoch 删除条目
```

- 只有「在线」状态提交上行、接收下行、参与对账与复核。`Confirming` 不占连接资源，只保留信封与 epoch；同一 ClientId 可以同时有一个 `Confirming` 与一个更新的会话。
- 登记成功的会话只经「等待离线确认」结束（D11）。没有写出 CONNACK 的会话没有 `CONNECT` 信封，它的 `DISCONNECT` 带新 epoch，device 按 epoch 合并后得到正确的离线状态。

### 7.2 UPLINK 分区状态

每个分区有两个独立的条件：**停顿**（持续没有提交成功）与**积压**（连接事件待发数超过阈值）。任一成立时该分区「不可提交」，新连接在写注册表之前被拒绝。已有连接的上行照常提交，停顿只缩短它们的提交时限（第 6.7.1 节）。

```mermaid
stateDiagram-v2
  state "正常" as Normal
  state "停顿" as Stalled
  [*] --> Normal
  Normal --> Stalled : 上次成功之后的首次失败起，5 s 内没有一次成功
  Stalled --> Normal : 任一次提交成功
```

- 停顿的判断对象为该分区的全部 PubAck（上行与连接事件），一次尝试超时即为失败；本地的 `ErrPendingLimit` 不计入。单次尝试时限为 1 s，因此 NATS 完全不可用时约 6 s 后判为停顿。更短的停顿（如流 leader 切换）不影响准入，期间上线的设备在 `CONNECT` 的 5 s 时限内得到确认。
- 停顿期间，上行与待发连接事件的提交就是恢复探测。分区既没有在途上行、也没有待发连接事件时，放行 1 个新连接作为探测。
- 积压按分区计：待发数超过 7500 时成立，降到 6000 以下时解除。上限按「连接上限 ÷ 分区数 × 1.2」取值，全部连接同时断开（每分区约 6250 条）不触发，积压的下线与重新上线并行发布；反复断连使待发数继续增长（每分区最多 12500 条）时才拒绝准入。

### 7.3 节点

```mermaid
stateDiagram-v2
  state "启动" as Starting
  state "服务中" as Serving
  state "租约未续上" as Stale
  state "摘流" as Draining
  state "已退出" as Exited
  [*] --> Starting
  Starting --> Exited : stream 校验失败
  Starting --> Serving : 租约、代标记、订阅就绪
  Serving --> Stale : 15 s 内续约均失败
  Stale --> Serving : 续约成功（没有墓碑）
  Serving --> Draining : SIGTERM 或 DRAIN
  Stale --> Draining : SIGTERM
  Stale --> Exited : 发现墓碑，断开全部连接
  Serving --> Exited : 发现墓碑，断开全部连接
  Draining --> Exited : 会话全部确认或超时
```

## 8. 数据模型

connector 没有 PostgreSQL 与 TDengine 表，状态全部在 Valkey，可由对账、租约与 iam 重建（黑名单除外，来自部署文件）。

### 8.1 Valkey 键

共享契约第 9.1 节已冻结会话条目、epoch 计数器、节点租约、节点索引、节点会话索引与租户状态，本节只列出本设计确定的部分。全部键位于已授权的三个前缀内。

| 键 | 类型与值 | TTL | 说明 |
|---|---|---|---|
| `iot:sess:{<pk>.<dn>}` 的字段 `pid` | 产品 ID，编码同 `did` | 同条目 | 回收者据此构造 `DISCONNECT(node_down)` 信封 |
| `iot:sess:{<pk>.<dn>}:wm:<tenant32>:<device32>` | 字符串，吊销 `revision` | 7 天 + 10 分钟，每次写入刷新 | 吊销水位；TTL 覆盖 P6 令牌最长有效期加认证缓存 TTL |
| `iot:sess:gen:{<slottag>}` | 字符串，随机代号（UUID 紧凑形式） | 无 | 代标记，每 slot 一个。`<slottag>` 为启动时计算的 16384 个短标签，满足 `CRC16(slottag) mod 16384 = slot` |
| `iot:sess:req:<tenant32>:<method>:<request_id>` | 字符串，请求摘要、状态与首次结果 | 处理中 60 s，完成后 24 h | 踢线接口的 `request_id` 去重（API-81），单键操作；`request_id` 为空时不写 |
| `iot:node:<node>` | 字符串，`alive:<启动毫秒>` 或 `reaped` | 15 s；墓碑 24 h | 节点租约与墓碑 |
| `iot:node:tenants` 的字段 `_synced` | 字符串，最近一次全量对账的毫秒时间 | 无 | 缺失表示租户状态未知 |
| `iot:rl:connector:ip:{<ip>}`、`dev:<tenant32>:{<pk>.<dn>}`、`tenant:{<tenant32>}` | GCRA 的 TAT | 按周期 | 第 6.12 节；`ip` 键用于认证之前，不含租户 |
| `iot:rl:connector:ban:<tenant32>:{<pk>.<dn>}` | 字符串 `1` | 60 s | 连接频率或持续超限后的封禁 |

- 会话、计数器、水位、代标记四个键在同一 slot，登记与对账各用一段 Lua。节点会话索引在另一 slot，顺序约束见共享契约第 5.3 节。
- 租约、索引、计数器、条目丢失后分别由续约（≤ 5 s）与对账（≤ 30 s）恢复；水位丢失由代标记检测。

### 8.2 Lua 脚本

登记脚本（`claim`）：

```lua
-- KEYS: 1 会话条目 2 epoch 计数器 3 吊销水位 4 代标记
-- ARGV: 1 期望代号 2 备用新代号 3 revision 4 计数器 TTL 秒
--       5 clientId 6 node 7 tid 8 pid 9 did 10 ts 11 mv
local gen = redis.call('GET', KEYS[4])
if not gen then
  redis.call('SET', KEYS[4], ARGV[2])
  return {'stale', ARGV[2]}
end
if gen ~= ARGV[1] then return {'stale', gen} end

local wm = redis.call('GET', KEYS[3])
if wm and tonumber(ARGV[3]) < tonumber(wm) then return {'revoked', wm} end

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local e = math.max(tonumber(redis.call('GET', KEYS[2]) or '0') + 1, now)
local old = redis.call('HMGET', KEYS[1], 'epoch', 'node')
if old[1] and tonumber(old[1]) >= e then return {'superseded', old[1]} end

local es = string.format('%.0f', e)
redis.call('SET', KEYS[2], es, 'EX', ARGV[4])
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], 'epoch', es, 'node', ARGV[6], 'conn', ARGV[5] .. '#' .. es,
  'tid', ARGV[7], 'pid', ARGV[8], 'did', ARGV[9], 'rev', ARGV[3], 'gw', '', 'ts', ARGV[10], 'mv', ARGV[11])
return {'ok', es, old[1] or '', old[2] or ''}
```

- epoch 为微秒量级（约 1.8 × 10^15），小于 2^53，Lua 的双精度数可以精确表示；写出时用 `%.0f` 避免科学计数法。
- 字段编码与 `pkg/session` 一致，由契约测试用 `session.Decode` 读回校验。

水位下调脚本（`lower_watermark`），只在第 6.4 节「水位纠偏」中使用：

```lua
-- KEYS: 1 吊销水位 2 代标记
-- ARGV: 1 登记时返回的水位 2 权威 revision 3 新代号
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
redis.call('SET', KEYS[2], ARGV[3])
return 1
```

- 返回 0 表示水位在回源期间又有变化，按 `revoked` 再回源一次。

对账脚本（`reconcile`）：

```lua
-- KEYS: 1 会话条目 2 epoch 计数器 3 吊销水位
-- ARGV: 1 本会话 epoch 2 node 3 计数器 TTL 秒 4 revision 5.. 条目的全部字段与值
local e = tonumber(ARGV[1])
local cur = redis.call('HMGET', KEYS[1], 'epoch', 'node')
if cur[1] then
  if tonumber(cur[1]) > e then return 'superseded' end
  if tonumber(cur[1]) == e and cur[2] == ARGV[2] then return 'ok' end
end
local c = tonumber(redis.call('GET', KEYS[2]) or '0')
if c > e then return 'superseded' end
if tonumber(ARGV[4]) < tonumber(redis.call('GET', KEYS[3]) or '0') then return 'revoked' end
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], unpack(ARGV, 5))
redis.call('SET', KEYS[2], ARGV[1], 'EX', ARGV[3])
return 'restored'
```

其他脚本：

| 脚本 | 键 | 行为 |
|---|---|---|
| `watermark` | 会话、水位 | 水位取大并刷新 TTL，返回会话条目的 `did`、`rev`、`node`、`epoch` |
| `release` | 会话 | 条目 `epoch` 与 `node` 都等于参数时删除；返回执行后条目的 `node`，没有条目时返回空（第 6.8 节据此决定 `SREM`） |
| `renew` | 节点租约 | 值为 `reaped` 返回 0；否则写入并设 TTL 15 s，返回 1 |
| `tombstone` | 节点租约 | 键存在且不是 `reaped` 返回 0；否则写 `reaped`（TTL 24 h）返回 1 |
| `tenant_merge` | `iot:node:tenants` | 逐个（租户，状态，版本）比较，版本更大才写入；事件另传跳变上限，超过时不写入（第 6.6 节）。逐个返回已写入、版本较旧或超过上限，以及合并后的状态 |
| `request_release` | `request_id` 记录 | 仍为本次请求的占位时删除 |

**不自动重发的命令**。节点自身的 `renew`、`ZADD`、`SADD`、`claim`、`reconcile`、`release`、`SREM` 和 `request_id` 占位（`SET NX`）通过 go-redis 的 `NoRetry()` 禁止因网络错误自动重发，仍跟随 MOVED、ASK 重定向。仅设置 `max_retries = -1` 不能关闭 Cluster 的外层重试。重复登记可能把自身当作旧会话，重复占位会把自己当作另一请求，重复移除索引即使得到成功应答也无法排除首次尝试仍在途。

[丢应答验证](../../services/connector/internal/data/registry/registry_integration_test.go)在单机和 Cluster 下分别核对每次节点写入的网络尝试次数、返回错误和实际生效的状态。启动时租约或节点索引未确认即退出。运行中续租失败不更新本地有效期，下一轮重新申请。登记或建索引结果未知时按第 6.1 节核对，对账失败留待下一轮。离线清理重试会重新取得本地锁并按节点与 epoch 复核，然后决定是否移除成员。驱动不重发仍无法隔离在途写入，详见第 6.10 节。

## 9. API

### 9.1 proto 与方法

`api/proto/iot/connector/v1/`：`device_session_service.proto`、`errors.proto`。没有内部 gRPC 接口（共享契约第 8.5、8.6 节）。

| 方法 | 路由 | 权限码 | 主体 | 审计 |
|---|---|---|---|---|
| `DeviceSessionService.GetDeviceSession` | `GET /api/v1/{name=deviceSessions/*}` | `connector:deviceSession:read` | USER、APP | 否（代租户读取由 apigw 审计，ADR-0032） |
| `DeviceSessionService.DisconnectDeviceSession` | `POST /api/v1/{name=deviceSessions/*}:disconnect` | `connector:deviceSession:disconnect` | USER、APP | 是 |

- 调用方只有 apigw（受众 `iot-internal`）。资源名为 `deviceSessions/{设备 ID}`。
- `DeviceSession` 只含注册表中的事实：设备、产品标识、设备名、节点、连接 ID、epoch、MQTT 版本、上线时间。来源地址与历史在连接日志中查询。
- 踢线不改变设备的启用状态。需要阻止设备重新上线时使用 device 的 `DisableDevice`。

### 9.2 处理流程

```mermaid
sequenceDiagram
  autonumber
  participant G as apigw
  participant C as connector（任一节点）
  participant DV as device
  participant V as Valkey
  participant A as AUDIT 流
  participant N as 会话所在节点
  G->>C: DisconnectDeviceSession(name, request_id)
  C->>C: 权限码、数据范围（pkg/authz）
  C->>DV: ResolveDeviceTargets(device_ids, scope)
  DV-->>C: product_id、device_name（不可见则为空）
  C->>C: 按产品 ID 取 product_key（pkg/productclient）
  opt request_id 非空
    C->>V: request_id 占位
  end
  C->>V: 读会话并核对 tid、did，确认所在节点存活
  Note over C,V: 占位及其后的步骤不受请求取消与超时影响
  C->>A: 审计 disconnect_requested，等待 PubAck
  C->>N: KICK_DEVICE（revision = 0，reason = kicked）
  N-->>C: DONE / NOT_FOUND / REJECTED
  C->>A: 审计 disconnected（实际结果），等待 PubAck
  opt request_id 非空
    C->>V: 记录首次结果，或释放占位
  end
  C-->>G: 被断开的会话
```

- `GetDeviceSession` 执行到「读会话并核对」为止，没有占位。
- `request_id` 可以为空。为空时没有占位、去重与结果记录，每次调用都会执行，其余流程不变；北向重试的幂等由 apigw 的 `Idempotency-Key` 负责（API-82）。
- **授权的时限**：`ResolveDeviceTargets` 可能在 device 的查询池中排队，单次上限为 5 s（device 设计第 9.2 节），并受请求剩余时间限制。踢线还须为执行保留 3.5 s，因此占位之前的步骤合计不超过「请求剩余时间 − 3.5 s」，用尽时不执行，返回 `UNAVAILABLE`。
- **踢线的时限**：apigw 传来的请求时限为 5 s。占位及其后的步骤（没有占位时从读会话开始）使用 `context.WithoutCancel` 派生、时限 6 s 的 context，处理函数在全部完成后才返回。各步上限为：每次 Valkey 操作 250 ms，两次审计发布各 1 s，节点控制 2 s。
- 发布 `disconnect_requested` 之前，请求的剩余时间不足 3.5 s 时不执行，释放占位并返回 `UNAVAILABLE`。因此超出请求时限的只可能是执行之后的审计与记录。客户端超时或断开后用同一 `request_id` 重试，仍在处理时得到 `CONFLICT`，完成后得到首次结果。

### 9.3 授权与错误

- 功能权限由 `pkg/authz` 判定，并启用 `authz.WithStrictServiceScopes`（iam 设计 N-13），SERVICE 主体调用两个方法一律被拒。
- 对象级授权交给 device：以调用者的租户与数据范围快照调用 `ResolveDeviceTargets`，返回空即不可见。会话条目的 `tid`、`did` 与结果不一致时按没有会话处理。

下表的「记录」指 `request_id` 去重记录，`request_id` 为空时不适用。对象级授权在占位之前完成，它的失败不产生记录。

| 场景 | 错误 | 记录 |
|---|---|---|
| 设备不存在或不可见 | `DEVICE_SESSION_NOT_FOUND`（404），metadata `device_session` | 不产生 |
| 没有会话 | 同上，不与上一行区分 | 保留首次结果 24 h |
| device 返回 `RATE_LIMITED` | 原样返回 | 不产生 |
| device 或 product 不可用，device 返回 `TIMEOUT`，或授权超过第 9.2 节的时限 | `UNAVAILABLE`，未执行 | 不产生 |
| 同一 `request_id` 内容不同 | `INVALID_ARGUMENT`（`field.request_id`） | 不变 |
| 同一 `request_id` 仍在处理 | `CONFLICT` | 不变 |
| Valkey 不可用（含占位没有得到应答），剩余时间不足，`disconnect_requested` 发布失败，会话所在节点已不存活、没有响应者或回 `REJECTED` | `UNAVAILABLE`，未执行 | 释放占位，可用同一 `request_id` 重试 |
| 节点 2 s 内未应答，且复读注册表时该 epoch 仍在，或复读失败 | `TIMEOUT`，结果未知 | 保留首次结果 24 h；调用方确认后换新的 `request_id` 重试 |

- 成功表示所读到的会话已经结束：节点回 `DONE` 或 `NOT_FOUND`，或者未应答但条目已删除、epoch 已变化。不对其后建立的新会话重试。
- 占位的 60 s TTL 只用于节点崩溃，或 Valkey 不可用使记录与释放失败的情形；到期后用同一 `request_id` 重试会再次执行。

### 9.4 审计

踢线按 ADR-0043 约定 2～4 执行前后各写一条，两条记录的 `request_id`（网关的 `X-Request-Id`，不是请求体中的 `request_id`）与 `resource_name` 相同：

| 动作 | 发布时机 | 结果 | 发布失败 |
|---|---|---|---|
| `disconnect_requested` | 执行前，等待 PubAck | `RESULT_SUCCEEDED`，表示请求已受理；`old_value` 为断开前的 `DeviceSession` | 不执行，返回 `UNAVAILABLE` |
| `disconnected` | 执行后，等待 PubAck | 成功为 `RESULT_SUCCEEDED`；确定未执行为 `RESULT_FAILED` / `UNAVAILABLE`；结果未知为 `RESULT_FAILED` / `TIMEOUT`。会话断开后不存在，`new_value` 恒为空 | 不改变接口返回值，记 ERROR 日志；只有 `disconnect_requested` 的请求视为结果未知 |

- 两条的发布失败都计入 `pkg/mq` 的 `iot_mq_publish_errors_total{stream="AUDIT"}`。

- 在发布 `disconnect_requested` 之前就能判定失败的请求（没有会话、所在节点已不存活）不写审计。
- `data/auditor` 直接构造 `AuditRecord` 并经 `pkg/mq` 发布，做法同 apigw 的 `audit_publisher.go`。不使用 `pkg/audit`：它要求 outbox，且结果固定为成功。

## 10. 事件

**发布**（消息体与 ce-type 见共享契约第 6.3、7 节）

| Subject | ce-type | 提交要求 |
|---|---|---|
| `iot.up.{p}` | `iot.connector.uplink.received.v1` | PubAck；连接事件重试到确认，其余提交时限 5 s |
| `iot.trace.{p}` | `iot.device.connection.traced.v1` | 异步，失败只计数 |
| `iot.node.{node}.ctl` | `iot.connector.node.control_requested.v1` | core 请求-应答，2 s |
| 请求的 reply subject | `iot.connector.downlink.acknowledged.v1`、`iot.connector.node.control_completed.v1` | core |
| `audit.connector.device_session.disconnect_requested`、`audit.connector.device_session.disconnected` | `iot.audit.record.created.v1` | PubAck，见第 9.4 节 |

**消费**

三个 durable 属于 MQ-32 的「按版本合并 Valkey 状态或失效缓存，并据此断开会话」一类，不使用 inbox。重投时完整重做断开与节点通知，不因状态已写入而跳过。

| Durable / 订阅 | 处理 | 重复执行的结果 |
|---|---|---|
| `connector-dom-device` | 第 6.4 节 | 水位取大；踢线比较 `did` 与 `rev`（ADR-0035 约定 4） |
| `connector-dom-pki` | 第 6.5 节 | 吊销不可逆，失效缓存、重拉 CRL、按 `device_id` 与指纹踢线都可重复（ADR-0039 约定 5） |
| `connector-dom-tenant` | 第 6.6 节 | 按 `aggregate_version` 取大，超过跳变上限的只触发全量对账；合并后仍为停用则踢线，晚于启用重投的旧停用事件不踢线 |
| core `iot.down.{自身}` | 第 6.11 节 | 不去重：重复下行由设备按报文 `id` 去重（协议 §4.9） |
| core `iot.node.{自身}.ctl` | 第 6.3 节 | 按 epoch、revision、指纹比较，无副作用 |
| core `dom.device.device.changed`、`dom.product.product.changed`、`dom.iam.permission.changed` | 缓存失效 | 只失效缓存，丢失由 TTL 兜底 |

- 参数按共享契约第 6.4 节：AckWait 30 s，HandlerTimeout 10 s，MaxDeliver 20，BatchSize 16，并发 1，`DeliverNew`。每实例在途 17 条，MaxAckPending 100 覆盖 5 个节点；生产节点数超过 5 个时按节点数 × 17 上调（P5）。
- `connector-dom-pki` 新建、存在序号缺口或消息进入 DLQ 时，由各节点的 CRL 周期复核补齐，不需要回调；`connector-dom-device`、`connector-dom-tenant` 的 `OnGap` 与 `OnDeadLetter` 见第 6.4、6.6 节。

## 11. 配置

`services/connector/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_CONNECTOR_`，层级用 `__`，密钥经 `*_FILE` 注入）。协议固定值（Maximum Packet Size、Receive Maximum 等）也在此列出，修改时需同步协议附录 A。`ratelimit.Limit` 含 `rate`、`burst`、`period` 三项，`rate`、`burst` 须为正。

| 键 | 默认 | 说明与范围 |
|---|---|---|
| `app` | `name=connector`；`shutdown.drain_delay` 5 s，`shutdown.timeout` 150 s | 进程级配置 |
| `units` | `[mqtt]` | 部署单元，P2 只接受 `mqtt` |
| `node.name` | 主机名 | 节点名，小写后须匹配 `^[a-z0-9_-]{1,57}$`；节点 ID 为其后加 `-` 与 6 位随机字符 |
| `node.lease_ttl` / `node.renew_interval` | 15 s / 5 s | 续约间隔不大于 TTL 的三分之一 |
| `grpc` | `:9000` | 管理 API |
| `mqtt.tcp_addr` / `tls_addr` / `ws_addr` / `wss_addr` | `:1883` / `:8883` / `:8083` / `:8084` | 空串关闭该监听 |
| `mqtt.ws.allowed_origins` | 空 | 第 6.12 节 |
| `mqtt.tls.cert_path` / `key_path` / `client_ca_path` | — | 证书与平台设备 CA 链；文件变化后热加载 |
| `mqtt.proxy_protocol.mode` / `trusted_cidrs` | `off` / 空 | `require` 时 `trusted_cidrs` 必填 |
| `mqtt.max_connections` | 50000 | 达到后新 CONNECT 回 0x89；连接数达到它与 `max_pending_connects` 之和时停止 `accept`。节点数按第 12 节的容量要求确定 |
| `mqtt.max_pending_connects` | 5000 | 处理中的 CONNECT；不低于「1700 ÷ 存活节点数 × `session_wait`」，默认值覆盖 2 个以上节点 |
| `mqtt.connect_timeout` | 10 s | 从 TCP 建立到上线完成 |
| `mqtt.session_wait` | 5 s | 等待回源名额与建会话令牌的合计上限，1 s～`connect_timeout` 的一半 |
| `mqtt.max_packet_bytes` / `receive_maximum` / `max_subscriptions` | 262144 / 1024 / 100 | 协议 §4.7、§4.8 |
| `mqtt.write_queue` | 64 | 每连接待写报文数 |
| `uplink.commit_timeout` / `attempt_timeout` / `retry_backoff` | 5 s / 1 s / 100 ms | ADR-0020 约定 2；`commit_timeout` 不超过 30 s（远小于 2 分钟去重窗口） |
| `uplink.inflight_per_connection` / `inflight_per_node` / `qos0_inflight` | 256 / 2048 / 512 | 第一项不超过 `receive_maximum`；后两项为第 6.7.1 节的名额 |
| `uplink.stall_after` | 5 s | 判为分区停顿的时长（第 7.2 节），不小于 `commit_timeout` |
| `conn_events.total_rate` / `inflight` | 1700 / 512 | 前者为全部节点合计，上线、下线各一份，提高前先修订共享契约第 13 节 |
| `conn_events.drain_rate` | 0 | 摘流时本节点下线速率下限，取值 0～`total_rate`，单位为条/秒。仅在单节点十万专项中设为 1000 |
| `conn_events.pending_high` / `pending_low` | 7500 / 6000 | 第 7.2 节的积压阈值，按分区；`pending_low` < `pending_high` < `max_connections` × 2 ÷ 分区数 |
| `downlink.inflight` / `downlink.rate` | 64 / 50 每秒 | 第 6.11 节 |
| `downlink.workers` / `broadcast_workers` | 16 / 4 | 1～64 / 1～16 |
| `registry.reconcile_interval` / `kick_timeout` | 30 s / 2 s | — |
| `registry.op_timeout` | 250 ms | 100 ms～1 s，单次 Valkey 调用的上限，见 `cache` |
| `registry.wait_replicas` | 0（本地）/ 1（生产） | `WAITAOF` 的副本数；`env=prod` 时不得为 0 |
| `registry.waitaof_timeout` | 1500 ms | 1100 ms～5 s，大于 everysec 的 1 s 刷盘周期；持久化写入的单次上限为它与 `op_timeout` 之和 |
| `reaper.interval` / `rate` / `inflight` | 5 s / 1700 每秒 / 512 | 第 6.10 节 |
| `auth_cache` | 容量等于 `max_connections`；TTL 5 分钟 ± 10%；负缓存 30 s、1 万项；`recheck_rate` 500 每秒 | `pkg/deviceclient` |
| `tenant_state.resync_interval` | 5 分钟 | 1～5 分钟；调大会突破 G5 的时限 |
| `tenant_state.max_version_jump` | 1000 | 不小于 1，租户状态事件的单次版本跳变上限（第 6.6 节） |
| `x509.binding_ttl` / `crl_interval` | 5 分钟 / 5 分钟 | 均为 1～5 分钟，第 6.5 节 |
| `x509.recheck_rate` | 500 每秒 | 逐个查询绑定的节点限速 |
| `admission.accept_rate` | 2000 每秒 | `ratelimit.Limit`，节点 TCP 接入 |
| `admission.ip` | 100 每秒，突发 500 | `ratelimit.Limit`，TLS 之前与 CONNECT 两处共用 |
| `admission.auth_failures` / `device_connect` | 每分钟 10 次 | `ratelimit.Limit` |
| `admission.tenant_connect` | 1000 每秒，突发 5000 | `ratelimit.Limit` |
| `admission.resolve` / `resolve_per_product` | 1000 / 600 每秒，突发均为 100 | `ratelimit.Limit`，回源名额（第 6.12 节）；后者小于前者 |
| `admission.uplink` / `uplink_bytes` | 30 每秒，突发 60 / 262144 每秒，突发 524288 | `ratelimit.Limit`，单连接 |
| `admission.gateway_uplink` / `gateway_uplink_bytes` | 500 每秒，突发 1000 / 2097152 每秒，突发 4194304 | `ratelimit.Limit`，网关连接；两个 `*_bytes` 的突发不小于 `max_packet_bytes` |
| `admission.blocklist_path` / `blocklist_interval` | 空 / 30 s | 空表示不启用；间隔 5 s～5 分钟 |
| `trace.window` / `inflight` | 60 s / 512 | 聚合窗口与发布名额 |
| `drain.ratio_per_second` | 0.01 | 摘流与对账共用 |
| `nats` | `user=connector`；`async_max_pending` 4096；`async_publish_timeout` 等于 `uplink.attempt_timeout`；`partitions` 与全平台一致（MQ-12） | `async_max_pending` 不超过 4096（MQ-55），且不小于第 6.7.1 节五项名额之和（默认恰为 4096） |
| `nats_signing.seed` / `account` | 空 | 生产填写 scoped signing key 的种子（`_FILE` 注入）与账号公钥；与 `nats.password` 二选一 |
| `cache` | 用户 `connector`；`read_timeout`、`write_timeout` 取 `registry.op_timeout`；`max_retries` −1；`pool_size` 160；`pool_timeout` 默认为 `op_timeout` 的 40%，不得超过一半；其余为 `pkg/cache` 默认 | 每次调用另以 `op_timeout` 的 ctx 限制取连接与建连。ctx 不能中断已开始的读写，因此故障时单次最长为 `op_timeout` 的 2 倍。持久化写入的客户端（第 6.4 节）只有读超时不同 |
| `principal_token`、`service_token`、`iam`、`device`、`product`、`pki` | 超时 1 s；`ListTenantStates`、`ResolveDeviceTargets` 5 s；向 `pki` 拉取 CRL 10 s（pki 设计第 10.2 节），绑定查询 1 s | 超时由调用处以 ctx 设置：`pkg/grpcx` 的默认超时只作用于没有截止时间的 ctx。kid 为 `connectordev1`（本地） |

- 协议或契约规定的取值是代码常量，不提供配置：Keep Alive 范围 30～1200 秒、封禁 60 s、60 s 窗口内的 100 条与 100 次拒绝阈值、租户状态缓存 5 s（共享契约第 9.1 节）。
- 热更新只有三项：日志级别、TLS 证书与客户端 CA、黑名单文件。后两项按节点各自生效，解析失败保留旧值并计 `iot_connector_config_reloads_total{result="failed"}`，回滚为恢复旧文件（CFG-61）。
- 生产检查：`env=prod` 时拒绝启动的条件包括默认密钥、`nats_signing` 未配置、`registry.wait_replicas = 0`、`proxy_protocol.mode = require` 但 `trusted_cidrs` 含 `0.0.0.0/0`。

## 12. 容量评估

下表为容量估算与模拟结果。已实测的项目单独列出测试环境和计时范围。

**节点数**：（节点数 − 1）× `mqtt.max_connections` × 85% 不小于总连接数，使一个节点宕机或摘流时其余节点能接纳全部设备，且不触发接近上限的告警。10 万连接、单节点上限 5 万时需要 4 个节点，平时每节点约 2.5 万。

**单节点（5 万连接，单独压测的上限）**

| 项 | 估算 | 依据 |
|---|---|---|
| 内存 | 以五万连接 TCP 历史专项的 2642 MiB 为比较基线 | `GOMEMLIMIT` 2.75 GiB，进程 RSS 目标 3 GiB，容器内存 4 GiB，另核对 cgroup 内核套接字与缓存。TLS、WS/WSS 各自测量 |
| 写队列 | 每连接最多排队 64 项，按需分配 | 空闲连接无需常驻写协程。读缓冲 1408 B，长包继续读取 |
| 上行 | 2500 条/秒，在途约 13～25 条 | 1 万条/秒 ÷ 4 节点 × PubAck 5～10 ms；2048 的上限留给网关与抖动 |
| 建会话 | 425 条/秒（4 个存活节点） | 1700 ÷ 4 |
| 对账 | 5 万条目 pipeline 每批 500，100 批，读取累计约 1～2 s | 分布在 20 s 内 |
| 主动复核 | 167 次/秒 | 5 万 ÷ 300 s，低于限速 500 |
| 连接事件积压 | 最多 10 万条 × 约 600 B ≈ 60 MB | 连接数 × 2 |
| QoS1/2 入站字节 | 每节点最多 256 MiB | 8 分区时各 32 MiB。按 5 万连接实测峰值 2642 MiB 与 3 GiB 目标间的 430 MiB 余量选取，仍需验证大包与下游停顿同时发生时的总内存 |

**单节点十万 TCP 试验**（[运行步骤](../../test/load/connector/README.md#单节点十万-tcp-连接)）

四台节点全部运行，流量定向到一台。每秒 375 台爬坡，连接稳态减空载 RSS 的增量目标为每连接 30 KiB 以内，总 RSS 峰值不超过 3 GiB。十万连接每连接 30 KiB 已占约 2.86 GiB，无法再同时容纳全部上下行与遗嘱额度。预算只限制各自的保留量，过载时须检查 cgroup、GC、写超时与拒绝。每秒一万上行包含需要系统应答的请求，另计每秒一百条业务指令。单独记录 30 分钟稳态的真实应答量和处理延迟，禁止把 TCP 结果套用到 TLS。

默认四节点均分为 425 条/秒，十万条下线仅按速率算就需约 235 秒。隔离场景给摘流节点每秒 1000 条下线，回收者每秒 4000 条，后者按连续速率处理十万条约需 25 秒，另计扫描、选主及存储抖动。保守相加，业务上行 10000、正常上下线各 1700、摘流 1000 与回收 4000 合计每秒 18400 条，另计送达回执与重试。需同时验证 UPLINK、TIMERS、scheduler 和 device-status 积压及恢复。试验保留原连接事件分区水位，十万连接集中掉线时可能先触发积压拒绝。未通过完整业务、故障和长稳验收前，生产仍按原上限、水位和故障余量部署。

[0338 回环专项](../0338-connector-density.md)使用独立设备进程和外部依赖替身。五万 TCP 连接上报并主动回收后，每连接 RSS 增量从 37.27 降至 22.76 KiB。十万 TCP 连续三轮上报，30 万次确认与应答齐全。默认 Go 内存软限制下实测速率为每秒 8269～8485 条，后续集中心跳时进程峰值达到 3252.5 MiB。仅在试验节点使用 `GOMEMLIMIT=2432MiB`，同负载峰值降至 2714.5 MiB，实测速率为每秒 8700～8915 条，CPU 用量和客户端 P99 增大。吞吐与 RSS 未达联合目标。该结果不作为生产容量依据。

[0340 回环对照](../0340-connector-hotpath.md)在同样的十万 TCP、`GOMEMLIMIT=2432MiB` 条件下进一步核对应答内容。两组限速对照中，处理相同数量的上报少用 18.1% CPU 时间，心跳阶段新增 GC 从两次降至零次，进程峰值从 2725～2726 MiB 降至 2352～2361 MiB。每秒一万条的节拍下实测吞吐从每秒 9014 条降至 8858 条。另一次取消上报节拍的短时对照从每秒 16423 条升至 18907 条。外部依赖使用替身，仍需验证全栈稳态目标。

[0342 单进程专项](../0342-connector-200k.md)用独立设备进程建立二十万 MQTT 5 TCP 连接，三轮各上报一次，每条核对 PUBACK 与定向业务应答。服务端使用四个 Go 逻辑处理器，`GOMEMLIMIT=3072MiB`。三次运行中两次达到三轮平均每秒二万条和各轮双响应 P99 小于 100 ms，进程峰值 2983～2986 MiB。两次首轮从计划时刻算起的 P99 仍为 419～512 ms。另一次出现换页时仅每秒 16046 条。专项使用外部依赖替身，未改变全栈验收门槛和生产连接上限。

**节点宕机后的回收实测**（[0155](../0155-p2-connector.md)，2026-12-24）

在单机 Valkey（`appendfsync always`）中预置同一故障节点的 50,000 条会话，并向单副本 JetStream 的一个 UPLINK 分区发布离线信封。从首次扫描到最后一个索引成员清理完成用时 29.454 s，平均 1,697.6 条/秒。测试核对了 50,000 条 JetStream 消息、回收计数和空索引。逐条清理的初版在 90 s 内仅完成 33,726 条，按批执行有代次校验的释放脚本与索引清理后达到上述速率。

此计时不含租约等待、观察期、选主和下游离线防抖。第 2 节 G4 的 35 s 从租约过期起算，60 s 还涉及产品防抖。完整时限需在多节点、三副本环境中另行验证，单机结果只覆盖回收阶段。

**接入专项实测**（[0184](../0184-p2-acceptance.md) 步骤 9，2026-12-26；4 个节点、三副本 JetStream，全部服务与压测端同在一台 Ryzen 7 5700X）

| 项 | 实测 | 要求 |
|---|---|---|
| 单节点 5 万连接的常驻内存 | 峰值 2642 MiB，每连接增量 52.7 KiB（含 GC 余量） | ≤ 3 GiB |
| 对账 | 每轮 Valkey 读取累计不超过 0.18 s，每 30 s 一轮按时完成 | 读取累计 ≤ 10 s |
| 节点宕机后回收 5 万会话 | 租约过期后 29.5 s 全部回收，30.3 s 全部显示离线 | 35 s、60 s |
| 单节点提交 | 10,400 条/秒，P50 0.49 ms，P99 5.51 ms，应答与持久化消息逐一对应 | 1 万条/秒，P99 < 100 ms |
| 单网关 500 条/秒 | P99 3.59 ms | — |
| 单设备 1000 条/秒洪泛 | 同节点其他设备的 P99 增加 5.4 ms | < 50 ms |
| 跨节点接管 | P50 1.40 ms，P99 2.97 ms（1000 次） | P99 < 50 ms |

**三副本提交基准**（[0166](../0166-p2-load.md)，2026-12-25）

复用 ADR-0020 的 MQTT 3.1.1、QoS1 试验节点。每格 2 秒，共用一台 16 线程主机，驱动设置 `GOMAXPROCS=2`。两个 UPLINK 分区使用三副本、文件存储。每次重建后确认集群同步。同步和批量异步提交共 22 格，逐格核对成功确认数与写入数，累计均为 782,106 条。P99 按客户端从写出 PUBLISH 到收到 PUBACK 的时长计算。完整 44 格和命令见[接入专项](../../test/load/connector/README.md)。

| 连接数 | 载荷（字节） | 每连接窗口 | 同步条/秒 | 同步 P99（ms） | 批量异步条/秒 | 批量异步 P99（ms） |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 128 | 32 | 861 | 41.70 | 14,077 | 3.94 |
| 1 | 1024 | 32 | 825 | 58.82 | 14,003 | 7.06 |
| 1 | 8192 | 32 | 1,013 | 45.48 | 9,328 | 7.97 |
| 1 | 256 | 1 | 782 | 1.85 | 969 | 1.48 |
| 10 | 1024 | 32 | 7,334 | 73.08 | 37,572 | 17.79 |
| 100 | 1024 | 32 | 23,484 | 179.38 | 38,555 | 162.44 |
| 100 | 8192 | 32 | 17,396 | 229.94 | 20,211 | 472.61 |
| 100 | 256 | 1 | 21,155 | 13.20 | 26,013 | 9.11 |

批量异步在 100 个连接、每条 8192 字节、窗口 32 时吞吐为每秒 20,211 条，P99 达到 472.61 ms，高于同组同步提交。此时每个连接都允许 32 条在途消息。主机在测试开始和结束时的 1 分钟系统负载分别为 29.85、34.75，可能受到其他并行任务影响。

以上为同机试验节点的短时提交数据。此次基准未执行完整 connector 的 5 万连接对账、网关每秒 500 条限流、10 万设备重连或 30 分钟稳态验收。这些项目由接入专项和端到端场景分别测量。

**重连恢复**（4 个节点、10 万设备、2 个租户；设备被拒后按协议 §11.8 至少等待 30 s 再加抖动）

| 口径 | 模拟结果 | 实测（接入专项） | 验收 |
|---|---|---|---|
| 60 s 内均匀断开并重连（共享契约第 13.1 节） | 没有拒绝，断开后约 1 s 恢复 | 没有拒绝，最后一台 4 ms 恢复 | 最后一台断开后 10 s 内全部恢复 |
| 一个节点 `kill -9`，2.5 万设备同时重连 | 99% 在 66 s 内，最后一台约 70 s | 没有拒绝，17.8 s 全部恢复 | 120 s 内全部恢复 |
| 节点存活、全部连接同时断开 | 约 60% 在 60 s 内，最后一台约 113 s | 没有拒绝，65 s 全部恢复 | 180 s 内全部恢复 |

压测端以每秒 1550 次发起重连，因此没有触发拒绝；模拟按设备不限速重连计算。三种口径下 device 的回源合计峰值为 1770 次/秒。

回源名额不延长以上时间：设备全部属于一个产品且缓存全部未命中时，3 个节点合计 1800 条/秒，仍高于全部节点的建会话速率 1700 条/秒。

**依赖（10 万连接）**

| 依赖 | 稳态 | 重连尖峰 |
|---|---|---|
| Valkey 命令 | 对账约 3400 次/秒，下行会话查询 < 200 次/秒 | 上线每次约 7 条（限流 3、封禁 1、`SADD`、登记、复核），下线 2 条，合计约 1.6 万条/秒；每节点连同对账约 4850 条/秒，160 条连接可承受 33 ms 的往返 |
| device `ResolveDeviceAuthContext` | 约 333 次/秒 | 建立连接引起的回源不超过每节点 1000 次/秒（回源名额），4 个节点合计 4000 次/秒；另加主动复核每节点至多 500 次/秒，总计低于 device 设计 §12 的单副本容量（约 8000 次/秒） |
| pki | CRL：每签发者每节点 5 分钟 1 次；绑定：X.509 连接未命中缓存时 1 次 | 绑定查询不超过 X.509 设备的重连速率；取不到 CRL 时另加每节点最多 500 次/秒的逐个复核 |
| iam `ListTenantStates` | 每节点 5 分钟 1 轮 | 相同 |
| UPLINK | 1 万条/秒 | 另加 3400 条/秒 |

**生产**：总体设计 §9 按每节点约 8 万连接、15 节点（8C16G）规划百万设备。P5 用 P2 实测的单连接内存与单节点 CPU 重算，并同步 `max_connections` 与回收时限（单节点 8 万会话按 1700 条/秒需约 47 s，超过 30 s 的下界要求，需提高速率或限制单节点连接数）。

**百万连接的容量边界**（按现行默认值推算，未作百万连接验收）

- 沿用单节点 5 万、85% 水位与一台故障余量，至少需要 `ceil(1000000 / 42500) + 1 = 25` 个节点。25 台时平均 4 万连接，失去一台后平均 41667。上下线各 1700 条/秒在 25 台间均分后每台约 68 条/秒，增加节点只提高连接容量。
- 按连续速率估算，忽略首秒突发、重试和分布不均，百万设备同时重连需要约 588 s。若集中于同一租户，还受默认 1000 条/秒限制。若把 10 万设备场景的 180 s 目标延伸到百万，至少需要约 5556 条/秒的成功上线能力，另计失败重试。当前回收者独立限速 1700 条/秒，5 万会话需约 29.4 s，计入最多 5 s 扫描等待后距 35 s 只剩约 0.6 s。8 万会话要给扫描保留 5 s，回收至少要 2667 条/秒，另需预留选主与存储抖动时间。
- 百万会话每 300 s 主动复核约 3333 次/秒。若 5556 次/秒的建连全部冷启动，连同复核约 8889 次/秒，已超过 device 单副本约 8000 次/秒的参考能力。另需核对每节点 1000 次/秒、每产品每节点 600 次/秒的回源限制。以同等上下线速率计，Valkey 仅连接变更约 `9 × 5556 ≈ 5 万` 条命令/秒，周期对账另约 3.33 万条/秒。
- 保持 1 万条/秒业务上行作为比较基准，若上下线各 5556 条/秒，UPLINK 与 processor 需处理约 2.11 万条/秒，device-status 约 1.11 万条/秒。TIMERS 及 scheduler 登记、取消要从各 1700 条/秒重新核算至各 5556 条/秒，回收与正常离线重叠时还需叠加。提速前先联合验证租户分布、回源、副本故障、下游积压与清空时间，再修订[共享契约](data-plane.md)第 13 节。当前维持默认速率。

## 13. 可靠性

| 故障 | 行为 | 恢复 |
|---|---|---|
| connector 节点 `kill -9` | 设备重连到其他节点，新会话覆盖条目；未重连的由回收者补发 | 租约到期 15 s + 检查 5 s + 回收 ≤ 30 s |
| 领导者节点 `kill -9` | 另加选主接管时间（≤ 15 s）；租约键的观察由全部节点持续进行，接管后不重新等待 | 自动 |
| Valkey 主从切换或短时不可用 | 新上线 0x88；已有连接的上下行仍按本地会话处理；三个 durable NAK 退避 | 未丢租约或墓碑时，恢复后续约、对账补登记。切换丢写时需核对旧节点及其会话，见第 6.10 节 |
| Valkey 数据丢失 | 代标记缺失使全部上下文回源；租户状态缺失触发全量对账；对账按计数器规则恢复条目，不成批断开 | ≤ 30 s |
| UPLINK 分区停顿不超过 5 s（如流 leader 切换） | QoS1 / 2 以同一 mid 重试并对读循环形成背压，没有 0x83 与断开；QoS0 不重试，可能丢失；照常准入 | 自动 |
| 单个 UPLINK 分区写满或停顿更久 | 该分区的 QoS1 / 2 回 0x83 或断开，QoS0 丢弃；判为停顿后该分区的新连接 0x88；其他分区不受影响 | 任一次提交成功后恢复 |
| NATS 整体不可用 | 全部分区按上一行处理；连接事件在内存排队；领导权丢失，回收暂停 | 提交成功后恢复准入，积压的连接事件按速率补发 |
| device、product 不可用 | 缓存命中的设备照常上线；冷设备 0x88；主动复核保留会话 | 自动 |
| pki 不可用 | 下一次拉取 CRL 失败之前，已缓存的绑定照常放行；之后 X.509 新连接 0x88，已有会话保留，口令认证不受影响 | 自动；恢复后立即复核 |
| pki 只有 CRL 出具失败（如 KMS 不可用） | X.509 新连接逐次查询绑定，已有会话逐个复核 | 自动 |
| pki 数据回退使 CRL 编号倒退 | 该签发者的 X.509 新连接 0x88，已有会话保留并告警 | 按 pki 设计第 11.2 节恢复吊销记录并提升编号。恢复点之后签发、随后又吊销的证书在库中已没有记录，新 CRL 不含其序列号，节点会停留在编号倒退状态；核对 pki 恢复完成后，逐节点滚动重启 connector |
| iam 不可用 | 租户状态已同步时不受影响，停用的生效时限顺延；新建租户的设备 0x88；管理 API 按 `pkg/authz` 缓存判定，缓存失效后返回 `UNAVAILABLE` | 自动 |
| 吊销或租户事件进入 DLQ | 后台改写代标记或全量对账，重试到成功 | 自动；同时告警并立即重放 |
| 改写代标记成功之前进程退出 | 待处理标记只在内存中，随进程丢失；漏写的水位由认证缓存 TTL（5.5 分钟）限定影响 | 立即重放 DLQ，或执行 `connector reset-generations` |
| 节点长时间停顿（GC、虚拟机暂停）超过租约 | 已被回收且墓碑仍在时，断开全部连接并以新 ID 重启。现有实现遇到墓碑过期可用旧 ID 续约 | 设备重连。超过 24 h 的恢复和在途写入见第 6.10 节 |
| 优雅退出时 NATS 不可用 | 连接事件无法确认，保留租约键与条目，超时退出 | 由其他节点回收 |

- **就绪**：NATS 已连接、最近一次续约成功在 15 s 内、代标记已加载、未摘流。device、product、pki、iam 不纳入就绪，避免依赖故障时全部节点被摘除。**存活**只检查进程自身，不检查外部依赖。
- **进程内存中的连接事件**：节点崩溃时随进程丢失。条目只在 `DISCONNECT` 确认后删除。索引仍可定位会话且没有晚于回收的写入时，回收者会补发离线事件，丢失的 `CONNECT` 表现为该 epoch 没有上线事件，随后以 `DISCONNECT(node_down)` 收尾。迟到登记产生的无索引会话无法按节点补发。
- **剩余风险**：Valkey 丢失写入后、下一轮对账完成前节点宕机时的残留在线状态（共享契约第 17.2 节 Q3）；epoch 时间下限在主从时钟偏差内的残余风险（ADR-0020 约定 4）。

## 14. 安全

数据流与信任边界：

```mermaid
flowchart LR
  subgraph pub["不可信：公网"]
    DEV["设备 / 攻击者"]
  end
  subgraph edge["接入边界"]
    LB["负载均衡"]
    CN["connector"]
  end
  subgraph inner["集群内"]
    BUS[["NATS"]]
    VK[("Valkey")]
    PEER["device product pki iam"]
    GW["apigw"]
  end
  DEV -->|"TLS，签名或证书"| LB
  LB -->|"PROXY protocol，限可信网段"| CN
  CN -->|"每节点凭据"| BUS
  CN -->|"ACL 限三个前缀"| VK
  CN -->|"服务身份令牌"| PEER
  GW -->|"主体令牌"| CN
```

| 方面 | 设计 |
|---|---|
| 设备身份 | 信封中的租户、产品、设备只取自认证上下文；processor 信任信封，因此 `iot.up.*` 的发布权只给 connector 与 data-api（重放） |
| 密钥 | `deviceSecret` 只在 `pkg/deviceclient` 的内存缓存中，不写日志、Valkey、追踪属性与错误信息；X.509 路径不保留密钥；生产关闭 pprof 与 core dump（ADR-0035 约定 6） |
| 传输 | TLS 1.2 以上，ECDSA 证书；1883 与 8083 为明文端口，签名口令在 `et` 有效期内可被重放，生产环境是否开放由部署决定，默认的 Helm 值只开放 8883 与 8084 |
| 每节点 NATS 凭据 | 生产使用 operator（JWT）模式：账号内为 connector 建一个 scoped signing key，权限模板的订阅为 `iot.down.{{name()}}`、`iot.node.{{name()}}.ctl` 与第 10 节的 core 广播。进程启动时生成用户密钥对，以节点 ID 为 name 自签用户 JWT，只保存在内存中 |
| 本地 NATS | compose 使用静态账号，订阅授权为 `iot.down.*` 与 `iot.node.*.ctl`，不能限定到单个节点；JWT 路径由集成测试覆盖 |
| 日志 | 不记录报文正文与口令；mochi 的日志经包装的 `slog.Handler` 去掉报文属性并降级；认证失败按采样记录 ClientId 与原因 |
| 管理 API | 见第 9.3、9.4 节；踢线在执行前后各写一条审计 |
| 解析 | `packets` 解码、口令、Topic 与 filter、上下行属性映射、`combine/*` 的 `id` 解析均有 fuzz |

**STRIDE**

| 类别 | 威胁 | 对策 | 剩余风险 |
|---|---|---|---|
| S 伪装 | 猜测或重放设备口令；同名重建后用旧证书上线；伪造来源地址绕过限流 | HMAC 与 `et`；指纹绑定 `device_id`；只信任可信网段的 PROXY 头 | 明文端口上的口令重放 |
| S 伪装 | 被攻破的 connector Pod 用 signing key 冒充其他节点，订阅其下行 | signing key 只挂载到 connector，权限模板不超出 connector 的范围 | 同一服务内的 Pod 之间不能完全隔离 |
| T 篡改 | 伪造 `access_revoked` 或租户事件 | 发布权只给 device、iam 与 data-api；水位纠偏；租户状态事件的版本跳变上限与全量对账 | data-api 被攻破时可造成踢线；上限以内的伪造租户版本会盖住真实状态，直到 iam 的版本超过它，或按 `IotConnectorTenantStateVersionJump` 的 runbook 删除 `iot:node:tenants` 并重新对账 |
| R 抵赖 | 否认踢线操作 | 「已请求」审计确认后才执行，结果另写一条，保留 180 天以上 | 结果记录发布失败时只留下「已请求」 |
| I 信息泄露 | 借错误码枚举设备；订阅他人 Topic | 不存在与签名错误同码，状态在验签后才返回；证书没有有效绑定时同样回 0x86；ACL 按身份判定并 fuzz | 时序差异：不存在的设备少一次签名计算，仅微秒级 |
| D 拒绝服务 | 连接洪泛、以随机设备名触发回源、慢速 CONNECT、消息洪泛、不读数据的连接 | 第 6.12 节分层限流与回源名额；10 s 连接时限；写队列上限；QoS0 与 QoS1 / 2 分开的在途名额；服务端断开的写时限 1 s | 分布式来源的大流量攻击由网络层防护 |
| D 拒绝服务 | 用错误口令封禁他人设备 | 验签前后分别计数（D5） | 与受害设备同一出口 IP 的攻击者仍可使其受限 |
| E 权限提升 | 网关代理未授权的子设备；低权限用户踢他人设备 | P2 拒绝子设备 Topic；对象级授权经 device | 无 |

**越权矩阵**（TEST-48）：两个 RPC × {USER, APP, SERVICE, DEVICE, 匿名} × {有、无权限码} × {本租户可见、本租户范围外、他租户、不存在}；踢线的拒绝用例断言没有发出 `NodeControl`，也没有审计记录。

## 15. 监控告警

**指标**（标签有界，不含租户、产品、设备、IP）

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_connector_connections` | gauge | — | 当前连接数（已登记） |
| `iot_connector_connects_total` | counter | `result`（第 6.2.3 节 16 个值） | 已登记 |
| `iot_connector_connect_duration_seconds` | histogram | — | 收到 CONNECT 到写出 CONNACK |
| `iot_connector_disconnects_total` | counter | `reason`（协议 §11.7） | 断开 |
| `iot_connector_conn_events_pending` | gauge | — | 待发连接事件（已登记） |
| `iot_connector_messages_received_total` | counter | `protocol` | 收到的上行（已登记） |
| `iot_connector_uplink_results_total` | counter | `qos`、`result`（`committed` 与第 6.7.3 节的 7 个值） | 上行结果 |
| `iot_connector_subscribe_rejections_total` | counter | `reason`（第 6.7.3 节） | 被拒绝的订阅 filter 数 |
| `iot_connector_uplink_byte_wait_duration_seconds` | histogram | — | QoS1/2 正文读取前的字节额度等待，含取消 |
| `iot_connector_uplink_reserved_bytes` | gauge | — | QoS1/2 已预留的剩余报文长度之和 |
| `iot_connector_will_reserved_bytes` | gauge | — | 遗嘱主题、正文和属性键值的保留量 |
| `iot_connector_downlink_reserved_bytes` | gauge | — | 排队、写入和等待确认的下行计费字节，广播正文共享 |
| `iot_connector_downlink_budget_rejections_total` | counter | — | 因节点下行预算不足拒绝的投递次数 |
| `iot_connector_uplink_admission_duration_seconds` | histogram | — | 常规提交等待连接、分区及节点名额，含遗嘱和送达回执 |
| `iot_connector_uplink_commit_duration_seconds` | histogram | — | 取得在途名额后到提交结果确定，含重试 |
| `iot_connector_uplink_ack_duration_seconds` | histogram | — | 固定头读完至写出 PUBACK 或 PUBREC，含否定确认和重复 PUBREC，不含设备收包时间 |
| `iot_connector_uplink_inflight` | gauge | — | 上行在途名额的占用数（第 6.7.1 节） |
| `iot_connector_uplink_partition_stalled` | gauge | `partition` | 1 为停顿（第 7.2 节） |
| `iot_connector_downlink_results_total` | counter | `result` | 已登记；`WRITTEN` 之外的 `ERROR` 细分见日志 |
| `iot_connector_downlink_session_mismatch_total` | counter | — | 已登记 |
| `iot_connector_broadcast_skipped_total` | counter | — | 广播因在途已满、报文过大等原因跳过的连接数 |
| `iot_connector_kicks_total` | counter | `action`、`result`（`done`、`not_found`、`rejected`、`no_responder`、`timeout`） | 节点控制发起方计数 |
| `iot_connector_reconcile_sessions_total` | counter | `result`（`restored`、`superseded`、`revoked`、`error`） | 对账异常 |
| `iot_connector_reconcile_duration_seconds` | histogram | `result`（`ok`、`partial`、`skipped`） | 每轮对账的 Valkey 读取累计耗时，轮次数取 `_count` |
| `iot_connector_reconcile_age_seconds` | gauge | — | 距上次完整成功一轮对账的时间 |
| `iot_connector_rechecks_total` | counter | `kind`（`device`、`certificate`）、`result`（`unchanged`、`revoked`、`unavailable`） | 主动复核；`certificate` 为逐个查询绑定 |
| `iot_connector_revocation_watermark_regressions_total` | counter | — | 已登记 |
| `iot_connector_reaped_sessions_total`、`iot_connector_expired_nodes` | counter、gauge | — | 前者已登记；后者由回收者领导者上报租约过期且未清理完的节点数 |
| `iot_connector_lease_age_seconds` | gauge | — | 距上次续约成功的时间 |
| `iot_connector_tenant_sync_age_seconds` | gauge | — | 距上次租户状态全量对账成功的时间 |
| `iot_connector_tenant_state_events_total` | counter | `result`（`applied`、`stale`、`rejected_jump`） | 租户状态事件的合并结果；`rejected_jump` 为超过版本跳变上限 |
| `iot_connector_crl_age_seconds` | gauge | — | 使用中的签发者里，距上次成功拉取 CRL 最久的时间；没有使用中的签发者时不输出 |
| `iot_connector_crl_regressed_issuers` | gauge | — | 处于「编号倒退」状态的签发者数 |
| `iot_connector_config_reloads_total` | counter | `kind`（`tls`、`blocklist`）、`result` | 热更新 |
| `iot_connector_trace_publish_failures_total` | counter | — | TRACE 发布失败 |

pkg 提供的指标（`iot_mq_*`、`iot_cache_*`、`iot_deviceclient_*`、`iot_productclient_*`、`iot_authz_*`、`iot_ratelimit_*`、`iot_leader_*`、`grpc_server_*`）注册到同一注册表。`iot_ratelimit_requests_total{result="error"}` 即 Valkey 限流降级到进程内的次数。

**日志与追踪**：连接与逐条消息不打 INFO（LOG-60）；INFO 只记录节点启停、摘流、回收、热更新；WARN 用于依赖故障，按原因每 10 s 至多一条。设备上行按 1% 采样开启 root span（产品 `debug_enabled` 时强制采样），`traceparent` 写入消息头；连接处理的 span 名为 `mqtt.connect`。

**告警**（`deploy/observability/prometheus/rules/connector.rules.yaml`，runbook 在 `docs/ops/runbooks/connector/`）

| 告警 | 条件 | 级别 |
|---|---|---|
| `IotConnectorRevocationDeadLetter` | `connector-dom-device` 或 `connector-dom-tenant` 的 DLQ 计数 5 分钟内增长 | critical |
| `IotConnectorReaperBacklog` | `max(iot_connector_expired_nodes) > 0` 持续 2 分钟 | warning |
| `IotConnectorUplinkAdmissionRejected` | `uplink_unavailable` 拒绝 5 分钟内增长，或任一分区 `iot_connector_uplink_partition_stalled == 1` 持续 1 分钟，或待发数超过 4000 持续 2 分钟 | warning |
| `IotConnectorUplinkInvalid` | `iot_connector_uplink_results_total{result="invalid"}` 10 分钟内增长：connector 构造的信封不合规，相关设备的上行无法提交 | critical |
| `IotConnectorRegistryUnavailable` | `iot_connector_lease_age_seconds > 15` 持续 1 分钟，或 `registry_unavailable` 占连接尝试的 5% 以上持续 2 分钟 | critical |
| `IotConnectorConnectionsNearLimit` | 连接数超过 `max_connections` 的 85% 持续 10 分钟 | warning |
| `IotConnectorAuthFailureBurst` | `auth_failed` 超过基线 10 倍且 10 分钟内超过 5000 | warning（送安全值班） |
| `IotConnectorWatermarkRegression` | 水位纠偏 10 分钟内增长 | warning（送安全值班） |
| `IotConnectorReconcileStale` | `iot_connector_reconcile_age_seconds > 90` 持续 1 分钟 | warning |
| `IotConnectorTenantSyncStale` | `iot_connector_tenant_sync_age_seconds > 900` 持续 1 分钟：停用不再有周期兜底 | warning |
| `IotConnectorTenantStateVersionJump` | `iot_connector_tenant_state_events_total{result="rejected_jump"}` 10 分钟内增长：租户状态事件可能是伪造的。runbook 核对各租户的已存版本与 iam 是否一致；不一致时删除 `iot:node:tenants`，由下一次上线触发全量对账 | critical（送安全值班） |
| `IotConnectorCrlStale` | `iot_connector_crl_age_seconds > 900` 持续 1 分钟：X.509 新连接逐次查询 pki | warning |
| `IotConnectorCrlRegressed` | `iot_connector_crl_regressed_issuers > 0`：该签发者的新连接全部被拒绝 | critical |
| `IotConnectorConfigReloadFailed` | 热更新失败 10 分钟内增长 | warning |
| `IotConnectorConnectBudgetBurn`、`IotConnectorUplinkBudgetBurn` | SLO 多窗口燃烧率 | critical / warning |

**SLO**（`deploy/observability/slo/connector.yaml`）

| SLO | 目标（30 天） | SLI |
|---|---|---|
| connect-availability | 99.9% | 1 −（`dependency_unavailable`、`registry_unavailable`、`uplink_unavailable`、`overloaded`）÷ 全部连接尝试 |
| uplink-availability | 99.95% | `committed` ÷（`committed` + `unavailable`），QoS1 / 2 |
| uplink-latency | 99% 在 100 ms 内 | `iot_connector_uplink_commit_duration_seconds` |
| api-availability | 99.9% | 管理 API 未返回服务端错误码的比例 |

看板 `deploy/observability/grafana/dashboards/iot-connector.json`：连接与上下线速率、拒绝与断开原因、提交时延与分区状态、下行结果、吊销与复核、对账与租户同步、签发者状态、租约与回收、依赖、运行时（协程、内存、GC）。

## 16. 包结构与 mochi 适配层

### 16.1 包结构

```text
services/connector/
├── cmd/connector/main.go          serve / version / probe / reset-generations（没有 migrate）
├── server/                        公开：组合根，按 units 装配；复合组件 connector-node
├── conf/                          公开：Config、默认值、校验、生产检查
└── internal/
    ├── service/
    │   ├── mqtt/listener/         TCP、TLS、WS、WSS、PROXY protocol、连接时限、证书热加载
    │   ├── mqtt/engine/           唯一 import mochi 的包：钩子、CONNACK 与原因码、确认队列、直接投递
    │   ├── device_session.go      管理 API
    │   ├── consumer_*.go          三个 durable
    │   └── downlink.go、node_control.go   core 订阅
    ├── biz/
    │   ├── auth/                  签名、X.509、检查顺序
    │   ├── admission/             限流、封禁、黑名单
    │   ├── session/               本地会话表、上线、接管、踢线、复核、对账、摘流
    │   ├── uplink/                信封、属性映射、在途、分区状态、确认顺序
    │   ├── connevent/             连接事件发布器、ConnectionTrace 聚合
    │   ├── downlink/              下行判定与回执
    │   └── reaper/                回收者
    ├── data/                      registry（Lua、代标记、水位）、lease、tenants、ratelimit、publisher、
    │                              nodecontrol、deviceauth、certificates（绑定与 CRL）、targets、auditor
    └── testutil/
```

- **生命周期**：`pkg/app` 同时启动全部组件，`drain_delay` 之后又同时取消它们的 context，不能表达第 6.10、6.13 节的先后顺序。因此 `server` 只向它登记两个组件：管理 API 的 `grpc`，以及复合组件 `connector-node`。后者持有其余全部子组件（监听器、续约、对账、复核、回收者、三个 durable、core 订阅、连接事件发布器等），为它们各自派生不随 app 取消的 context，按阶段启动与取消。
  - 启动时按第 6.10 节的顺序逐个等待就绪。
  - app 的 context 取消即是 `drain_delay` 已到，此时执行第 6.13 节的关闭监听及其后各步，全部完成才返回，不需要自行感知 SIGTERM。总时限由复合组件自己保证。
  - 发现墓碑或子组件异常时由内部进入同一流程，就绪检查立即失败，完成后才返回错误；`DRAIN` 同样由内部触发。
  - NATS 与 Valkey 客户端由 `OnStop` 关闭，晚于全部组件退出。
- biz 不引用 `pkg/mq`、`pkg/session`、`pkg/downlink`、`pkg/deviceclient`、`pkg/productclient`、`pkg/iamclient`、`pkg/ratelimit`、`pkg/leader`、`pkg/audit`、`api/gen`、mochi（depguard）；可以引用 `protocol/*`、`pkg/errorx`、`pkg/clock`、`pkg/idgen`。
- 会话注册表的读取接口与编解码在 `pkg/session`；写入用 Lua 只在 `internal/data`。
- 新增第三方依赖：`github.com/pires/go-proxyproto`（Apache-2.0，总体设计 §4 已批准）；`github.com/nats-io/jwt/v2`、`github.com/nats-io/nkeys`（Apache-2.0，已是间接依赖）；`github.com/gorilla/websocket`（BSD-2-Clause，已是 `pkg` 的直接依赖）。

### 16.2 mochi 适配规则

| mochi v2.7.9 的行为 | 适配层处理 |
|---|---|
| 在 `OnConnect` 之前以 `validateConnect` 校验 CONNECT，失败时自行写 CONNACK：级别不受支持、口令标志为 1 而口令为空、遗嘱报文为空时写 0x82，3.1.1 的空 ClientId 写 0x80，Will Retain = 1 写 0x9A，3.1.1 设备也收到这些值 | 在 `OnPacketRead` 中对首个 CONNECT 执行第 6.1 节第 1、2 步，拒绝时按第 6.2.3 节写 CONNACK 并计数，再返回 `ErrRejectPacket` 关闭连接。放行之前消除 mochi 的额外限制，使 `validateConnect` 总是通过：口令为空时清除口令标志（证书设备可以带零长度口令，协议 §2.7.1）；取出遗嘱并清除全部遗嘱标志，因此可以使用零长度的遗嘱报文 |
| 遗嘱由 mochi 在内部发布；拒绝 Will Retain = 1 时不区分协议版本 | 取出的遗嘱由连接事件流程发布。Will Retain = 1 时 MQTT 5 回 0x9A；3.1.1 忽略该标志，在 `CONNECTED` 记录的 `detail` 中注明（协议 §11.3） |
| 以 ClientId 做本地接管，与 epoch 顺序无关 | 其余的认证步骤与登记在 `OnConnect` 中完成，并把客户端 ID 改写为 `{clientId}#{epoch}` |
| `OnConnect` 返回错误时不写 CONNACK；`V5CodesToV3` 把 0x86 映射为 0x05，且缺少 0x97、0x9F 等 | 拒绝时由适配层按第 6.2.3 节自行写 CONNACK |
| 直接采用设备给出的 Keep Alive，0 时不设读超时，默认不通告 Server Keep Alive | 在 `OnConnect` 按协议 §11.2 截断 `State.Keepalive`（小于 30 取 30，0 或大于 1200 取 1200）；MQTT 5 且发生截断时置 `State.ServerKeepalive` |
| 3.1.1 的 `cleanSession=0` 在断开时不退订。客户端 ID 每个连接唯一，这些订阅不会再被接管，永久留在订阅树中 | 在 `OnConnect` 置 `Properties.Clean = true`、会话过期时间为 0 |
| `SendConnack` 不带 Maximum Packet Size、Retain / Shared Subscription Available、Topic Alias Maximum；改写会话过期时间后也不通告 | 在 `OnPacketEncode` 对 CONNACK 补齐；MQTT 5 设备请求的 Session Expiry Interval 非 0 时补写 0 |
| CONNACK 写失败时不回调 `OnDisconnect` | 监听器在引擎处理函数返回后检查本地会话表，触发下线流程（第 6.1 节） |
| `DisconnectClient` 持有连接锁写完 DISCONNECT 才关闭，读写共用的截止时间又被每次读取刷新 | 按第 6.3 节的四步断开 |
| `DisconnectClient` 不区分协议版本。QoS1 / 2 发布被 ACL 拒绝、入站 Receive Maximum 用尽时，mochi 自行调用它，向 3.1.1 设备也写出 DISCONNECT | fork 补丁：3.1.1 不写报文，直接关闭（第 16.3 节） |
| 在解析入站 Topic Alias 之前做 ACL，空 Topic 被拒 | 在 `OnPacketRead` 中先还原 Topic 并清除别名 |
| 以 `$SYS`（不区分大小写）开头的发布在调用任何钩子之前被丢弃，不写确认（协议 §3.1） | 在 `OnPacketRead` 还原 Topic 之后给它加上 `/` 前缀，使它进入 `OnACLCheck`。加前缀后的 Topic 不在任何设备的允许范围内，因此与其他 ACL 拒绝一样应答、计数与断开；日志记录原 Topic |
| `OnACLCheck` 的写检查先于 `OnPublish`，不通过时一律按 0x87 处理 | 写检查只判断 Topic 范围。Topic 或用户属性超限、会话已取代或正在断开的发布在写检查中放行，由 `OnPublish` 按第 6.7.3 节处理后返回 `ErrRejectPacket` |
| DISCONNECT 携带 Session Expiry Interval 时按协议错误处理或保留会话 | 在 `OnPacketRead` 清除；服务端 Session Expiry 固定为 0 |
| 清理过期在途报文时不归还发送配额 | 下行只设置 Message Expiry 属性，不设置 mochi 的过期时间 |
| 出站 Topic Alias 在并发写时可能乱序 | 把客户端的 Topic Alias Maximum 置 0 |
| `publishToClient` 只写出 `Subscription.Identifiers`，客户端订阅表的条目只有单个 `Identifier` | 多项订阅用 `Merge` 合并匹配结果。表中只有一项时按相同语义取 QoS、No Local 与正值订阅标识符，没有标识符时省去临时表 |
| 不检查共享订阅与订阅数；`OnSubscribed` 在订阅登记之后才调用，只能改变 SUBACK | 在 `OnSubscribe` 中按第 6.7.2 节逐个判定，把被拒绝的 filter 置空，mochi 按非法 filter 处理、不登记；`OnSubscribed` 再按记录的判定结果改写原因码 |
| `OnACLCheck` 的读检查同时用于订阅与下行投递 | 读检查只判断 Topic 范围与是否已取代，不判断订阅数 |
| 日志携带完整报文 | 包装 `slog.Handler` 去掉报文属性，WARN / ERROR 降为 DEBUG |
| 每连接写通道默认 8192 项 | 设为 64 |

### 16.3 fork 补丁

基线与维护方式按 ADR-0020 约定 6。除其必需的四项（报文标识符分表、暂存报文写出后保留在途记录、拒绝日志降级、`packets` fuzz）外，本设计增加以下补丁，每项单独一份改动记录与测试：

| 补丁 | 理由 |
|---|---|
| #565 帧长度校验 | 可由公网报文触发 |
| #568 / #573 QoS0 被 0x93 拒绝 | 与异步提交直接相关：在途达到 Receive Maximum 时 QoS0 不应被拒 |
| 读循环因报文过大或心跳超时退出前写 DISCONNECT 0x95 / 0x8D；mochi 自行写 DISCONNECT 的路径在写之前启动 1 s 关闭定时器 | 钩子无法在连接关闭前写出原因码（协议 §11.7），也无法限制这些路径的写时间 |
| `DisconnectClient` 对 3.1.1 客户端不写 DISCONNECT，以原错误直接关闭连接 | 协议 §11.7；3.1.1 的 DISCONNECT 只能由客户端发送。原错误保留，供断开原因归并 |
| 导出按连接投递的方法，`Packet` 携带不透明的来源标识并传到 `OnQosPublish` | 直接投递（D6）与「标识符 → mid」关联，去掉原型的节点级锁 |
| `$SYS` 发布可关闭 | v2.7.9 只能把间隔设为极大值 |
| 在固定头与正文之间增加可选准入接口，解码使用本次读取独占的缓冲。过期清理仅复制已断开的条目或连接指针，空在途表跳过排序 | [0307](../0307-connector-pressure.md) 控制大包排队时的内存及空闲连接的周期分配 |
| 分离握手栈，按需写入和独立写时限，提供只读正文定向投递、分段编码与释放回调 | [0338](../0338-connector-density.md) 控制空闲栈、广播副本及早到确认与断开时的资源归还 |
| 订阅树按需建表，单订阅按值读取。为只需包标识符的发布钩子提供 `OnPublishID`，缩减定向投递时的整包复制。固定头校验通过、正文长度为零且所有读钩子同意时直接处理 PINGREQ | [0340](../0340-connector-hotpath.md) 减少堆与读循环栈开销。保留发布钩子顺序、编码和发送钩子、写时限、断开保护及心跳后的暂存投递。每次响应后按最新列表通知处理完成 |
| 按需写模式的在途、别名与订阅表首次使用才建表。主题树首个子节点和首个普通订阅直接保存，分叉后使用 map，沿用原锁。拆分连接初始化、读循环与清理栈帧 | [0342](../0342-connector-200k.md) 减少单设备订阅和每连接空表的常驻堆、对象数及空闲栈扫描量 |
| 在创建时启用按需写的服务由 `Serve` 启动 256 个工作协程，处理握手与固定头之后的一帧。无缓冲通道只交给空闲协程，未启动、已退出或全忙时仍由连接自己执行。读循环等本次工作返回，停服时 `Close` 等待工作协程退出 | [0342](../0342-connector-200k.md) 复用深调用栈。每次深调用按 32 KiB 估算，256 个约 8 MiB，实际栈由 Go 动态增长。单连接仍串行，交接不改变准入、读写时限、提交、回调、失败传播和清理顺序。慢读或慢钩子占满工作协程时，连接仍可推进，栈峰值可能回升 |

- #575（Keep Alive 溢出）不需要补丁：Keep Alive 截断到 1200 秒以内后，溢出路径不可达。

## 17. 测试策略

| 层 | 内容 |
|---|---|
| 单元（biz ≥ 70%，变更行 ≥ 80%） | 上线检查顺序与每个结果；待定会话与踢线的交错；租户状态的 `HMGET` 应答晚于 `KICK_TENANT` 或对账完成时被丢弃，之后上线的同租户连接读到停用状态并被拒绝；列入本轮对账之后、对账 Lua 之前断开并删除条目，以及 CONNACK 后立即断开，注册表都没有残留；断开原因归并；确认队列乱序完成；分区停顿 2 s 后恢复时没有 0x83、没有断开、不拒绝准入，停顿超过 5 s 后新上行只尝试一次、新连接被拒绝，任一次成功后恢复；连接事件的顺序、提队首、速率、`CONNECT` 5 s 超时；QoS0 占满名额时 QoS1 与连接事件不受影响，一个分区占满自己的份额时其他分区不受影响；回源名额：合法 `productKey` 加随机 `deviceName` 时，回源速率与负缓存条数不超过上限，其他产品的设备照常上线；追踪聚合；下行判定表逐行，含投递与连接关闭交错时回 `NO_SESSION`；踢线的客户端在节点控制发出后断开、AUDIT 停顿到剩余时间不足两种情形，首次结果、审计与占位符合第 9.2、9.3 节；签发者三种状态的转换；限流窗口；回收者按节点的观察期，含租约键与索引读取出错时的重置 |
| 引擎（真实 TCP + fork） | 第 16.2 节逐行；协议 §2.10、§11.7 原因码 × 两个版本；协议级别 3（协议名 MQTT 与 MQIsdp）与 6、空 ClientId 配 `cleanSession=0`、Will Retain = 1、保留位为 1、证书设备带零长度口令、零长度的遗嘱报文，逐项核对写出的字节与 `result` 计数；Keep Alive 取 0、10、3600 时的 CONNACK 与超时断开；`cleanSession=0` 反复重连后订阅树为空；MQTT 5 请求非 0 会话过期时 CONNACK 带 0；被拒绝的 filter 不在客户端订阅表与订阅树中，已有 100 个订阅的设备照常收到下行；对端不读数据并持续发送 QoS0 时，吊销、接管与摘流按时关闭连接并发出信封；慢连接不阻塞其他连接的确认；第 6.7.3 节逐行 × 两个版本 × QoS 0、1、2，核对应答、`result` 与断开，其中 ACL 拒绝含 `$SYS/x` 与 `$sysx`；3.1.1 的 QoS1 发布被 ACL 拒绝时，连接关闭前没有收到任何字节；Receive Maximum 为 2 且在途已满的设备收到 QoS1 广播时，报文当时与之后都没有写出、不计入 `recipient_count`，随后的指令回 `RATE_LIMITED`，确认之后指令恢复投递；一个与多个 filter 同时匹配时，单播、系统应答与广播都只写一份报文，并带上全部匹配订阅的标识符；遗嘱的自定义 Topic 有、无权限 |
| 契约 | 信封全部种类（含回收者构造的）通过 protovalidate；上行用户属性键名截断、重名、空名（共享契约第 7.2 节）；下行属性的写出与 3.1.1 忽略；登记 Lua 的字段可被 `session.Decode` 读回；节点控制四种结果的处理；第 6.2.3、6.7.3 节两张表的 `reason` 与 `reason_code` 逐行写入 ConnectionTrace 并通过 protovalidate，含超过 256 字节的多字节 Topic |
| fuzz | 口令、Topic 与 ACL、上下行属性映射、`combine/*` 的 `id`、PROXY 头（库自带）、mochi `packets` |
| 集成（Valkey 单机与 Cluster、NATS 静态与 JWT 模式） | ADR-0035、ADR-0039 确认方式的 MQTT 各项；ADR-0043 确认方式的 connector 各项，含客户端在执行中断开时仍写出结果记录；ADR-0020 注册表故障用例；过高的水位掩盖一次真实吊销时，下调后持有旧上下文的节点仍不放行；设备删除并同名重建后，仍缓存旧设备上下文的节点收到旧凭证的连接时拒绝，旧设备的水位与 `iot_connector_revocation_watermark_regressions_total` 都不变；`access_revoked` 进入 DLQ 且 Valkey 随后恢复时，代标记自动改写；`FLUSHALL` 后经过一个对账周期再 `kill -9` 节点、只丢失索引分片时，回收者仍回收全部会话；原会话所在节点 `kill -9`、新节点 CONNACK 写失败或登记超时但已写入时，设备最终离线；product 不可用时回收照常；Valkey 停止 60 s 后恢复不产生 `node_down`；Cluster 中只停止某节点租约键所在的分片，超过 15 s 后恢复，该节点没有被写墓碑，也没有 `node_down`；节点与 Valkey 隔离到被回收后恢复，直到它退出都没有 `restored`，注册表、节点索引与会话集合中没有指向它的内容，断开过程中再 `kill -9` 时结果相同；摘流时长超过租约 TTL 时租约不过期、回收者没有处理该节点；登记脚本已执行但应答丢失时（单机与 Cluster），脚本只执行一次，旧会话在一个对账周期内断开；设备在两个节点间反复接管后，旧节点的会话集合不含该成员；`SREM` 与同节点重连交错；租户状态重建、未知租户、停用事件进入 DLQ、durable 停止后停用租户；极大版本的 `tenant.enabled` 不写入并触发全量对账，之后真实的停用仍生效；证书吊销事件与踢线都丢失；取不到 CRL 与编号倒退；节点 A 的凭据不能订阅节点 B；`WAITAOF` 不足时不 ack |
| 冒烟（`make smoke`） | connector 的 NATS 账号不能发布其他服务的 `audit.{svc}.>`（ADR-0043） |
| e2e（`test/e2e`，2 个 connector 节点，经 apigw 建设备） | 四种传输上线与上报；跨节点接管；禁用、重置、删除、租户停用、证书吊销后断开；会话查询与踢线；网关 `combine/login` 回 501 |
| 互通 | Paho Go 3.1.1、Paho 5.0、Paho Embedded C |
| 压测（端到端在 `test/load/pipeline/`，接入层专项在 `test/load/connector/`） | 4 个节点 10 万连接 + 1 万 msg/s × 30 分钟；单节点 5 万连接；第 12 节三种重连口径；三副本 JetStream 上重跑 ADR-0020 基准矩阵；节点上行在途达到 2048；QoS0 高速上报叠加 NATS 停顿；网关单连接 500 条/秒 |
| 混沌（`test/chaos`） | `kill -9` 任一节点与领导者节点、Valkey 主节点、NATS 单节点与全部停止、节点与 Valkey 网络分区 |

压测需要给出的规模证据（0099 遗留）：单连接内存、单节点最大连接、对账每轮的读取累计耗时、接管时延 P50 / P99、5 万会话回收耗时、重连恢复时限与 device 回源峰值，结果写入改动记录并回写第 12 节与协议附录 A。

## 18. 发布与回滚

- **顺序**：T2-17 的 NATS、Valkey 授权生效，pki 把签发材料从就绪检查中分离（pki 设计第 15 节）→ product、iam 登记 `connectordev1` 公钥与调用方，device 白名单增加 `device:deviceTarget:resolve` → 部署 connector → apigw 登记后端、iam 目录登记权限码。`iot.down`、`iot.node` 没有旧消费者，不需要兼容。
- **本地全栈**：compose 部署两个节点（`connector-1`、`connector-2`，共用网络别名 `connector`），用于跨节点接管与宕机用例。压测使用 SIM-6 建立的环境（[device-sdk 设计](device-sdk.md)第 18 节）：4 个节点使用宿主网络与不同端口，来源 IP 不被端口映射改写；NATS 为三节点，流为三副本。
- **滚动升级**：`maxUnavailable: 1`，每个节点按第 6.13 节摘流，约 2.5 分钟；节点数满足第 12 节的容量要求。新旧版本并存时注册表字段、Lua 返回值与 `NodeControl` 只做兼容新增。
- **回滚**：直接回滚镜像。没有数据库迁移；注册表条目与水位沿用。需要使全部认证上下文失效时执行 `connector reset-generations`，在线会话由主动复核逐个核对，不要求设备重连。
- **Helm**：Deployment（节点 ID 每次启动生成，不需要 StatefulSet）、PDB `maxUnavailable: 1`、反亲和、`LoadBalancer`（`externalTrafficPolicy: Local` 或 PROXY protocol）；HPA 按 CPU 与连接数。P2 交付服务模板，生产依赖与演练随 P5。

## 19. 实现任务拆分

```mermaid
flowchart LR
  PRE["前置：T2-1 T2-3 T2-4 T2-5 T2-6<br/>T2-11 T2-12 T2-13 T2-15 T2-17<br/>pki 就绪检查拆分"] --> C1["C1 骨架与端口"]
  C1 --> C2["C2 注册表与租约"]
  C1 --> C3["C3 监听与引擎"]
  C1 --> C4["C4 认证与准入"]
  C1 --> C5["C5 上行与连接事件"]
  C1 --> C8["C8 下行与回执"]
  C2 --> C6["C6 会话编排与吊销"]
  C3 --> C6
  C4 --> C6
  C5 --> C6
  C6 --> C7["C7 回收者"]
  C6 --> C9["C9 管理 API"]
  C6 --> C10["C10 摘流、部署与可观测"]
  C8 --> C10
  C7 --> C10
  C10 --> C11["C11 互通、压测与混沌"]
  C9 --> C11
  SIM["SIM-6 压测环境<br/>与端到端场景"] --> C11
```

C2、C3、C4、C5、C8 可并行。改动记录编号在开工时分配。各任务需要修改的共享配置与代码见附录 C。

| 任务 | 内容与文件归属 | 验收 |
|---|---|---|
| C1 骨架与端口 | `go.mod`、`go.work` 与 archcheck 登记、`cmd`、`conf`、`server` 装配钩子、`biz` 各包的接口与值类型、指标注册、depguard 规则 | `make lint`、第 11 节各键的默认值与范围校验、生产检查单测；复合组件的启动、停止顺序单测；配置的分区数大于实际 stream 数时启动失败，并列出缺少的 stream |
| C2 注册表与租约 | `data/registry`、`lease`、`tenants`；全部 Lua；代标记表与 `reset-generations` | 单机与 Cluster 集成测试：脚本各分支、同 slot、单键与逐主节点的 `WAITAOF`、epoch 单调、回源期间水位再次升高时拒绝且水位不变、`claim` 应答丢失时只执行一次、限定用户可执行 |
| C3 监听与引擎 | `service/mqtt/*` | 第 16.2 节逐行测试；服务端断开的写时限；四种传输；PROXY protocol；证书热加载 |
| C4 认证与准入 | `biz/auth`、`biz/admission`、`data/deviceauth`、`certificates`、`ratelimit` | 签名测试向量 TV-1～TV-5；X.509 各拒绝路径与原因码（没有绑定、绑定不一致、已吊销、无法核实、编号倒退）；D5 用例；回源名额；黑名单热更新 |
| C5 上行与连接事件 | `biz/uplink`、`biz/connevent`、`data/publisher` | G2 故障注入；各在途名额互不影响；短时停顿不产生失败应答；分区隔离（G8）；顺序与速率；第 6.7.3 节各行的 `result` 与连接日志 |
| C6 会话编排与吊销 | `biz/session`、`data/nodecontrol`、三个 durable、节点控制订阅、租户与证书的周期复核 | G3、G5 全部用例；登记后未上线的收尾（D11） |
| C7 回收者 | `biz/reaper` | G4；信封通过 protovalidate；product 不可用时仍能回收；Valkey 整体或单个分片中断后恢复，不误回收；5 万会话 ≤ 30 s |
| C8 下行与回执 | `biz/downlink`、`service/downlink.go` | G6 判定表；MQTT 5 属性与订阅标识符；`DELIVERED` 规则；广播计数，广播不阻塞指令；Receive Maximum 较小时广播与指令交错 |
| C9 管理 API | `service/device_session.go`、`data/targets`、`auditor`；apigw 后端与 iam 目录 | 越权矩阵（含 SERVICE 被拒）；第 9.3 节错误表逐行，含 `request_id` 记录的处置；device 的应答延迟 2 s 时查询成功，踢线返回 `UNAVAILABLE` 且未执行；不带 `request_id` 时，连续踢两台设备、对同一设备在重连后再次踢线都会执行；客户端断开与 AUDIT 停顿时的收尾；两条审计的内容；错误哨兵与 `ConnectorErrorReason` 一致，中英文消息模板已注册；ADR-0043 确认方式中 connector 各项 |
| C10 摘流、部署与可观测 | 摘流、compose、Helm、看板、告警、SLO、runbook、e2e | G9：2.5 万连接的节点摘流期间租约持续有效，没有 `node_down`；告警规则测试；冒烟与 e2e 场景 |
| C11 互通、压测与混沌 | `test/interop`、`test/load/connector`、`test/chaos`；复用 SIM-6 的压测环境，端到端场景由 SIM-6 交付 | G1、G7；第 17 节规模证据回写 |

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 协议 §11.6 只给出网关上行条数，没有字节速率。沿用 256 KB/秒会使网关的打包上报（最大 256 KB）每秒只能发 1 条 | 已决定：网关字节速率取 2 MB/秒，写入协议 §11.6 与附录 A | 仓库所有者（0123） |
| Q2 | 生产多节点之间没有共享 TLS 会话票据密钥，会话恢复只在重连到同一节点时命中 | P5 按实测握手开销决定是否引入共享密钥与轮换 | P5 |
| Q3 | 生产是否开放 1883 与 8083 明文端口 | 已决定：生产默认关闭，有明确的租户场景时由部署配置单独开放 | 仓库所有者（0123） |

## 21. 评审记录

尚未评审。

## 附录 A 遗留事项与接手

**已移交到 connector 的事项**（共享契约第 15.2、15.6、17.1 节）

| 来源 | 处理 |
|---|---|
| D-N-1、ADR-0035 确认方式（MQTT 部分） | 第 6.2.2、6.4、8 节，C6 |
| D-N-23、pki P2 接入、CRL 编号倒退；ADR-0039 约定 7 的数值 | 第 6.5 节，C4、C6 |
| iam 租户停用 | 第 6.6 节，C6 |
| iam N-13（严格服务作用域） | 第 9.3 节，C9 |
| P-N-4、productclient 按失败复核 | 第 6.7.2 节（T2-6、T2-12） |
| 0099：原型对账在条目缺失时直接断开 | 第 6.9 节，按计数器规则恢复 |
| 0099：压测规模证据；L-06、L-50 | 第 17 节，C11 |
| 0099：吊销水位指标与 DLQ 告警；ADR-0035 在线会话按 TTL 复核 | 第 6.4、15 节 |
| 0099：HTTP / CoAP 令牌吊销验收 | P6 |

**移交给后续阶段**

| 编号 | 事项 | 阶段 | 要求 |
|---|---|---|---|
| CN-N-1 | 网关子设备上下线（`combine/*`） | P4 | 见[网关与子设备](p4-gateway.md)第 5.5～5.9、5.11、5.12 节，任务 GW-5～GW-7，其中 `connector-dom-device` 改为批量处理 |
| CN-N-2 | 回收者处理子设备会话 | P4 | 见[网关与子设备](p4-gateway.md)第 5.12 节，任务 GW-6，验收场景 `p4-gateway-node-kill` |
| CN-N-3 | 动态注册、JITP、租户 CA、证书轮换 | P4 | 见[设备凭据](p4-credentials.md)，任务 CR-4、CR-5、CR-7、CR-8、CR-10。替换第 6.1 节第 2 步对注册方式的拒绝；信任锚增加租户 CA；第 6.5 节取消「缺少序列号」的判断，取不到 CRL 时的逐绑定复核由批量复核取代，收到新 CRL 后断开序列号在其中的会话保留不变（[ADR-0059](../adr/0059-certificate-renewal-and-crl-scope.md)） |
| CN-N-4 | 租户在线连接数配额 | P4 | 见[配额与计量](p4-quota.md)第 7 节，任务 QT-11。在第 6.1 节第 8 步、单设备频率检查之后判定，超限回 0x97（3.1.1 为 0x03） |
| CN-N-5 | 节点列表、连接统计、黑名单管理 API | P5 | 需要平台级权限码 |
| CN-N-6 | 生产节点数与 `MaxAckPending`、回收速率、回源名额、单节点连接上限的重算 | P5 | 第 10、12 节 |
| CN-N-7 | HTTP、CoAP / LwM2M、TCP 部署单元，令牌与水位、代标记的比较 | P6 | ADR-0035 约定 4、5；第 4.3 节 |

## 附录 B 共享文档中的对应规定

本设计给出依据、写在共享文档中的规定：

| 文档 | 内容 |
|---|---|
| 共享契约 | 第 5.1 节按分区的准入与限速顺序；第 5.3 节回收条件与墓碑、索引成员的清理条件；第 5.8 节 QoS1 广播占用在途名额；第 4.1、4.3、6.5、8.1、8.5、11、15.1 节管理 API 的范围及其需要的调用方、订阅与审计发布权；第 9.1、9.2、16.3 节键布局与条目的 `pid`；第 12.1、12.5 节分区停顿时的提交与准入；第 16.1 节异步发布超时；第 16.4 节 `pkg/downlink` 的并发；第 16.5 节 `pkg/deviceclient` 的读取选项、缓存判断与变更通知；第 16.15 节 fork 补丁；第 17.2 节 Q1 |
| 总体设计 §5.5～§5.7、§8、§10 | 键布局；登记步骤合并为一段 Lua；适配层路径 `internal/service/mqtt/engine`；会话注册表的位置；管理 API 的后移部分 |
| 设备协议 §2.10、§3.1、§11.6、附录 A | 0x88 与 0x89 的划分、`$SYS` 发布按 ACL 拒绝处理、网关上行字节速率、验签前后的连接频率计数 |
| `trace.proto` 的 `ConnectionTrace` 注释 | `reason` 的取值来源，`keepalive` 取截断后的生效值 |
| iam、device、product 设计 | 权限码、菜单、角色模板、内部调用方与 kid |
| apigw 设计 | 后端登记与路由数 |
| NATS 规范 §9、§13 | `connector-dom-tenant` 的版本跳变上限与全量对账；订阅与发布授权 |
| 观测规范 §2.3 | 指标与告警（第 15 节） |
| 配置规范 CFG-61、安全规范 SEC-55 | TLS 证书、客户端 CA 与黑名单文件的热更新；吊销水位与代标记的键 |

## 附录 C 随实现任务登记的共享配置与代码

以下内容与代码一起提交，按第 19 节的任务排列。规范、总体设计、设备协议与其他服务设计中的对应规定见附录 B，不在此重复。各服务的 `internal.callers` 默认值写在 `services/<服务>/conf/conf.go`，`configs/*.yaml` 没有覆盖它，因此在默认值中修改。

### C.1 C1 骨架与端口

- `go.work` 增加 `./services/connector`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。
- `services/connector/go.mod` 带 mochi fork 的 `replace`（ADR-0020 约定 6，fork 由 T2-15 建立）。
- 依赖在引入它的任务中写入改动记录，并登记到 `docs/security/third-party-licenses.md`：

  | 模块 | 许可证 | 使用方 | 用途 |
  |---|---|---|---|
  | `github.com/pires/go-proxyproto` | Apache-2.0 | connector | PROXY protocol v1 / v2 |
  | `github.com/nats-io/jwt/v2`、`github.com/nats-io/nkeys` | Apache-2.0 | connector | 每节点用户 JWT 自签（已是间接依赖） |
  | `github.com/gorilla/websocket` | BSD-2-Clause | connector | MQTT over WebSocket（`pkg` 已使用） |
  | `github.com/mochi-mqtt/server/v2`（fork） | MIT | `third_party/mochi-mqtt` | MQTT 协议引擎 |

### C.2 C2 注册表与租约

`pkg/cache` 增加每个 hash slot 的固定短标签。connector 的代标记 `iot:sess:gen:{<slottag>}` 与 command 的 `iot:cq:gen:{<slottag>}` 共用它，由 C2 与 [command 设计](command.md)的 C6 中先开工的一方实现：

```go
// SlotCount 是 Valkey Cluster 的 hash slot 数。
const SlotCount = 16384

// SlotTag 返回满足 CRC16(tag) mod SlotCount = slot 的最短标签，结果固定，可作为键的 hash tag。
func SlotTag(slot int) string
```

验收：16384 个标签互不相同，每个标签的 CRC16 对 16384 取余等于它的 slot；标签长度不超过 4 字节；结果与版本无关，以固定样例校验，写入后不可更换。

### C.3 C4 认证与准入：product 登记公钥

`configs/product.yaml` 的 `principal_token.keys` 增加：

```yaml
    connectordev1:
      service: connector
      principal_types: [service]
```

- product 的 `internal.callers` 默认值已包含 `connector: [product:productConfig:resolve]`；device、pki 的配置已登记 `connectordev1`；`Makefile` 的 `COMPOSE_KEY_IDS` 已包含它。三处都不需要修改。
- compose 的 product 同时注入公钥：环境变量 `IOT_PRODUCT_PRINCIPAL_TOKEN__KEYS__CONNECTORDEV1__PUBLIC_KEY_FILE`，secret `principal_connectordev1_pub`（已定义）。同一次提交修改 `services/product/conf/conf_test.go` 的公钥清单与数量断言、`docs/ops/local-environment.md` 的 product 凭据表（[product 设计](product.md)第 19.2 节）。

### C.4 C6 会话编排与吊销：iam 登记调用方

- `configs/iam.yaml` 的 `principal_token.keys` 增加与 C.3 相同的 `connectordev1` 项；compose 的 iam 注入 `IOT_IAM_PRINCIPAL_TOKEN__KEYS__CONNECTORDEV1__PUBLIC_KEY_FILE`，secret 相同。
- iam 的 `internal.callers` 增加 `connector: [iam:tenantState:read]`，用于租户状态全量对账。

### C.5 C9 管理 API

**调用方白名单**

| 被调方 | `internal.callers` 中 connector 的取值 | 说明 |
|---|---|---|
| iam | `[iam:tenantState:read, iam:rolePermission:resolve]` | 在 C.4 的基础上增加第二项 |
| device | `[device:deviceAuthContext:resolve, device:deviceTarget:resolve]` | 第一项已有 |

**iam 权限目录**（`services/iam/internal/data/catalog/`，按 iam 设计第 9.5 节，单独小提交）

- `role_templates.yaml`：`tenant_admin` 增加 `connector:deviceSession:*`，`tenant_viewer` 增加 `connector:deviceSession:read`；递增 `catalog_version`，在 `templateDigests` 登记新摘要。
- `menus.yaml`：「设备管理 `device`」目录增加接入会话页签（`connector:deviceSession:read`，位于设备详情内），其下的操作为断开连接（`connector:deviceSession:disconnect`）。
- `catalog_test.go`：`catalogPackages` 追加 `iot.connector.v1`，并空导入其生成代码。
- 节点的编码、路径与排序，以及需要同时修改的测试夹具，见 [iam 设计](iam.md)附录 B.3、B.4。

**apigw 后端**：`services/apigw/server/backends.go` 增加下列一项；`configs/apigw.yaml` 与 `conf` 默认值增加 `backends.connector.target: dns:///connector:9000`。共 2 条路由，两个方法的响应都不含 `SENSITIVITY_SECRET` 字段，不可回放集合不变。

```go
{
    Name:     "connector",
    Audience: audienceInternal,
    Services: []service.ServiceSpec{
        {FullName: "iot.connector.v1.DeviceSessionService", Register: connectorv1.RegisterDeviceSessionServiceHandler},
    },
}
```

### C.6 C10 摘流、部署与可观测

**本机环境文档**（`docs/ops/local-environment.md`，`deploy/compose/.env.example` 同步端口变量）

第 5 节端口表增加四行。gRPC 与管理端口为建议值，与其他 P2 服务的取值不重复：

| 服务 | 宿主端口（默认） | 变量 | 容器端口 | 绑定 | 用途 |
|---|---|---|---|---|---|
| connector-1 | 1883 / 8883 / 8083 / 8084 | `IOT_CONNECTOR1_MQTT_PORT` / `IOT_CONNECTOR1_MQTTS_PORT` / `IOT_CONNECTOR1_WS_PORT` / `IOT_CONNECTOR1_WSS_PORT` | 同宿主端口默认值 | `IOT_BIND_ADDR` | 设备接入：MQTT、MQTT over TLS、WebSocket、WSS |
| connector-1 | 19016 / 19116 | `IOT_CONNECTOR1_GRPC_PORT` / `IOT_CONNECTOR1_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | gRPC（管理 API，经 apigw）/ 管理端口（`/metrics`、`/readyz`） |
| connector-2 | 21883 / 28883 / 28083 / 28084 | `IOT_CONNECTOR2_MQTT_PORT` / `IOT_CONNECTOR2_MQTTS_PORT` / `IOT_CONNECTOR2_WS_PORT` / `IOT_CONNECTOR2_WSS_PORT` | 1883 / 8883 / 8083 / 8084 | `IOT_BIND_ADDR` | 第二个节点，用于跨节点接管与宕机用例 |
| connector-2 | 19017 / 19117 | `IOT_CONNECTOR2_GRPC_PORT` / `IOT_CONNECTOR2_ADMIN_PORT` | 9000 / 9090 | 固定 127.0.0.1 | 同 connector-1 |

- 第 6.2 节 Valkey 账号表 `connector` 行的键权限：「读写 `iot:sess:*`（会话、epoch 计数器、吊销水位、代标记、踢线请求去重）、`iot:node:*`（租约、索引、租户状态）、`iot:rl:connector:*`（连接频率、IP 与租户准入限流、封禁）」；说明列追加「水位、代标记与租户状态写入后执行 `WAITAOF`」。
- 第 6 节增加 connector 的凭据小节：

  | 用途 | 来源 | 挂载 |
  |---|---|---|
  | NATS、Valkey | `IOT_NATS_CONNECTOR_PASSWORD`（T2-17 提供）、`IOT_VALKEY_CONNECTOR_PASSWORD`（已有） | `nats_connector_password`、`valkey_connector_password` |
  | 出站签名 | `make env` | `connectordev1` 私钥，供 device、product、pki、iam 验证 |
  | 入站验签 | `make env` | `apigwdev1` 公钥 |
  | MQTT TLS | `make env` 生成的本地服务端证书；客户端 CA 为 pki 导入的设备 CA 链 | `mqtt_tls_cert`、`mqtt_tls_key`、`mqtt_client_ca` |

第 6.3 节 NATS 账号表与第 8 节生产授权已写明 connector 的发布与订阅，不需要修改。

**compose 与 Makefile**

- 服务 `connector-1`、`connector-2`：`read_only`、`cap_drop: [ALL]`、`no-new-privileges`；内存按第 12 节取 4 GiB，`GOMEMLIMIT` 2.75 GiB；`stop_grace_period` 不小于 180 s（`drain_delay` 5 s 之后才开始计 `app.shutdown.timeout` 150 s，另留余量，第 6.13 节）；`depends_on` nats、valkey、iam、product、device、pki。
- 两个节点都设置网络别名 `connector`：apigw 以 `dns:///connector:9000` 访问，Prometheus 以同一名称发现两个实例。
- `Makefile`：`DEMO_IMAGES` 增加 `connector`；`COMPOSE_SECRET_VARS` 增加 `nats_connector_password=IOT_NATS_CONNECTOR_PASSWORD`、`valkey_connector_password=IOT_VALKEY_CONNECTOR_PASSWORD`；`IOT_E2E_HTTP_CHECKS` 增加 `connector-1=http://$$h:$${IOT_CONNECTOR1_ADMIN_PORT}/readyz` 与 `connector-2=http://$$h:$${IOT_CONNECTOR2_ADMIN_PORT}/readyz`。
- `deploy/compose/smoke.sh` 增加反例：connector 的 NATS 账号发布 `audit.iam.>` 被拒绝（ADR-0043 确认方式）。

**Prometheus**：`deploy/observability/prometheus/prometheus.yaml` 按服务逐个列出抓取任务，增加：

```yaml
  - job_name: connector
    scrape_protocols: [OpenMetricsText1.0.0, OpenMetricsText0.0.1, PrometheusText0.0.4]
    dns_sd_configs:
      - names: [connector]
        type: A
        port: 9090
        refresh_interval: 15s
    relabel_configs:
      - source_labels: [__meta_dns_name]
        target_label: service
```

同批提交 `rules/connector.rules.yaml` 及规则测试、`deploy/observability/slo/connector.yaml` 与看板 `iot-connector.json`。

**Helm**（`deploy/helm/starling`）：服务清单、调用关系与凭据字段都按服务名写在模板中，逐处增加 connector：

| 文件 | 修改 |
|---|---|
| `templates/services.yaml`、`external-secrets.yaml` | 服务清单增加 `connector`（没有数据库，不进入 `migrate.yaml`）。滚动升级与 PDB 取 `maxUnavailable: 1`；HPA 按 CPU 与连接数；另建 `LoadBalancer` Service，端口 8883、8084，1883 与 8083 默认不开放（第 18 节） |
| `templates/_pod.tpl` | 增加设备端口与 MQTT TLS 证书、客户端 CA、黑名单文件的挂载；资源与 `terminationGracePeriodSeconds` 需要按服务覆盖：内存 4 GiB，宽限期不小于 180 s（第 6.13 节，模板现为 60 s） |
| `templates/network.yaml` | `$calls`：`apigw` 的列表增加 `connector`；增加 `"connector" (list "iam" "product" "device" "pki")`。`$deps` 增加 `"connector" (list "valkey")`。入站另放行设备端口 |
| `templates/_helpers.tpl`（`starling.fields`） | `APP__DEV_SECRET_SHA256`、`CACHE__PASSWORD`、`NATS_SIGNING__SEED`（代替 `NATS__PASSWORD`）、`SERVICE_TOKEN__KEYS__<connector kid>__PRIVATE_KEY`、`PRINCIPAL_TOKEN__KEYS__<apigw kid>__PUBLIC_KEY`；没有数据库、`KMS__TRANSIT__TOKEN` 与 `PAGINATION__KEY`。`$issuers`：增加 `"connector" (list "apigw")`，`iam`、`product` 的列表增加 `connector`（`device`、`pki` 已有） |
| `values.yaml`、`values.schema.json` | `image.digests.connector`；按服务覆盖的资源与宽限期。`keyIDs.connector` 已有 |
| `README.md`、`test/helm` | 工作负载表与服务数量；测试中的服务清单与配置样例，断言 NetworkPolicy 覆盖上述入站与出站，凭据字段与本表一致 |
