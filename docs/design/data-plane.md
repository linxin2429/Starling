# P2 数据面共享契约设计

| 项目 | 内容 |
|---|---|
| 主题 | P2 数据面各服务之间的共享契约：connector-mqtt、processor、data（writer / api）、command、scheduler、script-runner、push，以及 Go SDK 与模拟器 |
| 负责人 | P2 数据面架构设计者 |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 草稿（待评审） |
| 日期 | 2026-12-19 |
| 实施阶段 | P2「核心数据链路」；第 3 节逐项标注后移项的承接阶段 |
| 关联 ADR | 新增：[ADR-0040 定时器经 scheduler 内部接口登记、到期经 TIMERS 流投递](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)、[ADR-0041 消费者以状态条件更新或下游幂等代替 inbox](../adr/0041-state-conditional-update-idempotency.md)（部分取代 ADR-0008「幂等」第 3 条）。硬约束：ADR-0019（TDengine STMT2）、ADR-0020（mochi 提交点、会话接管、下行回执）、ADR-0033（产品配置分发）、ADR-0034（全局业务键路由表）、ADR-0035（设备认证上下文与吊销）。依据：ADR-0004、0005、0007、0008、0010、0012、0014、0016、0017、0018、0023、0036、0039（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0100 P2 数据面共享契约冻结](../0100-p2-data-plane-contracts.md)；各服务设计从 0101 起 |
| 上游设计 | [总体设计](../architecture/platform-design.md) §2、§5、§6、§10；[设备协议](../protocol/device-protocol-v1.md) §2～§5、§10、§11、§14；[NATS 规范](../standards/messaging-nats.md)；[TDengine 规范](../standards/database-tdengine.md)；[device 设计](device.md)、[product 设计](product.md)、[pki 设计](pki.md)、[iam 设计](iam.md)、[JetStream 容量](jetstream.md) |

## 1. 背景

- **业务场景**：设备经 MQTT 接入平台，上报属性与事件、应答平台指令；用户在控制台查看最新值、历史与聚合，下发属性设置与服务调用，实时看到设备状态与指令结果。总体设计 §10 把这条链路放在 P2，涉及七个服务与 SDK、模拟器。
- **现状**：P1 已交付 iam、apigw、product、device、pki，以及 `pkg/mq`、`pkg/tdx`、`pkg/productclient`、`pkg/lro` 等共享库。`iot.event.v1` 已定义上行信封、下行消息、回执与四类设备事件，但缺少「已送达」回执、指令流水、透传与追踪的消息，也没有 scheduler、script-runner 的接口。会话注册表、防抖定时器、离线队列与实时推送只在总体设计中有原则，没有跨服务的键、subject 与消息格式。
- **本文的作用**：一次给出 P2 服务之间的全部共享契约。0101 起的各服务设计与 T2 共享库实现以本文为准，不再协商跨服务接口；服务设计发现需要调整时，在其改动记录中修订本文并说明原因。

## 2. 目标

| 编号 | 目标 | 验收标准（总体设计 §10、TEST-43、TEST-44） |
|---|---|---|
| G1 | 上行在 1 万 msg/s 下零丢失、低时延 | 本机 10 万 MQTT 连接、1 万 msg/s 持续 30 分钟；按「设备 × 时间窗口」核对发送计数与 TDengine 落库计数一致；处理时延 P99 < 1 s（从信封 `receive_time` 起算，含 UPLINK 排队）；抽样按 mid 查全链路 |
| G2 | 进程崩溃后没有幽灵在线 | kill -9 任一 connector 节点后，从该节点租约到期时刻起 60 s 内，没有在其他节点重连的设备全部为离线（压测产品使用默认离线防抖 5 s，时限构成见第 12.5 节）；在防抖进行中 kill -9 processor 或 scheduler 后，`status_log` 中的 OFFLINE 条数满足第 12.7 节的口径（含防抖降级的区间）且同一 mid 不重复，最终没有幽灵在线（回收进行中 kill processor 只检查没有幽灵在线与 mid 不重复），时限为第 12.5 节的构成加 processor 的 AckWait 30 s 或 scheduler 的分片接管时间（第 12.7 节） |
| G3 | 重投保持幂等 | 消费者重投与 DLQ 重放的存储与状态结果，与只处理一次相同。设备在去重窗口内重发、且原消息已处理完成（已写入去重记录）时，结果同样相同；在途期间的重发按尽力去重处理（第 12.2 节） |
| G4 | TDengine 宕机不阻塞链路 | TDengine 全部 taosAdapter 停止 30 分钟期间，上行、状态、指令、实时推送照常；恢复后设备库超级表（`prop_{pid}`、`prop_ext`、`event`、`status_log`、`cmd_log`）补写完整，DLQ 为空；`iot_trace` 的 `msg_log`、`conn_log` 不在补写完整的范围内（宕机期间只保留最近约 13 分钟，第 5.14 节） |
| G5 | 脚本资源耗尽时被隔离 | 一个租户的脚本死循环时，同池其他租户的解码成功率与 P99 时延不受影响；超大分配使所在池的进程退出时，其他池不受影响，同池其他租户在进程重启后恢复（时限见第 12.7 节）；该租户的消息得到 6801 / 6802 应答，不在 UPLINK 积压 |
| G6 | 契约完整 | 协议规范中 P2 范围的每一种设备报文都映射到确定的信封类别、事件类型、消费者与应答方式（第 7.1 节）；P4 及以后的报文在 P2 有确定的拒绝行为 |

## 3. 范围与非目标

### 3.1 P2 范围

| 组件 | P2 交付 |
|---|---|
| connector-mqtt | MQTT 3.1.1 / 5.0 接入（TCP / TLS / WS / WSS）、一机一密与 X.509 认证、ACL、会话注册表与接管、节点租约与宕机回收、上行提交、下行投递与回执、限流、连接日志、租户停用处置 |
| processor | 上行解码、时间戳与物模型校验、标准化、去重窗口、系统应答、离线防抖托管、透传与自定义 Topic 的脚本调用、「已送达」回执转换、报文追踪 |
| data-writer | TDengine 属性、扩展属性、事件、状态、指令流水、报文与连接日志写入；Valkey 最新值；schema 演进；TDengine 不可用时熔断 |
| data-api | 最新值、原始数据、窗口聚合查询；按 mid 查全链路；DLQ 查看、重放与丢弃 |
| command | 属性读写、同步与异步服务调用、透传与自定义 Topic 下行、广播、离线队列、取消、回执与结果事件 |
| scheduler | 一次性定时器的登记、取消与到期投递（离线防抖、同步调用超时、补发与重试） |
| script-runner | 透传解码与编码、自定义 Topic 转换、草稿脚本运行；按租户分池、超时中断、熔断 |
| push | 属性、状态、指令结果、任务状态（device 导入导出、data DLQ 批量重放）的 WebSocket / SSE 推送 |
| Go SDK、simulator | 协议客户端、签名、重发与退避；10 万连接压测负载 |

### 3.2 后移项与承接阶段

| 项 | 承接阶段 | P2 的行为 |
|---|---|---|
| command 通用 Jobs 引擎（设备群批量操作） | P4（与 Jobs / OTA 同批） | 只支持单设备指令与按产品广播 |
| data-api 状态分析、统计计量、异步导出、降采样、仪表盘配置 | 由 data 设计按依赖确定，不早于 P3（降采样依赖 scheduler cron，见 ADR-0040 落地约定 10） | 不提供 |
| push 告警、站内信 | P3（alarm、notify） | 不提供 |
| 网关子设备（`combine/*`、拓扑、`pack/post`、子设备注册、生命周期通知） | P4 | connector 对 `combine/*` 直接回 501；契约字段（`gateway_id`、`SUB_LOGIN`、`SUB_LOGOUT`、`gateway_offline` 防抖）在本文冻结 |
| 影子、远程配置、标签、文件、证书轮换、OTA、Job 报文 | P4 | processor 对能推导应答 Topic 的请求回 501，其余计数后丢弃（第 7.1 节） |
| NTP | P4（总体设计 §10） | processor 不应答，计数；应答路径在本文冻结（第 5.11 节） |
| 设备日志 `thing/log/post` | P4（与协议 §7 其他设备侧能力同批，data 在 P4 增加日志存储） | 产品未开启回 412，开启回 501 |
| 历史补传 `thing/history/post` | P4（身份校验依赖拓扑） | 回 501 |
| 动态注册、JITP | P4 | connector 拒绝注册方式的连接（CONNACK 0x87 / 0x05） |
| 租户日消息配额（6900） | P4（配额） | 不检查 |
| 租户在线连接数配额（协议 §11.6，CONNACK 0x97 / 0x03） | P4（配额） | connector 不计数、不检查；租户停用仍按 P2 的停用处置回 0x97 / 0x03 |
| HTTP、CoAP、LwM2M、TCP 接入，`UPLINK_KIND_SLEEP`，长轮询拉取接口 | P6 | 不提供；本文的会话与下行契约按 P6 可复用设计 |
| 定时器 cron 与持续时长 | P3（随 rule） | 只提供一次性定时器 |
| 全链路掉电零丢失 | 不承诺（第 12.6 节） | kill -9 验收只覆盖进程崩溃 |

### 3.3 非目标

- 不设计各服务的北向 API、内部实现、PG 表结构与部署附录，这些由 0101 起的服务设计完成。
- 不规定 connector 内部的 mochi 适配细节、会话注册表 Lua 脚本与吊销水位的完整键布局（ADR-0035 约定由 connector 设计给出），只冻结其他服务读取所需的部分。
- 不规定 data 的 TDengine 列与标签细节（第 10 节给出约束）。

## 4. 总体架构

### 4.1 架构图

设备上行经 connector 进入 UPLINK，processor 标准化后写入 EVENTS 与 TRACE；device 经 `iot.up.{p}.sim` 注入在线调试的模拟上行；command 经 outbox 向 EVENTS 发布 `cmd` 事件；data-writer 独立消费各存储；command 与 processor 经 `iot.down.{node}` 下行；script-runner 整池不可用时，processor 把该池租户的脚本消息转存到 SCRIPT_RETRY，恢复后补处理；定时器经 scheduler 的 TIMERS 流回到所属服务；实时推送经 core `rt.{tenant}.{type}`，同步调用应答经 core `iot.rpc.reply.{mid}` 回到 command。

```mermaid
flowchart LR
  DEV["设备 / 模拟器"]
  subgraph edge["接入"]
    CON["connector-mqtt"]
  end
  subgraph meta["元数据服务"]
    DEV_SVC["device"]
  end
  subgraph bus["NATS"]
    UP[["UPLINK_p"]]
    SR[["SCRIPT_RETRY"]]
    EV[["EVENTS_p"]]
    TR[["TRACE_p"]]
    TM[["TIMERS"]]
    CORE[["core：iot.down / iot.node.ctl<br/>iot.rpc.reply / rt"]]
  end
  subgraph plane["数据面服务"]
    PRO["processor"]
    SCR["script-runner"]
    SCH["scheduler"]
    CMD["command"]
    DW["data-writer"]
    DA["data-api"]
    PUSH["push"]
  end
  subgraph store["存储"]
    VK[("Valkey")]
    TD[("TDengine")]
    PG[("PostgreSQL")]
  end
  DEV -->|MQTT| CON
  CON --> UP --> PRO
  DEV_SVC -->|.sim| UP
  PRO -->|整池不可用时转存| SR
  SR --> PRO
  PRO -->|gRPC| SCR
  PRO -->|gRPC| SCH
  CMD -->|gRPC| SCH
  CMD -->|gRPC EncodeRaw| SCR
  PRO --> EV
  PRO --> TR
  CMD -->|cmd 事件| EV
  CON --> TR
  SCH --> TM
  TM --> PRO
  TM --> CMD
  EV --> DW
  EV --> CMD
  TR --> DW
  DW --> TD
  DW --> VK
  CON --> VK
  PRO -->|"iot:proc:*、会话只读"| VK
  CMD -->|"iot:cq:*、会话与节点索引只读"| VK
  CMD --> PG
  SCH --> PG
  DA --> TD
  CMD -.-> CORE
  PRO -.-> CORE
  CORE -.-> CON
  CORE -.-> PUSH
  CORE -.->|iot.rpc.reply| CMD
```

图中省略的依赖：connector、processor、command、data 经 `pkg/productclient` 读取 product；script-runner 经 `ResolveProductScript` 读取 product；connector 经 `pkg/deviceclient` 读取 device，经 pki 核对证书；connector 与 data-writer 经 iam `ListTenantStates` 对账租户状态；command、data-api、push 经 device `ResolveDeviceTargets` 做对象级授权；device 的 `device-status` 消费 EVENTS 的状态事件；data 使用自己的 PG（档位路由与 outbox）；data-api 只读 Valkey 最新值，并为重放 DLQ 发布各原 subject。

### 4.2 服务职责与边界

| 服务 | 拥有（唯一写入方） | 负责 | 不做 |
|---|---|---|---|
| connector-mqtt | Valkey `iot:sess:*`、`iot:node:*`、`iot:rl:connector:*`；UPLINK 中 `PUBLISH`、`CONNECT`、`DISCONNECT`、`DELIVERED` 信封的 mid；conn_log 记录 | 认证、ACL、会话注册与接管、epoch、节点租约与宕机回收、上行提交、下行投递与回执、限流、吊销水位与踢线、租户停用处置、连接追踪 | 不解析报文语义（只按 Topic 做 ACL 与信封分类），不缓存下行，不产生设备事件，不执行脚本 |
| processor | EVENTS 中 `prop`、`event`、`status`、`reply`、`raw`、`delivery` 事件；SCRIPT_RETRY 流（脚本池不可用时转存的信封）；Valkey `iot:proc:*`；msg_log 记录；`rt.{tenant}.prop`、`rt.{tenant}.status` | 解码、物模型校验、时间戳校验、标准化、去重窗口、系统应答、离线防抖托管、脚本调用与按池隔离重试、追踪 | 不写存储，不保存指令状态，不直接调用 data、command、device |
| data-writer | TDengine 设备库与 `iot_trace` 的全部写入与 DDL；Valkey `iot:dp:*` | 各存储独立消费者、schema 演进、熔断与补写 | 不对外提供查询，不修正事件时间 |
| data-api | DLQ 的重放与丢弃操作（经审计） | 最新值、原始数据、聚合、按 mid 查全链路、DLQ 管理 | 不写 TDengine（只访问专用 taosAdapter），不写 Valkey |
| command | PG 指令记录；Valkey `iot:cq:*`、`iot:rl:command:*`；EVENTS `cmd` 事件；`iot.rpc.reply.{mid}`；`rt.{tenant}.cmd` | 指令状态机、离线队列与补发、同步等待、广播扇出、透传编码、数字 ID 映射 | 不写会话，不直接写 TDengine（指令流水经 `cmd` 事件归档），不保存设备应答以外的设备数据 |
| scheduler | PG 定时器表；Valkey `iot:sch:*`；TIMERS 流消息 | 一次性定时器的登记、版本化覆盖、取消与到期投递 | 不理解业务载荷，不回调其他服务 |
| script-runner | 无持久数据（编译缓存在进程内） | 执行租户脚本，按租户分池、超时中断、熔断 | 不存储脚本（脚本由 product 存储），不访问 NATS、Valkey、数据库 |
| push | 无持久数据 | 鉴权 WebSocket / SSE 连接，按租户订阅 `rt`，对象级过滤与慢消费者保护 | 不消费 JetStream，不保证送达 |
| SDK、simulator | 设备侧 | 签名；ACL 内的订阅（每次 CONNACK 后重新订阅，5 秒内完成，协议 §3.4）；QoS1；上行应用层重发与退避（重发沿用同一 `id` 与内容）；下行请求按 `id` 做 10 分钟去重，对重复 `id` 返回上次的应答而不重复执行（协议 §4.9）；`id` 为空的应答不与任何待确认请求配对，只当作最近一次相关上行的错误通知（协议 §4.2） | 不依赖平台内部契约（只依赖设备协议） |

P1 服务在 P2 的角色：device 消费 `status` 事件落库（`device-status`），提供认证上下文与设备集合解析，并发布在线调试注入的上行信封；product 提供产品配置、物模型、存储 schema 与解析脚本；pki 提供证书绑定与吊销列表；iam 提供租户状态与权限。

### 4.3 关键设计决策

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 下行与系统应答都经 NATS core `iot.down.{node}`：指令类用请求-应答取得 `DeliveryAck`；`SYSTEM_REPLY` 只发布、不设 reply subject、没有回执 | 接入节点按节点寻址，NATS 不需要逐节点的服务发现；系统应答是 QoS0，设备按协议重发，等回执只会增加 processor 时延（MQ-03、ADR-0007、ADR-0020） |
| D2 | 不新增 connector 的内部 gRPC：其他服务经 `pkg/session` 只读会话注册表；踢线、按设备吊销、按租户断开、摘流经 `iot.node.{node}.ctl`，只有 connector 发布与订阅 | 会话路由在热路径，读 Valkey 比调用 connector 少一跳；节点控制只授予 connector（ADR-0035 约定 7） |
| D3 | 「已送达」回执：connector 发 `UPLINK_KIND_DELIVERED` 信封，processor 一对一转为 `DeviceEvent(DELIVERY)`，发布到 `iot.evt.{p}.delivery.…`，由 command 消费 | ADR-0020 约定 5 要求经 processor 转换；独立事件类型使 command 只拉取自己需要的消息 |
| D4 | command 的指令流水以 `DeviceEvent(COMMAND)` 经 outbox 发布到 `iot.evt.{p}.cmd.…`，data-writer 写 `cmd_log`；同时以 core `rt.{tenant}.cmd` 推送 | TD-01 要求指令流水经 `cmd` 事件归档；outbox 保证 PG 状态与事件一致 |
| D5 | 同步调用应答 `iot.rpc.reply.{mid}` 由 command 的 `command-reply` 消费者在记录结果之后发布，processor 只发布 `reply` 事件 | 数字 ID 兼容模式下只有 command 能把报文 `id` 映射回 mid；单一路径使调用方拿到结果时结果已持久化；多一跳 JetStream 只增加毫秒级时延 |
| D6 | scheduler 以内部 gRPC 批量登记与取消定时器，到期消息经新增的 TIMERS 流投递给所属服务的 durable；PG 为事实来源 | 登记需要同步确认（提交点），到期需要至少一次投递、重试与 DLQ；见 [ADR-0040](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)；processor 在消息链路上同步调用 scheduler 属 [LAY-43](../standards/layering.md#7-跨服务交互) 登记的受控例外 |
| D7 | 离线防抖由 processor 托管：`DISCONNECT` 登记定时器（版本 = epoch），`CONNECT` 取消较旧版本，到期时读会话注册表，按计划到期时刻判定：只有存在更大 epoch 的会话、且该会话的上线时间不晚于 `TimerFired.fire_time` 加时钟偏差容差（1 s）时才不产出，其余情况产出 OFFLINE | 协议 §11.4 的「防抖期内重新上线」语义；判定只取决于计划到期时刻，与处理时刻无关，取消丢失、乱序、重投与 DLQ 重放都得到相同结果 |
| D8 | 节点宕机：connector 选主的回收者在节点租约过期后，对注册表中仍指向该节点的会话补发下线信封并删除条目，之后走正常防抖：直连会话发 `DISCONNECT(reason=node_down)`；子设备会话（条目 `gw` 非空，P4）代为执行协议 §9.4 的级联下线，发 `SUB_LOGOUT(reason=gateway_offline)` | P2 验收「kill -9 后无幽灵在线」；复用 processor 的下线路径与协议已有的原因，不新增事件类型或原因 |
| D9 | script-runner 提供解码、编码、转换三个批量方法与一个草稿运行方法；脚本由 product 存储与版本化，script-runner 按（租户, 产品, 版本）回源 product 并缓存编译结果；调用方按租户哈希路由到池 | ADR-0012 的批量调用与分池；版本不可变，缓存不需要失效通知；产品脚本存储属 product（P-N-10）；processor、command 同步调用 script-runner 属 LAY-43 登记的受控例外 |
| D10 | 实时推送由事件的生产者发布 core `rt.{tenant}.{type}`：processor 发布 `prop`、`status`，command 发布 `cmd`，`pkg/lro` 发布 `task`；push 只按有活动连接的租户订阅，不建 EVENTS durable | EVENTS 是 Interest 流，push 的 durable 落后会占住缓冲并把背压传到设备；core 推送本就是至多一次（MQ-19） |
| D11 | EVENTS 新增事件类型 `raw`（P2 产出，P3 rule 消费）、`delivery`、`cmd`；`PropertyReport` 携带校验所用的物模型版本 | MQ-21、MQ-71；物模型版本供 data-writer 判断 schema 缓存是否过旧（product Q8） |
| D12 | 一条上行拆出多条消息时，派生 mid 由 `pkg/idgen.Derive(源 mid, 序号)` 生成（保留源 mid 的时间前缀，仍是合法 UUIDv7）；一对一沿用源 mid | MQ-28；订正 `DeviceEvent.mid` 注释中「追加序号后缀」的写法（与 ce-id 必须为 UUID 冲突） |
| D13 | 追踪：processor 对每条 `PUBLISH` 信封发一条 `MessageTrace`（写 `msg_log`），connector 对已识别设备的连接事件发 `ConnectionTrace`（写 `conn_log`）；身份未知的失败只计指标 | 按 mid 查全链路需要逐条元数据；TDengine 子表按设备建，未知设备无处落库 |
| D14 | 在线调试注入的模拟消息（`simulated=true`）照常校验与标准化，但不写设备时序库与最新值，只进 `msg_log` 与实时推送，不发系统应答 | D-N-2 验收要求不触发实时规则；模拟数据不能污染真实历史 |
| D15 | processor 去重窗口存在 Valkey `iot:proc:dd:*`（每设备按 5 分钟分桶的哈希），只对带报文 `id` 的系统 Topic 请求与应答去重（第 9.1 节），Valkey 不可用时放行并计数 | 协议 §4.9 是尽力去重；存储层另有 (ts) / (ts, mid) 覆盖兜底（ADR-0020 约定 3） |
| D16 | command、data-api、push 经 device `ResolveDeviceTargets` 做设备对象级授权；`DeviceTarget` 增加 `device_name` | 设备的部门归属只在 device；command 组装下行 Topic 需要 `deviceName` |
| D17 | 同一设备同一属性在同一毫秒有不同取值时，`prop_{pid}` 与最新值都以后写入者为准，平台不保证取舍；最新值在事件时间相等时覆盖 | ADR-0019 负面影响交给 P2 确定；相等即覆盖使同一消息重投的结果不变 |

## 5. 端到端流程

各流程中的消息名、subject 与字段见第 6、7 节，接口见第 8 节。时序图只画成功路径与关键失败分支。

### 5.1 上线、epoch 与接管

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant B as connector 节点 B
  participant DV as device（经 pkg/deviceclient）
  participant V as Valkey 会话注册表
  participant A as connector 节点 A（旧会话）
  participant U as UPLINK_p
  participant P as processor
  participant S as scheduler
  participant E as EVENTS_p
  participant H as device-status
  D->>B: CONNECT（ClientId = Username = pk.dn，签名口令）
  B->>B: 格式校验，准入限速（IP、租户、单设备连接频率）
  B->>DV: 取认证上下文（缓存未命中才调用 ResolveDeviceAuthContext）
  B->>B: 验签与 et 窗口，通过后检查禁用、子设备直连、租户停用
  alt 本节点 UPLINK 不可提交（PubAck 连续失败或连接事件待发数超过阈值）
    B-->>D: CONNACK 0x88（3.1.1 为 0x03），不生成 epoch，不登记注册表，不产生连接事件信封
  end
  B->>V: SADD 节点会话索引 iot:node:{B}:sess（确认成功）
  B->>V: 一段 Lua：生成 epoch e，比较吊销水位与代标记，CAS 写会话
  alt SADD 或 CAS 失败，或 Valkey 不可用
    B-->>D: CONNACK 0x88（3.1.1 为 0x03）
  else 写入成功且旧会话在节点 A
    B->>A: iot.node.A.ctl NodeControl（KICK_SESSION，epoch e）
    A->>A: 旧连接断开 0x8E，发旧 epoch 的 DISCONNECT 信封（session_taken_over）
    A-->>B: NodeControlResult（KICKED，超时 2 s 不阻塞上线）
    B-->>D: CONNACK 0x00
    B->>U: UplinkEnvelope（CONNECT，epoch e），等 PubAck
    B->>B: CONNACK 后复核注册表，发 ConnectionTrace（CONNECTED）
    U->>P: 拉取
    P->>S: CancelTimers（防抖，max_version = e − 1）
    P->>E: DeviceEvent STATUS ONLINE（epoch e，mid = 信封 mid）
    P-)P: core 发布 rt.tenant.status
    P->>U: ack
    E->>H: 按 epoch 与状态秩合并落库
  end
```

- epoch 由 ADR-0020 约定 4 的 Lua 生成（`max(计数 + 1, Valkey TIME 微秒)`），对同一 ClientId 单调；同一段 Lua 按认证上下文的 `device_id` 比较吊销水位（ADR-0035 约定 4）。注册表条目登记 `device_id`、认证所用 `revision`、`node`、连接 ID 与 epoch（第 9.2 节）。
- 跨节点接管时，旧节点发出的旧 epoch `DISCONNECT`（`session_taken_over`，不防抖）产生的 OFFLINE 被 device 按 epoch 丢弃；同节点接管直接断开，不经 NATS。踢线丢失由节点对账兜底（ADR-0020 约定 4）。
- `CONNECT`、`DISCONNECT` 信封在节点内按连接顺序发布并等 PubAck，以同一 mid 持续重试直到确认；`CONNECT` 在提交时限（5 s）内未确认时断开该连接：MQTT 5 发 DISCONNECT 0x89（Server busy），3.1.1 直接关闭（`reason=uplink_unavailable`，协议 §11.7）。CONNACK 先于 `CONNECT` 信封写出，因此这里只能用 DISCONNECT 的原因码，不能用只属于 CONNACK 的 0x88。注册表条目只在该连接的 `DISCONNECT` 信封确认之后才删除，节点在两者之间崩溃时由第 5.3 节回收，不会出现「条目已删、离线事件未发」。
- UPLINK 不可提交时的准入（NATS 整体不可用等）：
  - connector 节点维护「UPLINK 可提交」状态。最近 N 次 PubAck 连续失败或超时，或本节点连接事件的待发数超过阈值时，判为不可提交；PubAck 恢复成功、且待发数降到阈值以下后恢复。N 与阈值由 connector 设计确定。
  - 不可提交期间，新连接在 `SADD` 节点会话索引与注册表 Lua 之前被拒绝：CONNACK 0x88（3.1.1 为 0x03，`reason=uplink_unavailable`），不生成 epoch，不登记注册表，不产生连接事件信封。被拒绝的连接计入协议 §11.6 的连接频率限制。
  - 待发队列：每个节点的连接事件待发数设上限，达到上限的唯一后果是触发上一条的拒绝准入；已产生的 `CONNECT`、`DISCONNECT` 信封一律不丢弃（丢弃 `DISCONNECT` 会留下幽灵在线），同一 ClientId 不同 epoch 的信封按连接顺序发出，不合并。已建立的连接每个最多有一对待发信封，因此待发数不超过「节点连接数 × 2」。
  - 恢复：积压的连接事件与新连接产生的连接事件共用同一发布速率上限，按批异步发布、批量等 PubAck；全部节点合计不超过上线、下线各约 1700 条/秒（每节点取 1700 ÷ 节点数），与第 13.1 节重连尖峰的口径相同，因此 UPLINK、TIMERS、scheduler 与 device-status 的容量核算不变；待发数降到阈值以下之前节点保持拒绝准入。
  - 指标与告警：`iot_connector_conn_events_pending`（待发数）、`iot_connector_connects_total{result="uplink_unavailable"}`（拒绝准入），见第 14 节。
- processor 不按 epoch 丢弃上行（ADR-0020 约定 4），只把 epoch 写进状态事件。

### 5.2 下线与离线防抖

```mermaid
sequenceDiagram
  autonumber
  participant C as connector
  participant U as UPLINK_p
  participant P as processor
  participant S as scheduler
  participant T as TIMERS
  participant V as Valkey 会话注册表
  participant E as EVENTS_p
  C->>U: UplinkEnvelope（DISCONNECT，epoch e，reason）
  C->>V: 信封确认后 CAS 删除 epoch 为 e 的条目
  U->>P: 拉取
  alt reason 不防抖或产品防抖为 0
    P->>E: STATUS OFFLINE（epoch e，mid = 信封 mid）
  else 需要防抖
    P->>S: ScheduleTimers（debounce，key = 设备，version = e，到期 = 接收时间 + 防抖）
    alt 登记生效或已被吸收
      S-->>P: CREATED、REPLACED、UNCHANGED 或 SUPERSEDED
    else 1 s 调用预算内仍 UNAVAILABLE 或 DEADLINE_EXCEEDED，或 scheduler 熔断打开
      P->>E: 降级：立即 STATUS OFFLINE（epoch e，mid = 信封 mid），计数并告警
    end
  end
  P->>U: ack
  Note over S,T: 到期前若 processor 处理了更大 epoch 的 CONNECT，定时器被取消
  S->>T: TimerFired（timer.processor.debounce）
  T->>P: processor-timer 拉取
  P->>V: 读会话（pkg/session）
  alt 存在 epoch 大于 e 的会话，且其上线时间 ≤ fire_time + 1 s
    P->>T: ack，不产出事件（防抖期内已重连）
  else 其余情况（无会话、epoch 不大于 e，或在计划到期之后才重连）
    P->>E: STATUS OFFLINE（epoch e，mid = 断开信封 mid，event_time = 断开时间）
    P->>T: ack
  end
```

- 需要防抖的 `reason`：`disconnect`、`keepalive_timeout`、`connection_lost`、`uplink_unavailable`、`protocol_error`、`node_drain`、`node_down`（协议 §11.7）。立即离线的：`session_taken_over`、`kicked`、`credential_reset`、`disabled`、`deleted`、`tenant_suspended`、`certificate_revoked`、`rate_limited`。P4 的 `SUB_LOGOUT(gateway_offline)` 按子设备产品防抖，其余 `SUB_LOGOUT` 原因立即离线（协议 §9.7）。
- 到期产出的 OFFLINE 沿用断开信封的 mid、epoch、reason、node 与接收时间（协议 §14.5），重投与重复到期得到同一条事件。
- 防抖登记的 `ScheduleTimers` 逐条结果：`CREATED`、`REPLACED`、`UNCHANGED` 表示登记生效，其中 `REPLACED` 是设备重连后再次断开时的正常结果（`CONNECT` 已以 `max_version = e − 1` 提升最高版本），也是回收者重复发出 `DISCONNECT(node_down)` 时的结果；`SUPERSEDED` 表示更大 epoch 的 `CONNECT` 已取消或取代这次登记，或该版本已到期、已取消，这时直接 ack，不产出 OFFLINE，不属于降级，也不计入 `iot_processor_debounce_degraded_total`。只有 `UNAVAILABLE`、`DEADLINE_EXCEEDED`、scheduler 熔断打开、`QUOTA_EXCEEDED` 与取不到产品配置才触发降级。
- scheduler 不可用时（`ScheduleTimers` 在第 8.1 节的 1 s 调用预算内经 `pkg/grpcx` 重试仍得到 `UNAVAILABLE` 或 `DEADLINE_EXCEEDED`，或 processor 侧的 scheduler 熔断已打开），需要防抖的 `DISCONNECT` 不 NAK、也不暂停分区，降级为立即产出 OFFLINE：epoch 为 e，mid、reason、event_time 沿用断开信封，计 `iot_processor_debounce_degraded_total` 并告警。同一 mid 的事件幂等：登记其实已经成功、只是响应丢失时，定时器到期产出的是同一条 OFFLINE；设备在防抖期内重连时，更大 epoch 的 ONLINE 覆盖这条 OFFLINE。代价是降级期间状态可能抖动（短暂显示离线），但不会出现幽灵在线，也不会让 NAK 的信封占用 `processor-uplink` 的 MaxAckPending。降级产出的 OFFLINE 在设备于防抖期内重连时会使 `status_log` 多一行，验收口径见第 12.7 节。登记结果为 `QUOTA_EXCEEDED`（第 8.2 节）与取不到产品配置（第 6.4 节）时按同样方式降级。scheduler 不可用对 command 的影响见第 12.5 节。
- 到期判定按计划到期时刻（D7）：processor-timer 读会话，只有同时满足「存在 epoch 大于 e 的会话」与「该会话的 `ConnectTime`（注册表 `ts`）≤ `TimerFired.fire_time` + 1 s」时才不产出；其余情况都按断开信封的 mid 产出 OFFLINE(e)，`event_time` 为断开时间，device 按 epoch 合并，不会覆盖新会话的 ONLINE。容差 1 s 取第 12.7 节的跨节点时钟偏差约束。因此判定结果与处理时刻无关：TimerFired 因 processor 崩溃等 AckWait 30 s 后重投、设备在此期间才重连时，仍产出这次超过防抖时长的断开对应的 OFFLINE。
- 已知偏差：设备在防抖期内重连、随后又断开，之后才发生 TimerFired 的重投或 DLQ 重放时，注册表中已没有防抖期内的那个会话，processor 会产出一条 OFFLINE(e)。这条事件的 epoch 小于已有的新会话状态，device 按 epoch 丢弃，不影响设备状态，只使 `status_log` 多一行；第 12.7 节的验收比较排除这一情形。`CONNECT` 在计划到期之后、定时器实际投递之前取消定时器的情形只在 scheduler 到期延迟时出现（P99 < 1 s），同样计入 1 s 容差。
- `CONNECT` 的 `CancelTimers` 尽力执行：失败（含 `DEADLINE_EXCEEDED` 与熔断打开时跳过）只计 `iot_processor_timer_cancel_failures_total`，不 NAK、不阻塞 ONLINE 的产出。未取消的旧定时器到期时，processor-timer 按上一条复核，设备在防抖期内重连的不产出事件（D7）。
- processor 侧的 scheduler 熔断（gobreaker，LAY-44）：连续失败或超时达到阈值后打开，打开期间需要防抖的 `DISCONNECT` 直接立即产出 OFFLINE，`CONNECT` 跳过 `CancelTimers` 并计数，不再逐批等待调用预算；半开时放行少量探测调用，成功后关闭。阈值与探测间隔由 processor 设计确定，熔断打开触发 `IotProcessorSchedulerCircuitOpen` 告警（第 14 节）。因此 scheduler 挂起或变慢时，一批消息最多阻塞一个 1 s 的调用预算，持续到熔断打开为止。
- processor-timer 到期复核读会话时，如果在 HandlerTimeout 内经 Valkey 客户端（`pkg/cache`）有限次重试后仍然出错，或 processor 侧的 Valkey 熔断已打开，就降级：直接按断开信封的 mid、epoch e、reason 与 `event_time` 产出 OFFLINE(e) 后 ack，不 NAK，也不进 DLQ。「会话不存在」或读到的 epoch 不大于 e 属于 D7 的正常判定，不算降级。降级计 `iot_processor_debounce_degraded_total{cause="session_read"}` 并触发 `IotProcessorTimerSessionDegraded` 告警（第 14 节）；Valkey 熔断的阈值由 processor 设计给出（第 17.1 节）。理由同 scheduler 降级：device 按 epoch 合并，设备已用更大 epoch 重连时这条 OFFLINE 被丢弃，不会覆盖新会话的 ONLINE，读会话只是为了少写 `status_log` 的一行；而且 Valkey 故障期间 connector 拒绝新上线（0x88，第 5.1 节），设备在防抖期内重连的情形本来就少。
- `iot_processor_debounce_degraded_total` 的 `cause` 标签：`scheduler`（scheduler 不可用、超时或熔断打开）、`quota`（登记结果 `QUOTA_EXCEEDED`）、`product_config`（取不到产品配置）、`session_read`（到期复核读会话失败）。
- EVENTS 整体故障（写满或流不可用，例如 TDengine 停机超过 EVENTS 的有效缓冲）时，processor-timer 发布 OFFLINE 失败，与 `processor-uplink` 共用 processor 进程级的 EVENTS 整体故障熔断并暂停拉取（第 6.4 节），已拉取与发布失败的消息留在本地续期、不 NAK（第 16.1 节），积压留在 TIMERS（1 GiB、7 d），不进入 DLQ。恢复后按 `fire_time` 判定，结果不受延迟影响（D7），同一 mid 的 OFFLINE 幂等，因此防抖到期的 OFFLINE 在恢复后补出。

以下为 processor 视角的设备连接状态（device 的合并规则不变：epoch 大者为准，同 epoch 按 ONLINE < SLEEP < OFFLINE）。

```mermaid
stateDiagram-v2
  state "离线" as Offline
  state "在线" as Online
  state "防抖中" as Debouncing
  [*] --> Online : CONNECT（产出 ONLINE）
  Online --> Debouncing : 需防抖的 DISCONNECT（登记定时器）
  Online --> Offline : 不防抖的 DISCONNECT（立即 OFFLINE）
  Debouncing --> Online : 更大 epoch 的 CONNECT（取消定时器，只产出新 ONLINE）
  Debouncing --> Offline : 定时器到期，计划到期前没有更大 epoch 的上线（产出 OFFLINE）
  Online --> Online : 更大 epoch 的 CONNECT（接管）
  Offline --> Online : CONNECT
```

### 5.3 节点宕机回收

```mermaid
sequenceDiagram
  autonumber
  participant L as connector 回收者（选主）
  participant V as Valkey
  participant U as UPLINK_p
  participant P as processor
  participant E as EVENTS_p
  L->>V: 周期检查节点索引中的租约（每 5 s）
  V-->>L: 节点 A 租约已过期
  loop 节点 A 的会话索引，按批异步发布、批量等 PubAck，限速
    L->>V: 读条目，确认仍属于节点 A 且 epoch 未变
    alt 仍属于节点 A 的直连会话（gw 为空）
      L->>U: UplinkEnvelope（DISCONNECT，reason = node_down，node = A，原 epoch，receive_time = A 的租约到期时间）
      L->>V: 信封确认后按 epoch CAS 删除条目，成功后再 SREM 索引成员
    else 仍属于节点 A 的子设备会话（gw 非空，P4）
      L->>U: UplinkEnvelope（SUB_LOGOUT，reason = gateway_offline，device_id = 子设备，gateway_id = gw，node = A，原 epoch，receive_time = A 的租约到期时间）
      L->>V: 信封确认后按 epoch CAS 删除条目，成功后再 SREM 索引成员
    else 条目不存在或已被新会话取代
      L->>V: 只删除索引成员
    end
  end
  L->>V: 节点 A 清理完成后移出节点索引
  U->>P: 按第 5.2 节防抖，到期产出 OFFLINE（node_down；子设备为 gateway_offline）
  P->>E: STATUS OFFLINE
```

- 子设备会话（P4）：网关所在节点被 kill -9 后，协议 §9.4 的级联下线（先发网关 `DISCONNECT`，再逐个发子设备 `SUB_LOGOUT(gateway_offline)`）没有节点执行，由回收者代为执行：对条目 `gw` 非空的会话发 `UplinkEnvelope(kind = UPLINK_KIND_SUB_LOGOUT, reason = gateway_offline)`，`device_id` 为子设备，`gateway_id` 为条目的 `gw`，`node` 为被回收节点，`epoch` 为条目原 epoch，`receive_time` 为该节点在 `iot:node:index` 中记录的租约到期时间；信封确认后同样按 epoch CAS 删除条目，再 `SREM` 索引成员。processor 按第 5.2 节的原因表以子设备产品的防抖处理（协议 §9.7、§14.5），不新增事件类型或原因。网关自身的条目仍发 `DISCONNECT(node_down)`。各设备按 `device_id` 分区，网关 `DISCONNECT` 与子设备 `SUB_LOGOUT` 之间不要求跨设备顺序。
- 节点租约 TTL 15 s、每 5 s 续约；回收者经 `pkg/leader`（键 `reaper.connector`，MQ 第 13 节）选主。被 kill -9 的节点上的设备通常会立即在其他节点重连，CAS 已被新会话覆盖，回收者不为它们发离线信封。
- 回收者发出的 `DISCONNECT` 信封 `receive_time` 取节点索引 `iot:node:index` 中记录的该节点租约到期时间，因此防抖从租约到期时刻起算，重复回收得到同一个到期时间。
- 回收速率：下界为单个节点 5 万会话在 30 s 内回收完（约 1700 条/秒）；上界为第 13.1 节重连尖峰的容量核算（约 1700 条/秒，对应 TIMERS 与 scheduler 的登记能力），提高速率必须同步修订第 13.2、13.3 节的 TIMERS 与 scheduler 容量。回收者按批异步发布、批量等 PubAck，不逐条同步等待；具体批大小与速率由 connector 设计结合压测确定，以 `iot_connector_reaped_sessions_total` 与「回收者积压」告警（第 14 节）为证据。
- 节点会话索引与会话条目的 hash tag 不同（第 9.1 节），不能在同一段 Lua 中原子更新，由以下顺序保证「条目指向本节点就一定在本节点的索引中」：
  1. 节点启动、接受连接之前，先写节点租约 `iot:node:<node>` 并登记到 `iot:node:index`。
  2. 设备上线时，先对 `iot:node:{<node>}:sess` 执行 `SADD` 并确认成功，再执行注册表 Lua（epoch、吊销水位、CAS 写条目）；`SADD` 失败按注册表不可用处理，回 CONNACK 0x88（3.1.1 为 0x03）。
  3. 正常断开与回收都分两步：先按 epoch CAS 删除条目，成功后再 `SREM` 索引成员；两步之间崩溃只会留下多余的索引成员。
  4. 回收者遇到索引中有、但条目不存在或不属于本节点及该 epoch 的成员时，只删除索引成员，不发信封。
  5. 两类键在 Cluster 下位于不同分片，Valkey 故障切换可能只丢失其中一类写入（ADR-0017、ADR-0020），对账补写条目时也不经过第 2 步。因此 connector 每轮周期对账（ADR-0020 约定 4，默认 30 s）先用 pipeline 把本节点全部本地会话的 `pk.dn` 批量 `SADD` 到 `iot:node:{<node>}:sess`（幂等，包括条目正常的会话），确认成功后再执行约定 4 的比对与覆盖 Lua；`SADD` 失败按「对账读取出错」处理，跳过本轮。节点续约每 5 s 用不带 `XX` 的 `ZADD` 把本节点与新的租约到期毫秒写入 `iot:node:index`，节点索引成员丢失后在下一次续约时补回。
- 回收者重启或切换后从节点索引继续；同一会话可能收到两条 `DISCONNECT(node_down)`（mid 不同、epoch 相同），后一次登记得到 `REPLACED`（定时器尚未到期）或 `SUPERSEDED`（已到期），processor 都直接 ack（第 5.2 节），device 以（epoch, 状态）吸收。
- 节点在租约过期后恢复（长时间 GC 停顿、网络分区）：发现自身租约已被回收时，断开本节点全部连接后以新的节点实例 ID 重新注册，不复用已回收的条目。
- 剩余风险：只有在 Valkey 丢失写入之后、下一轮对账完成之前（不超过对账周期 30 s）节点宕机，回收者才会漏掉会话；这些设备如果不再重连，状态会停留在 ONLINE。是否增加在线状态巡检列为开放问题（第 17.2 节）。

### 5.4 属性与事件上报

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant C as connector
  participant U as UPLINK_p
  participant P as processor
  participant V as Valkey 去重窗口
  participant E as EVENTS_p
  participant T as TRACE_p
  participant W as data-writer
  D->>C: PUBLISH QoS1 thing/property/post
  C->>U: UplinkEnvelope（PUBLISH，mid，Nats-Msg-Id = mid）
  U-->>C: PubAck
  C-->>D: PUBACK 0x00（按接收顺序）
  U->>P: 批量拉取
  P->>V: 查去重窗口（设备、method、id、报文摘要）
  alt 命中
    P-)C: iot.down.node（SYSTEM_REPLY，与首次相同的 code）
  else 未命中
    P->>P: 时间戳校验，物模型校验，标准化
    P->>E: DeviceEvent PROPERTY 或 EVENT（批量异步，等全部 PubAck）
    P->>T: MessageTrace（失败只计指标）
    P->>V: 记录去重窗口（code）
    P-)P: core 发布 rt.tenant.prop
    P-)C: iot.down.node（SYSTEM_REPLY post_reply，sys.ack = 1 时）
  end
  P->>U: ack
  E->>W: data-writer-tdengine 写 prop_pid 或 event
  E->>W: data-writer-latest 按事件时间 LWW 写最新值
  T->>W: data-writer-trace 写 msg_log
```

- 去重只对带报文 `id` 的系统 Topic 请求与应答生效，键的定义与适用范围见第 9.1 节；自定义 Topic、模拟信封、无法解析或没有 `id` 的报文不去重。
- 提交点：设备侧 PUBACK 在 UPLINK PubAck 之后（ADR-0008、ADR-0020）；processor 在 EVENTS 全部 PubAck 之后才发应答并 ack UPLINK；EVENTS 发布失败时不发应答，按第 6.4 节区分整体故障（暂停拉取）与单条失败（NAK）。
- 时间戳非法（协议 §4.6：早于 2000-01-01 或无法解析）按数据点判定：严格模式下整条报文应答 6109、不产出事件；宽松模式下丢弃该数据点并记入 `PropertyReport.dropped`（`property/post` 记标识符，`batch/post` 按 `{identifier}@{time}` 记录），其余数据点照常产出，应答 200。报文顶层 `ts` 无法解析时整条应答 6109。
- 物模型校验失败（严格模式）、报文格式错误：不产出事件，应答错误码（6101～6108、400、460）。以上设备报文错误都记 `MessageTrace` 后 ack，不进 DLQ；只有信封解码失败等平台侧不可恢复错误用 `mq.Permanent` 进 DLQ。
- 物模型中不存在的标识符触发 `pkg/productclient` 的按失败复核（每副本每 productKey 每 10 s 最多 1 次，ADR-0033 约定 2）。
- `batch/post` 的拆分：
  - 粒度：`properties` 按 `sample_time`（数据点的 `time`）分组，每组产出一条 PROPERTY，`points` 含该时间的全部标识符；`events` 的每个数据点产出一条 EVENT。
  - 顺序（决定派生 mid 的序号）：PROPERTY 组按该时间在报文中首次出现的顺序排在前；EVENT 随后，按标识符出现顺序与数组下标排列。按拆分顺序从 0 编号，第 0 条沿用信封 mid，第 i 条（i ≥ 1）为 `Derive(信封 mid, i)`（第 6.6 节）。
  - 时间：拆出的 PROPERTY 的 `event_time` 取该组 `sample_time`（越界时按协议 §4.6 改用 `receive_time`），`backfill` 与 `event_time_corrected` 按该组时间逐组判定，这是「PROPERTY 的 `event_time` 取报文 `ts`」的例外（第 7.4 节）；EVENT 按自身 `time` 判定。
  - `dropped`：宽松模式下 `PropertyReport.dropped` 只放在第一条产出的 PROPERTY 中，同时写入 `MessageTrace`；没有 PROPERTY 产出时只写入 `MessageTrace`。全部数据点都被丢弃时不产出事件，应答仍为 200 并带 `data.dropped`。
- 遗嘱消息是 `properties["mqtt.will"] = "1"` 的 `PUBLISH` 信封，按其 Topic 处理（通常为事件上报），先于该连接的 `DISCONNECT` 信封发布（协议 §11.3）。

### 5.5 属性设置（异步）、离线排队与补发

```mermaid
sequenceDiagram
  autonumber
  participant G as 调用方（apigw）
  participant M as command
  participant V as Valkey（会话只读，离线队列）
  participant C as connector
  participant D as 设备
  participant U as UPLINK_p
  participant P as processor
  participant E as EVENTS_p
  G->>M: 设置属性（异步）
  M->>M: ResolveDeviceTargets 授权，物模型校验（只读属性返回 6104）
  M->>M: 一个事务：指令记录 CREATED、cmd 事件（mq_outbox）与 expire 定时器登记意图（意图表，key = mid，到期 = expire_time）
  M->>V: pkg/session 查会话所在节点
  alt 有会话
    M->>C: iot.down.node（PROPERTY_SET，mid = 报文 id），请求-应答
    C->>D: PUBLISH QoS1 thing/property/set
    C-->>M: DeliveryAck WRITTEN
    M->>M: 状态 SENT
  else 无会话，或回执 NO_SESSION、ERROR（node_draining）
    M->>V: 入 iot:cq 队列（TTL = 指令有效期，队列已满按 offline_queue_policy 处理），状态 QUEUED，等待上线补发
    M->>V: 入队后复核会话：出现（更新的）会话时按其 epoch 登记 resend
  else 回执 NOT_SUBSCRIBED、RATE_LIMITED、暂时性 ERROR（send_quota_exhausted、publish_failed），或超时后同一 mid 重试一次仍未知
    M->>V: 入 iot:cq 队列（同上）；一个事务：状态 QUEUED、attempts 与 retry 定时器登记意图（key = mid，version = attempts）
  else 回执 EXPIRED
    M->>M: 状态 EXPIRED，同一事务写 expire 取消意图
  else 回执永久性 ERROR
    M->>M: 状态 FAILED（error_reason），同一事务写 expire 取消意图
  end
  D-->>C: PUBACK
  C->>U: UplinkEnvelope（DELIVERED，downlink_mid）
  U->>P: 拉取
  P->>E: DeviceEvent DELIVERY
  E->>M: command-delivery：状态 DELIVERED
  D->>C: thing/property/set_reply
  C->>U: UplinkEnvelope（PUBLISH）
  U->>P: 拉取
  P->>E: DeviceEvent REPLY（command_mid）
  E->>M: command-reply：状态 SUCCEEDED 或 FAILED，发 cmd 事件与 rt.tenant.cmd
```

补发：

```mermaid
sequenceDiagram
  autonumber
  participant E as EVENTS_p
  participant M as command
  participant S as scheduler
  participant T as TIMERS
  participant V as Valkey
  participant C as connector
  E->>M: command-status：STATUS ONLINE（epoch e）
  M->>V: 该设备队列非空，或该队列的代标记已失效（需按 PG 重建）时才继续
  M->>S: ScheduleTimers（resend，key = 设备，version = e，到期 = 上线 + 5 s）
  alt UNAVAILABLE、DEADLINE_EXCEEDED、QUOTA_EXCEEDED 或 scheduler 熔断打开
    M->>M: 写 resend 登记意图（唯一键（设备, epoch），ON CONFLICT DO NOTHING）后 ack，由定时器登记者补登记
  end
  S->>T: TimerFired（timer.command.resend）
  T->>M: command-timer 拉取
  M->>V: pkg/session 读会话，epoch 仍为 e 才补发
  loop 按入队顺序，每设备 5 条/秒
    M->>M: 结果未知且超出设备下行去重窗口的指令：置 FAILED（DELIVERY_UNKNOWN）并出队，不补发
    M->>C: iot.down.node（指令），请求-应答
    alt WRITTEN
      C-->>M: 出队，状态 SENT
    else NOT_SUBSCRIBED、RATE_LIMITED、暂时性 ERROR，或超时后仍未知
      C-->>M: 留在队列，attempts 与 retry 登记意图同一事务写入（5、10、20、40 s，之后每 60 s）
    else EXPIRED
      C-->>M: 出队，状态 EXPIRED
    else 永久性 ERROR
      C-->>M: 出队，状态 FAILED（error_reason 按 detail 映射）
    else NO_SESSION 或 ERROR（node_draining）
      C-->>M: 留在队列，停止本轮
    end
  end
```

- 回执语义（协议 §14.4、ADR-0020 约定 5）：`WRITTEN` 之后没有「已送达」的下行不得当作未投递重试；`RATE_LIMITED`、`ERROR` 保证未写入；`ERROR` 按 `detail` 区分暂时性与永久性。请求超时（2 s）或 no responders 视为结果未知与无会话：重新查会话后用同一 mid 重试一次，设备按协议对 10 分钟内重复的下行 `id` 返回上次结果。
- 结果未知的异步指令：command 在 PG 记录首次结果未知的下发时间（列名由 command 设计确定），进入 QUEUED 并在同一事务写 retry 登记意图（key = 指令 mid，version = `attempts`），设备一直在线时也会按退避重试。补发前（retry 到期或上线补发）检查该时间：距今超过协议 §4.9 的 10 分钟设备去重窗口时，所有类型都不再用同一 `id` 补发，用条件更新置 FAILED（`error_reason = DELIVERY_UNKNOWN`）并出队，避免设备重复执行。结果未知期间收到 DELIVERY 或应答时按第 5.7 节转移并出队，不再补发。
- 同一设备的 `PROPERTY_SET` 后写者生效：retry 按指令 mid 独立到期，与入队顺序无关，较早创建、结果未知的设置在较晚的设置成功之后补发，会把属性改回旧值。command 设计在以下两种做法中选定一种，列入第 17.1 节：
  - 补发前复核：`PROPERTY_SET` 补发前（retry 到期或上线补发）用条件查询判断同一设备是否有 `create_time` 更晚、且已进入 SENT 及之后状态的 `PROPERTY_SET`；有则用条件更新置 FAILED 并出队，不补发（`error_reason` 的命名由 command 设计确定并登记错误码）。
  - 按队列排序：设备的离线队列非空时，新的异步指令一律入队，排在已有指令之后，不直接下发。
- 入队后复核会话：异步指令入队（或补发时留在队列）而不登记 retry 的三种情形（无会话、回执 `NO_SESSION`、回执 `ERROR`（`node_draining`），含补发时这两种回执使本轮停止）都依靠 ONLINE 触发的 resend 补发，而 `command-status` 只在队列非空时登记 resend。设备刚迁移到新节点时，新会话的 ONLINE 可能先于这次入队被 `command-status` 处理（当时队列为空而跳过），指令就会在设备在线期间一直停在 QUEUED。因此：
  - 入队写入 Valkey 之后（不是之前），command 经 `pkg/session` 再读一次会话。「无会话」情形下读到任意会话、`NO_SESSION` 与 `node_draining` 情形下读到与下发时不同的会话（epoch 更大）时，按该会话的 epoch 登记 resend。
  - 登记与 `command-status` 使用同一个（设备, epoch）幂等键，结果 `CREATED`、`REPLACED`、`UNCHANGED`、`SUPERSEDED` 都算完成；`ScheduleTimers` 失败时按 `command-status` 的方式降级，以 `ON CONFLICT DO NOTHING` 写 resend 登记意图。
  - 正确性：connector 先 CAS 写会话、再发 ONLINE 的 `CONNECT` 信封（第 5.1 节），所以 `command-status` 检查队列时如果这次入队还没写入，入队之后的这次读取一定能看到新会话；反之 `command-status` 能看到入队结果并登记 resend。两条路径至少有一条登记，重复登记按（设备, epoch）幂等。
  - 不采用「`command-status` 对每次 ONLINE 都登记 resend、不检查队列」：同样能关闭这个竞态，但 10 万连接规模下每次上线都多一个定时器。
- 离线队列只在 command（协议 §11.5）：connector 不缓存下行；同步服务调用与属性获取不进队列。入队时队列已满，按产品 `offline_queue_policy` 处理：
  - `DROP_OLDEST`：被淘汰的最旧记录先在 PG 中用条件更新从 QUEUED 置 FAILED（`error_reason = QUEUE_EVICTED`）并照常发 `cmd` 事件，成功后才从 Valkey 删除，因此按第 12.5 节从 PG 重建队列时不会把被淘汰的指令放回去。
  - `REJECT_NEWEST`：新记录从 CREATED 置 FAILED（`error_reason = QUEUE_FULL`），北向调用得到相应错误。
  - 两个 reason 的最终命名由 command 设计确定并登记错误码（第 17.1 节），须符合 `CommandRecord.error_reason` 的格式。
- 定时器登记意图（第 12.1 节）：command 的定时器由 command 库内的意图表保证最终登记或取消，由「定时器登记者」处理；除 `resend` 外，意图都与对应的状态变化在同一 PG 事务中写入：
  - `expire`：创建异步指令时，与指令记录、`cmd` 事件（`mq_outbox`）同一事务写登记意图（key = mid，到期 = `expire_time`）；异步指令进入终态（SUCCEEDED、FAILED、EXPIRED、CANCELED）时，同一事务写「取消 expire（key = mid，`max_version` = 0）」意图，登记者批量调用 `CancelTimers`，`CANCELED`、`NOT_FOUND`、`KEPT_NEWER` 都算完成。迟到的 expire 到期仍由 `command-timer` 的条件更新吸收为空操作。
  - `rrpc`：创建同步调用时与指令记录同一事务写登记意图；请求副本另在提交后直接登记以缩短时延（第 5.6 节）。rrpc 在 30 s 内到期，终态时不写取消意图，由 `command-reply` 直接取消（失败只计数）。同步调用的 TIMEOUT 通常由等待副本在超时时直接写入（第 5.6 节），rrpc 定时器只在等待副本崩溃或未完成超时写入时兜底，到期处理仍是条件更新，通常为空操作。
  - `retry`：进入 QUEUED，以及 retry 到期后再次失败时，状态转移、`attempts` 与 retry 登记意图（key = mid，version = `attempts`）同一事务写入；请求路径可在提交后直接登记一次以缩短时延，与登记者重复时得到 `UNCHANGED`。retry 最长 60 s 内到期，不写取消意图。
  - `resend`：`command-status` 先直接调用 `ScheduleTimers`；遇到 `UNAVAILABLE`、`DEADLINE_EXCEEDED`、`QUOTA_EXCEEDED` 或 scheduler 熔断打开时不 NAK，按唯一键（设备, epoch）写一行 resend 登记意图（`INSERT … ON CONFLICT DO NOTHING`）后 ack，由登记者在 scheduler 恢复后补登记；到期处理照旧复核会话 epoch。因此 `command-status` 不会因 scheduler 不可用进入 DLQ。直接登记的结果中，`CREATED`、`REPLACED`（新 epoch 登记 resend 的正常情况）与 `UNCHANGED`（重复）表示登记生效；`SUPERSEDED`（较旧的 ONLINE 迟到，或该 epoch 的 resend 已到期）直接 ack。这几种情况都不写 resend 意图，也不 NAK。
- 定时器登记者读取未完成的意图，批量调用 `ScheduleTimers` / `CancelTimers`，按条目结果标记完成：登记得到 `CREATED`、`REPLACED`、`UNCHANGED` 或 `SUPERSEDED`（该版本已到期或已取消）的意图标为完成；失败时按退避重试，计指标并告警；收到整批 `INVALID_ARGUMENT` 时按 `field.timers[i]` 定位出错的意图，把它隔离（标记并告警，不再参与批量登记），其余意图重新组批登记，不整批反复退避；条目结果为 `QUOTA_EXCEEDED` 时只把该租户的意图隔离出批量登记，按租户退避重试并告警（`iot_command_timer_quota_exceeded_total`），同批其他租户照常完成，期间该租户的指令由终结扫描兜底。登记者跨租户组批，一个租户超限或出错不阻塞其他租户。登记方的业务上限必须严格小于 scheduler 的 `fire_time` 上限（现在加 7 天再加 1 小时，第 8.2 节）：`expire` 定时器的 `fire_time` 等于 `expire_time`，异步指令有效期最多 7 天（协议 §5.5），落在上限之内，余下的 1 小时吸收 command 与 scheduler 之间的时钟偏差与登记延迟。定时器按（身份, 版本）幂等，重复登记得到 `UNCHANGED`。登记者经 `pkg/leader` 选主，可与 `outbox.command` 共用一个 leader 循环，也可单独用一个租约键，由 command 设计决定，单独用键时同步补进第 11.1 节与 MQ-65 的授权表。scheduler 不可用时异步指令照常提交与入队，全部定时器（含 retry、resend）在 scheduler 恢复后由登记者补登记，期间由终结扫描兜底。
- 终结扫描：command 经 `pkg/leader` 选出的副本每 30 s 按 (state, deadline) 索引扫描未终结、且已超过截止时间加宽限 30 s 的记录，用条件更新置 TIMEOUT（同步，截止时间 = 创建时间 + 超时）或 EXPIRED（异步，截止时间 = `expire_time`，同时出队）；超过 5 s 仍为 CREATED 的异步记录，由同一扫描按回执语义重新投递或入队，`attempts` 达到上限后置 FAILED。即使定时器全部丢失，记录停留在未终结状态的时长也有上界。周期、宽限与索引由 command 设计确定（第 17.1 节）。

### 5.6 同步服务调用与属性获取

```mermaid
sequenceDiagram
  autonumber
  participant G as 调用方（apigw）
  participant M as command（处理请求的副本）
  participant S as scheduler
  participant C as connector
  participant D as 设备
  participant P as processor
  participant E as EVENTS_p
  participant R as command 消费者（任一副本）
  G->>M: 调用服务（同步，超时 ≤ 30 s）
  M->>M: 授权与物模型校验，一个事务写指令记录 CREATED、cmd 事件（mq_outbox）与 rrpc 定时器登记意图（意图表）
  M->>S: ScheduleTimers（rrpc，key = mid，到期 = 现在 + 超时；与定时器登记者的登记重复时得到 UNCHANGED）
  alt scheduler 不可用或该条 QUOTA_EXCEEDED
    M-->>G: 记录置 FAILED，返回 UNAVAILABLE（不下发）
  end
  M->>M: core 订阅 iot.rpc.reply.mid
  M->>C: iot.down.node（SERVICE_INVOKE），请求-应答
  alt 无会话或非 WRITTEN 回执
    C-->>M: 立即失败（error_reason 写明原因），取消定时器
  else WRITTEN
    C->>D: PUBLISH QoS1 thing/service/sid
    D->>C: thing/service/sid_reply
    C->>P: 经 UPLINK
    P->>E: DeviceEvent REPLY
    E->>R: command-reply 记录结果（状态 SUCCEEDED 或 FAILED）
    R-)M: core 发布 iot.rpc.reply.mid（REPLY 事件）
    R->>S: CancelTimers（rrpc，key = mid）
    M-->>G: 返回服务输出
  end
  opt 等待副本超时先到
    M->>M: 一个 PG 事务：条件更新 CREATED、SENT、DELIVERED → TIMEOUT，经 mq_outbox 写 cmd 事件
    alt 更新成功
      M-->>G: 返回 TIMEOUT
    else 条件更新落空（应答已先记录）
      M->>M: 读取记录
      M-->>G: 返回已记录的结果（SUCCEEDED 返回服务输出，FAILED 返回对应错误）
    else PG 不可用
      M-->>G: 返回 TIMEOUT，计数并告警，记录交给 rrpc 定时器或终结扫描
    end
    S->>R: TimerFired 经 TIMERS 到 command-timer：条件更新，通常为空操作，只在等待副本崩溃或未完成写入时兜底置 TIMEOUT
  end
```

- 属性获取同为同步语义：设备离线直接失败；`get_reply` 先产出 REPLY 事件、再产出 PROPERTY 事件（两者的 `event_time` 与 PROPERTY 各点的 `sample_time` 都取信封 `receive_time`，第 7.4 节），mid 按第 6.6 节的全局产出顺序编号，单独的 `get_reply` 报文即 REPLY 为信封 mid、PROPERTY（产出时）为 `Derive(信封 mid, 1)`。
- `get_reply` 的产出条件（含 `down_raw_reply` 与 `up_raw` 解码出的 `thing.property.get` 应答）：
  - 一律产出 REPLY，不受下面任何校验结果影响。
  - PROPERTY 只在同时满足以下条件时产出：应答 `code` = 200；`data` 是对象；至少有一个取值通过物模型校验。
  - `data` 中的取值逐个按直接取值解析、按物模型校验，不受产品严格或宽松模式影响：不合法的标识符列入 `PropertyReport.dropped` 与 `MessageTrace`，其余取值照常写入。6109 不适用（时间取信封 `receive_time`）；该 Topic 不应答设备，校验错误不回给设备。
  - 不产出 PROPERTY 时不占用 mid 编号，按第 6.6 节由实际产出的事件依次编号。物模型中不存在的标识符与属性上报一样，触发 `pkg/productclient` 的按失败复核。
- 超时（协议 §5.5「超时先到则标记 TIMEOUT」）：等待副本自身超时时，在一个 PG 事务中用条件更新把记录从 CREATED、SENT、DELIVERED 置为 TIMEOUT，同一事务经 `mq_outbox` 写 `cmd` 事件，更新成功后才返回 TIMEOUT。条件更新落空说明应答已先记录：读取记录，返回已记录的结果（SUCCEEDED 返回服务输出，FAILED 返回对应错误），这也覆盖了 core `iot.rpc.reply.{mid}`（至多一次投递）丢失的情况。PG 不可用时返回 TIMEOUT，计 `iot_command_rrpc_timeout_write_failures_total` 并告警，记录交给 rrpc 定时器或终结扫描。因此调用方拿到的结果总与记录的终态一致。
- 超时后才到的应答只记录，不再返回调用方：记录已为 TIMEOUT 时，`command-reply` 以条件更新（TIMEOUT 且尚未记录应答）只附加应答内容（`reply_code`、`reply_message`、`output_json`），状态不变，同一事务经 outbox 写 `cmd` 事件（`revision` 加 1），不发布 `iot.rpc.reply.{mid}`。记录的终态以先写入者为准。
- 同步指令不进离线队列：回执为 NO_SESSION、NOT_SUBSCRIBED、RATE_LIMITED、EXPIRED 或任意 ERROR 时，记录直接置 FAILED，`error_reason` 写明原因（如 `DEVICE_OFFLINE`、`RATE_LIMITED`）。请求超时后同一 mid 重试一次仍未知时，下行可能已写出，记录保持 CREATED，等待应答，或由等待副本超时时置 TIMEOUT（上一条）。

### 5.7 指令状态

command 的指令记录状态，`cmd` 事件与 `cmd_log` 都携带这里的状态（`CommandRecord.state`）。

```mermaid
stateDiagram-v2
  state "已创建" as Created
  state "排队中" as Queued
  state "已投递" as Sent
  state "已送达" as Delivered
  state "成功" as Succeeded
  state "失败" as Failed
  state "超时" as Timeout
  state "已过期" as Expired
  state "已取消" as Canceled
  [*] --> Created
  Created --> Sent : 回执 WRITTEN
  Created --> Queued : 异步，无会话或回执 NO_SESSION、NOT_SUBSCRIBED、RATE_LIMITED、暂时性 ERROR、结果未知
  Created --> Failed : 同步，无会话、任意非 WRITTEN 回执、结果未知期间收到应答非 200、rrpc 定时器登记失败（scheduler 不可用、超时、熔断打开或该条 QUOTA_EXCEEDED，不下发），或 EncodeRaw 平台侧故障、按池熔断打开；异步，永久性 ERROR、终结扫描重投达到 attempts 上限，或入队时队列已满且策略为 REJECT_NEWEST（QUEUE_FULL）
  Created --> Expired : 异步，回执 EXPIRED，或仍为 CREATED 时到达有效期（expire 定时器到期或终结扫描）
  Created --> Timeout : 同步，结果未知时等待副本超时，或副本崩溃后 rrpc 定时器到期、终结扫描
  Created --> Delivered : 同步，结果未知期间收到 DELIVERY
  Created --> Succeeded : 同步，结果未知期间收到应答 200
  Queued --> Sent : 补发 WRITTEN
  Queued --> Delivered : 结果未知期间收到 DELIVERY（出队）
  Queued --> Succeeded : 结果未知期间收到应答 200（出队）
  Queued --> Failed : 补发回执为永久性 ERROR；按 DROP_OLDEST 被淘汰（QUEUE_EVICTED）；结果未知超出设备去重窗口（DELIVERY_UNKNOWN）；结果未知期间收到应答非 200；PROPERTY_SET 补发前已被更晚的设置取代（第 5.5 节，command 设计选定该规则时）（均出队）
  Queued --> Expired : 到达有效期或补发回执 EXPIRED
  Queued --> Canceled : 用户取消
  Sent --> Delivered : DELIVERY 事件
  Sent --> Succeeded : 无需应答，且 QoS0、降级或已写出无回执
  Delivered --> Succeeded : 应答 200 或无需应答
  Sent --> Succeeded : 应答 200
  Sent --> Failed : 应答非 200
  Delivered --> Failed : 应答非 200
  Sent --> Timeout : 同步，等待副本超时，或副本崩溃后 rrpc 定时器到期、终结扫描
  Delivered --> Timeout : 同步，等待副本超时，或副本崩溃后 rrpc 定时器到期、终结扫描
  Sent --> Expired : 异步，到达有效期仍无应答
  Delivered --> Expired : 异步，到达有效期仍无应答
  Succeeded --> [*]
  Failed --> [*]
  Timeout --> [*]
  Expired --> [*]
  Canceled --> [*]
```

- 归属校验：`command-reply` 与 `command-delivery` 按（`tenant_id`, `device_id`, `command_mid`）定位指令记录，`tenant_id` 与 `device_id` 取自 `DeviceEvent` 信封（来自认证上下文，设备不可伪造）。`command_mid` 来自设备报文的 `id`（DELIVERY 来自 connector 的 `downlink_mid`），内容由设备控制，只有核对归属后才可信（SEC-52）。记录不存在，或记录的目标设备与信封不符时按不存在处理：计 `iot_command_reply_unmatched_total`，直接 ack，不改状态、不写 outbox、不发布 `iot.rpc.reply.{mid}`。数字 ID 兼容模式下，经同一设备的键 `iot:cq:<tenant32>:{<device32>}:nid`（第 9.1 节）把报文 `id` 映射回 mid，未命中同样按不存在处理。
- 模拟事件：`command-reply` 与 `command-delivery` 遇到 `simulated = true` 的事件直接 ack 并计数，不改指令状态，也不发布 `iot.rpc.reply.{mid}`（第 5.13 节）。
- 应答可能先于 DELIVERY 事件到达（两者是不同消息），终态之后到达的 DELIVERY 只更新送达时间，不改变状态。结果未知期间到达的 DELIVERY 与应答按 SENT 处理：同步指令（保持 CREATED）与异步指令（QUEUED，同时出队）都一样，因此 `command-reply`、`command-delivery` 的条件键允许来源状态为 CREATED、QUEUED、SENT、DELIVERED（`command-reply` 另对 TIMEOUT 且尚未记录应答的记录只附加应答内容，第 5.6 节）。结果未知但实际已送达的异步指令因此不会再被补发。
- 异步指令的超时就是指令有效期（协议 §5.5）：已投递或已送达、到有效期仍无应答的异步指令置 EXPIRED，与离线排队到期相同；TIMEOUT 只用于同步调用。
- 自定义 Topic 下行与透传下行没有设备应答时按实际回执判定：请求 QoS0，或请求 QoS1 但回执 `WRITTEN` 带 `detail = qos0_or_downgraded`（设备以 QoS0 订阅导致降级）或 `written_without_receipt`（已写出但不跟踪 PUBACK），在 WRITTEN 时成功；其余 QoS1 在 DELIVERED 时成功。需要设备应答的指令不受影响，仍按应答、超时或有效期终结，只是不记录送达时间。广播只在 command 的 PG 记录中统计各节点写出数（`DeliveryAck.recipient_count`），不产生 `cmd` 事件，也不产生 DELIVERED（第 7.2 节）。

### 5.8 广播

```mermaid
sequenceDiagram
  autonumber
  participant G as 调用方
  participant M as command
  participant V as Valkey 节点索引
  participant C1 as connector 节点 1
  participant C2 as connector 节点 N
  G->>M: 广播（productKey，path，QoS0 或 QoS1）
  M->>M: 校验权限码、产品租户归属、数据范围 = ALL、path，每产品每秒 1 次（iot:rl:command）
  M->>V: pkg/session 列出存活节点
  par 每个节点
    M->>C1: iot.down.1（CUSTOM，device_id 为空，/broadcast/pk/path）
    C1-->>M: DeliveryAck WRITTEN（recipient_count）
  and
    M->>C2: iot.down.N（同一 mid）
    C2-->>M: DeliveryAck WRITTEN（recipient_count）
  end
  M-->>G: 广播结果（各节点写出数之和）
```

- 授权：
  - 广播是北向写操作，经 `pkg/authz` 校验 command 设计登记的广播权限码（SEC-53）。
  - productKey 经 `pkg/productclient`（`ByProductKey` 键）解析，所得 `tenant_id` 必须等于认证主体的租户（SEC-51、SEC-52）；产品不存在、有墓碑或属于其他租户时，一律返回与「产品不存在」相同的 `NOT_FOUND`。
  - 广播作用于该产品的全部在线设备，无法按调用方的数据范围过滤，因此与 device D13（修改动态分组条件、删除分组）相同，只允许数据范围为 ALL 的调用方发起；其他调用方返回 `PERMISSION_DENIED`，metadata 为 `check=data_scope`。
  - 平台管理员代租户广播时按 SEC-51 记录审计；每次广播写审计（主体、productKey、path、QoS、`recipient_count`）。
- 接入节点按本地订阅树向该产品当前在线且订阅了匹配 Topic 的连接各写一份（网关代理的订阅只写一份，协议 §3.4）；离线不补发，设备不应答。节点无响应时只计入结果，不重试。
- 广播即使用 QoS1，设备的 PUBACK 也只在 connector 内完成 MQTT 流程，不产生 `UPLINK_KIND_DELIVERED`，不进入「已送达」跟踪；广播只按 `DeliveryAck.recipient_count` 统计。

### 5.9 透传与脚本解码

```mermaid
sequenceDiagram
  autonumber
  participant C as connector
  participant P as processor
  participant R as script-runner（租户所在池）
  participant PR as product
  participant E as EVENTS_p
  participant SR as SCRIPT_RETRY
  C->>P: 经 UPLINK：thing/model/up_raw（二进制）
  P->>R: DecodeRaw（同租户、同产品、同脚本版本的一批）
  opt 编译缓存未命中
    R->>PR: ResolveProductScript（租户，产品，版本）
  end
  R-->>P: 逐条结果（OK、EXCEPTION、TIMEOUT 等）
  alt OK
    P->>P: 按「解码输出处理」表逐元素判定，以第一个带 id 的元素查去重窗口
    P->>E: 合法元素按 method 分派产出 PROPERTY、EVENT 或 REPLY 事件（mid 按第 6.6 节全局编号）
    P->>P: 记录去重窗口（聚合后的 code）
    P->>R: EncodeRaw（聚合后的应答 JSON）
    alt 编码 OK
      P-)C: iot.down.node（SYSTEM_REPLY，up_raw_reply 二进制）
    else 编码逐条 EXCEPTION、OUTPUT_INVALID、OUTPUT_TOO_LARGE 或 TIMEOUT
      P-)C: iot.down.node（SYSTEM_REPLY，up_raw_reply JSON，code 保留处理结果）
    end
  else 解码失败或该租户的整批错误
    P-)C: iot.down.node（SYSTEM_REPLY，up_raw_reply JSON，id 为空字符串，6800、6801 或 6802）
  else 平台侧故障或池熔断打开
    P->>SR: 原信封转存 iot.scriptretry.pool，PubAck 后 ack UPLINK（不应答设备）
    SR->>P: processor-script-pool 拉取（池熔断打开时暂停拉取），按本图重新处理
  end
```

- 产品未配置已发布脚本（`ProductConfig.script_version = 0`）时回 6800；脚本逐条 `EXCEPTION`、`OUTPUT_INVALID`、`OUTPUT_TOO_LARGE` 回 6801，`TIMEOUT` 回 6802。这些都是设备可见的应答，消息照常 ack，不进 DLQ。
- 整批错误中属于该租户的（隔离该租户，ADR-0012 约定 4）：`SCRIPT_CIRCUIT_OPEN`、`SCRIPT_TENANT_BUSY` 以及调用方侧熔断打开（第 8.3 节，只由该租户的单条隔离调用在途时被服务端中断的计数触发，整池不可用不会触发）都按逐条 6801 快速失败，消息照常 ack，不 NAK 回 UPLINK，也不进 DLQ；自定义 Topic 的 `RawMessage.script_code` 同样填 6801 并保留原文。
- 平台侧故障与租户无关：script-runner 或其回源 product 的 `UNAVAILABLE`、连接被拒绝、池内没有可用副本、连接建立失败、调用 `DEADLINE_EXCEEDED`、按池的调用方熔断打开（第 8.3 节），以及在途中断本身（无论是使该键标为疑似，还是计入调用方侧租户熔断）。`pkg/scriptclient` 对这些故障只调用一次（不经 `pkg/grpcx` 重试，第 8.3 节），按池隔离重试，不占用 `processor-uplink` 的在途名额：
  - `processor-uplink` 遇到平台侧故障时不 NAK：把原信封（消息体与 CloudEvents 头不变，`Nats-Msg-Id` 仍为 mid）发布到 SCRIPT_RETRY 流中该池的 subject（`iot.scriptretry.{pool}`；来自 `iot.up.{p}.sim` 的模拟信封发到 `iot.scriptretry.{pool}.sim`，保持模拟语义），收到 PubAck 后 ack UPLINK，不应答设备。同一条信封中已发布的事件不回滚，重新处理时按派生 mid 与去重窗口幂等。
  - 每个池一个 durable `processor-script-{pool}`（第 6.4 节）按本节流程重新处理：池熔断打开时暂停拉取（`pkg/mq` 暂停机制，暂停不消耗投递次数），半开探测成功后恢复；熔断关闭时单条消息的平台侧故障按 `retry_after_ms` NAK 退避；MaxDeliver 取 20，按退避约 1 小时，覆盖池反复崩溃造成的多次在途中断（第 6.4 节），进 DLQ 后按 runbook 重放。
  - 转存的发布失败（SCRIPT_RETRY 写满或不可用）按 EVENTS 整体故障处理：`processor-uplink` 熔断并暂停拉取（第 6.4 节），此时全部租户停顿，积压留在 UPLINK，由「script-runner 不可用」与 `processor-uplink` 暂停告警处置。SCRIPT_RETRY 的容量按单池脚本速率 × 目标不可用时长 30 分钟 × 1.2 设置（第 13.2 节）。
  - 因此一个池整体不可用时，只有该池租户的透传与脚本 Topic 流量延后处理，其他租户、其他池不受影响；恢复后自动补处理，不进 DLQ。
- `down_raw_reply` 同样先经 `DecodeRaw`，输出按下表判定后分派，等同设备在对应 `*_reply` Topic 上发送该 JSON：应答按其 `id` 关联下行，产出 REPLY 事件；属性获取应答（`thing.property.get`）另产出 PROPERTY 事件。该信封产出的全部事件按第 6.6 节的全局产出顺序编号。command 下发透传指令时调用 `EncodeRaw` 编码 `down_raw` 报文。
- 非物模型 Topic（OTA、NTP、拓扑、影子等）在透传产品中仍是 JSON，不经脚本。

解码输出处理（`up_raw` 与 `down_raw_reply`，输出为数组时逐个元素判定）：

| 情形 | 处理 |
|---|---|
| 元素不是对象，缺 `method`，或 `method` 不是字符串 | 按脚本输出不合法处理，该元素结果 6801（责任在租户脚本，不在设备报文，因此不回 400） |
| `method` 能被 `protocol/topic` 识别，但不属于透传允许的物模型类：下行方法（`thing.property.set`、`thing.property.get`、`thing.service.{sid}` 的请求），以及 OTA、NTP、拓扑、影子、远程配置、设备日志等非物模型方法 | 400，与「method 与 Topic 不一致」同义 |
| `method` 为 P4 才实现的上行方法（`thing.history.post`、`thing.pack.post`） | 501，与第 7.1 节一致 |
| 未知 `method` | 501（协议 §4.4「平台未实现该方法」） |
| 物模型类的合法元素 | 按 `method` 分派，校验、错误码与产出等同在对应 Topic 收到该 JSON |

- 区分请求与应答：
  - `up_raw`：带 `code` 字段的元素按应答处理（允许的 `method` 为 `thing.property.set`、`thing.property.get`、`thing.service.{sid}`），必须有 `id`，缺 `id` 时该元素 6801；其余元素按请求处理（允许的 `method` 为 `thing.property.post`、`thing.event.{eid}.post`、`thing.batch.post`）。模拟信封例外见第 5.13 节：只接受请求元素，应答元素按 403 丢弃。
  - `down_raw_reply`：只接受应答，缺 `id` 或 `code` 的元素 6801（理由同缺 `method`）。该 Topic 不应答设备，判定出的错误只写 `MessageTrace`。
- 应答编码：
  - 一条 `up_raw` 报文最多回一个 `up_raw_reply`，只在含需要应答的请求元素时发送（是否需要应答按各元素的 `sys.ack`，与对应 JSON Topic 相同）。code 取需要应答的元素中第一个非 200 的 code，全部为 200 时为 200；应答的 `id` 与 `method` 取第一个带 `id` 的请求元素。需要应答的元素都不带 `id` 时，应答的 `id` 填空字符串 `""`（协议 §4.2）。应答元素的处理结果不参与聚合，错误只写 `MessageTrace`。
  - 解码失败（6800、逐条 6801 / 6802）与租户侧整批错误（`SCRIPT_CIRCUIT_OPEN`、`SCRIPT_TENANT_BUSY`、调用方侧租户熔断打开）时没有解码出的元素：应答固定为 JSON `{"id":"","code":<6800 / 6801 / 6802>,"msg":"…"}`（协议 §4.2、§10.3），不填 `method`，不经脚本编码，不受 `sys.ack` 影响一律发送；`DownlinkMessage.connection_id` 取原信封的值；不查也不写去重窗口（没有 `id`，与第 9.1 节一致）。
  - `EncodeRaw` 对应答逐条返回 `EXCEPTION`、`OUTPUT_INVALID`、`OUTPUT_TOO_LARGE` 或 `TIMEOUT` 时：已发布的事件不回滚；改用 JSON 应答发往 `up_raw_reply`，code 保留原处理结果（例如 200），不改成 6801，以免设备误判为数据未写入；记 `MessageTrace`，计入脚本失败指标；去重窗口记录原处理结果的 code。
  - `EncodeRaw` 遇到平台侧故障时，与 `DecodeRaw` 走同一路径（上文的 SCRIPT_RETRY 转存）。重新处理时命中已写入的去重记录（尚未写入时按 ADR-0020 约定 3 幂等重放），只重新执行编码与发送，不重复产出事件。
- 去重（第 9.1 节）在 `DecodeRaw` 之后进行，不按二进制报文本身去重：输出含多个元素时，以第一个带 `id` 的元素的 `method` 与 `id` 作为整个信封的去重键；没有任何元素带 `id` 时不去重。命中时不产出事件，只按首次 code 重新编码并发送应答。

### 5.10 自定义 Topic

- 上行 `/{pk}/{dn}/user/{path}`：connector 按 Topic 类做 ACL（`pub` / `all`）；processor 不做物模型校验，产出 `DeviceEvent(RAW)`，携带 Topic 与原始报文。Topic 类 `script_enabled = true` 时先调 `TransformPayload`，结果放 `RawMessage.content_json`，失败时 `script_code` 为 6801 / 6802 并保留原文。自定义 Topic 不应答（协议 §3.3），也不去重（协议 §3.3 不要求报文带 `id`，第 9.1 节）：设备在 10 分钟内两次发送相同内容会产出两条 RAW 事件。
- P2 没有 `raw` 事件的消费者（rule 在 P3），EVENTS 是 Interest 流，无匹配消费者的消息不保留；`MessageTrace` 照常记录。
- 下行由 command 以 `DOWNLINK_KIND_CUSTOM` 发起，Topic 必须是设备有 `sub` 权限的 Topic 类实例，connector 再按 ACL 核对（越权回执 `ERROR`，`detail = topic_not_allowed`）。

### 5.11 NTP（P4 实现，应答路径在本文冻结）

设备在 `/ext/ntp/{pk}/{dn}/request` 发 `{"deviceSendTime":…}`；processor 以信封 `receive_time` 为 `serverRecvTime`、发出时刻为 `serverSendTime`，直接以 `DOWNLINK_KIND_SYSTEM_REPLY`（QoS0，`connection_id` 为原连接）发往 `/ext/ntp/{pk}/{dn}/response`，不产出 `DeviceEvent`，只记 `MessageTrace`（协议 §7.2、§14.6）。P2 的 processor 对该 Topic 不应答，只计数与记录追踪。

### 5.12 网关子设备（P4 实现，契约在本文冻结）

```mermaid
sequenceDiagram
  autonumber
  participant GW as 网关
  participant C as connector
  participant V as Valkey
  participant U as UPLINK_p
  participant P as processor
  GW->>C: /ext/session/pk/dn/combine/login（子设备签名）
  C->>C: 校验签名、拓扑、子设备状态
  C->>V: SADD 节点会话索引 iot:node:{node}:sess（确认成功）
  C->>V: 同一 epoch 脚本为子设备生成 epoch，登记子设备会话（node、网关 device_id）
  C-->>GW: combine/login_reply（直接应答，不经 DownlinkMessage）
  C->>U: UplinkEnvelope（SUB_LOGIN，device_id = 子设备，gateway_id = 网关）
  U->>P: 产出子设备 STATUS ONLINE
  GW->>C: 代理子设备上行
  C->>U: PUBLISH 信封（device_id = 子设备，gateway_id = 网关）
  Note over C,U: 网关断开时先发网关 DISCONNECT，再对每个子设备发 SUB_LOGOUT（gateway_offline）
```

- P2 冻结的约束：
  - 子设备会话与直连会话在同一注册表，键按子设备 ClientId，条目 `gw` 字段记网关 `device_id`、`node` 为网关所在节点，因此 command 按子设备查会话即可路由；epoch 与直连共用同一 Lua（ADR-0020 约定 4）；processor 的 STATUS 处理按第 5.2 节的原因表处理 `SUB_LOGIN` / `SUB_LOGOUT`。
  - `DownlinkMessage.gateway_id`：指令类下行由 command 从子设备的会话条目填入；生命周期通知（`thing/disable`、`enable`、`credential_reset`、`delete`，协议 §9.8）由发送方按变更发生时的拓扑关系取网关 ID，不依赖子设备会话条目，因为禁用、重置密钥与删除会先注销子设备会话，通知随后才发送。接入节点的投递规则见第 7.3 节。
  - 子设备登录与直连上线相同：先 `SADD iot:node:{<node>}:sess` 并确认成功，再执行注册表 Lua；第 5.3 节第 5 步的周期对账同样重新登记本节点全部子设备会话。
  - 网关所在节点宕机时，由回收者按第 5.3 节代为执行协议 §9.4 的级联下线（子设备 `SUB_LOGOUT(gateway_offline)`）。
- P2 的 connector 对 `combine/*` 直接回 `_reply` 501，ACL 不放行子设备代理上行。

### 5.13 在线调试注入

```mermaid
sequenceDiagram
  autonumber
  participant G as 控制台（apigw）
  participant DV as device
  participant U as UPLINK_p
  participant P as processor
  participant E as EVENTS_p
  participant T as TRACE_p
  G->>DV: 调试注入（权限 device:device:debug，审计）
  DV->>U: iot.up.p.sim：UplinkEnvelope（PUBLISH，simulated = true，mid 由 device 生成，node 为空）
  U->>P: 拉取
  P->>P: 按 subject 认定为模拟信封，照常校验与标准化，不查去重窗口，不发系统应答
  P->>E: DeviceEvent（simulated = true）
  P-)P: core 发布 rt.tenant.prop
  P->>T: MessageTrace（simulated = true）
```

- 注入使用独立 subject `iot.up.{p}.sim`（`mq.UplinkSimSubject`），只有 device 能发布（data-api 只为重放发布），connector 只能发布 `iot.up.{p}`。processor 按 subject 决定模拟语义，忽略信封里的取值：`.sim` 上的信封一律按 `simulated = true` 处理，只接受 `PUBLISH`；非 `.sim` subject 上出现 `simulated = true` 的信封同样丢弃。被丢弃的信封都计数，`PUBLISH` 另记 `MessageTrace(code = 403)`。因此 device 凭据泄露时只能注入模拟数据，不能伪造真实上行与连接事件。
- 允许注入的 Topic：`thing/property/post`、`thing/event/{eid}/post`、`thing/batch/post`、`thing/model/up_raw` 与设备有 `pub` 权限的自定义 Topic；其他 Topic 与非 `PUBLISH` 类别的模拟信封按上一条丢弃。模拟信封上的 `thing/model/up_raw` 只接受请求元素（`thing.property.post`、`thing.event.{eid}.post`、`thing.batch.post`）：带 `code` 的应答元素按 403 丢弃，不产出 REPLY，也不产出由属性获取应答派生的 PROPERTY，计入 `MessageTrace`（`code = 403`，`simulated = true`）；同一信封中的其他请求元素照常处理。
- data-writer 的 TDengine 与最新值消费者对 `simulated = true` 的事件只 ack 不写（D14）。device 不会收到模拟的 `status` 事件（`.sim` 只接受 `PUBLISH`）；command 不会收到模拟的 `reply` 事件（应答类 Topic 不允许注入，`up_raw` 在模拟信封上丢弃应答元素）。此外 `command-reply` 与 `command-delivery` 遇到 `simulated = true` 的事件直接 ack 并计数，不改指令状态，也不发布 `iot.rpc.reply.{mid}`（第 5.7 节）。
- 验收反例（D-N-2、processor 设计）：注入的 `up_raw` 解码出应答元素时，该元素结果为 403，对应指令的状态不变，`iot.rpc.reply.{mid}` 没有发布。

### 5.14 TDengine 宕机与恢复

```mermaid
sequenceDiagram
  autonumber
  participant E as EVENTS_p
  participant W as data-writer-tdengine
  participant TD as TDengine
  participant O as 其他 EVENTS 消费者
  E->>W: 拉取一批
  W->>TD: STMT2 写入
  TD-->>W: ErrUnavailable 或单批超时
  W->>E: NAK 已拉取未写成功的消息
  W->>W: 熔断，暂停拉取，不消耗投递次数
  Note over E,O: EVENTS 继续接收，latest、device-status、command 照常消费
  loop 探测间隔
    W->>TD: 健康探测
  end
  TD-->>W: 恢复
  W->>W: 写池重新拨号，恢复拉取
  E->>W: 积压按批补写（覆盖写幂等）
```

- 暂停拉取由 `pkg/mq` 的暂停机制提供（T2-1），熔断阈值、探测方式与间隔由 data 设计确定（ADR-0019 约定 11）；本文约束：暂停期间 EVENTS 是唯一缓冲，`EVENTS_p` 的 MaxBytes 按第 13 节取值，使 1 万 msg/s 下有效缓冲时长不少于 40 分钟（验收停机 30 分钟）；`data-dom-tsl` 共用同一熔断，TDengine 不可用期间不得因退避进 DLQ。
- `data-writer-trace` 与 `data-writer-tdengine` 共用同一个 TDengine 熔断：熔断期间暂停拉取，不消耗投递次数，它的 MaxDeliver 5 加 Term 只用于隔离毒消息。暂停期间 TRACE 按 `Discard: old` 只保留最近约 13 分钟（4 GiB ÷ 5 MiB/s），更早的追踪记录被丢弃，不阻塞主链路（MQ-08）；因此 `msg_log`、`conn_log` 不在 G4「补写完整」的范围内。
- EVENTS 写满后 processor 发布失败，`processor-uplink` 熔断并暂停拉取（第 6.4 节），积压留在 UPLINK；UPLINK 写满后设备收到 0x83（MQ-08、MQ-54）。超过 MaxAge 24 h 的消息被流删除，无法补写。

### 5.15 实时推送

```mermaid
sequenceDiagram
  autonumber
  participant B as 浏览器
  participant H as push
  participant DV as device
  participant N as NATS core
  participant P as processor
  B->>H: WebSocket 连接（用户令牌），订阅设备列表
  H->>DV: ResolveDeviceTargets（device_ids，用户数据范围快照）
  DV-->>H: 可见设备子集
  H->>N: 本副本出现该租户的首个连接时，订阅该租户的全部 rt 类型
  P-)N: rt.tenant.prop、rt.tenant.status（DeviceEvent 原样）
  N-)H: 推送消息
  H->>H: 按连接的可见设备过滤，慢连接丢弃并计数
  H-)B: 推送帧
```

- push 订阅 `rt.{tenant}.>`，租户的最后一个连接关闭后退订。消息体与 EVENTS 中的 `DeviceEvent` 字节相同、ce-type 相同；`rt.{tenant}.task` 为 `TaskUpdate`。push 只做至多一次推送：客户端断线重连后经 data-api 读最新值补齐。
- 功能级授权（SEC-53）：push 经 `pkg/authz` 按 rt 类型校验调用者的权限码，权限码取资源所属服务对应读接口的权限码：`prop`、`status` 对应 data 最新值与原始数据的读权限，`cmd` 对应 command 指令读取的权限，`task` 对应各服务任务 Get 的权限（P2 为 device 导入导出任务与 data 批量重放任务）。具体码值由 data、command、device 的服务设计登记，push 设计引用。没有权限的类型不推送；一条消息只有在权限码与对象级可见性（`ResolveDeviceTargets`，或任务的 `created_by` 加数据范围）都满足时才推送。`perm_ver` 变化时随 `dom.iam.permission.changed` 重新解析权限。
- 可见集合在订阅时解析，收到 `dom.iam.permission.changed` 广播或每 5 分钟重新解析；任务推送按 `TaskUpdate.created_by` 与用户数据范围过滤（规则见 `TaskUpdate` 注释，推送机制见 ADR-0036 约定 10）。权限变化触发的刷新按（租户、用户、范围快照）合并同一用户的多个连接，加随机抖动，每副本每租户的刷新并发 ≤ 1（device 每副本每租户名额为 2，留 1 个给其他调用方）；刷新遇到 `RATE_LIMITED` 或超时时退避重试，期间暂停向该连接推送（fail closed），不继续使用权限变化前的可见集合。
- 鉴权（push 不经 apigw）：
  1. 令牌校验用 `pkg/authn.RemoteJWKS` 从 iam 的 JWKS 端点取公钥，配合 `UserTokenVerifier`，`iss`、`aud`、`exp − iat` 的检查与 apigw 相同。
  2. 数据范围快照由令牌的 `ds`、`orgs` 生成，经 `pkg/authz` 与 `ExpandDepartments` 得到 `TargetScope`；令牌的 `pv` 落后或收到 `permission.changed` 时重新解析。
  3. 长连接的存活不超过令牌 `exp`。到期前客户端在连接内提交新的访问令牌，push 按第 1、2 条重新校验并重新解析可见集合，新令牌的 `sid` 与 `tid` 必须与原令牌相同；到期时没有换新则断开连接。新令牌只能经 apigw 的刷新接口取得，iam 拒绝已吊销的会话，也按 `sessions_not_before` 拒绝停用租户在停用前建立的会话，因此会话吊销与租户停用在 push 上最晚一个访问令牌有效期（15 分钟）内生效。这是 push 与 apigw（5 s，iam 设计 G1 与第 6.3 节）的已知差异，登记为剩余风险（第 17.2 节 Q7）。
  4. 不接受 `X-Tenant-Id` 代租户订阅。

### 5.16 DLQ 重放

```mermaid
sequenceDiagram
  autonumber
  participant O as 运维（apigw）
  participant A as data-api
  participant Q as DLQ
  participant N as 原 subject
  participant X as 原消费者
  O->>A: 查看 dlq.svc.durable
  A->>Q: 按序号读取（保留原头与 Iot-Dlq 头）
  O->>A: 重放（审计）
  A->>N: 原 subject，ce-id 与消息体不变，Nats-Msg-Id = mid-rN，Iot-Replay = N
  N->>X: 原 durable 消费，按自身幂等手段处理
  A->>Q: 重放确认后删除该条（可选）
```

- 可重放的原 subject：`dom.>`、`audit.>`、`iot.evt.>`、`iot.up.*`、`iot.up.*.sim`、`iot.scriptretry.>`、`timer.>`，拒绝四个 core 广播 subject（MQ-19）。`connector-dom-device` 进 DLQ 时按 runbook 立即重放（ADR-0035）。
- 批量重放（超过 100 条或预计超过 30 s）按 API-70 做成 data 的任务资源，由 `pkg/lro` 实现（ADR-0036）：步骤消息 subject `task.data.dlq_replay`，执行者为 data-api 的 durable `data-task-dlq-replay`，每步处理有界条数；单条重放与丢弃同步完成；每次重放与丢弃写业务审计（MQ-59）。
- data 的 outbox relay 只在 data-writer 运行（选主键 `outbox.data`）：data-writer 与 data-api 是同一服务、同一个库，data-api 写入的任务步骤与审计 outbox 记录也由 data-writer 的 relay 发布，因此 data-writer 的 NATS 用户持有 `task.data.>` 的发布权；data-api 不持有 `outbox.data`，只持有 `pkg/lro` 清理者的选主键 `task-cleanup.data`。

## 6. NATS

### 6.1 流

流定义的唯一来源是 `pkg/mq`（MQ-11），由 `iotctl nats init` 创建，服务启动只校验。分区数 P 每环境固定（生产 8，本机 8，MQ-12）；设备维度的消息一律用 `mq.Partition(device_id, P)` 选分区：网关代理、`SUB_LOGIN` / `SUB_LOGOUT` 与经网关下发的指令类下行产生的 `DELIVERED`（P4）取子设备 ID，`pack/post`、`history/post`（P4）的信封取网关 ID，拆出的子设备事件取子设备 ID。

| Stream | Subject | 保留 | Discard | 去重窗口 | MaxAge | P2 本机 MaxBytes | 生产者 → 消费者 | 变化 |
|---|---|---|---|---|---|---|---|---|
| `UPLINK_{p}` | `iot.up.{p}`、`iot.up.{p}.sim` | WorkQueue | new | 2m | 24h | 每分区 1.5 GiB（共 12 GiB） | connector（`iot.up.{p}`）、device（调试注入，`iot.up.{p}.sim`）、data-api（重放）→ processor | subjects 增加 `iot.up.{p}.sim`（`pkg/mq` 流定义，T2-1）；MaxBytes 按第 13 节新定；发布方增加 device、data-api |
| `EVENTS_{p}` | `iot.evt.{p}.>` | Interest | new | 2m | 24h | 每分区 3.5 GiB（共 28 GiB） | processor、command（outbox）、data-api（重放）→ data-writer、device、command | 沿用定义；MaxBytes 由 P1 的 512 MiB 提升 |
| `TRACE_{p}` | `iot.trace.{p}` | WorkQueue | old | 2m | 24h | 每分区 512 MiB（共 4 GiB） | connector、processor → data-writer | 沿用；P2 定义消息体 |
| `TIMERS` | `timer.>`（`timer.{svc}.{kind}`） | WorkQueue | new | 10m | 7d | 1 GiB | scheduler、data-api（重放）→ processor、command | 新增（ADR-0040） |
| `SCRIPT_RETRY` | `iot.scriptretry.>`（`iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim`） | WorkQueue | new | 2m | 24h | 2 GiB | processor（`processor-uplink` 转存）、data-api（重放）→ processor（`processor-script-{pool}`） | 新增（第 5.9 节）；只在 processor 内部使用，不分区 |
| `DOMAIN` | `dom.>` | Limits | old | 10m | 7d | 沿用 2 GiB | product、device、pki、iam → P2 新 durable 见第 6.4 节 | 不变 |
| `DLQ` | `dlq.>` | Limits | old | 2m | 14d | 沿用 512 MiB | `pkg/mq` → data-api | 不变 |
| `AUDIT`、`TASKS` | `audit.>`、`task.>` | WorkQueue | new | 10m | 7d | 沿用 | AUDIT：command、data 的审计经 outbox → iam；TASKS：device 导入导出、data-api 批量重放（经 outbox）→ device、data-api | 不变 |

- 生产环境 UPLINK、EVENTS、TIMERS 为 R3（MQ-07），ADR-0020 要求 P2 验收在本机另起三节点 NATS、UPLINK R3 上完成；compose 默认环境保持单副本与 P1 的较小 MaxBytes，压测环境使用本表取值。
- `TIMERS` 不分区：到期速率在重连尖峰时约 1700 条/秒（第 13 节），单流足够；scheduler 内部按定时器键分片。
- `SCRIPT_RETRY` 不分区，按池分 subject：`{pool}` 为 `pkg/scriptclient` 配置中的池名，满足 `^[a-z0-9][a-z0-9-]{0,31}$`；只在某个池不可用时有流量（单池约 500 条/秒，第 13.1 节）。生产为 R3。

### 6.2 subject 全表

| Subject | 类型 | 构造函数 | 发布方 | 订阅方或 durable | 状态 |
|---|---|---|---|---|---|
| `iot.up.{p}` | JetStream | `mq.UplinkSubject` | connector、data-api（重放） | `processor-uplink` | 已登记；补发布方 |
| `iot.up.{p}.sim` | JetStream | `mq.UplinkSimSubject`（新增） | device（在线调试注入）、data-api（重放） | `processor-uplink` | 新增；processor 按 subject 一律按模拟信封处理（第 5.13 节） |
| `iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim` | JetStream | `mq.ScriptRetrySubject(pool, sim)`（新增） | processor（`processor-uplink` 转存）、data-api（重放） | `processor-script-{pool}` | 新增；`.sim` 承载转存的模拟信封（第 5.9 节） |
| `iot.evt.{p}.prop.{tenant}.{pid}` | JetStream | `mq.EventSubject(p, "prop", …)` | processor | `data-writer-tdengine`、`data-writer-latest` | 已登记 |
| `iot.evt.{p}.event.{tenant}.{pid}` | JetStream | 同上，`event` | processor | `data-writer-tdengine` | 已登记 |
| `iot.evt.{p}.status.{tenant}.{pid}` | JetStream | 同上，`status` | processor、data-api（重放） | `data-writer-tdengine`、`device-status`、`command-status` | 已登记 |
| `iot.evt.{p}.reply.{tenant}.{pid}` | JetStream | 同上，`reply` | processor | `command-reply` | 已登记 |
| `iot.evt.{p}.raw.{tenant}.{pid}` | JetStream | 同上，`raw` | processor | P3 rule | 新登记 ce-type |
| `iot.evt.{p}.delivery.{tenant}.{pid}` | JetStream | 同上，`delivery`（`mq.EventTypeDelivery`，新增常量） | processor | `command-delivery` | 新增 type 段 |
| `iot.evt.{p}.cmd.{tenant}.{pid}` | JetStream | 同上，`cmd` | command（outbox relay） | `data-writer-tdengine` | 新登记 ce-type |
| `iot.trace.{p}` | JetStream | `mq.TraceSubject` | connector、processor | `data-writer-trace` | 已登记；P2 定义消息体 |
| `timer.{svc}.{kind}` | JetStream | `mq.TimerSubject`（新增） | scheduler、data-api（重放） | `processor-timer`（`timer.processor.>`）、`command-timer`（`timer.command.>`） | 新增 |
| `iot.down.{node}` | core | `mq.DownSubject` | processor（只发布）、command（请求-应答） | connector 节点 `{node}` | 已登记 |
| `iot.node.{node}.ctl` | core | `mq.NodeControlSubject` | connector | connector 节点 `{node}` | 已登记；P2 定义消息体 |
| `iot.rpc.reply.{mid}` | core | `mq.RPCReplySubject` | command（`command-reply`） | 发起同步调用的 command 副本 | 已登记；发布方由 processor 改为 command（D5） |
| `rt.{tenant}.prop`、`rt.{tenant}.status` | core | `mq.RealtimeSubject` | processor | push（订阅 `rt.{tenant}.>`） | 已登记；P2 确定类型与发布方 |
| `rt.{tenant}.cmd` | core | 同上 | command | push | 同上 |
| `rt.{tenant}.task` | core | 同上 | `pkg/lro`（P2 为 device 的导入导出、data-api 的批量重放） | push | 同上（ADR-0036 约定 10） |
| `task.data.dlq_replay` | JetStream | `mq.TaskSubject("data", "dlq_replay")` | data（outbox relay，由 data-api 写入记录） | `data-task-dlq-replay`（data-api；durable 名由 `pkg/lro` 的默认规则生成，kind 中的下划线换成连字符，T2-9；subject 与 ce-type 保留下划线） | 新增 |
| `dlq.{svc}.{durable}` | JetStream | `mq.DLQSubject` | `pkg/mq` | data-api（查看、重放、丢弃） | 已登记 |

节点 ID（`{node}`）满足 `^[a-z0-9_-]{1,64}$`，是 connector 节点实例 ID，重启后重新生成（第 5.3 节）。`timer.{svc}.{kind}` 的 `{kind}` 满足 `^[a-z][a-z0-9_]{0,31}$`。

### 6.3 ce-type 全表

`ce-source` 为 `/iot/<发布服务>`；`ce-tenant` 对租户数据必填（节点摘流等节点级控制消息省略）；`ce-time` 为事件时间（下表「ce-time」列）。

| ce-type | Subject | 消息体 | 生产方 | 消费方 | ce-id / Nats-Msg-Id | ce-time | 消费端幂等手段 | 样例 |
|---|---|---|---|---|---|---|---|---|
| `iot.connector.uplink.received.v1` | `iot.up.{p}`、`iot.up.{p}.sim`、`iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim` | `UplinkEnvelope` | connector、device（`.sim`）、processor（转存 SCRIPT_RETRY，头与消息体不变）、data-api | processor | 信封 mid（重放时 `Nats-Msg-Id` 为 `<mid>-r<n>`） | `receive_time` | 派生事件 mid 确定；去重窗口；存储覆盖写 | 补 |
| `iot.device.property.reported.v1` | `iot.evt.{p}.prop.…`、`rt.{tenant}.prop` | `DeviceEvent`（PROPERTY） | processor | data-writer、push | 事件 mid | `event_time`（第 7.4 节） | `prop_{pid}` 按 (ts) 覆盖；最新值事件时间 LWW | 补 |
| `iot.device.event.reported.v1` | `iot.evt.{p}.event.…` | `DeviceEvent`（EVENT） | processor | data-writer | 事件 mid | `event_time` | `event` 按 (ts, mid) 覆盖 | 补 |
| `iot.device.status.changed.v1` | `iot.evt.{p}.status.…`、`rt.{tenant}.status` | `DeviceEvent`（STATUS） | processor | data-writer、device、command、push | 信封 mid | 断开或连接信封的 `receive_time` | device 按 (epoch, 状态秩)；`status_log` (ts, mid)；command 以定时器版本 | 已有 |
| `iot.device.service.replied.v1` | `iot.evt.{p}.reply.…`、`iot.rpc.reply.{mid}` | `DeviceEvent`（REPLY） | processor（EVENTS）、command（core） | command | 信封 mid | 信封 `receive_time`（应答报文没有 `ts`） | 按（`tenant_id`, `device_id`, `command_mid`）定位指令记录后按状态条件更新（第 5.7 节） | 补 |
| `iot.device.raw.reported.v1` | `iot.evt.{p}.raw.…` | `DeviceEvent`（RAW） | processor | P3 rule | 信封 mid | `receive_time` | 由 rule 设计确定（inbox） | 新增 |
| `iot.device.command.delivered.v1` | `iot.evt.{p}.delivery.…` | `DeviceEvent`（DELIVERY） | processor | command | `DELIVERED` 信封 mid | 设备确认的接收时间 | 按（`tenant_id`, `device_id`, `command_mid`）定位指令记录后按状态条件更新（第 5.7 节） | 新增 |
| `iot.command.command.state_changed.v1` | `iot.evt.{p}.cmd.…`、`rt.{tenant}.cmd` | `DeviceEvent`（COMMAND） | command | data-writer、push | outbox 记录 ID（每次状态变化一条） | 状态变化时间 | `cmd_log` 按（创建时间, `command_mid`）整行重写，只写 `revision` 大于已存值的记录（第 10.2 节） | 新增 |
| `iot.device.message.traced.v1` | `iot.trace.{p}` | `MessageTrace` | processor | data-writer | 被追踪信封的 mid | `receive_time` | `msg_log` 按 (ts, mid) 覆盖 | 新增 |
| `iot.device.connection.traced.v1` | `iot.trace.{p}` | `ConnectionTrace` | connector | data-writer | 记录 ID（连接、断开时等于信封 mid） | 发生时间 | `conn_log` 按 (ts, id) 覆盖 | 新增 |
| `iot.scheduler.timer.fired.v1` | `timer.{svc}.{kind}` | `TimerFired` | scheduler | processor、command | `fire_id`（登记该版本时生成） | 计划到期时间 | 消费者复核业务状态（epoch、指令状态） | 新增 |
| `iot.connector.downlink.requested.v1` | `iot.down.{node}` | `DownlinkMessage` | processor、command | connector | 下行 mid（core，无 Nats-Msg-Id 去重） | 下行创建时间 | 设备按报文 `id` 在 10 分钟内去重（协议 §4.9） | 新增 |
| `iot.connector.downlink.acknowledged.v1` | 请求的 reply subject | `DeliveryAck` | connector | command | 新 UUIDv7 | 处理时间 | 无副作用 | 新增 |
| `iot.connector.node.control_requested.v1` | `iot.node.{node}.ctl` | `NodeControl` | connector | connector | `NodeControl.id` | 请求时间 | 按 epoch、revision 比较，重复执行无副作用 | 新增 |
| `iot.connector.node.control_completed.v1` | 请求的 reply subject | `NodeControlResult` | connector | connector | 新 UUIDv7 | 处理时间 | 无副作用 | 新增 |
| `iot.<svc>.<kind>.task_updated.v1` | `rt.{tenant}.task` | `TaskUpdate` | `pkg/lro` | push | 新 UUIDv7 | 状态变化时间 | 客户端按 `update_time` 取新 | 新增（P2 为 `iot.device.import.task_updated.v1`、`iot.device.export.task_updated.v1`、`iot.data.dlq_replay.task_updated.v1`） |
| `iot.data.dlq_replay.step_scheduled.v1` | `task.data.dlq_replay` | `TaskStep` | data（outbox relay） | data-api | outbox 记录 ID | 步骤登记时间 | 条件键（`task_id`, `step`）：任务行 `step` 与消息一致才执行 | 新增 |

- core 消息也带完整的 CloudEvents 头（`pkg/mq` 的 `PublishCore` / `Request` 要求合法 ce-type），`rt` 与 `iot.rpc.reply` 转发 EVENTS 消息时原样保留其头与消息体。
- P2 消费的已有 DOMAIN ce-type：`iot.device.device.access_revoked.v1`、`iot.pki.certificate.revoked.v1`、`iot.iam.tenant.disabled.v1`、`iot.iam.tenant.enabled.v1`（connector）；`iot.product.tsl.published.v1`、`iot.iam.tenant.created.v1`、`iot.iam.tenant.updated.v1`（data）；广播 `iot.product.product.changed.v1`、`iot.device.device.changed.v1`、`iot.iam.permission.changed.v1`。

### 6.4 消费者全表

全部为 durable pull consumer（MQ-44），分区流上每个分区各建一个同名 durable；HandlerTimeout ≤ AckWait 的 80%（`pkg/mq` 校验）。MaxAckPending 按每分区取值，满足 MQ-53：不小于「副本数 × 每副本在途上限」，逐条模式的每副本在途上限为 BatchSize + 并发数，批量模式（`BatchHandler`，T2-1）为 BatchSize + 并发批数 × MaxBatch；副本数一律按 4 个核算，另留单条消息 NAK 的余量。DLQ subject 均为 `dlq.{svc}.{durable}`。

| 服务 | durable | Stream | 过滤 | AckWait / HandlerTimeout | MaxDeliver | MaxAckPending / BatchSize | 处理模式（每副本每分区） | 副作用与幂等手段 | 备注 |
|---|---|---|---|---|---|---|---|---|---|
| processor | `processor-uplink` | `UPLINK_{p}` | `iot.up.>`（覆盖 `iot.up.{p}` 与 `iot.up.{p}.sim`） | 30s / 10s | 8 | 1024 / 64 | 批量：MaxBatch 64、MaxWait 20 ms、并发 2 批（4 × (64 + 2 × 64) = 768，余 256 条供 NAK） | 派生 mid 确定、去重窗口、存储覆盖（依据 ADR-0008 提交点第 2 条）；定时器登记按 (键, 版本) 幂等（ADR-0040）；MQ-32「下游幂等或确定 mid」类；脚本池平台侧故障时转存 SCRIPT_RETRY 后 ack（第 5.9 节） | 已登记，过滤由 `iot.up.*` 放宽；系统应答至多一次；EVENTS 或 SCRIPT_RETRY 整体故障、processor 侧 product 熔断打开时暂停拉取 |
| processor | `processor-script-{pool}`（每个池一个） | `SCRIPT_RETRY` | `iot.scriptretry.{pool}`、`iot.scriptretry.{pool}.sim` | 30s / 10s | 20（MQ-50 的偏差，见下文） | 4096 / 64 | 同 `processor-uplink`（在途 768，余 3328 条供 NAK） | 同 `processor-uplink`；`.sim` subject 上的信封按模拟信封处理 | 新增；该池的调用方熔断、EVENTS 整体故障或 processor 侧 product 熔断打开时暂停拉取，熔断关闭时单条平台侧故障按 `retry_after_ms` NAK 退避 |
| processor | `processor-timer` | `TIMERS` | `timer.processor.>` | 30s / 10s | 8 | 1000 / 64 | 逐条，并发 8 | 只读复核会话的 epoch 与上线时间（`ConnectTime`），按计划到期时刻判定（第 5.2 节）；OFFLINE 沿用断开 mid（MQ-32「下游幂等或确定 mid」类） | 新增；读会话时 Valkey 出错（经有限次重试仍失败）或 processor 侧 Valkey 熔断打开时降级为立即产出 OFFLINE(e)，不 NAK、不进 DLQ（第 5.2 节）；OFFLINE 发布到 EVENTS 返回 maximum bytes exceeded 或流不可用时，与 `processor-uplink` 共用 EVENTS 整体故障熔断并暂停拉取，已拉取与发布失败的消息留在本地续期、不 NAK，不消耗投递次数，积压留在 TIMERS（1 GiB、7 d）；MaxDeliver 只用来隔离单条消息的问题（毒消息） |
| data | `data-writer-tdengine` | `EVENTS_{p}` | `iot.evt.*.prop.>`、`iot.evt.*.event.>`、`iot.evt.*.status.>`、`iot.evt.*.cmd.>` | 60s / 30s | 8 | 6512 / 500 | 批量：MaxBatch 1000、MaxWait 100 ms、并发 1 批（4 × (500 + 1 × 1000) = 6000，余 512 条供 NAK） | (ts) / (ts, mid) 覆盖写；熔断暂停拉取 | 已登记，过滤由 `iot.evt.*.>` 收窄为四类 |
| data | `data-writer-latest` | `EVENTS_{p}` | `iot.evt.*.prop.>` | 30s / 10s | 8 | 2000 / 256 | 逐条，并发 16（4 × 272 = 1088） | 事件时间 LWW（Lua） | 已登记 |
| data | `data-writer-trace` | `TRACE_{p}` | `iot.trace.*` | 60s / 30s | 5 | 6064 / 500 | 批量：MaxBatch 1000、MaxWait 100 ms、并发 1 批（4 × (500 + 1 × 1000) = 6000，余 64 条供 NAK） | (ts, mid) 覆盖；`DisableDLQ`（辅助数据，超限 Term） | 已登记；共用 TDengine 熔断，不可用期间不拉取 |
| data | `data-dom-tsl` | `DOMAIN` | `dom.product.tsl.published` | 60s / 30s | data 设计确定 | 100 / 16 | 逐条，并发 1 | 幂等 DDL；与 writer 共用 TDengine 熔断，不可用期间不拉取 | 已登记；补 MaxDeliver |
| data | `data-dom-tenant` | `DOMAIN` | `dom.iam.tenant.created`、`dom.iam.tenant.updated` | 30s / 10s | 8 | 100 / 16 | 逐条，并发 1 | 按 (tenant, aggregate_version) 取大；缺口经 `ListTenantStates` 全量对账 | 已登记 |
| device | `device-status` | `EVENTS_{p}` | `iot.evt.*.status.>` | 30s / 10s | 20 | 400 / 100 | 逐条，沿用 device 设计 | (epoch, 状态秩) 条件 UPSERT | 已登记，不变 |
| command | `command-reply` | `EVENTS_{p}` | `iot.evt.*.reply.>` | 30s / 10s | 5 | 500 / 64 | 逐条，并发 8 | 按（`tenant_id`, `device_id`, `command_mid`）定位指令记录，与信封设备不符按不存在处理并 ack（第 5.7 节）；`simulated = true` 的事件直接 ack；状态条件更新，条件键 `command_mid` 加指令状态；胜出后发布 `iot.rpc.reply.{mid}` | 已登记 |
| command | `command-delivery` | `EVENTS_{p}` | `iot.evt.*.delivery.>` | 30s / 10s | 5 | 500 / 64 | 逐条，并发 8 | 同 `command-reply` 的定位与模拟事件规则；状态条件更新，条件键 `command_mid` 加指令状态；没有对应单设备指令记录的 `command_mid` 计数后直接 ack | 新增 |
| command | `command-status` | `EVENTS_{p}` | `iot.evt.*.status.>` | 30s / 10s | 5 | 1000 / 64 | 逐条，并发 8 | 只处理 ONLINE；只读离线队列，补发定时器按 (设备, epoch) 幂等，重复登记得到 `UNCHANGED`；scheduler 不可用、超时、熔断打开或 `QUOTA_EXCEEDED` 时按唯一键（设备, epoch）`ON CONFLICT DO NOTHING` 写 resend 登记意图后 ack，不 NAK（第 5.5 节）；登记结果 `CREATED`、`REPLACED`、`UNCHANGED` 表示生效，`SUPERSEDED` 直接 ack，都不写意图、不 NAK；不写其他 PG 状态（MQ-32「下游幂等或确定 mid」类，ADR-0041 第二类） | 新增 |
| command | `command-timer` | `TIMERS` | `timer.command.>` | 30s / 10s | 5 | 500 / 64 | 逐条，并发 8 | 状态条件更新，条件键为指令状态加会话 epoch；补发沿用同一报文 `id` | 新增 |
| data | `data-task-dlq-replay`（data-api；名字由 `pkg/lro` 的默认规则生成，kind 的下划线换成连字符，T2-9） | `TASKS` | `task.data.dlq_replay` | 60s / 30s | 5 | 16 / 1 | 逐条，并发 1（4 × (1 + 1) = 8，余 8 条供步骤消息 NAK） | 按状态条件更新（MQ-32，ADR-0036 约定 3），条件键（`task_id`, `step`）：任务行 `step` 与消息一致才执行，检查点与下一步消息同事务；每步按条数拆分，耗时小于 HandlerTimeout；重放的 `Nats-Msg-Id` 为 `<mid>-r<n>` | 新增；data 设计调整取值时须保持满足 MQ-53 的算式 |
| connector | `connector-dom-device` | `DOMAIN` | `dom.device.device.access_revoked` | 30s / 10s | 20 | 100 / 16 | 逐条，并发 1 | 吊销水位只提升，`WAITAOF` 后踢线再 ack | 已登记（ADR-0035），不变 |
| connector | `connector-dom-pki` | `DOMAIN` | `dom.pki.certificate.revoked` | 30s / 10s | 20 | 100 / 16 | 逐条，并发 1 | 按证书 ID 失效绑定，重拉 CRL，本节点断开并向各节点发 `KICK_CERTIFICATE`（各节点按指纹失效绑定缓存并断开）后 ack（第 8.5 节） | 已登记；补 MaxDeliver |
| connector | `connector-dom-tenant` | `DOMAIN` | `dom.iam.tenant.disabled`、`dom.iam.tenant.enabled` | 30s / 10s | 20 | 100 / 16 | 逐条，并发 1 | 按 (tenant, aggregate_version) 取大写入租户状态，`WAITAOF` 后按租户踢线；`DeliverNew`，`OnGap` 经 `ListTenantStates` 全量对账 | 新增 |

- `processor-uplink` 与 `processor-script-{pool}` 用批量模式，使一批内的 `ScheduleTimers`、`CancelTimers` 与同租户、同产品、同脚本版本的脚本调用可以合并为一次调用；NAK 余量按「单条 NAK 速率 × 最长停留时间」核算：MaxDeliver 8、基础退避 1 s 时一条消息最长约 127 s（MQ-49），`processor-uplink` 的余量 256 条对应每分区约 2 条/秒的单条 NAK（`processor-script-{pool}` 的取值见下文）。整体故障（EVENTS、SCRIPT_RETRY 写满或不可用）与脚本池整体不可用都不进入这项余量：前者暂停拉取，后者转存 SCRIPT_RETRY。按失败原因分别处理：
  - EVENTS 或 SCRIPT_RETRY 发布返回 maximum bytes exceeded 或流不可用（整体性故障）：熔断并暂停拉取，探测到恢复后再拉取（做法同 ADR-0019 约定 11）；已拉取、尚未处理的消息与发布失败的消息（handler 返回 `mq.Hold`）留在本地续期，恢复后再处理，不 NAK（第 16.1 节），因此熔断无论开合多少次都不消耗投递次数，积压留在 UPLINK，再由 connector 回 0x83。EVENTS 整体故障熔断是 processor 进程级共享的：`processor-uplink`、`processor-script-{pool}` 与 TIMERS 上的 `processor-timer` 都向 EVENTS 发布，任一方检测到整体故障即打开，三者一起暂停拉取，防抖到期的 `TimerFired` 积压留在 TIMERS，不因退避进入 DLQ（第 5.2 节）。
  - 需要防抖的 `DISCONNECT` 的登记结果为 `CREATED`、`REPLACED`、`UNCHANGED` 或 `SUPERSEDED` 时都算登记成功，`SUPERSEDED` 直接 ack，不产出 OFFLINE，也不 NAK（第 5.2 节）。遇到 scheduler 的 `UNAVAILABLE`、`DEADLINE_EXCEEDED`、scheduler 熔断打开，或该条登记结果为 `QUOTA_EXCEEDED`（第 8.2 节，该租户的未结束定时器超过配额）：降级为立即 OFFLINE（第 5.2 节），都不 NAK；`CONNECT` 的 `CancelTimers` 尽力执行。
  - product 不可用（`ResolveProductConfig`、`ResolveThingModel` 返回 `UNAVAILABLE` 或 `DEADLINE_EXCEEDED`）：processor 对这两个方法设调用方熔断（gobreaker，LAY-44）。product 故障后 `pkg/productclient` 的条目在 TTL 5 分钟 ± 10% 内陆续过期、回源失败（ADR-0033「影响」：新产品与过期条目回源失败时按调用方的错误语义处理），按单条 NAK 处理会占满每分区 256 条的 NAK 余量，使该分区所有租户停顿，约 127 s 后消息进入 DLQ（设备已收到 PUBACK）。因此：
    - 熔断打开时按整体故障处理：`processor-uplink` 与 `processor-script-{pool}` 暂停拉取，正在处理、因 product 不可用而失败的消息返回 `mq.Hold`，与已拉取的消息一起留在本地续期，不消耗投递次数，做法同 EVENTS 整体故障，积压留在 UPLINK，再由 connector 回 0x83；半开探测成功后恢复。只有熔断关闭时的单条回源失败才走 NAK 退避。
    - 需要防抖的 `DISCONNECT` 取不到产品配置（防抖时长）时不 NAK，直接降级为立即 OFFLINE，与 scheduler 不可用时相同：沿用断开信封的 mid、epoch、reason、`event_time`，计 `iot_processor_debounce_degraded_total`。暂停期间尚未拉取的 `DISCONNECT` 留在 UPLINK，恢复后按正常路径处理，不进 DLQ。`CONNECT` 中不依赖产品配置的部分（会话 epoch、`CancelTimers`）照常执行。
    - 不采用「回源失败时继续使用过期条目」：它与已接受的 ADR-0033 冲突，如确需采用，须新写 ADR 部分取代 ADR-0033 的这一条。
  - script-runner 的平台侧故障（含按池熔断打开）：`processor-uplink` 转存 SCRIPT_RETRY 后 ack，`processor-script-{pool}` 在池熔断打开时暂停拉取、单条故障 NAK 退避（第 5.9 节）；租户侧的整批错误逐条快速失败，不 NAK。
  - `processor-script-{pool}` 的 MaxDeliver 取 20，是 MQ-50 数据链路默认值 8 的偏差（写法同 `connector-dom-device`）。理由：这个消费者上的消息都是因平台侧故障转存的，熔断关闭期间的平台侧故障（在途中断、`UNAVAILABLE`、连接被拒绝、池内没有可用副本）每次都会让在途消息 NAK 一次，例如 G5 超大分配场景在调用方侧租户熔断打开前最多造成「调用方副本数 ×（每池副本数 + 3）」次进程退出（第 8.3 节，以 processor 4 个副本、每池 2 个副本计为 20 次），池反复崩溃期间半开探测还会再造成退出，这些都不是消息本身的问题，不能靠 MaxDeliver 8（约 127 s）吸收。使进程退出的「毒消息」已由调用方侧租户熔断隔离（打开后按 6801 ack，第 8.3 节），不需要 MaxDeliver 承担这项工作。按 MQ-49 的退避（1 s 起翻倍、上限 5 分钟），20 次投递的总停留约 1 + 2 + … + 256 + 10 × 300 ≈ 3500 s（约 1 小时），覆盖 SCRIPT_RETRY 目标不可用时长 30 分钟（第 13.2 节）。永久错误仍用 `mq.Permanent` 或 Term 直接隔离。NAK 余量：MaxAckPending 4096，减去在途 768，余 3328 条，不少于 20 次退出 × 每次退出中断的在途上限 128 条（每个调用方副本 2 批 × 64 条）= 2560 条；余量用尽时该消费者停止拉取，积压留在 SCRIPT_RETRY，只延后该池租户，不进 DLQ。
  - 熔断关闭的滞回：脚本池熔断（`pkg/scriptclient`）、processor 侧 product 熔断与 EVENTS 整体故障熔断在半开时，要连续 N 次探测或调用成功才关闭，任一次失败即重新打开并延长下一次探测的间隔，以限制故障期间的开合频率；N 与探测间隔由 processor 设计给出（第 17.1 节）。暂停期间消息不消耗投递次数（上文），滞回只减少熔断关闭期间单条 NAK 的次数。
  - 单条消息的其他暂时性错误 NAK 退避，MaxDeliver 只用来隔离单条消息的问题（毒消息）；设备报文错误只应答不 NAK。
- `data-writer-tdengine`、`data-writer-trace`、`data-task-dlq-replay` 的 NAK 余量按同一方法核算：
  - `data-writer-tdengine`：MaxDeliver 8，单条最长停留约 127 s，余量 512 条对应每分区约 4 条/秒的单条 NAK，用于整批拒绝二分拆批中途停止后剩余的消息，以及 TD-28 补 DDL 后仍不一致的消息；TDengine 整体不可用由熔断暂停拉取处理，不占这项余量。
  - `data-writer-trace`：MaxDeliver 5，单条最长停留约 1 + 2 + 4 + 8 = 15 s，余量 64 条约为每分区 4 条/秒 × 15 s。
  - `data-task-dlq-replay`：MaxDeliver 5，停留约 15 s，余量 8 条供步骤消息 NAK。
- 依赖不可用时暂停拉取的消费者：EVENTS、DOMAIN、TRACE 上的 `data-writer-tdengine`、`data-dom-tsl`、`data-writer-trace`（共用 TDengine 熔断，状态机见 ADR-0019 约定 11），UPLINK 上的 `processor-uplink`（EVENTS 或 SCRIPT_RETRY 整体故障、processor 侧 product 熔断打开），SCRIPT_RETRY 上的 `processor-script-{pool}`（该池的调用方熔断、EVENTS 整体故障、processor 侧 product 熔断打开），以及 TIMERS 上的 `processor-timer`（EVENTS 整体故障）。暂停由 `pkg/mq` 的暂停机制完成（T2-1）。其他消费者在依赖不可用时按 MQ-49 退避。
- 有副作用的 P2 消费者按 MQ-32 登记的手段实现幂等，不使用 inbox；`pkg/mq/inbox` 的 Valkey 去重 `iot:ib:*` 在 P2 没有使用方：
  - 状态条件更新类（MQ-32「按状态 / 版本条件更新」类，ADR-0041 第一类）：`command-reply`、`command-delivery`、`command-timer` 按指令状态与 revision，`device-status` 按 (epoch, 状态秩)，在同一 PG 事务中条件更新，产生事件时经 outbox 写出；`data-task-dlq-replay` 按（`task_id`, `step`）条件推进任务行（ADR-0036 约定 3，`Prepare` 的事务外发布保持原 `ce-id`，可以安全重做）。
  - 下游幂等或确定 mid 类（MQ-32 同名一类，ADR-0041 第二类）：
    - processor 的派生事件部分：`processor-uplink` 与 `processor-script-{pool}` 按确定 mid 发布 EVENTS / TRACE，转存 SCRIPT_RETRY 沿用信封 mid。依据是 ADR-0008 提交点第 2 条。
    - processor 的定时器部分：`processor-uplink` 与 `processor-script-{pool}` 的 `ScheduleTimers` / `CancelTimers` 登记按 (键, 版本) 幂等，`processor-timer` 只读复核会话后按确定的 mid 发布 OFFLINE。依据是 ADR-0040；离线防抖不产生下行，到期只按确定 mid 发布 OFFLINE，属于 ADR-0008 提交点第 2 条的派生事件，不在 ADR-0008「幂等」第 3 条的范围内。
    - processor 不另写 `pkg/mq/inbox` 的 Valkey Store：派生 mid 与定时器版本已足以判重，`processor-uplink` 和 `processor-script-{pool}` 的批量模式也不能与 Dedup 同时配置（第 16.1 节）。
    - `command-status` 只读离线队列并按 (设备, epoch) 登记补发定时器，降级时只按唯一键写 resend 登记意图。
  - 断开会话类（MQ-32「按版本合并 Valkey 状态或失效缓存，并据此断开会话」类）：connector 的三个 `DOMAIN` 消费者不写 PG，重复执行结果相同。重投时完整重做断开与节点通知，不因状态已写入而跳过。
    - `connector-dom-device` 按 `revision` 只提升吊销水位，断开按会话的 `device_id` 与 `revision` 判定（ADR-0035 约定 4）。
    - `connector-dom-tenant` 按 `aggregate_version` 取大写入租户状态，合并后仍为停用时按租户断开；晚于 `enabled` 重投的旧 `disabled` 不断开会话。
    - `connector-dom-pki` 只失效绑定缓存、重新拉取 CRL，并按 `device_id` 与证书指纹断开（ADR-0039 约定 5）。

### 6.5 core 订阅与 MQ-19

| 订阅 | 订阅方 | 队列组 | 待处理上限（MQ-56） | 说明 |
|---|---|---|---|---|
| `iot.down.{node}` | connector 节点 | 无 | 65536 条 / 64 MiB，超限丢弃并计数 | 指令请求被丢弃时 command 得到请求超时，按第 5.5 节处理 |
| `iot.node.{node}.ctl` | connector 节点 | 无 | 默认 | 只订阅本节点 |
| `iot.rpc.reply.{mid}` | 发起同步调用的 command 副本 | 无 | 1 条 | 每次调用一个订阅，返回或超时后退订 |
| `rt.{tenant}.>` | push 副本 | 无 | 每副本 65536 条 / 64 MiB；另按 WebSocket 连接限制待发帧 | 按有活动连接的租户动态订阅 |
| `dom.product.product.changed` | connector、processor、command、data（writer 与 api）每副本 | 无 | 默认 | MQ-19 第三项例外，`pkg/productclient` |
| `dom.device.device.changed` | connector 每副本 | 无 | 默认 | MQ-19 第四项例外，`pkg/deviceclient` |
| `dom.iam.permission.changed` | command、data-api、push 每副本 | 无 | 默认 | MQ-19 第一项例外，`pkg/iamclient` |

P2 不新增 MQ-19 受控例外：push 订阅的是 core subject `rt.{tenant}.>`，不是 JetStream subject。

### 6.6 消息头、mid 与派生

- mid 只在源头生成一次（MQ-27）：设备上行与连接事件由 connector（在线调试注入由 device）；指令由 command；定时器到期由 scheduler（`fire_id`）；追踪记录由其生产者。重试、重投、补发、重放都沿用。
- 一对一转换沿用源 mid：`PUBLISH` → PROPERTY / EVENT / REPLY / RAW，`DELIVERED` → DELIVERY，`CONNECT` / `DISCONNECT` → STATUS（防抖到期产出的 OFFLINE 沿用断开信封 mid）。
- 一条信封产出多条事件时，对该信封产出的全部事件按产出顺序统一编号 0、1、2…：透传解码输出数组的每个元素依次展开，元素内 `batch/post`、`pack/post`、`history/post` 拆出的各条按拆分顺序，`get_reply` 先 REPLY 后 PROPERTY，编号跨元素连续、不在元素内重新从 0 开始。第 0 条沿用信封 mid，第 i 条（i ≥ 1）用 `pkg/idgen.Derive(信封 mid, i)`：保留源 mid 的 48 位毫秒时间前缀与 UUIDv7 版本、变体位，其余 74 位取 `SHA-256(源 mid 16 字节 ‖ 大端 uint32 i)` 的前 74 位。例如单独的 `get_reply` 报文：REPLY 为信封 mid，PROPERTY 为 `Derive(信封 mid, 1)`；`down_raw_reply` 解码出 `[set_reply, get_reply]` 时：set_reply 的 REPLY 为信封 mid，get_reply 的 REPLY 为 `Derive(信封 mid, 1)`、PROPERTY 为 `Derive(信封 mid, 2)`。同一信封内 mid 因此互不相同，不会被 EVENTS 的去重窗口误丢。
- `DeviceEvent.mid` 的 proto 注释改为上述规则（原注释「派生事件追加序号后缀」不再适用）。

## 7. 事件与消息目录

### 7.1 设备报文映射

`S` = `/sys/{pk}/{dn}`。「上」为设备发布，「下」为平台下发。method 以 Topic 推导为准，报文 `method` 不一致回 400（协议 §3.2）。P4 及以后的上行在 P2 照常经 ACL 与上行提交（设备收到 PUBACK），由 processor 给出确定的拒绝应答。

| Topic 或连接事件 | 方向 | 信封或下行类别 | processor 产出（DeviceEventType） | 去向 | 应答 | 阶段 |
|---|---|---|---|---|---|---|
| CONNECT 成功 | — | `UPLINK_KIND_CONNECT` | STATUS（ONLINE） | data-writer `status_log`、device-status、command-status、push | CONNACK（connector） | P2 |
| 断开（协议 §11.7 各原因） | — | `UPLINK_KIND_DISCONNECT` | STATUS（OFFLINE，立即或防抖后） | 同上 | — | P2 |
| 节点宕机回收 | — | `UPLINK_KIND_DISCONNECT`（`node_down`）；子设备会话为 `UPLINK_KIND_SUB_LOGOUT`（`gateway_offline`，P4，第 5.3 节） | STATUS（OFFLINE，防抖后） | 同上 | — | P2 |
| `S/thing/property/post` | 上 | `PUBLISH` | PROPERTY | data-writer `prop_{pid}` / `prop_ext`、最新值、push | `post_reply`（`SYSTEM_REPLY`） | P2 |
| `S/thing/event/{eid}/post` | 上 | `PUBLISH` | EVENT | data-writer `event` | `post_reply` | P2 |
| `S/thing/batch/post` | 上 | `PUBLISH` | PROPERTY × 时间组数、EVENT × 事件点数（派生 mid，拆分规则见第 5.4 节） | 同上 | `post_reply`（`dropped` 为 `{identifier}@{time}`） | P2 |
| `S/thing/property/set` | 下 | `PROPERTY_SET` | — | 设备 | 设备回 `set_reply` | P2 |
| `S/thing/property/set_reply` | 上 | `PUBLISH` | REPLY | command-reply | 无 | P2 |
| `S/thing/property/get` | 下 | `PROPERTY_GET` | — | 设备 | 设备回 `get_reply` | P2 |
| `S/thing/property/get_reply` | 上 | `PUBLISH` | REPLY + PROPERTY（派生 mid；PROPERTY 的产出条件见第 5.6 节） | command-reply、data-writer | 无 | P2 |
| `S/thing/service/{sid}` | 下 | `SERVICE_INVOKE` | — | 设备 | 设备回 `{sid}_reply` | P2 |
| `S/thing/service/{sid}_reply` | 上 | `PUBLISH` | REPLY | command-reply | 无 | P2 |
| `S/thing/model/up_raw` | 上 | `PUBLISH` | `DecodeRaw` 后按第 5.9 节「解码输出处理」表逐元素判定，按 method 产出 PROPERTY / EVENT / REPLY（mid 按第 6.6 节全局编号）；模拟信封只产出 PROPERTY / EVENT（应答元素按 403 丢弃，第 5.13 节） | 同对应 Topic | `up_raw_reply`（`EncodeRaw`；解码失败、租户侧整批错误或编码失败时为 JSON，解码失败与整批错误的 `id` 为空字符串，聚合规则见第 5.9 节） | P2 |
| `S/thing/model/down_raw` | 下 | `RAW`（command 调 `EncodeRaw`） | — | 设备 | 设备回 `down_raw_reply` | P2 |
| `S/thing/model/down_raw_reply` | 上 | `PUBLISH` | `DecodeRaw` 后按第 5.9 节「解码输出处理」表判定（只接受应答）：应答产出 REPLY；method 为 `thing.property.get` 时另产出 PROPERTY（事件时间取应答接收时间，产出条件见第 5.6 节）；mid 按第 6.6 节的全局产出顺序编号 | command-reply；属性获取应答另送 data-writer | 无（错误只写 `MessageTrace`） | P2 |
| `/{pk}/{dn}/user/{path}` | 上 | `PUBLISH` | RAW（Topic 类开启脚本时附 `TransformPayload` 结果） | P3 rule | 无 | P2 |
| `/{pk}/{dn}/user/{path}` | 下 | `CUSTOM` | — | 设备 | 无 | P2 |
| `/broadcast/{pk}/{path}` | 下 | `CUSTOM`（`device_id` 为空，扇出到全部节点） | — | 在线且已订阅的设备 | 无 | P2 |
| 遗嘱（异常断开） | 上 | `PUBLISH`（`mqtt.will = 1`，先于 `DISCONNECT`） | 按遗嘱 Topic 处理 | 同对应 Topic | 不应答 | P2 |
| 设备对 QoS1 指令类下行（不含广播）的 PUBACK | 上 | `UPLINK_KIND_DELIVERED`（`downlink_mid`） | DELIVERY | command-delivery | — | P2 |
| 平台对设备请求的应答（`*_reply`，不含 `combine/*_reply`） | 下 | `SYSTEM_REPLY`（只发布，无回执） | — | 设备 | — | P2 |
| `S/thing/history/post`、`S/thing/pack/post` | 上 | `PUBLISH` | 不产出 | — | `post_reply` 501 | P4 |
| `S/shadow/update` | 上 | `PUBLISH` | 不产出 | — | `S/shadow/get`（`method = reply`）501 | P4 |
| `S/thing/config/get`、`S/thing/deviceinfo/update`、`S/thing/deviceinfo/delete`、`S/thing/file/upload/request`、`S/thing/file/download`、`S/thing/cert/renew`、`S/thing/topo/add`、`S/thing/topo/delete`、`S/thing/topo/get`、`S/thing/sub/register`、`S/thing/job/update`、`S/thing/ota/firmware/get` | 上 | `PUBLISH` | 不产出 | — | 对应 `_reply` 501（JSON） | P4 |
| `S/thing/log/post` | 上 | `PUBLISH` | 不产出 | — | 产品未开启 412，开启 501 | P4 |
| `/ota/device/inform/{pk}/{dn}`、`/ota/device/progress/{pk}/{dn}` | 上 | `PUBLISH` | 不产出 | — | 无（计数） | P4 |
| `/ext/ntp/{pk}/{dn}/request` | 上 | `PUBLISH` | 不产出事件 | — | P2 不应答；P4 起 `SYSTEM_REPLY` 到 `/ext/ntp/{pk}/{dn}/response` | P4 |
| `/ext/session/{pk}/{dn}/combine/*` | 上 | P2 不生成信封；P4 为 `SUB_LOGIN` / `SUB_LOGOUT` | P4：子设备 STATUS | P4：同 STATUS | P2 connector 直接回 `_reply` 501；P4 connector 直接应答 | P4 |
| `/ext/register/{pk}/{dn}/request` | 上 | 不生成信封 | — | — | P2 拒绝注册方式的连接 | P4 |
| `S/shadow/get`（`control` / `delta`）、`S/thing/config/push`、`/ota/device/upgrade/{pk}/{dn}`、`S/thing/job/notify`、`S/thing/topo/change`、`S/thing/disable`、`S/thing/enable`、`S/thing/credential_reset`、`S/thing/delete` | 下 | `NOTIFY` | — | 设备 | 无 | P4 |

- 设备 ACL（connector）：直连与网关设备可发布、可订阅协议 §3.4「直连设备（含网关自身）」表列出的 Topic，包括 `pub` / `sub` 权限的自定义 Topic；其中网关可订阅 4 个 `combine` 应答 Topic（`/ext/session/{pk}/{dn}/combine/login_reply`、`logout_reply`、`batch_login_reply`、`batch_logout_reply`）或 `/ext/session/{pk}/{dn}/#`，以接收 P2 的 501 应答。P2 不放行网关代理子设备的发布与订阅（子设备登录回 501，也不存在拓扑关系，协议 §3.4 的允许条件不成立）。
- processor 对 Topic 的分类、method 推导与 ACL 匹配都由 `protocol/topic` 提供（第 16 节），connector 与 processor 用同一份实现。

### 7.2 UplinkEnvelope 填写规则

| 字段 | PUBLISH | CONNECT | DISCONNECT | DELIVERED（新增） | SUB_LOGIN（P4） | SUB_LOGOUT（P4） |
|---|---|---|---|---|---|---|
| `mid` | 新 UUIDv7 | 新 UUIDv7 | 新 UUIDv7（回收者另生成） | 新 UUIDv7 | 新 UUIDv7 | 新 UUIDv7（回收者另生成） |
| `tenant_id`、`product_id`、`device_id`、`product_key`、`device_name` | 认证上下文 | 同左 | 同左 | 同左（经网关下发时取目标子设备，见下文） | 子设备（`tenant_id` 与网关相同） | 同左 |
| `gateway_id` | 空（P4 网关代理时为网关） | 空 | 空 | 被确认下行的 `DownlinkMessage.gateway_id`（P4 经网关下发时为网关，否则空） | 网关 | 网关 |
| `protocol` | `PROTOCOL_MQTT` | 同左 | 同左 | 同左 | 同左 | 同左 |
| `node`、`connection_id` | 节点实例 ID；连接 ID 为 mochi 客户端 ID `{clientId}#{epoch}` | 同左 | 同左（回收者填被回收节点） | 同左（经网关下发时为网关连接） | 网关连接 | 网关连接（回收者填被回收节点） |
| `epoch` | 会话 epoch | 新会话 epoch | 断开会话 epoch | 会话 epoch（经网关下发时为子设备会话 epoch） | 新子设备会话 epoch | 被注销子设备会话的 epoch |
| `topic`、`payload`、`qos` | 原样 | 空、空、0 | 空、空、0 | 被确认下行的 Topic、空、1 | 空、空、0 | 空、空、0 |
| `receive_time` | 收到 PUBLISH | CONNACK 写出 | 断开发生；回收者填被回收节点的租约到期时间（节点索引中的值） | 收到 PUBACK | `login_reply` 写出 | 下线发生；回收者填被回收节点的租约到期时间 |
| `remote_addr` | 连接来源地址（PROXY protocol 还原） | 同左 | 同左 | 同左 | 网关连接的来源地址 | 同左 |
| `properties` | `mqtt.version`、`mqtt.dup`、`mqtt.will`、`mqtt.content_type`、`mqtt.response_topic`、`mqtt.correlation_data`（Base64）、`mqtt.user.{key}` | `mqtt.version`、`auth.method`、`mqtt.keepalive` | `mqtt.version` | — | `mqtt.version`、`auth.method`（取协议 §14.1 已定义的 `sub`） | `mqtt.version` |
| `simulated` | false（device 注入为 true） | false | false | false | false | false |
| `reason` | 空 | 空 | 协议 §11.7 原因（≤ 32 字节，小写字母、数字与下划线） | 空 | 空 | 协议 §9.7 原因（同上格式） |
| `downlink_mid`（新增，21） | 空 | 空 | 空 | 被确认下行的 `DownlinkMessage.mid` | 空 | 空 |

- 经网关下发的 `DELIVERED`（P4，被确认下行的 `DownlinkMessage.gateway_id` 非空）：`device_id`、`product_id`、`product_key`、`device_name` 取该下行的目标子设备，不取连接的认证上下文；`tenant_id`、`node`、`connection_id`、`remote_addr` 取网关连接；`epoch` 取子设备会话（`combine/login` 时生成的 epoch）；按子设备 ID 分区（第 6.1 节）。子设备在此期间已下线或以新 epoch 重新登录时不产生 `DELIVERED`，与被取代的连接相同。这样 `command-delivery` 按（`tenant_id`, `device_id`, `command_mid`）的归属校验（第 5.7 节）与下行目标一致。

- `properties` 键名只用小写字母、数字、`.`、`_`，≤ 64 字节。设备的 MQTT 5 用户属性按协议 §14.1 的映射规则写成 `mqtt.user.{key}`：属性名转小写，`[a-z0-9._]` 以外的字符替换为 `_`，超过 54 字节时截断到 54 字节（键总长不超过 64 字节），截断后与先出现的键重名时保留先出现的属性；属性名为空时键为 `mqtt.user.`。connector 的契约测试覆盖：属性名超过 54 字节、两个属性名截断后相同时，生成的信封仍通过 `protovalidate`，并保留先出现的属性。
- 只有带 `device_id` 的 QoS1 指令类下行（第 7.3 节指令类列，不含广播）产生 `DELIVERED`：connector 只为这些下行跟踪 PUBACK；广播的 PUBACK 只在 connector 内完成 MQTT 流程。同一下行的重复 PUBACK 不再产生；被取代的连接不产生。平台下行只用 QoS0 / 1，不发 QoS2 下行。

### 7.3 DownlinkMessage 与 DeliveryAck 规则

| 字段 | 指令类（command） | 系统应答（processor） | 广播（command） |
|---|---|---|---|
| `mid` | 指令 mid（同时是报文 `id`，数字 ID 兼容时报文 `id` 另行映射） | 新 UUIDv7 | 广播 mid（各节点相同） |
| `device_id`、`product_key`、`device_name` | 目标设备 | 原上行设备 | `device_id` 空，`product_key` 必填 |
| `gateway_id` | 子设备会话条目的网关 ID（P4）；`NOTIFY` 的生命周期通知由发送方按变更发生时的拓扑关系取网关 ID（第 5.12 节） | 原信封 `gateway_id` | 空 |
| `connection_id` | 空（投递当前会话） | 原信封 `connection_id`（连接已变化则不投递） | 空 |
| `qos` | 默认 1 | 0 | 0 或 1 |
| `expire_time` | 必填：指令有效期与发送时间加 30 s 中的较早者 | 发送时间加 10 s | 发送时间加 30 s |
| 请求方式 | `pkg/downlink.Send` 请求-应答，超时 2 s | `pkg/downlink.Reply` 只发布 | `pkg/downlink.Broadcast` 逐节点请求-应答 |
| 已送达回执（`DELIVERED`） | QoS1 时产生 | 不产生 | 不产生 |

平台下行 QoS 只取 0 或 1。

- 会话核对：指令类与 `NOTIFY` 下行（`device_id` 非空、`gateway_id` 为空）只写给本节点上 `tenant_id`、`device_id` 都与消息一致的当前会话（被取代的连接除外）。本节点该 `{pk}.{dn}` 的会话属于其他设备（设备删除后按同名重建并重新上线）时，视为本节点没有该设备的会话：回执 `NO_SESSION`，计 `iot_connector_downlink_session_mismatch_total`。不用 `ERROR`（`request_invalid`）：它是永久错误，会把正常的竞态处理成指令失败。
- 经网关下发（`gateway_id` 非空，P4）：投递目标为本节点上 `tenant_id` 与消息一致、`device_id = gateway_id` 的网关当前会话（被取代的连接除外），网关没有会话时回执 `NO_SESSION`。另按类别核对：
  - 指令类：还要求子设备（`device_id`）当前经这条网关连接登录，否则回执 `NO_SESSION`，command 按协议 §9.5 把异步指令留在离线队列、同步调用直接失败。
  - `NOTIFY` 的生命周期通知（`thing/disable`、`enable`、`credential_reset`、`delete`）：不要求子设备会话，只在网关没有会话时回执 `NO_SESSION`，发送方不补发（协议 §9.8）。
- 广播（`device_id` 为空）仍按订阅扇出；`SYSTEM_REPLY` 仍按 `connection_id` 投递（连接 ID 含 epoch），不受上一条影响。

`DeliveryAck.detail` 取值：`topic_not_allowed`、`request_invalid`（永久）；`send_quota_exhausted`、`publish_failed`、`node_draining`（暂时）；`qos0_or_downgraded`、`written_without_receipt`（随 `WRITTEN`）。后两个取值表示该下行不会产生 DELIVERED，command 不再等待「已送达」：无需应答的指令在 WRITTEN 时成功，需要应答的指令照常等待应答，只是不记录送达时间（第 5.7 节）。新增字段 `recipient_count`（5）在广播时为本节点写出的连接数。

### 7.4 DeviceEvent

公共字段规则（协议 §14.5）：`tenant_id`、`product_id`、`device_id` 取自信封；`event_time` 见下表；`receive_time` 为信封接收时间；`backfill` 只有 PROPERTY / EVENT 可能为 true（P2 只来自迟到判定）；`simulated` 沿用信封；`hop` 恒为 0。

| DeviceEventType（subject 段） | payload | `event_time` | 新增 |
|---|---|---|---|
| PROPERTY = 1（`prop`） | `PropertyReport{points, dropped, thing_model_version}`；`get_reply` 派生的 PROPERTY 的产出条件与 `dropped` 含义见第 5.6 节 | 报文 `ts`；各点 `sample_time` 取属性 `time`（缺省为 `ts`）。例外一：`batch/post` 拆出的 PROPERTY 取该组的 `sample_time`，`backfill` 与 `event_time_corrected` 按该组时间判定（第 5.4 节）。例外二：`get_reply` 派生的 PROPERTY（含 `down_raw_reply` 解码出的 `thing.property.get` 应答），`event_time` 与全部 `sample_time` 都取信封 `receive_time`，不读取应答中的 `ts` 或取值里的 `time`，`event_time_corrected` 与 `backfill` 恒为 false（迟到判定只适用于实时上报 Topic，协议 §4.6） | `thing_model_version`（3）：校验所用的物模型版本 |
| EVENT = 2（`event`） | `EventReport{event_id, level, params_json}` | `params.time`，缺省报文 `ts` | — |
| STATUS = 3（`status`） | `ConnectivityChange{state, epoch, node, reason, remote_addr, protocol}`；`reason` ≤ 32 字节，与 device 的 `device_connectivity` 约束一致 | 连接或断开信封的 `receive_time` | `reason` 增加长度与字符集校验 |
| REPLY = 4（`reply`） | `CommandReply{command_mid, device_message_id, method, code, message, data_json}`；`command_mid` 由 processor 填写：非数字 ID 模式复制报文 `id`，数字 ID 兼容模式留空，由 command 按 `device_message_id` 经同一设备的映射键解析；只有 command 按第 5.7 节核对归属后才可信 | 信封 `receive_time`（应答报文没有 `ts`，协议 §4.2） | — |
| RAW = 5（`raw`） | `RawMessage{topic, payload, content_json, script_code}` | `receive_time` | 新增类型 |
| DELIVERY = 6（`delivery`） | `CommandDelivery{command_mid, node, connection_id, epoch, qos}` | 信封 `receive_time` | 新增类型 |
| COMMAND = 7（`cmd`） | `CommandRecord`（见下） | 状态变化时间 | 新增类型；生产方为 command |

`CommandRecord` 字段：`command_mid`、`revision`（每次状态变化加 1）、`type`（PROPERTY_SET / PROPERTY_GET / SERVICE_INVOKE / RAW / CUSTOM）、`mode`（SYNC / ASYNC）、`state`（第 5.7 节）、`method`、`topic`、`qos`、`device_message_id`、`params_json`（≤ 16000 字节）、`reply_code`、`reply_message`、`output_json`（≤ 16000 字节）、`error_reason`、`created_by`、`create_time`、`sent_time`、`delivered_time`、`finish_time`、`expire_time`、`attempts`。`params_json` 与 `output_json` 的上限与 `cmd_log` 两列 `VARCHAR(16000)` 一致（P-N-17），整条消息 < 40 KiB。

`CommandRecord` 的内容规则对全部指令类型适用：生产方 command 保证发布的每条记录都通过 `protovalidate` 校验，data-writer 原样写入。

| 字段 | 内容 |
|---|---|
| `params_json` | `PROPERTY_SET`、`PROPERTY_GET`、`SERVICE_INVOKE`：请求 `params` 的紧凑 JSON；`RAW`：`EncodeRaw` 之前的标准 JSON 请求；`CUSTOM`：报文是合法 UTF-8 JSON 时原样存放，否则存 `{"encoding":"base64","data":"…"}` |
| `output_json` | 设备应答的 `data`（紧凑 JSON），任意应答码都记录，`PROPERTY_GET` 的输出同样放在这里 |
| 超长处理 | 上两行的结果超过 16000 字节时整体替换为 `{"truncated":true,"size":<原字节数>,"sha256":"<hex>"}`，不截断 JSON；也覆盖物模型定义时没有长度上界的 `PROPERTY_GET`、`PROPERTY_SET` 取值 |
| `reply_message` | 设备 `msg` 超过 256 字节时在 UTF-8 字符边界截断 |

command 的契约测试覆盖：二进制 `CUSTOM` 下行、超过 16000 字节的 `CUSTOM` 下行；由多个 `prop_ext` 取值组成、合计超过 16000 字节的 `get_reply`；超限的应答 `data` 与 `msg`。每种情况下的 `CommandRecord` 都必须通过 `protovalidate`。

### 7.5 其他消息

| 消息（文件） | 用途 | 主要字段 |
|---|---|---|
| `MessageTrace`（`trace.proto`） | 每条 `PUBLISH` 信封的处理记录，写 `msg_log`；`node` 沿用信封，在线调试注入为空 | `mid`、租户 / 产品 / 设备 / 网关 ID、`receive_time`、`topic`、`method`、`device_message_id`、`code`、`reason`、`payload_size`、`payload`（产品开调试或出错时，≤ 16 KiB）、`event_count`、`process_latency`、`node`、`qos`、`protocol`、`simulated`、`duplicate`、`dropped`（宽松模式丢弃的数据点与 `get_reply` 未通过校验的标识符，不论是否有 PROPERTY 产出都完整写入；≤ 500 条，单条 ≤ 97 字节，标识符部分超过 64 字节、`{time}` 部分超过 32 字节时由 processor 截断） |
| `ConnectionTrace`（`trace.proto`） | 已识别设备的连接事件，写 `conn_log` | `id`、`kind`（CONNECTED / CONNECT_REJECTED / DISCONNECTED / PUBLISH_REJECTED / SUBSCRIBE_REJECTED）、租户 / 产品 / 设备 ID、`occur_time`、`node`、`epoch`、`remote_addr`、`protocol`、`mqtt_version`、`reason_code`、`reason`、`detail`、`count`（窗口内聚合次数）、`auth_method`、`keepalive` |
| `TimerFired`（`timer.proto`） | 定时器到期 | `fire_id`、`tenant_id`、`owner`、`kind`、`key`、`version`、`fire_time`、`schedule_time`、`payload`（≤ 4 KiB，登记方自定义） |
| `NodeControl` / `NodeControlResult`（`node_control.proto`） | 节点控制请求与结果 | `id`、`action`（KICK_SESSION / KICK_DEVICE / KICK_TENANT / DRAIN / KICK_CERTIFICATE）、`client_id`、`epoch`、`tenant_id`、`device_id`、`revision`、`reason`、`from_node`、`fingerprint_sha256`（KICK_CERTIFICATE 专用）；结果 `id`、`outcome`、`node`、`affected` |
| `TaskUpdate`（`task.proto`） | 长任务状态推送 | `tenant_id`、`name`（任务资源名）、`service`、`kind`、`state`、`progress_percent`、`created_by`、`update_time`、`error_reason` |

逐字段定义、编号与校验规则以 `api/proto/iot/event/v1` 下的 proto 文件为准（第 7.6 节清单）。

### 7.6 proto 变更清单

| 文件 | 变更 |
|---|---|
| `api/proto/iot/event/v1/envelope.proto` | 新增：`UplinkKind.UPLINK_KIND_DELIVERED = 6`、`UplinkEnvelope.downlink_mid = 21`、`DeliveryAck.recipient_count = 5`。收紧校验（已有字段新增 `buf.validate` 规则）：`UplinkEnvelope` 的 `mid`、`tenant_id`、`product_id`、`device_id`、`gateway_id`（非空时）为 UUID，`kind`、`protocol` 为已定义且非 0 的枚举值，`product_key`、`device_name`、`node`（非空时）、`reason`（非空时，≤ 32 字节，小写字母、数字与下划线）按 pattern，`connection_id` ≤ 128 字节、`topic` ≤ 256 字节、`payload` ≤ 256 KiB、`remote_addr` ≤ 64 字节，`epoch` ≥ 0，`qos` 0～2，`receive_time` 必填，`properties` ≤ 32 对且键名按 pattern，message 级 CEL「只有 DELIVERED 填 `downlink_mid`」；`DownlinkMessage` 的 `mid`、`tenant_id`、`device_id`（非空时）、`gateway_id`（非空时）为 UUID，`kind` 为已定义且非 0，`product_key`、`device_name`（非空时）按 pattern，`connection_id` ≤ 128 字节，`topic` 1～256 字节，`payload` ≤ 256 KiB，`qos` 0～1，`expire_time` 必填，`properties` 同上，message 级 CEL「只有 CUSTOM 广播的 `device_id` 为空」；`DeliveryAck` 的 `mid` 为 UUID，`result` 为已定义且非 0，`detail`（非空时）与 `node` 按 pattern。补充注释：`properties` 键名、广播（不产生 DELIVERED）、系统应答与 NTP、在线调试注入使用 `iot.up.{p}.sim`、`qos0_or_downgraded` 与 `written_without_receipt` 不产生 DELIVERED、经网关下发的会话核对（第 7.3 节） |
| `api/proto/iot/event/v1/device_event.proto` | 新增：`DeviceEventType` 的 RAW = 5、DELIVERY = 6、COMMAND = 7；`DeviceEvent.payload` 的 `raw = 24`、`delivery = 25`、`command = 26`；`PropertyReport.thing_model_version = 3`；消息 `RawMessage`、`CommandDelivery`、`CommandRecord`（字段注释写明第 7.4 节的内容规则）。收紧校验：`ConnectivityChange.reason`（非空时）增加 pattern `^[a-z][a-z0-9_]{0,31}$`。订正语义：`DeviceEvent.mid` 的派生规则由「追加序号后缀」改为 `idgen.Derive`（D12，原写法使 ce-id 不是 UUID），并写明跨数组元素全局编号。注释：`PropertyReport.dropped` 写明 `batch/post` 的归属（第 5.4 节）与 `get_reply` 派生 PROPERTY 的含义（第 5.6 节）；`DeviceEvent.event_time` 写明 `batch/post` 按时间组取值（第 5.4 节）；`CommandState` 的 QUEUED、FAILED、TIMEOUT、EXPIRED 写明第 5.6、5.7 节的全部来源；`CommandDelivery.connection_id` 与来源字段同为 ≤ 128 字节 |
| `api/proto/iot/event/v1/trace.proto` | 新增 `MessageTrace`（在线调试注入的 `node` 为空；`dropped = 21` 记录被丢弃的数据点，≤ 500 条、单条 ≤ 97 字节）、`ConnectionTrace` |
| `api/proto/iot/event/v1/timer.proto` | 新增 `TimerFired` |
| `api/proto/iot/event/v1/node_control.proto` | 新增 `NodeControl`、`NodeControlResult` |
| `api/proto/iot/event/v1/task.proto` | 新增 `TaskUpdate`；`TaskStep` 注释写明 durable 名的连字符规则 |
| `api/proto/iot/scheduler/v1/internal_service.proto`、`errors.proto` | 新增 scheduler 内部接口（含逐条结果 `QUOTA_EXCEEDED`；两个方法不带 `request_id`，注释写明属 API-80 的内部天然幂等批量方法例外）与错误枚举（P2 没有专属 reason） |
| `api/proto/iot/script/v1/internal_service.proto`、`errors.proto` | 新增 script-runner 内部接口与错误；只在一处使用的枚举嵌套在使用它的消息中（API-100）：`ScriptOutput.Status`、`RunDraftScriptRequest.Function` |
| `api/proto/iot/product/v1/internal_service.proto`、`topic_class_service.proto`、`errors.proto` | 新增 `ResolveProductScript`；`ProductConfig.script_version = 12`；`TopicClass.script_enabled = 9`（P-N-10 之前为 OUTPUT_ONLY）；`PRODUCT_SCRIPT_NOT_FOUND` |
| `api/proto/iot/device/v1/internal_service.proto` | `DeviceTarget` 增加 `device_name = 3`；`ResolveDeviceTargets` 调用方白名单注释加 push |
| `api/proto/iot/iam/v1/internal_service.proto` | `ListTenantStates` 调用方白名单注释加 connector；`ResolveRolePermissions`、`ExpandDepartments` 的 P2 调用方见第 8.1 节 |

变更分两类：

- 新增（字段、枚举值、消息、方法）：向后兼容（MQ-68），由 `buf breaking` 守护。
- 收紧校验与订正语义（上表 envelope.proto 的「收紧校验」、`ConnectivityChange.reason`、`DeviceEvent.mid` 的派生规则）：`buf breaking` 检测不到，按 API-130 兼容性表「收紧校验规则」一行评审，影响在 0100 改动记录 §1.4 说明。P1 生产代码中没有 `UplinkEnvelope`、`DownlinkMessage`、`DeliveryAck` 的生产方；`ConnectivityChange.reason` 的 32 字节上限与 device 的 `device_connectivity` 约束 `CHECK (octet_length(reason) <= 32)` 一致，pattern 另限制字符集，现有取值都符合。

TEST-37 样例：第 6.3 节「样例」列为「补」与「新增」的 ce-type 各提交一个 `.binpb`。

## 8. 服务间内部接口

### 8.1 调用总览

全部内部方法沿用 P1 写法：`internal: true`、`principal_types: [PRINCIPAL_TYPE_SERVICE]`、不声明 HTTP 映射；被调方按配置 `internal.callers`（服务名 → 权限码）逐方法放行，并在 `principal_token.keys` 登记调用方 kid（ADR-0027）。调用前清除上游主体令牌，以自身服务身份调用；调用 iam 时受众为 `iot-internal-iam`。客户端经 `pkg/grpcx.Dial`，只对幂等方法在 `UNAVAILABLE` 时自动重试（LAY-44），最多 3 次尝试（含首次），重试都在调用方设定的总 deadline 内完成，`DEADLINE_EXCEEDED` 不自动重试；script-runner 的调用一律不经 `pkg/grpcx` 重试（第 8.3 节）。

| 调用方 | 被调方法 | 权限码 | 用途 | 超时 / 重试 | 缓存 | 状态 |
|---|---|---|---|---|---|---|
| connector | `device.ResolveDeviceAuthContext` | `device:deviceAuthContext:resolve` | 认证上下文 | 1 s / UNAVAILABLE 重试 | `pkg/deviceclient` | 已登记 |
| connector | `product.ResolveProductConfig` | `product:productConfig:resolve` | 节点类型、认证方式、Topic 类 ACL、调试开关 | 1 s / 重试 | `pkg/productclient` | 已登记 |
| connector | `pki.ResolveCertificateBinding`、`pki.ResolveCertificateRevocationList` | `pki:certificateBinding:resolve`、`pki:certificateRevocationList:read` | X.509 指纹绑定与 CRL | 1 s / 重试 | connector 设计（不超过证书到期时间；使用条件见 ADR-0039） | 已登记 |
| connector | `iam.ListTenantStates` | `iam:tenantState:read` | 租户停用状态全量对账 | 5 s / 重试 | Valkey 租户状态（第 9 节） | 新登记 |
| processor | `product.ResolveProductConfig`、`product.ResolveThingModel` | `product:productConfig:resolve`、`product:thingModel:resolve` | 校验模式、迟到阈值、防抖、脚本版本；物模型 | 1 s、2 s / 重试；processor 侧 product 熔断（gobreaker），打开时暂停拉取（第 6.4 节） | `pkg/productclient` + 编译校验器缓存 | 已登记 |
| processor | `scheduler.ScheduleTimers`、`scheduler.CancelTimers` | `scheduler:timer:schedule`、`scheduler:timer:cancel` | 离线防抖 | 单次调用总 deadline 1 s，`pkg/grpcx` 对 `UNAVAILABLE` 的重试（按键与版本幂等）包含在这 1 s 内，`DEADLINE_EXCEEDED` 不重试；`UNAVAILABLE` 或 `DEADLINE_EXCEEDED`、条目结果为 `QUOTA_EXCEEDED` 时登记降级为立即 OFFLINE，取消只计数；processor 侧 scheduler 熔断（gobreaker，LAY-44），打开时直接降级（第 5.2 节） | — | 新增 |
| processor | `script.DecodeRaw`、`script.EncodeRaw`、`script.TransformPayload` | `script:rawData:decode`、`script:rawData:encode`、`script:payload:transform` | 透传解码与应答编码、自定义 Topic 转换 | 2 s / 不重试：`pkg/scriptclient` 以 `MaxAttempts = 1` 拨号，平台侧故障只调用一次后作为平台侧故障返回，由 processor 转存 SCRIPT_RETRY（第 5.9 节）；按池熔断打开时立即失败；租户侧错误按 reason 快速失败（第 8.3 节） | — | 新增 |
| command | `product.ResolveProductConfig`、`product.ResolveThingModel` | 同上 | 数据格式、数字 ID、布尔编码、离线队列策略；下发前物模型校验 | 1 s、2 s / 重试 | 同上 | 已登记 |
| command | `device.ResolveDeviceTargets` | `device:deviceTarget:resolve` | 单设备对象级授权，取 `product_id`、`device_name` | 5 s / 重试；返回 `RATE_LIMITED` 时原样返回北向调用方（确定未执行），不进入 retry 定时器 | 按（租户、范围快照摘要、`device_id`）短时缓存，TTL 10 s，收到 `dom.iam.permission.changed` 时清空该租户；设备部门归属变化最长 10 s 后生效 | 已登记 |
| command | `scheduler.ScheduleTimers`、`scheduler.CancelTimers` | 同上 | 同步超时、补发、重试、有效期（全部经意图表由定时器登记者登记或取消；同步调用的 `rrpc`、请求路径的 `retry`、`command-status` 的 `resend` 另直接登记，第 5.5 节） | 1 s 总 deadline / `pkg/grpcx` 只对 `UNAVAILABLE` 透明重试（最多 3 次尝试，含首次，在 deadline 内）；`DEADLINE_EXCEEDED` 不在调用内重试：同步调用置 FAILED 并返回 `UNAVAILABLE`（第 12.5 节），`command-status` 改写 resend 登记意图，其余意图由定时器登记者退避后重新登记（第 5.5 节） | — | 新增 |
| command | `script.EncodeRaw` | `script:rawData:encode` | 透传下行编码 | 2 s / 不重试，同 processor；平台侧故障或按池熔断打开时，同步调用置 FAILED 并返回 `UNAVAILABLE`，异步指令保持 CREATED，由终结扫描重新投递（第 5.5 节） | — | 新增 |
| command、data（api）、push | `iam.ResolveRolePermissions`、`iam.ExpandDepartments` | `iam:rolePermission:resolve`、`iam:department:expand` | 北向鉴权（`pkg/authz`） | 沿用 `pkg/iamclient` | `pkg/authz` | 新登记 |
| data（writer） | `product.ResolveStorageSchema` | `product:storageSchema:resolve` | schema 回源与补偿 | 1 s / 重试 | 按（租户, 产品）与版本缓存 | 已登记 |
| data（writer） | `iam.ListTenantStates` | `iam:tenantState:read` | 档位路由对账 | 5 s / 重试 | data 设计 | 已登记 |
| data（api） | `device.ResolveDeviceTargets` | `device:deviceTarget:resolve` | 查询的设备集合与对象级授权（TD-23） | 5 s / 重试 | 不缓存 | 已登记 |
| data（api） | `product.ResolveProductConfig`、`product.ResolveThingModel`、`product.ResolveStorageSchema` | 同上 | 查询时把标识符映射为列 | 同上 | 同上 | 已登记 |
| push | `device.ResolveDeviceTargets` | `device:deviceTarget:resolve` | 订阅设备的可见性 | 5 s / 重试；`RATE_LIMITED` 退避重试，期间暂停推送 | 按连接缓存，5 分钟或权限变化时刷新（按用户合并、加抖动，每副本每租户并发 ≤ 1，第 5.15 节） | 新登记 |
| script | `product.ResolveProductScript` | `product:productScript:resolve` | 取已发布脚本源码 | 1 s / 重试 | 编译结果按（租户, 产品, 版本）缓存 | 新增 |
| product | `script.RunDraftScript` | `script:draftScript:run` | 脚本调试运行与发布前编译检查（P-N-10），经 `pkg/scriptclient.RunDraft` 路由到租户所在池 | 5 s / 不重试 | — | 新增 |

data 的 writer 与 api 是同一服务（`data`）的两个部署单元，使用同一服务身份；被调方按服务名登记，部署单元之间的权限差异由 data 设计在调用侧约束。

### 8.2 scheduler `InternalService`

文件 `api/proto/iot/scheduler/v1/internal_service.proto`，包 `iot.scheduler.v1`，见 [ADR-0040](../adr/0040-scheduler-timers-grpc-and-timers-stream.md)。

| 方法 | 权限码 | 调用方白名单 | 请求 → 响应 | 语义 |
|---|---|---|---|---|
| `ScheduleTimers` | `scheduler:timer:schedule` | processor、command（P3 起登记 rule、data） | `{timers: TimerSpec[1..500]}` → `{results: ScheduleResult[]}`（与请求同序） | 逐条按定时器身份 upsert，见下 |
| `CancelTimers` | `scheduler:timer:cancel` | 同上 | `{timers: TimerRef[1..500]}` → `{results: CancelResult[]}` | 逐条按版本条件取消 |

- 定时器身份为（owner, `tenant_id`, `kind`, `key`），owner 取调用方服务身份（主体令牌的 `IssuedBy`），不接受请求指定，因此一个服务不能登记或取消其他服务的定时器，到期消息只发往 `timer.{owner}.{kind}`。
- `TimerSpec`：`tenant_id`（UUID，必填）、`kind`（`^[a-z][a-z0-9_]{0,31}$`）、`key`（`^[A-Za-z0-9_.:-]{1,128}$`）、`version`（≥ 0）、`fire_time`（必填，不晚于现在加 7 天再加 1 小时；早于现在则立即到期。登记方的业务上限必须严格小于这一上限，例如异步指令有效期最多 7 天，余下的 1 小时吸收调用方与 scheduler 之间的时钟偏差与登记延迟）、`payload`（≤ 4096 字节）。
- 每个身份保留「最高版本」`high_version`（定时器结束后保留 24 小时）：
  - 无记录：创建，结果 `CREATED`。
  - `version < high_version`，或 `version = high_version` 且该版本已到期或已取消：不变，结果 `SUPERSEDED`（迟到的登记不会复活定时器）。
  - `version = high_version` 且未结束：`fire_time` 与 `payload` 相同返回 `UNCHANGED`（同一 `fire_id`，重试幂等）；不同则替换为 `REPLACED`（新 `fire_id`）。
  - `version > high_version`：替换为 `REPLACED`。
  - 配额逐条判定：会使该（owner, 租户）未结束定时器超过上限（默认 1,000,000）的条目结果为 `QUOTA_EXCEEDED`，不生效；同批其他条目照常处理。
- `TimerRef`：`tenant_id`、`kind`、`key`、可选 `max_version`。未给 `max_version` 时无条件取消；给出时只取消版本 ≤ `max_version` 的定时器，并把 `high_version` 提升到 `max_version`。结果 `CANCELED`、`NOT_FOUND`、`KEPT_NEWER`。
- 投递：到期后发布 `TimerFired` 到 `timer.{owner}.{kind}`（`Nats-Msg-Id` = `fire_id`），收到 PubAck 后结束；发布与结束之间崩溃会以同一 `fire_id` 重发。到期时延目标 P99 < 1 s。
- 持久化：`ScheduleTimers` 返回前定时器已写入 PG（事实来源，ADR-0017 约定 6）；Valkey `iot:sch:*` 只作近端到期索引，丢失后从 PG 重建。
- 错误：整批请求非法返回 `INVALID_ARGUMENT`（`field.timers[i].…`，含 `fire_time` 超过上限；它只用来拦截调用方的编程错误，调用方按 `field.timers[i]` 定位并隔离出错的条目，第 5.5 节）；存储不可用返回 `UNAVAILABLE`。配额不作为整批错误，以逐条结果 `QUOTA_EXCEEDED` 返回，一个租户超限不影响同批的其他租户；调用方的处理见第 5.5 节（command 定时器登记者）与第 6.4 节（processor 降级为立即 OFFLINE）。
- 审计：两个方法不设 `audit`，属 SEC-120 的数据面内部变更例外：只接受 SERVICE 主体、`internal: true`，各有单独的权限码，调用方白名单由 `internal.callers` 配置校验强制，owner 只取调用方服务身份，按调用方、方法与结果计数（`iot_scheduler_internal_calls_total{caller,method,result}`，命名同 device 的内部调用计数），对拒绝的调用与调用量突增告警。不审计的理由：调用不由用户发起，只承载离线防抖、指令超时与补发等平台内部状态，重连尖峰时约 1700 次/秒；用户发起的业务变更（如下发指令）由 command 在北向方法上审计。
- 幂等：两个方法不带 `request_id`，属 API-80 的内部天然幂等批量方法例外（ADR-0040）：只接受 SERVICE 主体、`internal: true`，调用方白名单由配置强制；每一条都按调用方身份加业务键（owner, `tenant_id`, `kind`, `key`）加版本做条件 upsert 或条件取消，重复请求的结果确定（例如返回同一 `fire_id` 的 `UNCHANGED`）。一批可以跨租户，API-81 以「租户 + 方法 + request_id」为键的去重也无法直接套用。
- 租户作用域：`pkg/db` 一个事务只能设置一个 `app.tenant_id`（PG-24），因此 scheduler 按 `tenant_id` 把一批分组，每组在一个 `db.WithTenant` 事务内执行；任何一组失败时整批返回 `UNAVAILABLE`，此时其他租户组可能已经提交，调用方整批重试，已提交的条目返回 `UNCHANGED` 或 `SUPERSEDED`，结果仍然确定（API-80 例外条件③）。`tenant_id` 由调用方服务按上游消息的 ce-tenant 或已认证主体填写，scheduler 只用它做 RLS 作用域与配额，不用它授权其他服务的定时器（PG-24、SEC-120）。
- 到期扫描与 Valkey 索引重建按分片跨租户访问定时器表，登记为 PG-28 的平台任务：使用 `scheduler_platform` 账号与 `pkg/db` 的平台模式，按分片租约周期汇总审计（ADR-0040 约定 4，PG-28 受控例外）。

```mermaid
stateDiagram-v2
  state "等待到期" as Pending
  state "已投递" as Fired
  state "已取消" as Canceled
  [*] --> Pending : ScheduleTimers（CREATED）
  Pending --> Pending : 更高或同版本不同内容（REPLACED）
  Pending --> Fired : 到期并收到 PubAck
  Pending --> Canceled : CancelTimers 版本条件满足
  Fired --> Pending : 更高版本登记（REPLACED）
  Canceled --> Pending : 更高版本登记（REPLACED）
  Fired --> [*] : 保留最高版本 24 小时后清除
  Canceled --> [*] : 保留最高版本 24 小时后清除
```

P2 的定时器用法（所属服务的 durable 消费 `timer.{owner}.>`）：

| owner | kind | key | version | 到期时间 | 到期处理 |
|---|---|---|---|---|---|
| processor | `debounce` | 设备 ID | 断开会话 epoch | 断开接收时间 + 产品防抖 | 按计划到期时刻判定：存在更大 epoch、且上线时间不晚于 `fire_time` + 1 s 的会话时不产出，其余产出 OFFLINE（第 5.2 节）；`CONNECT(e)` 时以 `max_version = e − 1` 取消 |
| command | `rrpc` | 指令 mid | 0 | 调用时间 + 同步超时 | 未终结的同步指令置 TIMEOUT；只在等待副本崩溃或未完成超时写入时兜底，到期处理仍是条件更新，通常为空操作（第 5.6 节） |
| command | `resend` | 设备 ID | 上线会话 epoch | 上线 + 5 s | 会话 epoch 未变时按序补发 |
| command | `retry` | 指令 mid | 尝试次数 | 按 5、10、20、40 s，之后 60 s | 重试 `NOT_SUBSCRIBED`、`RATE_LIMITED`、暂时性 `ERROR`（`send_quota_exhausted`、`publish_failed`）与结果未知；结果未知超出设备去重窗口时按第 5.5 节置 FAILED。`node_draining` 与 `NO_SESSION` 仍依靠 ONLINE 触发的 `resend`；入队与新会话 ONLINE 交错的竞态由请求路径入队后复核会话覆盖（第 5.5 节） |
| command | `expire` | 指令 mid | 0 | 指令有效期 | 未终结的异步指令置 EXPIRED，在队列中的同时出队；指令进入终态时经取消意图以 `max_version = 0` 取消 |

command 的定时器都由意图表保证最终登记：`rrpc`、`retry`、`expire` 的登记意图与对应的状态变化在同一 PG 事务中写入；`resend` 意图只在 `command-status` 直接登记失败时写入；`expire` 在指令终态时经取消意图批量取消。定时器登记者按意图批量调用 scheduler（第 5.5、12.1 节），终结扫描兜底（第 5.5 节）。

### 8.3 script-runner `InternalService`

文件 `api/proto/iot/script/v1/internal_service.proto`，包 `iot.script.v1`（服务模块目录 `services/script`，部署单元 script-runner，SEC-03）。

| 方法 | 权限码 | 调用方白名单 | 请求 → 响应 | 脚本函数 |
|---|---|---|---|---|
| `DecodeRaw` | `script:rawData:decode` | processor | `DecodeRawRequest` → `DecodeRawResponse` | `rawDataToProtocol(bytes)`，输出 JSON 对象或数组 |
| `EncodeRaw` | `script:rawData:encode` | processor、command | `EncodeRawRequest` → `EncodeRawResponse` | `protocolToRawData(json)`，输出字节 |
| `TransformPayload` | `script:payload:transform` | processor | `TransformPayloadRequest` → `TransformPayloadResponse` | `transformPayload(topic, bytes)`，输出 JSON |
| `RunDraftScript` | `script:draftScript:run` | product | `RunDraftScriptRequest` → `RunDraftScriptResponse` | 草稿源码编译并对一条输入执行上述任一函数 |

- 三个批量方法的请求都含 `script: ScriptRef`（`tenant_id`、`product_id`、`version ≥ 1`）与 `inputs: ScriptInput[1..256]`（每条 `id`、`topic`、`data` ≤ 256 KiB；`TransformPayloadRequest` 每条输入必须带 `topic`）；响应为 `outputs: ScriptOutput[]`，与输入同序。一批只能属于同一租户、同一产品、同一脚本版本（ADR-0012；脚本按产品存储与编号版本）；请求总大小受 gRPC 4 MiB 限制，由 `pkg/scriptclient` 切批。
- 逐条结果 `ScriptOutput{id, status, data, error_message}`；`status` 为 OK、EXCEPTION、TIMEOUT（单次 50 ms，goja `Interrupt`；或超出整批时间预算未执行）、OUTPUT_INVALID（不是合法 JSON 对象或数组，或编码输出不是字节数组）、OUTPUT_TOO_LARGE（> 256 KiB）；`error_message` ≤ 256 字节，不含源码与输入内容。调用方映射：OK 外的状态映射为设备码 6801，TIMEOUT 为 6802。
- 整批时间预算：服务端在调用超时（2 s）的 75% 即 1.5 s 内结束整批，超出预算尚未执行的条目直接返回 TIMEOUT（`error_message` 注明超出批预算），因此一批死循环输入最多执行约 30 条，调用方不会因整批超时得到 `DEADLINE_EXCEEDED`。调用方仍得到 `DEADLINE_EXCEEDED` 时（网络或过载）按平台侧故障处理（第 5.9 节），不计入 G5 判定。
- 整批错误：`SCRIPT_NOT_FOUND`（NOT_FOUND，版本不存在或未发布，调用方映射 6800）、`SCRIPT_COMPILE_FAILED`（FAILED_PRECONDITION，已发布版本无法编译，映射 6801）、`SCRIPT_CIRCUIT_OPEN`（FAILED_PRECONDITION，「租户 × 产品 × 脚本版本」熔断打开，metadata `product_id`、`version`、`retry_after_ms`，后者只作提示；调用方按逐条 6801 快速失败，不重投）、`SCRIPT_TENANT_BUSY`（RESOURCE_EXHAUSTED，租户在本副本的并发配额已满；调用方按逐条 6801 快速失败，不重投）。熔断打开是预期的隔离状态，script-runner 不按服务端故障记录：访问日志为 INFO，熔断状态本身记 WARN 并计 `iot_script_circuit_open_total`。依赖故障（回源 product 失败等）返回 `UNAVAILABLE`（metadata `retry_after_ms`），调用方只调用一次，作为平台侧故障处理（第 5.9 节）。
- 只调用一次：`pkg/scriptclient` 为每个池调用 `grpcx.Dial` 时强制 `MaxAttempts = 1`，不生成 `retryPolicy`；池配置中 `max_attempts` 大于 1 时配置校验失败（做法同 `services/apigw/conf` 的 `Backend`）。依赖故障的 `UNAVAILABLE`、连接被拒绝、池内没有可用副本、在途中断都只调用一次，作为平台侧故障返回，`pkg/scriptclient` 不自行重试；gRPC 的重试按状态码判断、不看 reason，服务端进程在执行期间退出时客户端同样得到 `UNAVAILABLE`，透明重试会把造成退出的请求发到同池的另一个副本。gRPC 对服务端未处理的流（GOAWAY、REFUSED_STREAM）仍做透明重试，这时服务端没有执行脚本，不影响下文的上界。
- 按池的调用方熔断：`pkg/scriptclient` 按池统计连接被拒绝、池内没有可用副本（没有 ready 的子连接）、连接建立失败、`UNAVAILABLE`、`DEADLINE_EXCEEDED`，连续失败达到阈值后打开该池的熔断，打开期间对该池的调用立即返回「池不可用」，不再等待超时；半开时按池探测（gRPC health 检查或一次真实调用），成功后关闭。阈值与探测间隔由 processor 设计确定。它与下文按（租户, 产品, 版本）的熔断相互独立：池熔断表示平台侧故障，消息转存 SCRIPT_RETRY（第 5.9 节）；租户熔断表示租户侧故障，消息按 6801 ack。
- 隔离：部署按租户哈希分为若干池（大客户可专属池），`pkg/scriptclient` 按 `fnv1a32(tenant_id) % 池数` 与专属表路由；每个副本按租户限制并发执行数（按正常负载留余量，触发即计数并告警）；超时、连续失败按「租户 × 产品 × 脚本版本」熔断（gobreaker）并告警。goja 没有内存上限，也无法逐次检测内存：容器内存上限 + `GOMEMLIMIT`，单次分配失控导致的进程退出只影响该池（ADR-0012 约定 4）；进程重启后服务端的熔断状态丢失，因此由调用方侧补充按租户的熔断：
  - 疑似：`pkg/scriptclient` 按（租户, 产品, 脚本版本）跟踪「本租户请求已发出、在途时连接被服务端中断」（流被 reset 或 EOF，即服务端进程在执行期间退出）。普通批中出现这种中断时只把该键标为「疑似」，不计数；被中断的请求按平台侧故障处理（转存 SCRIPT_RETRY 或 NAK），不以 6801 ack。连接被拒绝、池内没有可用副本、连接建立失败、`UNAVAILABLE`、`DEADLINE_EXCEEDED` 都不涉及任何租户，计入按池熔断，按第 5.9 节的平台侧故障处理。
  - 隔离调用与计数：本调用方副本对疑似键的调用改为单条串行发出，每次只发一条输入；本副本的全部疑似键共用一个串行通道，同一时刻只有一个隔离调用在途，不与本副本其他疑似键的请求同时在途。只有隔离调用再次被中断才计 1 次；隔离调用成功则计数清零，该键退出疑似状态，恢复普通批。连续 3 次计数后打开该键的调用方侧熔断：该租户该产品该版本的消息按逐条 6801 快速失败（ack，不进 DLQ），不在 UPLINK 或 SCRIPT_RETRY 积压；同一租户其他产品的脚本不受影响。
  - 半开：打开后按指数退避做单条探测，首次 5 min，每次失败翻倍，上限 1 h；探测按隔离调用的方式只发一条输入，成功即关闭并清零，被中断则重新打开并把退避翻倍。另有两种情况立即关闭：该产品的 `ProductConfig.script_version` 变化（收到 `dom.product.product.changed` 后换到新版本，按新的（租户, 产品, 版本）重新计数），或运维经调用方服务（processor、command）的管理入口手动重置，入口由各服务设计给出。熔断持续打开超过一个半开周期时告警（第 14 节）。
  - 同池误伤：整池不可用（滚动发布、整池重启、进程反复退出）期间的连接拒绝不涉及任何租户，只打开按池熔断（第 12.5 节）。同池租户 B 的在途请求因 A 引起的进程退出被中断时，B 只被标为疑似，该请求转存 SCRIPT_RETRY 后重新处理；B 的隔离调用在同一调用方副本内不会与 A 的请求同时在途（A 同样处于疑似状态，共用串行通道），只有恰好与其他调用方副本上 A 的请求造成的退出重叠时才计数，连续 3 次重叠的概率很低。即使 B 被误伤打开，也在一个半开周期（5 min）内经探测自动关闭。
  - 上界（按 A 的每条输入都使进程退出推导，即 G5 的超大分配场景）：每个调用方副本在打开前最多造成「每池副本数 + 3」次进程退出：标为疑似之前已发往各服务端副本的普通批使每个服务端副本最多退出一次，之后 3 次隔离调用各一次。打开后每次半开探测最多再造成 1 次，每个调用方副本在打开后的 24 小时内最多 26 次探测（5、15、35、75 min，之后每 60 min 一次）。因此在 A 的脚本版本不变、未手动重置期间，打开前的退出次数不超过「调用方副本数 ×（每池副本数 + 3）」，打开后每 24 小时不超过「26 × 调用方副本数」。每次调用只发往一个副本，被中断的请求不会被重试到其他副本。A 只有部分输入使进程退出时，成功的隔离调用会清零计数，退出次数没有固定上界：疑似标记计入 `iot_scriptclient_suspect_total{pool}` 并告警，运维经同一管理入口手动打开该键的熔断。
- 脚本源码 ≤ 128 KiB（SEC-62）；编译结果按（租户, 产品, 版本）进程内缓存，版本不可变，不需要失效通知；`RunDraftScript` 不缓存。

### 8.4 product 新增 `ResolveProductScript`

| 方法 | 权限码 | 调用方白名单 | 请求 → 响应 | 错误 |
|---|---|---|---|---|
| `ResolveProductScript` | `product:productScript:resolve` | script | `{product: ProductRef, version ≥ 1}` → `ProductScript{version, source, source_sha256, publish_time}` | 产品不存在或已删除 `PRODUCT_NOT_FOUND`；版本不存在或未发布 `PRODUCT_SCRIPT_NOT_FOUND`（新增，NOT_FOUND） |

- 每个产品一份解析脚本，含 `rawDataToProtocol`、`protocolToRawData`、`transformPayload` 三个入口；草稿可编辑，发布后版本不可变。`ProductConfig.script_version`（新增，12）为最新已发布版本，0 表示没有；脚本发布使产品 `revision` 增加并广播 `dom.product.product.changed`。
- `TopicClass.script_enabled`（新增，9）为 true 时，该 Topic 类的上行先经 `transformPayload`。字段经 `ProductConfig.topic_classes` 送达 processor；在 product 的 P2 修订设计（P-N-10）之前为只读（OUTPUT_ONLY，恒为 false），P-N-10 与存储、校验、错误 reason 同批把它改为可写。
- 脚本的北向管理（编辑、发布、调试运行）属 product 的 P2 修订设计（P-N-10）；`DATA_FORMAT_RAW` 产品发布前要求已有已发布脚本。

### 8.5 下行、节点控制与会话查询不用 gRPC

- 下行（D1）：command、processor 经 `pkg/downlink` 发布到 `iot.down.{node}`；connector 节点只订阅自己的 subject。节点地址就是 subject，节点上下线不需要更新服务发现；请求-应答由 NATS 的 `_INBOX` 完成。
- 节点控制（D2）：`NodeControl` 只在 connector 节点之间使用：`KICK_SESSION`（接管，按 epoch）、`KICK_DEVICE`（吊销、管理员踢线，按 `device_id` 与 `revision`）、`KICK_TENANT`（租户停用）、`DRAIN`（摘流）、`KICK_CERTIFICATE`（证书吊销，按 `device_id` 与叶证书指纹）。其他服务需要踢线时经领域事件（`access_revoked`、`tenant.disabled`、`dom.pki.certificate.revoked`）驱动 connector。
- 证书吊销的踢线：吊销事件 `CertificateRevokedPayload` 含证书 ID、`device_id`、指纹、签发者 ID 与吊销时间，没有 `product_key`、`device_name`，无法经注册表定位会话所在节点，会话条目也不记录证书。因此消费 `connector-dom-pki` 的节点先失效本地绑定缓存、按签发者重拉 CRL 并断开本节点匹配的会话，再按 `pkg/session` 的 `Reader.Nodes()` 向全部存活节点发送 `KICK_CERTIFICATE`（`tenant_id` 取事件的 ce-tenant，`fingerprint_sha256` 取事件指纹，`reason = certificate_revoked`），全部节点应答或超时后才 ack。处理节点先按 `fingerprint_sha256` 失效本地绑定缓存（正在进行的绑定查询结果不写入缓存），使该证书再次连接时必须查询 pki 主库，再按本地连接状态中认证所用的叶证书指纹匹配，只断开 `device_id` 与指纹都一致的会话，同一设备以密钥认证的会话不受影响，重复执行无副作用。请求丢失由各节点周期复核本地 X.509 会话与绑定缓存兜底（ADR-0039），复核周期与吊销生效时限由 connector 设计给出（第 17.1 节）。取不到新 CRL 时，该签发者的 X.509 新会话逐次查询 pki 主库，已建会话保留并以绑定查询复核；绑定查询也不可用时拒绝 X.509 新会话。重新拉取到的 CRL 编号低于拉取前已接受的最高编号，或编号相同而内容不同时，拒绝该签发者的新会话并告警，直到吊销历史与编号恢复（ADR-0039）。
- 会话查询：command 与 processor 经 `pkg/session` 读注册表（第 9.2 节）。connector 的北向管理 API（会话查询、踢线、节点、连接统计）是否在 P2 由 connector 设计确定，经 apigw 暴露，不作为内部接口。

### 8.6 P2 不新增的内部接口

| 候选 | 结论 |
|---|---|
| data 内部接口 | P2 没有其他服务读 TDengine；rule 的周期聚合（P3）与 asset（P7）接入时新增 |
| command 内部接口 | 长轮询拉取 `PullPendingDownlinks` 随 connector-http（P6）新增；规则动作下发（P3）随 rule 设计新增。data-api 按 mid 查全链路只读 `cmd_log`，不调用 command |
| connector 内部接口 | 见第 8.5 节 |
| push 内部接口 | 推送只经 `rt` subject |

## 9. Valkey

### 9.1 键全表

键中的 ID 一律为 32 位紧凑形式（`<tenant32>`、`<device32>`）；`{…}` 为 hash tag，同一设备的多键操作与 Lua 只作用于同一 slot（ADR-0017 约定 4）。容量按 10 万在线设备、1 万 msg/s、每设备 10 个属性估算。

| 键模式 | 唯一写入方 | 读取方 | 结构与内容 | TTL | 容量估算 |
|---|---|---|---|---|---|
| `iot:sess:{<pk>.<dn>}` | connector | command、processor（`pkg/session`） | 哈希：`epoch`、`node`、`conn`、`tid`、`did`、`rev`（认证所用 revision）、`gw`（P4 子设备的网关 ID）、`ts`（上线毫秒）、`mv`（MQTT 版本） | 无（断开时 CAS 删除；回收者与对账清理） | 约 250 B × 10 万 ≈ 25 MB |
| `iot:sess:{<pk>.<dn>}:epoch` | connector | — | epoch 计数器（ADR-0020 约定 4） | 30 天，每次上线续期（时间下限保证丢失后仍单调） | 约 7 MB |
| 吊销水位与代标记（`iot:sess:` 下，与会话键同 slot） | connector | — | 按 `device_id` 的水位（键带租户段）；每 slot 一个代标记 | 水位 ≥ 7 天 + 认证缓存 TTL；代标记无 TTL（ADR-0035） | 只有被吊销过的设备，可忽略 |
| `iot:node:<node>` | connector | — | 节点租约 | 15 s，每 5 s 续约 | 可忽略 |
| `iot:node:index` | connector | command（`pkg/session`） | 有序集合：节点 ID → 租约到期毫秒 | 无（回收者移除） | 可忽略 |
| `iot:node:{<node>}:sess` | connector | — | 集合：该节点会话的 `pk.dn` | 无（回收完成后删除） | 约 10 MB |
| `iot:node:tenants` | connector（`connector-dom-tenant`） | connector 各节点（本地缓存 5 s） | 哈希：`<tenant32>` → `状态:aggregate_version` | 无（可由 `ListTenantStates` 重建） | 可忽略 |
| `iot:rl:connector:*` | connector | — | GCRA（`pkg/ratelimit`）：单设备连接频率、来源 IP 与租户的连接速率（0x9F）；不含租户在线连接数配额（P4，第 3.2 节） | 按限流周期 | 峰值约 8 MB |
| `iot:proc:dd:<tenant32>:{<device32>}:<bucket>` | processor | — | 哈希：`SHA-256(method ‖ 0x00 ‖ id ‖ 0x00 ‖ 原始报文字节)` 的前 8 字节 → 首次应答 code；`<bucket>` = 接收时间秒 ÷ 300 | 15 分钟 | 约 130 MB |
| `iot:dp:<tenant32>:{<device32>}` | data-writer | data-api（`pkg/latest`）、P3 rule | 哈希：`property_id` → `<sample_time 毫秒>:<PropertyValue protobuf>` | 30 天，每次写入续期 | 约 50 MB |
| `iot:cq:<tenant32>:{<device32>}`（及同 slot 的 `:m`、`:nid`）；`iot:cq:` 下按 slot 的代标记 | command | — | 离线队列（按入队顺序）、指令下行报文、数字 ID 映射；代标记用于检测队列丢失并触发从 PG 重建（第 12.5 节，键布局由 command 设计给出） | 队列中最晚有效期 + 1 小时 | 1% 设备各 5 条 ≈ 5 MB |
| `iot:rl:command:*` | command | — | GCRA：每产品广播每秒 1 次 | 按限流周期 | 可忽略 |
| `iot:sch:*` | scheduler | — | 近端到期索引（布局由 scheduler 设计给出，PG 为事实来源）；按分片组织，键中不带租户段，属 SEC-55 的受控例外：值中带 `tenant_id`，到期处理按该租户进行（ADR-0040 约定 4） | ≤ 到期时间 + 1 小时 | 重连尖峰 10 万定时器 ≈ 10 MB |

- 合计约 250 MB；本机 P2 压测的 Valkey `maxmemory` 至少 1 GiB（现为 512 MB，`noeviction` 下写满会使上线与写入失败）。
- `iot:sess:{<pk>.<dn>}` 不带租户段，属 SEC-55 的认证前路由键例外（SEC:101）：`productKey` 全局唯一且不复用，`deviceName` 删除后可复用，读取方必须比对条目中的 `did`（与 `tid`）后才使用。
- `pkg/mq/inbox` 的 `iot:ib:*` 在 P2 没有使用方（第 6.4 节）。
- processor 去重的适用范围与键：
  - 范围：只对带报文 `id` 的系统 Topic 上的设备上行请求与应答去重，即属性、事件、批量上报，各 `*_reply` Topic，以及 `DecodeRaw` 从 `up_raw`、`down_raw_reply` 解码出的元素。自定义 Topic `/{pk}/{dn}/user/{path}` 一律不去重（协议 §3.3 不要求报文带 `id`）；模拟信封不去重（第 5.13 节）；无法解析或没有 `id` 的报文不去重。
  - 透传：`up_raw` 与 `down_raw_reply` 在 `DecodeRaw` 之后查询与记录，不按二进制报文本身去重；method 取解码元素的 `method`，`id` 取该元素的 `id`，输出有多个元素时以第一个带 `id` 的元素作为整个信封的去重键，没有元素带 `id` 时不去重（第 5.9 节）。
  - 哈希字段为 `SHA-256(method ‖ 0x00 ‖ id ‖ 0x00 ‖ 原始报文字节)` 的前 8 字节，与协议 §4.9 的（deviceId、method、`id`、报文摘要）一致：deviceId 由键中的设备段区分；method 是平台从 Topic 推导的 method（透传为 `DecodeRaw` 输出的 method），不是报文里可选的 `method` 字段。
- processor 去重的读写：查询当前与前两个分桶，命中返回首次 code；处理成功并发出应答之前写入当前分桶（`HSETNX`）。去重记录在处理完成后才写入，所以只覆盖「首次处理已完成后」到达的重发（第 12.2 节）。Valkey 不可用时跳过去重并计 `iot_processor_dedup_errors_total`，不 NAK。
- 最新值写入用 Lua：逐属性比较毫秒前缀，新值的 `sample_time` 大于或等于已存值才覆盖（D17）；`backfill = true` 的点同样参与比较（旧数据不覆盖新值）；`simulated` 事件不写。

### 9.2 `pkg/session` 只读契约

`pkg/session` 是会话注册表的唯一编解码实现：connector 用它的键构造与字段编码写入（写入用的 Lua 留在 connector 内部），command、processor 只用它的读取接口（LAY-41）。

| 导出 | 语义 |
|---|---|
| `Key(productKey, deviceName) string`、`EpochKey(…)`、`NodeIndexKey()`、`NodeSessionsKey(node)` | 键构造 |
| `Session{TenantID, DeviceID, Epoch, Node, ConnectionID, Revision, GatewayID, ConnectTime, MQTTVersion}` | 条目解码结果 |
| `Reader.Lookup(ctx, productKey, deviceName) (Session, error)` | 单设备读取；不存在返回 `ErrNotFound`；Valkey 错误按 `cache.MapError` |
| `Reader.LookupMany(ctx, keys) ([]Lookup, error)` | pipeline 批量读取；`Lookup{Session, Found}` 与请求同序 |
| `Reader.Nodes(ctx) ([]string, error)` | 租约未过期的节点 |

读取方必须校验 `Session.TenantID`、`DeviceID` 与自己持有的设备一致；会话只表示「最近一次登记」，投递结果以 connector 的回执为准。

## 10. TDengine

### 10.1 库

| 库 | 内容 | 创建方 | P2 使用 |
|---|---|---|---|
| `iot_d30`、`iot_d90`、`iot_d365`、`iot_d1095` | 设备数据，按租户档位路由（TD-10） | `iotctl`（TD-09，`CACHEMODEL 'both'`、`PRECISION 'ms'`、生产 `REPLICA 3`、`WAL_LEVEL 2`） | 是 |
| `iot_trace` | `msg_log`、`conn_log`（KEEP 15d、DURATION 1d） | `iotctl` | 是 |
| `iot_ops`、`iot_rollup` | 规则执行、计量、降采样 | `iotctl` | 否（P3 起） |

档位路由：data 以 `data-dom-tenant` 与 `ListTenantStates` 维护「租户 → 档位库」路由（存 data 的 PG，进程内缓存）；`TenantUpdatedPayload` 不含档位，档位变化经 `ListTenantStates` 对账取得（N-9），换档后新数据写新库，查询按时间段合并（TD-10）。

### 10.2 超级表归属

```mermaid
erDiagram
  prop_pid {
    timestamp ts PK "属性采样时间"
    varchar c_prop "每属性一列，由 StorageSchema 决定"
    varchar tenant_id "标签"
    varchar product_id "标签"
    varchar device_id "标签"
  }
  prop_ext {
    timestamp ts PK "采样时间"
    varchar mid PK "可区分属性的派生 ID"
    varchar prop_id "属性标识符"
    varchar value "原文或规范 JSON"
  }
  event {
    timestamp ts PK "事件时间"
    varchar mid PK "事件 mid"
    varchar event_id "事件标识符"
    varchar params "输出参数 JSON"
  }
  status_log {
    timestamp ts PK "连接或断开时间"
    varchar mid PK "信封 mid"
    bigint epoch "会话 epoch"
    varchar state "状态"
  }
  cmd_log {
    timestamp ts PK "指令创建时间"
    varchar mid PK "指令 mid"
    bigint revision "记录版本，只写更大者"
    varchar state "当前状态"
    varchar params "输入参数"
    varchar output "输出参数"
  }
  msg_log {
    timestamp ts PK "上行接收时间"
    varchar mid PK "上行 mid"
    int code "处理结果码"
    varbinary payload "调试或出错时的原文"
    varchar dropped "被丢弃数据点的 JSON 数组"
  }
  conn_log {
    timestamp ts PK "发生时间"
    varchar mid PK "记录 ID"
    varchar kind "连接事件类别"
    varchar reason "原因"
  }
  prop_pid ||--o{ prop_ext : "同一设备的超长属性，逻辑关联 device_id"
  event }o--|| status_log : "同一设备，逻辑关联 device_id"
  cmd_log }o--|| status_log : "同一设备，逻辑关联 device_id"
  msg_log ||--o{ event : "上行 mid 派生事件 mid"
  conn_log }o--|| status_log : "连接事件对应状态变化，逻辑关联 mid"
```

| 超级表 | 库 | 子表前缀 | 主键 | 来源 | 写入 | 约束 |
|---|---|---|---|---|---|---|
| `prop_{pid}` | `iot_d*` | `p_` | `ts` | PROPERTY 中不在 `ext_properties` 的点 | `data-writer-tdengine` | 只写上报列，列名由 `protocol/tsl.ColumnName` 推导；批内同设备同 ts 合并；`columns` 为空时不建表 |
| `prop_ext` | `iot_d*` | `px_` | `(ts, mid)` | PROPERTY 中 `ext_properties` 的点 | 同上 | `mid` 列为「事件 mid + 属性标识符」的确定性派生，同一报文的多个超长属性不互相覆盖（product Q9）；`value` 按 `ExtProperty.encoding` |
| `event` | `iot_d*` | `ev_` | `(ts, mid)` | EVENT | 同上 | `params` ≤ 16000 字节 |
| `status_log` | `iot_d*` | `st_` | `(ts, mid)` | STATUS | 同上 | 记录 state、epoch、reason、node、protocol |
| `cmd_log` | `iot_d*` | `cmd_` | `(ts, mid)` | COMMAND | 同上 | ts = 指令创建时间，mid = `command_mid`；`revision BIGINT` 列；每次状态变化携带全部列整行重写（TD-25）：先在批内按 `command_mid` 取 `revision` 最大的一条，再按 (ts, mid) 查出已存的 `revision`，只写入更大的；旧 revision（跨批重投、DLQ 重放）跳过写入并 ack，计入指标。同一 `command_mid` 的先读后写不得并发：在同一处理者内串行，或放在按 `command_mid` 加的锁内，方式由 data 设计确定（例如 cmd 事件改由独立 durable 消费且每分区只有一条在途）；输入与输出各 `VARCHAR(16000)`（P-N-17） |
| `msg_log` | `iot_trace` | `msg_` | `(ts, mid)` | `MessageTrace` | `data-writer-trace` | payload 为 VARBINARY ≤ 16 KiB（TD-20），只在产品开调试或出错时有值；`dropped` 为 `VARCHAR(16000)`（TD-18），存 `MessageTrace.dropped` 的紧凑 JSON 数组，没有丢弃时为 NULL。按 500 条 × 单条 97 字节核算，JSON 数组最多约 50000 字节，超过 TD 行长预算（payload 16 KiB 加 dropped 须在 40 KB 之内，口径同 TD-50），因此列宽取 16000 字节：数组超过 16000 字节时 data-writer 改写为 `{"truncated":true,"count":<总条数>,"items":[<放得下的前若干条>]}`，与第 7.4 节的超长处理一样不截断 JSON 文本 |
| `conn_log` | `iot_trace` | `conn_` | `(ts, mid)` | `ConnectionTrace` | `data-writer-trace` | mid 列为记录 ID |

- 标签固定为 `tenant_id`、`product_id`、`device_id`（VARCHAR(32)，紧凑形式，TD-21）；子表名 `{前缀}_{device32}`，首次写入经 `USING … TAGS` 自动建表（TD-14）。
- DDL 只由 data 的 schema 管理器执行（TD-26）：库由 `iotctl` 建；固定超级表（`prop_ext`、`event`、`status_log`、`cmd_log`、`msg_log`、`conn_log`）由 schema 管理器在启动时幂等创建；`prop_{pid}` 由 `data-dom-tsl` 与写入补偿（TD-28）创建与加列。由 leader 还是全部副本执行由 data 设计确定并统一 TD-27 措辞（0099 遗留）。ADR-0005 约定 5 规定由 schema 管理器的 leader 执行 DDL：如果 data 设计选择全部副本执行，或写入补偿（TD-28）在 writer 的本副本执行 DDL 而不转交 leader，须先新写 ADR，部分取代 ADR-0005 约定 5，并登记到 ADR 索引的取代关系。
- P2 不写入：`raw`、`delivery` 事件；`simulated = true` 的事件；`job_log`、`ota_log`（P4）、`rule_exec`（P3）、`usage`（P4）。
- 写入遵守 ADR-0019：STMT2、每批 ≤ 1000 行或 100 ms、单批超时 10 s、AckWait 60 s / 处理超时 30 s、`NotBefore` = 当前 − KEEP + 1 天、整批拒绝按消息二分、熔断暂停拉取；`write_conns_per_db` 8～16，`max_stmts_per_conn` 按库内（产品 × 列集合）总数设置。
- 查询只经 data-api 的专用 taosAdapter（`iot_reader`，`rejectQuerySqlRegex`，TD-55），三要素与租户保护按 TD-40～TD-47；验证通过前 data-api 不上线（ADR-0019 约定 10）。

## 11. 授权

### 11.1 NATS 账号

每个部署单元独立 NATS 用户（MQ-64）。下表只列业务 subject；拉取 durable 所需的 JetStream API（`$JS.API.INFO`、`STREAM.INFO`、`CONSUMER.CREATE`、`CONSUMER.DURABLE.CREATE`、`CONSUMER.INFO`、`CONSUMER.MSG.NEXT`、`$JS.ACK.<stream>.<durable>.>`、`STREAM.MSG.GET`）、`MAX_DELIVERIES` 通告、`dlq.{svc}.>` 与 `_INBOX.>` 按 MQ 第 13 节模板逐个 durable 写全（stream 名逐个列出，`*` 不能代替 `UPLINK_*`）。

| 用户 | publish | subscribe | durable | 选主键 |
|---|---|---|---|---|
| connector（每节点） | `iot.up.*`（不含 `iot.up.*.sim`）、`iot.trace.*`、`iot.node.*.ctl`、对 `iot.down.<自身>` 请求的应答（`allow_responses`） | `iot.down.<自身>`、`iot.node.<自身>.ctl`、`dom.device.device.changed`、`dom.product.product.changed` | `connector-dom-device`、`connector-dom-pki`、`connector-dom-tenant` | `reaper.connector` |
| processor | `iot.evt.*.prop.>`、`iot.evt.*.event.>`、`iot.evt.*.status.>`、`iot.evt.*.reply.>`、`iot.evt.*.raw.>`、`iot.evt.*.delivery.>`、`iot.scriptretry.>`、`iot.trace.*`、`iot.down.*`、`rt.*.prop`、`rt.*.status` | `dom.product.product.changed` | `processor-uplink`、`processor-timer`、各池的 `processor-script-{pool}`（按池名逐个列出） | — |
| data-writer | `audit.data.>`（DDL 审计与 data-api 的重放审计）、`task.data.>`（data-api 写入的任务步骤），均经 data 的 outbox relay（第 5.16 节） | `dom.product.product.changed` | `data-writer-tdengine`、`data-writer-latest`、`data-writer-trace`、`data-dom-tsl`、`data-dom-tenant` | `outbox.data`；schema 管理器键由 data 设计确定 |
| data-api | `dom.>`、`audit.>`、`iot.evt.>`、`iot.up.*`、`iot.up.*.sim`、`iot.scriptretry.>`、`timer.>`（只用于 DLQ 重放，deny 四个 core 广播 subject）；`rt.*.task`（批量重放任务的状态推送）；`dlq.data.>`；DLQ 流读取与删除所需 API；TASKS 的 `STREAM.INFO` 与 `$JS.API.STREAM.MSG.GET.TASKS` | `dom.product.product.changed`、`dom.iam.permission.changed`；`data-task-dlq-replay` 的 MAX_DELIVERIES 通告 | `data-task-dlq-replay`（TASKS 上的查询、创建、拉取与 ack） | `task-cleanup.data`（`pkg/lro` 清理者） |
| command | `iot.down.*`、`iot.evt.*.cmd.>`、`iot.rpc.reply.*`、`rt.*.cmd`、`audit.command.>` | `iot.rpc.reply.*`、`dom.product.product.changed`、`dom.iam.permission.changed` | `command-reply`、`command-delivery`、`command-status`、`command-timer` | `outbox.command`、`finalize.command`（终结扫描）、`cq-rebuild.command`（离线队列重建者，第 12.5 节） |
| scheduler | `timer.>`（发布时只能写 `timer.{owner}.{kind}`，owner 由服务端从调用方身份取得） | — | — | 分片租约键由 scheduler 设计确定 |
| push | — | `rt.>`、`dom.iam.permission.changed` | —（会话吊销与租户停用按令牌有效期生效，第 5.15 节） | — |
| device（增量） | `iot.up.*.sim`（在线调试注入，只能发布模拟信封）、`rt.*.task`（`pkg/lro`） | — | — | — |
| script-runner | 无 NATS 账号 | — | — | — |

- 共用的 `SERVICE_PERMISSIONS` 在 P2 服务全部切换为独立用户后，publish 另 deny `iot.up.>`、`iot.evt.>`、`iot.scriptretry.>`、`iot.trace.>`、`iot.down.>`、`iot.node.>`、`iot.rpc.reply.>`、`rt.>`、`timer.>`、`task.data.>`，以及 P2 新增 durable（含 `data-task-dlq-replay`）的拉取与 ack、选主键 `reaper.connector`、`outbox.command`、`finalize.command`、`cq-rebuild.command`、`outbox.data`、`task-cleanup.data`，subscribe deny `iot.down.>`、`iot.node.>`、`rt.>`。T2-17 的验收包含反例：data 以外的用户不能发布 `task.data.>`，也不能拉取 `data-task-dlq-replay`。
- 「只订阅本节点」需要每个 connector 节点的凭据能限定到自身节点 ID（例如以节点 ID 作为 NATS 用户名并用权限模板），具体方式由 connector 设计确定。
- NATS 的 `*` 只匹配一个 token，`iot.up.*` 不匹配 `iot.up.{p}.sim`，因此 connector 不能发布模拟信封，device 也不能发布真实上行与连接事件；processor 按 subject 决定模拟语义（第 5.13 节），不依赖信封里的 `simulated` 字段。T2-17 的验收包含反例：device 发布 `iot.up.0` 被拒，connector 发布 `iot.up.0.sim` 被拒。
- `iot.scriptretry.>` 只有 processor 与 data-api（重放）能发布：processor 对 `iot.scriptretry.{pool}` 上的信封与 `iot.up.{p}` 同样信任，对 `iot.scriptretry.{pool}.sim` 上的信封按模拟信封处理，转存时按来源 subject 选择二者之一。
- data-api 的重放发布权使它成为受信组件（MQ 第 13 节）：P2 新增 `iot.up.*`、`iot.scriptretry.>` 与 `timer.>` 后，被攻破时还能伪造设备上行与定时器到期；processor 不能识别伪造的信封身份，data-api 设计须给出访问控制、重放审计与 `Iot-Replay` 告警。

### 11.2 Valkey ACL

| 用户 | 键权限 | 说明 |
|---|---|---|
| `connector` | `~iot:sess:*`、`~iot:node:*`、`~iot:rl:connector:*` | 增加限流前缀；吊销水位若不在 `iot:sess:` 下需随 connector 设计增加前缀 |
| `processor`（新增） | `~iot:proc:*`、`%R~iot:sess:*` | 去重窗口；会话只读 |
| `data-writer` | `~iot:dp:*` | 不变 |
| `data-api`（新增） | `%R~iot:dp:*` | 最新值只读 |
| `command` | `~iot:cq:*`、`~iot:rl:command:*`、`%R~iot:sess:*`、`%R~iot:node:*` | 增加限流前缀 |
| `scheduler` | `~iot:sch:*` | 不变 |
| push、script-runner | 无用户 | 不访问 Valkey |

命令集合沿用 `+@all -@admin -@dangerous -keys -scan -randomkey resetchannels`；`EVAL` / `EVALSHA`、`TIME`、`WAITAOF` 在该集合内可用（connector 的 epoch 与水位脚本依赖，部署前用 `smoke.sh` 正反例确认）。

### 11.3 TDengine

| 账号 | 使用方 | 访问端点 | 权限边界 |
|---|---|---|---|
| `iot_writer` | data-writer（含 schema 管理器） | 写入用 taosAdapter（≥ 2 端点） | 社区版无 GRANT，边界靠代码路径（TD-52） |
| `iot_reader` | data-api | 专用 taosAdapter（`rejectQuerySqlRegex` 拒绝 DDL、写入与删除，含 STMT / STMT2 / schemaless） | NetworkPolicy 只放行 data-api 到专用实例（TD-54、TD-55） |
| `root` | `iotctl` Job | 写入用 taosAdapter | 只建库与账号 |

其他 P2 服务没有 TDengine 账号，也不在 TDengine 的 NetworkPolicy 放行列表中。

### 11.4 内部接口白名单与密钥登记

| 被调方配置 | `internal.callers` 新增（服务 → 权限码） | `principal_token.keys` 新增 kid |
|---|---|---|
| device | push → `device:deviceTarget:resolve`（command、data、connector 已在白名单） | command、push（connector、data 已登记） |
| product | script → `product:productScript:resolve`（connector、processor、command、data 已在白名单） | connector、processor、command、script |
| pki | 不变（connector） | 不变 |
| iam | connector → `iam:tenantState:read`；command、data、push → `iam:rolePermission:resolve`、`iam:department:expand` | connector、command、push（data 已登记） |
| scheduler（新） | processor、command → `scheduler:timer:schedule`、`scheduler:timer:cancel` | processor、command |
| script（新） | processor → decode、encode、transform；command → encode；product → `script:draftScript:run` | processor、command、product |

上线顺序沿用 device 设计：先在被调方登记白名单与 kid，再上线调用方。新增权限码按 iam Q9 以单独小提交登记到 iam 权限目录并递增 `catalog_version`（内部权限码只登记，不进角色模板）。

## 12. 可靠性语义

### 12.1 提交点

| 环节 | 提交点 | 无法提交时 |
|---|---|---|
| connector 上行 QoS1 / QoS2 | UPLINK PubAck 之后按接收顺序写 PUBACK / PUBREC（ADR-0020 约定 1） | 5 s 提交时限内以同一 `Nats-Msg-Id` 重试；仍失败 MQTT 5 回 0x83，3.1.1 断开（`uplink_unavailable`） |
| connector 上行 QoS0 | 异步发布不等待 | 丢弃计指标 |
| connector 连接事件 | `CONNECT`、`DISCONNECT` 信封 PubAck；注册表条目在 `DISCONNECT` 确认后删除 | 同一 mid 持续重试，已产生的信封不丢弃；`CONNECT` 超过提交时限时 MQTT 5 发 DISCONNECT 0x89，3.1.1 断开（`uplink_unavailable`）；UPLINK 不可提交（PubAck 连续失败或待发数超过阈值）时新连接在登记注册表之前被拒绝（CONNACK 0x88 / 0x03），待发数不超过「节点连接数 × 2」，恢复后按重连尖峰的速率上限发布积压（第 5.1 节） |
| processor | EVENTS 全部 PubAck，需要防抖的 `DISCONNECT` 的定时器登记成功（结果为 `CREATED`、`REPLACED`、`UNCHANGED` 或 `SUPERSEDED`，`SUPERSEDED` 不产出 OFFLINE、不 NAK）或已降级产出 OFFLINE，之后发系统应答并 ack UPLINK | EVENTS 或 SCRIPT_RETRY 整体故障、processor 侧 product 熔断打开时暂停拉取（EVENTS 整体故障时 `processor-script-{pool}` 与 `processor-timer` 一起暂停）；scheduler 不可用、超时、熔断打开、条目 `QUOTA_EXCEEDED` 或取不到产品配置时防抖降级为立即 OFFLINE；script-runner 平台侧故障时原信封转存 SCRIPT_RETRY（PubAck 后才 ack UPLINK，第 5.9 节）；单条失败 NAK 退避；TRACE 与 `rt` 发布失败只计指标（第 6.4 节） |
| data-writer | 一批全部写入成功才 ack（TDengine、最新值、追踪各自独立） | NAK 退避；TDengine 整体不可用时 `data-writer-tdengine`、`data-dom-tsl`、`data-writer-trace` 熔断暂停拉取 |
| command | 指令记录、`cmd` 事件（`mq_outbox`）与该指令所需的定时器意图（command 库内的意图表：创建时 `rrpc` 或 `expire`，进入 QUEUED 时 `retry`，异步指令终态时取消 `expire`）在同一 PG 事务中写入，提交后才下发；定时器登记者批量调用 `ScheduleTimers` / `CancelTimers`，按条目结果把意图标为完成（第 5.5 节）；同步调用的 `rrpc` 与请求路径的 `retry` 另在提交后直接登记以缩短时延（与登记者的重复登记得到 `UNCHANGED`）；`command-status` 直接登记 `resend`，失败时写 resend 意图后才 ack；应答先记录再发布 `iot.rpc.reply.{mid}` | 事务失败不下发；下发失败按回执语义处理；定时器登记失败由登记者退避重试并告警，终结扫描兜底（第 5.5 节） |
| scheduler | 定时器写入 PG 后才返回；`TimerFired` PubAck 后才结束定时器 | 返回 `UNAVAILABLE`，调用方重试；投递失败下一轮重发 |
| device-status | 条件 UPSERT 提交后 ack | NAK 退避，MaxDeliver 20 |

### 12.2 幂等

| 重复来源 | 吸收方式 |
|---|---|
| connector 提交重试 | UPLINK 去重窗口 2 分钟（`Nats-Msg-Id` = mid），提交时限 5 s 远小于窗口 |
| 设备在新连接上重发、应用层重发 | processor 10 分钟去重窗口（设备、method、报文 id、报文摘要），命中重发首次 code；只适用于带 `id` 的系统 Topic 请求与应答，透传在解码后判定，自定义 Topic 不去重（第 9.1 节）。窗口内的两种例外：(a) 原消息与重发被并发处理，两者都在对方 `HSETNX` 之前完成查询；(b) 原消息的 EVENTS 已部分或全部落盘，但去重记录尚未写入就发生 NAK、PubAck 超时或崩溃。这两种情况与窗口外相同：属性按 (ts) 覆盖，结果仍然幂等；事件类按 (ts, mid) 可能各留下一行（ADR-0020 约定 3）。原消息处于 NAK 退避、且没有任何事件发布成功时不会重复：原消息重投时命中重发写入的去重记录 |
| UPLINK 重投（processor 崩溃、NAK）、SCRIPT_RETRY 重新处理 | 派生事件 mid 确定，EVENTS 去重窗口与存储覆盖写吸收；去重窗口只在成功后写入，不会把未处理的重投当重复；转存沿用信封 mid，SCRIPT_RETRY 的去重窗口吸收同一信封的重复转存 |
| EVENTS 重投、DLQ 重放 | TDengine (ts) / (ts, mid) 覆盖；最新值 LWW；device 按 (epoch, 状态秩)；command 先按（`tenant_id`, `device_id`, `command_mid`）核对归属（第 5.7 节），再按指令状态条件更新 |
| 定时器重复到期、重复登记 | `fire_id` 去重窗口 10 分钟；定时器按（身份, 版本）幂等；到期处理复核业务状态。离线防抖按计划到期时刻 `fire_time` 判定（第 5.2 节），结果与处理时刻无关。已知偏差：设备在防抖期内重连后又断开，之后才发生重投或 DLQ 重放时，多产出一条 epoch 较小的 OFFLINE，device 按 epoch 丢弃，只使 `status_log` 多一行 |
| 回收者重复补发 `DISCONNECT`（子设备为 `SUB_LOGOUT`） | 定时器版本相同；device 按 (epoch, 状态) |
| `command-status` 重复处理同一 ONLINE | 补发定时器按 (设备, epoch) 幂等；降级时 resend 意图按唯一键 (设备, epoch) `ON CONFLICT DO NOTHING` |
| 下行重试 | 同一 mid 即同一报文 `id`，设备对 10 分钟内重复的下行 `id` 返回上次结果（协议 §4.9）；结果未知的异步指令超出该窗口后一律不再补发，置 FAILED（`DELIVERY_UNKNOWN`，第 5.5 节）；同一设备的 `PROPERTY_SET` 按后写者生效的规则处理（第 5.5 节） |
| `cmd` 事件乱序（跨批重投、DLQ 重放） | `cmd_log` 只写 `revision` 大于已存值的记录（第 10.2 节、TD-25），最终 `revision` 与 PG 一致；PG 为指令当前状态的权威来源 |

### 12.3 顺序与时间

- 不保证全局顺序，也不保证同一设备有序（MQ-36）：最新值按 `sample_time`、连接状态按 epoch、指令按状态条件与 `revision`、定时器按版本判断新旧。
- 时间基准为信封 `receive_time`（协议 §4.6）：超前 5 分钟以上改用接收时间并置 `event_time_corrected`；早于 2000-01-01 或无法解析的数据点按 6109 处理（严格模式整条拒绝，宽松模式丢弃该点并记入 `dropped`）；实时 Topic 落后超过产品迟到阈值置 `backfill`；早于租户保留期的点丢弃并计数。writer 不再修正时间（TD-39），只按 `NotBefore` 过滤。
- 状态事件的 `event_time` 是连接或断开发生的时间，不是防抖到期时间；同一 epoch 内按 ONLINE < SLEEP < OFFLINE 取最终状态。

### 12.4 背压

```mermaid
flowchart LR
  D["设备"] -->|"PUBLISH"| C["connector<br/>单连接在途 256，节点在途 ≤ 4096"]
  C -->|"UPLINK 满：0x83 或断开"| D
  C --> U[["UPLINK_p<br/>Discard new"]]
  U --> P["processor<br/>MaxAckPending 1024"]
  P --> E[["EVENTS_p<br/>Discard new"]]
  E -->|"满：发布失败，processor 熔断暂停拉取"| P
  E --> W["data-writer-tdengine<br/>熔断时暂停拉取"]
  E --> O["latest、device-status、command"]
```

- 背压从存储一路回到设备：TDengine 不可用 → EVENTS 积压到 MaxBytes → processor 发布失败，进程级 EVENTS 整体故障熔断打开，`processor-uplink` 暂停拉取 → UPLINK 积压到 MaxBytes → 设备收到 0x83 并按协议退避（MQ-08、MQ-54）。同一熔断使 SCRIPT_RETRY 上的 `processor-script-{pool}` 与 TIMERS 上的 `processor-timer` 一起暂停，积压分别留在 SCRIPT_RETRY 与 TIMERS。整条背压链上没有流向 DLQ 的泄漏：暂停拉取不消耗投递次数。NAK 的消息在退避期间仍计入 MaxAckPending，因此整体故障不用 NAK 退避处理。TRACE 写满丢弃最旧，不阻塞主链路。
- core 订阅只丢不堵：connector 的 `iot.down.{node}` 与 push 的 `rt` 超过待处理上限时丢弃并计数（MQ-56）。

### 12.5 故障场景

| 场景 | 影响 | 行为 | 恢复 | 验收 |
|---|---|---|---|---|
| connector 节点 kill -9 | 该节点连接中断，未 PUBACK 的上行由设备重发 | 设备在其他节点重连（新 epoch，CAS 覆盖）；未重连的会话由回收者在租约过期后补发 `DISCONNECT(node_down)`，防抖从租约到期时刻起算；子设备会话（P4）由回收者补发 `SUB_LOGOUT(gateway_offline)`，时限按子设备产品的防抖计算（第 5.3 节） | 从租约到期时刻起：检查周期（≤ 5 s）+ 回收（≤ 30 s）与防抖 D 中的较大者 + 定时器到期与处理（P99 < 1 s）+ device-status 落库，余量计入 60 s；默认防抖 5 s 时 60 s 内离线，防抖 D > 35 s 的产品时限为 D + 25 s。被 kill 的节点恰是 `reaper.connector` 的 leader 时另加回收者选主接管时间（`pkg/leader` 租约 TTL） | G2、G1 |
| processor kill -9 | 已拉取未 ack 的 UPLINK、TIMERS 消息（含回收产生的 `DISCONNECT` 与防抖到期的 `TimerFired`） | AckWait 后重投，派生 mid 确定；定时器已登记的不重复；防抖到期按 `fire_time` 判定，重投时间不影响结果（第 5.2 节） | 恢复时限 = connector 行的时限构成 + processor 的 AckWait 30 s；`status_log` 中 OFFLINE 条数等于预期断开数（口径见第 12.7 节）且同一 mid 不重复 | G1、G2、G3 |
| scheduler kill -9 或不可用 | 定时器暂停到期；新登记失败或超时 | 已返回的定时器在 PG；processor 对需要防抖的 `DISCONNECT` 在 `UNAVAILABLE`、`DEADLINE_EXCEEDED` 与 scheduler 熔断打开时同样降级为立即 OFFLINE（第 5.2 节）；command 同步调用不下发，记录置 FAILED 并返回 `UNAVAILABLE`，异步指令照常提交与入队；`resend`、`retry`、`expire` 由定时器登记者在恢复后按意图补登记，`command-status` 写 resend 意图后 ack，不因 scheduler 不可用进入 DLQ；期间由终结扫描兜底 | 恢复后过期定时器立即到期，到期处理按 `fire_time` 判定，延迟投递不影响结果；恢复时限 = connector 行的时限构成 + scheduler 分片租约接管时间（由 scheduler 设计确定，`pkg/leader` 默认 TTL 15 s）；OFFLINE 条数口径见第 12.7 节 | G2 |
| command kill -9 | 同步调用的等待方断开 | 定时器登记意图在 PG 意图表中，登记者恢复后补登记；超过截止时间的未终结记录由终结扫描置 TIMEOUT 或 EXPIRED；队列在 Valkey | 自动 | G3 |
| NATS 单节点故障（R3） | 无感 | 流 leader 切换 | 自动 | TEST-44 |
| NATS 整体不可用 | 上行无法提交 | QoS1 回 0x83 或断开；connector 判为 UPLINK 不可提交后，新连接在生成 epoch、登记注册表之前被拒绝（CONNACK 0x88，3.1.1 为 0x03），不产生连接事件信封；已产生的 `CONNECT`、`DISCONNECT` 信封按连接顺序持续重试、不丢弃，节点待发数不超过「节点连接数 × 2」（第 5.1 节）；processor、writer 停止拉取；下行回执超时，异步指令留在队列 | 恢复后积压的连接事件与新连接合计按上线、下线各约 1700 条/秒的上限发布（第 13.1 节重连尖峰口径），待发数降到阈值以下才重新准入；设备重发 | — |
| Valkey 主节点故障或数据丢失 | 新上线失败；去重窗口、最新值、离线队列丢失 | 上线回 0x88，已建连接不受影响；epoch 时间下限保证单调；对账按约定 4 补登记会话条目，并重新登记节点会话索引，续约重新登记节点索引（第 5.3 节）；去重放行；最新值按 `LAST(列)` 回填（TD-59）；离线队列由 command 检测并重建：与 `iot:cq` 同 slot 的代标记（键布局由 command 设计给出，做法同 ADR-0035 的代标记）失效即表示该 slot 的队列可能丢失，`command-status` 收到 ONLINE 时遇到代标记失效照常登记 resend，resend 到期时该设备的队列尚未重建的，`command-timer` 先按 PG 中该设备的 QUEUED 记录重建该设备的队列再补发（重建按 mid 幂等）；command 经 `pkg/leader` 选主的重建者（选主键 `cq-rebuild.command`）从 PG 的 QUEUED 记录按设备限速重建，跳过已 FAILED（`QUEUE_EVICTED`）或已终结的记录，重建完成后写入新的代标记；processor-timer 到期复核读会话失败时降级为立即产出 OFFLINE（第 5.2 节，计 `cause="session_read"`），不进 DLQ；`command-timer` 的 resend 读会话或读队列失败时按 MQ-49 退避，MaxDeliver 5（约 15 s）后进 DLQ，按 runbook 重放，在此之前该设备的 QUEUED 指令停到下一次 ONLINE 触发的 resend 或有效期到期，由终结扫描兜底 | 秒级切换；队列重建按设备限速完成 | TEST-44、G2 |
| TDengine 不可用 | 写入停止 | `data-writer-tdengine`、`data-dom-tsl`、`data-writer-trace` 共用熔断暂停拉取，EVENTS 缓冲（第 13 节 ≥ 40 分钟）；TRACE 只保留最近约 13 分钟；其他消费者与实时推送照常；停机超过 EVENTS 有效缓冲、EVENTS 写满后，processor 的 EVENTS 整体故障熔断打开，`processor-uplink`、`processor-script-{pool}` 与 `processor-timer` 暂停拉取，防抖到期的 OFFLINE 在恢复后补出 | 恢复后补写设备库超级表，DLQ 为空 | G4 |
| script-runner 资源耗尽 | 该池时延升高 | 单次 50 ms 中断，整批 1.5 s 预算；租户并发上限（超出逐条 6801）；服务端熔断后该租户（该产品该版本）快速失败 6801；OOM 只影响该池，被中断的请求转存 SCRIPT_RETRY，按（租户, 产品, 版本）的调用方侧熔断（疑似键单条隔离调用、连续 3 次隔离中断才打开）限制重复崩溃 | 服务端熔断半开探测；OOM 后进程重启；调用方侧租户熔断按指数退避单条探测半开（5 min 起，上限 1 h），脚本版本变化或手动重置时立即关闭（第 8.3 节） | G5 |
| script-runner 整池不可用（滚动发布、整池重启、进程反复退出或 CrashLoopBackOff） | 该池租户的透传与脚本 Topic 流量延后处理 | 连接被拒绝、没有可用副本等打开该池的调用方熔断，不打开任何租户的调用方侧熔断（第 8.3 节）；`processor-uplink` 把该池租户的脚本消息转存 SCRIPT_RETRY 后 ack，不占用其在途名额，其他租户与其他池不受影响；`processor-script-{pool}` 在池熔断打开期间暂停拉取 | 池熔断半开探测成功后恢复拉取，自动补处理，不进 DLQ；SCRIPT_RETRY 写满（单池约 30 分钟）后转为整体故障，`processor-uplink` 暂停拉取，全部租户停顿（第 5.9 节） | G1、G5 |
| product 或 device 不可用 | 冷缓存的设备无法上线；product 不可用后 `pkg/productclient` 的条目在 TTL 5 分钟 ± 10% 内陆续过期、回源失败。按单条 NAK 处理会占满 `processor-uplink` 每分区 256 条的 NAK 余量，使该分区所有租户停顿，约 127 s 后消息进入 DLQ（设备已收到 PUBACK），需要防抖的 `DISCONNECT` 进入 DLQ 后留下幽灵在线 | 缓存命中照常；connector 对冷设备回 0x88；processor 对 `ResolveProductConfig`、`ResolveThingModel` 设调用方熔断，熔断打开时 `processor-uplink` 与 `processor-script-{pool}` 暂停拉取（不消耗投递次数，积压留在 UPLINK，再由 connector 回 0x83），只有熔断关闭时的单条回源失败才 NAK 退避；需要防抖的 `DISCONNECT` 取不到产品配置时降级为立即 OFFLINE（第 6.4 节） | 半开探测成功后恢复拉取，恢复后回源 | 让 processor 侧 product 熔断与 EVENTS 整体故障熔断各反复开合 N 次（N ≥ 10，每次打开期间都有已拉取与处理中的消息）：`processor-uplink` 上的 `DISCONNECT` 与 `processor-timer` 上的 `TimerFired` 没有一条进入 DLQ，最大 NumDelivered 不随开合次数增长，最终没有幽灵在线 |
| push 不可用 | 实时推送中断 | 不影响数据链路；客户端重连后读最新值补齐 | 自动 | — |

### 12.6 掉电持久性

kill -9 只结束进程，已写入操作系统页缓存的数据不丢；本节说明多数副本同时掉电时的窗口（0099 遗留）。

| 组件 | 确认语义 | 掉电窗口 |
|---|---|---|
| NATS JetStream（R3） | PubAck 表示多数副本已写入（页缓存） | 默认 `sync_interval` 2 分钟内已确认的消息可能丢失 |
| TDengine（REPLICA 3） | 写入成功表示多数副本写入 WAL | `WAL_FSYNC_PERIOD` 3000 ms |
| Valkey | `appendfsync everysec`；吊销水位与租户状态写后 `WAITAOF` | 1 s（`WAITAOF` 保护的写除外） |
| PostgreSQL | `synchronous_commit` 默认开启 | 无 |

P2 接受上述窗口，不承诺掉电零丢失（TD-08、ADR-0019 约定 7）；生产是否对 UPLINK、EVENTS 设置 `sync_interval: always` 由 P5 按压测的吞吐代价决定。

### 12.7 验收映射

| 验收 | 依赖的契约 | 验证方法 |
|---|---|---|
| 10 万连接 + 1 万 msg/s 30 分钟零丢失 | QoS1 提交点、背压、EVENTS 容量、writer 吞吐 | 发送侧按「落库行」计数：属性行数 = 属性上报条数 + 每条批量报文的属性时间组数，窗口按行时间归属（属性上报取报文 `ts`，批量组取 `sample_time`）；事件行数 = 事件上报条数 + 批量拆出的事件点数，窗口按事件 `time` 归属。按「设备 × 1 分钟窗口」分别与 `prop_{pid}`、`event` 的 `COUNT(*)` 比较。simulator 每台设备的属性 `seq` 递增且时间戳互不相同，避免 `prop_{pid}` 按时间戳覆盖；`event` 主键为 (ts, mid)，同一时间戳不会互相覆盖，事件不需要 `seq`。负载保持第 13.1 节的组成（含事件与批量），不改为只发属性；处理时延 P99 < 1 s 按 `iot_processor_process_duration_seconds`（从信封 `receive_time` 起算）计算；压测期间 `processor-uplink` 的 `iot_mq_consumer_pending_messages` 不持续增长，稳态不超过 1 万条（约 1 s 的流量）；抽样按 mid 查 `msg_log`；三副本 UPLINK 上执行（ADR-0020 约定 7）；跨节点的 `receive_time` 时钟偏差由 NTP 控制在远小于 1 s |
| kill -9 后无幽灵在线 | 第 5.2、5.3 节；注册表条目删除顺序与节点会话索引的登记顺序 | 压测产品使用默认离线防抖 5 s，分两项执行：(a) 单独 kill -9 一个 connector 节点，从其租约到期时刻起 60 s 检查，device 的在线数等于各节点实际连接数；(b) 在防抖进行中单独 kill -9 processor 或 scheduler：防抖中的断开只由 simulator 主动制造（主动断开、停止发送使 keepalive 超时等），simulator 记录的断开时间就是平台信封的 `receive_time`；kill connector 产生的 `node_down` 只在 (a) 中验证，因为回收者是否发出信封取决于它的读取时刻，无法从 simulator 记录推算。恢复后按以下口径检查 `status_log` 中的 OFFLINE 条数：kill processor 时，OFFLINE 条数等于预期断开数，并要求同期 `iot_processor_debounce_degraded_total{cause="scheduler"}` 的增量为 0；kill scheduler 时，先读取 kill 前到检查时刻 `iot_processor_debounce_degraded_total{cause="scheduler"}` 的增量 Δd，Δd = 0 时 OFFLINE 条数等于预期断开数，Δd > 0 时满足「预期断开数 ≤ OFFLINE 条数 ≤ 预期断开数 + Δd」（降级只会为防抖期内重连的断开多产出一行，计入 Δd 的其余断开本来就在预期数里）。两种情况都要求同一 mid 不重复，且最终没有幽灵在线。「预期断开数」以 simulator 记录的断开为准：需要防抖的断开中，满足「重连时间 − 断开时间 > 防抖时长」或在检查时刻仍未重连的次数，加上不防抖的断开次数；判定边界留出 1 s 的时钟偏差容差，落在边界 ±1 s 内的断开不参与比较；设备在防抖期内重连后又断开、之后才发生 TimerFired 重投的情形按第 5.2 节的已知偏差排除，注入用例尽量避开。时限为第 12.5 节 connector 行的构成加 processor 的 AckWait 30 s，或加 scheduler 的分片租约接管时间（由 scheduler 设计确定，`pkg/leader` 默认 15 s）。同一次测试中一并 kill 多个组件时，时限按第 12.5 节各行的叠加项重新计算，不沿用 60 s。如需覆盖「回收进行中 kill -9 processor」，只检查最终没有幽灵在线、同一 mid 不重复，不比较 OFFLINE 条数。(c) Valkey 故障注入：在防抖进行中使 processor 读会话失败（停止 Valkey 或打开 processor 侧 Valkey 熔断）超过 MaxDeliver 8 的退避总时长（约 127 s），以同一时段 `iot_processor_debounce_degraded_total{cause="session_read"}` 的增量为 Δd(session_read)，检查「预期断开数 ≤ OFFLINE 条数 ≤ 预期断开数 + Δd(session_read)」，同一 mid 不重复，`processor-timer` 的 DLQ 为空，且最终没有幽灵在线 |
| 重投保持幂等 | 第 12.2 节 | 对每个 durable 注入重复投递与 DLQ 重放，比较 TDengine 计数、最新值、设备状态与指令状态；设备重发只在收到首次应答之后注入；另注入 rev N+1 先于 rev N 写入、从 DLQ 重放旧的 `cmd` 事件两种情况，检查 `cmd_log` 最终的 `revision` 与 PG 一致；端到端注入 command 请求超时后用同一 mid 重试，检查 simulator 的执行计数为 1，指令状态与 `cmd_log` 一致 |
| TDengine 宕机不阻塞，恢复后补写完整 | 第 5.14 节、第 13 节 | 停全部 taosAdapter 30 分钟，期间上行、状态、指令、推送正常；恢复后设备库超级表（`prop_{pid}`、`prop_ext`、`event`、`status_log`、`cmd_log`）的 `COUNT(*)` 与发送量一致，DLQ 为空，回放不因 AckWait 或单批超时进 DLQ；`iot_trace` 不在判定范围内 |
| 脚本资源耗尽时被隔离 | 第 8.3 节 | 死循环：租户 A 与 B 在同一池，B 的成功率 100%、P99 增量 < 50 ms，A 的消息得到 6801 / 6802 且 UPLINK 无积压。超大分配：B 在另一池时 B 的成功率 100%、P99 增量 < 50 ms；B 在同一池时，A 使进程退出后 B 的消息经 SCRIPT_RETRY 重新处理最终全部成功，A 在调用方侧熔断打开后得到 6801；在 A 的脚本版本不变、未手动重置期间，池进程退出次数在打开前不超过「调用方副本数 ×（每池副本数 + 3）」、打开后每 24 小时不超过「26 × 调用方副本数」（第 8.3 节），熔断打开后 B 的成功率在 60 s 内恢复到 100% 并保持（半开探测造成的单次退出只使 B 的在途请求经 SCRIPT_RETRY 重新处理）；池反复崩溃期间 B 的消息没有一条进入 DLQ，`processor-script-{pool}` 上的最大 NumDelivered 低于其 MaxDeliver 20。B 的调用方侧熔断可能被误伤：在 B 单条耗时 40 ms、每批接近 1.5 s 整批预算的条件下注入，检查 B 的熔断要么始终不打开，要么打开后在一个半开周期（5 min）内经探测关闭，B 的成功率随后恢复到 100%。整池不可用：让一个池不可用或处于 CrashLoopBackOff 持续 10 分钟，期间非脚本租户与其他池租户的处理时延 P99 不受影响，`processor-uplink` 的 pending 不持续增长；恢复后该池的消息全部处理完成，DLQ 为空，池反复崩溃期间该池租户的消息没有一条进入 DLQ，最大 NumDelivered 低于 MaxDeliver。按租户的时延数据来源：`msg_log` 按租户取 `process_latency`（行中带租户 ID），或 simulator 按租户测得的端到端时延；基线为同一租户在故障注入前的 P99。整池不可用一项的「不受影响」只比较非脚本租户与其他池租户中 `source="uplink"` 的处理，受影响池在恢复后经 SCRIPT_RETRY 补处理的消息不参与这项比较；死循环与超大分配两项的「B 的 P99 增量」同样按 B 的按租户时延计算。同租户多产品：同一租户的产品 X、Y 使用相同脚本版本号时，X 的熔断打开不影响 Y；X 升级脚本版本后，Y 不受 X 旧键的影响 |

## 13. 容量基线

### 13.1 假设

| 项 | 取值 |
|---|---|
| 在线连接 | 10 万（本机多源地址，connector 2～4 个节点） |
| 上行 | 1 万 msg/s：属性上报 90%、事件 5%、批量 2%（每条 3 个时间组、2 个事件点，按第 5.4 节拆为 3 条 PROPERTY 与 2 条 EVENT）、应答 3%；每条 `sys.ack = 1` |
| 重连尖峰中的连接事件 | NATS 恢复后积压的连接事件与新连接合计按同一上限发布（第 5.1 节），不另增加速率 |
| 透传产品占比 | 10%（脚本执行 1000 次/秒） |
| 下行 | 稳态 100 条/秒 |
| 重连尖峰 | 10 万设备 60 s 内重连：上线、下线各约 1700 条/秒 |
| 消息大小（含约 400 B CloudEvents 头） | UPLINK 1 KiB；EVENTS 1 KiB；TRACE 0.5 KiB；TIMERS 0.5 KiB |

### 13.2 流与消费者

| 对象 | 速率 | 字节速率 | 容量与依据 |
|---|---|---|---|
| UPLINK（8 分区） | 1 万/s，尖峰另加 3400/s | 10 MiB/s | MaxBytes 12 GiB：processor 停顿约 20 分钟 |
| EVENTS（8 分区） | 约 1.11 万/s（属性 9000、事件 500、批量 200 条 × 5 = 1000、应答 300，加状态与 `cmd` 约 300） | 约 10.8 MiB/s | MaxBytes 28 GiB：TDengine 停机有效缓冲约 44 分钟（验收 30 分钟，第 5.14 节要求不少于 40 分钟）；有效缓冲时长告警阈值 30 分钟 |
| TRACE（8 分区） | 1 万/s | 5 MiB/s | MaxBytes 4 GiB：TDengine 熔断或 writer 停顿时保留最近约 13 分钟，超出丢最旧；不纳入 G4 补写完整的范围 |
| TIMERS | 稳态 < 100/s，尖峰 1700/s | < 1 MiB/s | MaxBytes 1 GiB |
| SCRIPT_RETRY | 平时为 0；一个池不可用时约 500/s（脚本 1000 次/秒分 2 个池） | 约 0.5 MiB/s | MaxBytes 2 GiB：单池 500 条/秒 × 30 分钟 × 1 KiB × 1.2 ≈ 1 GiB，两个池同时不可用时也覆盖约 30 分钟；写满后转为整体故障，`processor-uplink` 暂停拉取（第 5.9 节） |
| 本机 JetStream 合计 | — | 单副本写入约 27 MiB/s | 业务流约 51 GiB，压测环境 `max_file_store` 至少 64 GB；三副本按 MQ-07 每个副本同样预留 |
| `processor-uplink` | 1 万/s | — | 批量模式：MaxAckPending 1024 ≥ 4 副本 × (BatchSize 64 + 并发 2 批 × MaxBatch 64) = 768，余 256 条按「单条 NAK 速率 × 最长停留约 127 s」核算，约每分区 2 条/秒；整体故障与脚本池不可用不占这项余量（第 6.4 节） |
| `data-writer-tdengine` | 约 1.08 万/s（EVENTS 中除应答外的 prop、event、status、cmd） | — | 批量模式，每批 ≤ 1000 条（约 1000 行）或 100 ms；2 副本（MaxAckPending 按 4 副本核算）；恢复补写按 5 万行/秒约 7 分钟清空 30 分钟积压 |
| core `iot.down` | 系统应答 1 万/s + 下行 | 约 4 MiB/s | 每个 connector 节点 2500～5000 条/秒 |
| core `rt` | 约 9700/s | 约 9.5 MiB/s | 每个 push 副本收到有活动连接的租户的全部消息 |

### 13.3 存储与服务

| 对象 | 估算 |
|---|---|
| TDengine 写入 | `prop_{pid}` 约 9600 行/秒（含批量的 600 个时间组），`event` 约 900 行/秒（含批量的 400 个事件点），`msg_log` 1 万行/秒，`status_log` / `conn_log` 尖峰各 1700 行/秒；合计稳态约 2 万行/秒，低于单节点实测 36～53 万行/秒（ADR-0019） |
| TDengine 子表 | 10 万设备 × （`p_`、`ev_`、`st_`、`msg_`、`conn_`）约 50 万，首次自动建表约 8700 表/秒，冷启动约 1 分钟 |
| Valkey | 约 250 MB（第 9.1 节）；命令速率：上线 Lua 尖峰 1700/s，去重 1 万/s × 2，最新值 1 万/s，会话查询（command）< 200/s |
| scheduler | P2 压测部署至少 2 个副本，分片按 `pkg/leader` 租约分配（单副本被 kill 时其他副本接管分片）；尖峰登记与取消各 1700/s；processor 批量模式下每批至多一次登记与一次取消调用，尖峰时 UPLINK 约 1.34 万条/秒 ÷ 每批 64 条 ≈ 210 批/秒，即登记、取消各不超过约 210 次调用/秒（每次约 8 条）；PG 行操作约 3400/s。长期挂起的定时器存量：异步指令的 `expire` 在指令终态时取消（第 5.5 节），存量约等于未终结的异步指令数；没有取消时存量为「稳态异步下行速率 × 默认有效期」，按第 13.1 节 100 条/秒 × 24 h 约 864 万行，PG 存储按每行约 300 B 估约 2.6 GB。`iot_scheduler_timers_pending` 按总存量告警（例如超过压测基线的 2 倍，指标不带租户标签，OBS-11），单租户超配额由调用方的 `QUOTA_EXCEEDED` 计数告警（第 5.5 节）；具体阈值由 scheduler 设计给出 |
| script-runner | 1000 次/秒，单次典型 < 1 ms，2 个池 × 2 副本 |
| device 认证上下文 | 稳态约 333 次/秒（5 分钟 TTL 主动复核），单节点冷启动约 830 次/秒（device 设计 §12） |
| device-status | 尖峰约 3400 条/秒，60 s 内清空积压（D-N-16 压测确认） |
| device `ResolveDeviceTargets` | 对照 device 查询池（每副本 8 个连接）与每副本每租户并发 2（device D16）按 Little 定律估算：command 稳态下行 100 次/秒，每次是单个 `device_ids` 的主键查找（约 2 ms），经第 8.1 节 10 s 缓存后回源 < 100 次/秒，约 0.2 个并发；data-api 查询与 P2 Job 合计 < 50 页/秒（约 20 ms/页），约 1 个并发；push 在订阅时、每 5 分钟与权限变化时刷新，1 万个连接按 5 分钟摊平约 33 次/秒，权限变化时按用户合并且每副本每租户并发 ≤ 1，约 0.1～1 个并发；合计约 2 个并发，加上北向列表约 10 个并发后每副本约 6 个，查询池 8 个连接约 1.3 倍余量（device 设计第 12 节）。单租户集中下发（例如 1000 条/秒指向不同设备）时约 2 个并发，正好用满该租户在一个副本上的名额，超出的请求得到 `RATE_LIMITED` 并原样返回北向调用方 |

生产容量（百万设备、10 万 msg/s）由 P5 按本节公式与压测实测的消息大小重算：MaxBytes = 峰值字节速率 × 目标缓冲时长 × 1.2，目标缓冲时长不少于 TDengine 维护窗口的 1.5 倍（TD-04）。

## 14. 监控与安全要点

- 指标沿用 OBS 规范，新增业务指标由各服务设计登记：`iot_connector_connections`、`iot_connector_connects_total{result}`、`iot_connector_uplink_commit_duration_seconds`、`iot_connector_downlink_results_total{result}`、`iot_connector_reaped_sessions_total`、`iot_connector_revocation_watermark_regressions_total`、`iot_connector_downlink_session_mismatch_total`、`iot_connector_conn_events_pending`（连接事件待发数，第 5.1 节）；`iot_processor_process_duration_seconds{source}`（`source` 为 `uplink` 或 `script_retry`）、`iot_processor_messages_total{result}`、`iot_processor_dedup_total{result}`、`iot_processor_dedup_errors_total`、`iot_processor_debounce_degraded_total{cause}`（`cause` 见第 5.2 节）、`iot_processor_timer_cancel_failures_total`、`iot_processor_script_retry_total{pool}`（转存 SCRIPT_RETRY 的条数）；`pkg/scriptclient` 指标（子系统 `scriptclient`，由使用它的 processor、command、product 注册，script-runner 自身不注册）：`iot_scriptclient_pool_circuit_open{pool}`（按池的调用方熔断状态）、`iot_scriptclient_suspect_total{pool}`（调用方侧疑似标记，第 8.3 节）、`iot_scriptclient_tenant_circuit_open_total{pool}`（调用方侧租户熔断打开的次数）；`iot_mq_consumer_paused{consumer}`（`pkg/mq` 暂停拉取状态）；`iot_command_rtt_seconds`、`iot_command_results_total{result}`、`iot_command_queue_length`、`iot_command_reply_unmatched_total`、`iot_command_status_resend_degraded_total`（`command-status` 改写 resend 意图的次数）、`iot_command_timer_quota_exceeded_total`（登记者收到 `QUOTA_EXCEEDED` 的条目数）、`iot_command_rrpc_timeout_write_failures_total`（同步调用超时写入失败，第 5.6 节）；`iot_scheduler_timers_pending`、`iot_scheduler_fire_delay_seconds`、`iot_scheduler_internal_calls_total{caller,method,result}`；`iot_processor_product_circuit_open`（processor 侧 product 熔断状态）；`iot_script_exec_duration_seconds{pool}`、`iot_script_exec_failures_total{pool,reason}`、`iot_script_circuit_open_total{pool}`；`iot_push_connections`、`iot_push_dropped_total{reason}`。标签不含租户与设备（OBS-11）。
- 数据面 SLO：上行端到端处理时延 P99 < 1 s（OBS-80），按 `iot_processor_process_duration_seconds` 计算，口径为从信封 `receive_time` 到事件全部 PubAck（含 UPLINK 排队，与 `MessageTrace.process_latency` 的起点相同）；定时器到期时延 P99 < 1 s。
- `iot_processor_process_duration_seconds` 的统计范围与 `MessageTrace` 相同，只含 `PUBLISH` 信封；连接事件（`CONNECT`、`DISCONNECT`、`SUB_LOGOUT`，含回收者补发的 `DISCONNECT`）不计入，它们的时延由防抖与定时器指标覆盖。从 SCRIPT_RETRY 重新处理的信封仍计入，按原 `receive_time` 起算，因为这段延迟是 SLO 应当反映的真实端到端时延；标签 `source` 区分 `uplink` 与 `script_retry`，供看板与验收分开查看。转存 SCRIPT_RETRY 时不记样本，重新处理的信封产出的事件全部 PubAck 时才记。
- 告警至少覆盖：EVENTS 有效缓冲时长 < 30 分钟、`data-writer-tdengine` 熔断超过 5 分钟、`processor-uplink` 因 EVENTS 或 SCRIPT_RETRY 整体故障暂停拉取、防抖降级（`iot_processor_debounce_degraded_total` 增长；`cause="session_read"` 另由 `IotProcessorTimerSessionDegraded` 告警）、processor 侧 scheduler 熔断打开（`IotProcessorSchedulerCircuitOpen`）、processor 侧 product 熔断打开或因 product 不可用暂停拉取、`command-status` 降级写 resend 意图与定时器登记者积压、定时器配额超限（`QUOTA_EXCEEDED`）、scheduler 内部调用被拒绝与调用量突增（SEC-120 例外的条件）、script-runner 不可用（任一调用方 processor、command 的 `iot_scriptclient_pool_circuit_open` 为 1，或 SCRIPT_RETRY 持续转存）、SCRIPT_RETRY 有效缓冲时长不足、DLQ 新增（MQ-61）、`connector-dom-device` 进 DLQ（critical，ADR-0035）、回收者积压、脚本熔断打开（含全部调用方的调用方侧熔断：按退避半开，持续打开超过一个半开周期时告警；疑似标记 `iot_scriptclient_suspect_total` 持续增长时告警）、定时器到期时延超标、connector 拒绝准入（`iot_connector_connects_total{result="uplink_unavailable"}` 增长）与连接事件待发数（`iot_connector_conn_events_pending`）超过阈值、同步调用超时写入失败（`iot_command_rrpc_timeout_write_failures_total` 增长）。processor 因 EVENTS 整体故障暂停拉取的告警覆盖 `processor-uplink`、`processor-script-{pool}` 与 `processor-timer`。
- 安全：设备身份只来自认证上下文，processor 信任信封身份，因此真实上行 `iot.up.*` 的发布权只授予 connector 与 data-api（重放），device 只能发布模拟信封 `iot.up.*.sim`，processor 按 subject 强制模拟语义（第 5.13 节）；脚本只在 script-runner 执行（SEC-03）；各服务设计按 SEC-130 给出 STRIDE，P2 重点是伪造上行、跨租户推送、脚本逃逸与资源耗尽。

## 15. P1 移交事项分配

来源为 P1 交接汇总（0093 §3.3、§3.4，0099 §2.4，各 P1 设计中标注 P2 的条目，0021 中未关闭的 L-xx）。「T2-n」指第 16 节的共享库任务。

### 15.1 范围交叉点

| 编号 | 事项 | 承接 | 本文处理 |
|---|---|---|---|
| X-1 | data 导出复用 `pkg/lro` 与 `iot-exports` | 不在 P2（异步导出后移，第 3.2 节） | data 设计注明 |
| X-2 | command 的 HTTP 长轮询拉取接口 | P6（随 connector-http） | 第 8.6 节 |
| X-3 | `ResolveDeviceTargets` 的 P2 调用方 | command（单设备授权）、data-api（TD-23）、push（新登记） | D16、第 11.4 节 |
| X-4 | 在线调试注入 D-N-2 | device 实现，processor 处理 | 第 5.13 节 |
| X-5 | 解析脚本 P-N-10 的契约 | product P2 修订设计（存储与北向）、script-runner | 第 8.3、8.4 节冻结内部契约 |
| X-6 | EVENTS 容量 | T2-17（流参数与告警规则 `mq.rules.yaml` 的修改）、data 设计（告警的处置与 runbook 内容） | 第 13 节、第 16.17 节 |

### 15.2 connector-mqtt

| 编号 | 承接 | 说明 |
|---|---|---|
| D-N-1 | connector；T2-5 `pkg/deviceclient` | 按 ADR-0035 全部约定与确认方式；会话条目登记 `did`、`rev`（第 9.1 节） |
| D-N-23、pki P2 接入、pki 内部接口、`dom.pki.certificate.revoked`、CRL 编号倒退 | connector | 核验、缓存使用条件、CRL 不可用与编号倒退的处理按 ADR-0039；失效时限与缓存方案在 connector 设计给出 |
| iam 租户停用处置 | connector | `connector-dom-tenant`、`KICK_TENANT`、`ListTenantStates`（第 6.4、8.1 节） |
| P-N-4 | T2-12 `protocol/topic` | `MatchFilter` 与 ACL fuzz |
| productclient 按失败复核 | T2-6 | 自定义 Topic ACL 未命中触发 |
| 产品配置字段（`node_type`、`auth_types`、`password_max_ttl`、`debug_enabled`） | connector | — |
| ADR-0020 fork 维护、archcheck 与 `make test-third-party` | T2-15 | — |
| 0099：原型对账在条目缺失时直接断开 | connector（实现按 ADR-0020 约定 4）；T2-15 订正原型注释 | 第 5.1 节 |
| 0099：压测补规模证据（连接规模、内存、对账耗时、接管时延） | connector 设计与 P2 压测 | — |
| 0099：吊销水位指标与 `connector-dom-device` DLQ critical 告警登记 | connector 设计 | 第 14 节 |
| 0099：HTTP / CoAP 令牌吊销验收 | P6 | — |
| L-50 | T2-15（补丁）、connector（批量异步提交、接管、对账、在途窗口）、P2 压测（附录 A） | — |
| L-05 | T2-13 设备签名包 | connector 与 SDK 共用 |
| L-06 | P2 压测后回写协议附录 A | connector、simulator |
| device 容量（认证上下文 333/s、冷启动 830/s） | P2 压测 | — |
| epoch 回退 runbook | device（runbook）、connector（时间下限） | — |
| 内部接口发布顺序 | 各调用方 | 第 11.4 节 |

### 15.3 processor

| 编号 | 承接 | 说明 |
|---|---|---|
| D-N-21 | T2-17（授权）、processor | 状态事件发布权只给 processor 与 data-api（第 11.1 节） |
| 状态事件契约 | processor | 第 5.2、7.4 节 |
| D-N-16 | device（P2 压测后决定） | processor 产生负载 |
| P-N-3 | T2-14 `protocol/tsl` 运行时校验器 | 6101～6108 由 `protocol/tsl` 产出，6100、6109 由 processor 产出 |
| 0099：编译后校验器缓存组件与上限 | T2-6 `productclient.CompiledCache`（processor 与 command 共用） | 容量由两服务设计给出 |
| product Q8 | 本文已决定 | `PropertyReport.thing_model_version`（D11） |
| productclient 按失败复核 | T2-6 | 6101、6105、6107 与宽松模式丢弃的未知属性触发 |
| 产品配置字段（`data_format`、`offline_debounce`、`validation_mode`、`late_threshold`、`device_log_enabled`、`debug_enabled`、`bool_as_int`） | processor | `debug_enabled` 决定 `MessageTrace.payload` |
| D-N-2 | device 实现，processor 处理 | 第 5.13 节 |
| L-04 | 本文已决定 | `iot:proc:*`（第 9.1 节） |
| L-01 | 本文已决定 | 第 7.6 节 |
| L-51（processor 部分） | processor、T2-14 | 超长字符串按物模型拒绝 |
| D-N-24 | P4 | — |

### 15.4 data

| 编号 | 承接 | 说明 |
|---|---|---|
| P-N-5 | data-writer | `data-dom-tsl`、schema 缓存、DDL 审计 |
| product Q9 | data 设计 | 约束见第 10.2 节 |
| product Q10 | data spike（P2） | — |
| product Q3 | data 设计 | 档位为租户级 |
| 0099：`data-dom-tsl` 的 MaxDeliver | data 设计 | 约束见第 6.4 节 |
| 0099：DDL 执行方 | data 设计 | 统一 TD-27 与总体设计措辞 |
| 0099：`pkg/tdx/write.go` 注释 | T2-10 | — |
| 0099：`pkg/productclient/client.go` 注释 | T2-6 | — |
| ADR-0019 全部约定 | data-writer、data-api | 第 5.14、10 节 |
| P-N-17 | data、command | 第 7.4、10.2 节 |
| iam 租户事件与 `ListTenantStates` 对账 | data-writer | — |
| 设备日志 | P4 | 第 3.2 节 |
| L-51（吞吐复测、taosWS 超时、`MaxStmtsPerConn`） | data（P2 压测），生产规格复测 P5 | — |
| 产品配置字段（`device_log_enabled`、`debug_enabled`） | data（P4 日志）、processor（调试报文） | — |
| `tsl.published` 进 DLQ 告警 | data | — |
| L-23 / TD-55 | data-api 设计与部署 | 验证通过前不上线 |
| DLQ 重放（MQ-59、MQ-60）、重放滥用风险、iam 审计重放 | data-api | 第 5.16、11.1 节 |
| 设备集合解析（TD-23） | data-api | — |

### 15.5 command、scheduler、script-runner、push、SDK

| 编号 | 承接 | 说明 |
|---|---|---|
| 产品配置字段（`data_format`、`numeric_id_compat`、`bool_as_int`、`offline_queue_policy`） | command | — |
| 校验器缓存（服务输入输出） | T2-6、command | — |
| `ResolveThingModel` 缓存 | command | 按（产品, 版本）缓存 |
| apigw Q2：服务间 `request_id` 去重 | command 设计 | — |
| 离线队列 `iot:cq:*` | command | 第 9.1 节 |
| D-N-5、D-N-25 | P4、P3 / P4 | — |
| 离线防抖托管 | scheduler、processor | ADR-0040；10 万重连尖峰不丢定时 |
| `iot:sch:*` | scheduler | — |
| P-N-10 | product（修订设计）、script-runner | 第 8.3、8.4 节 |
| D-N-3 | T2-9 `pkg/lro`、push | `rt.{tenant}.task`，5 秒内收到 |
| 不经 apigw、L-12 | push | WebSocket / SSE 路由接入 OBS 规范 |
| push 的 `ResolveDeviceTargets` | push、device（白名单） | 第 11.4 节 |
| L-05、SDK 与 simulator 新建模块 | T2-13、SDK、simulator | 模块登记 `go.work` 与 archcheck |
| G-N-8 | 不属设备 SDK | 北向客户端 |

### 15.6 P1 服务配合与跨服务事项

| 编号 | 承接 | 说明 |
|---|---|---|
| iam N-17 | iam（P2 期间） | `IotIamAccessKeyResolveBurst` |
| iam N-13 | command、data-api、push 等北向服务 | 启用 `authz.WithStrictServiceScopes` |
| iam Q9、内部接口登记 | 各服务 | 第 11.4 节 |
| product 0099：附录 A 增加 P2 前置项 | product | — |
| product 0099：`pkg/productclient` 默认容量、注释 | T2-6 | — |
| product 0099：路由回滚集成测试 | product | — |
| product 广播订阅 | connector、processor、command、data | 第 6.5 节 |
| device 内部接口调用方、SLO、容量 | device | 第 8.1、11.4、13 节 |
| apigw 后端登记、G-N-6 | command、data-api | push 不经 apigw |
| 0093 §3.4 | 本文与 P2 验收 | 第 12.7 节 |
| L-02 | 本文 | 第 6、7 节 |
| L-20～L-22、L-30、L-21 | T2-17 | 独立 NATS 与 Valkey 用户、durable 通告放行 |
| L-18 | P2 压测 | ERROR 日志风暴评估 |
| jetstream 重新评估 | 本文第 13 节、T2-17 | 修订 `docs/design/jetstream.md` |
| 0099：全链路掉电持久性 | 本文 | 第 12.6 节 |
| ADR-0035：在线会话按 TTL 复核 | connector | — |
| 第三方依赖登记 | T2-15 与各服务改动记录 | — |

交接汇总中标为 P4、P5、P6 及以后的编号（D-N-4 等）不在 P2，沿用其原归属。

## 16. T2 共享库任务

各任务是 P2 服务实现的前置条件，按依赖顺序排列；`pkg` 只依赖 `api`，`protocol` 不依赖本地模块（AGENTS.md §3.1），新增封装基础设施的包加入 depguard 的 biz 禁用清单（LAY-22）。覆盖率门禁 `pkg`、`protocol` ≥ 80%；解析类代码必须有 fuzz（TEST-32）。

| 编号 | 任务 | 依赖 | 主要使用方 |
|---|---|---|---|
| T2-1 | `pkg/mq` 增强 | — | 全部 |
| T2-2 | `pkg/idgen.Derive` | — | processor |
| T2-3 | `pkg/session` | T2-1 | connector、command、processor |
| T2-4 | `pkg/downlink` | T2-1、0100 | connector、processor、command |
| T2-5 | `pkg/deviceclient` | — | connector |
| T2-6 | `pkg/productclient` 增强 | 0100 | connector、processor、command、data、script |
| T2-7 | `pkg/latest` | 0100 | data |
| T2-8 | `pkg/scriptclient` | 0100 | processor、command、product |
| T2-9 | `pkg/lro` 实时推送与 durable 默认名 | T2-1、0100 | device、data-api |
| T2-10 | `pkg/tdx` 修订 | — | data |
| T2-11 | `protocol/alink` | — | processor、command、SDK、simulator |
| T2-12 | `protocol/topic` 增强 | — | connector、processor、command、SDK |
| T2-13 | `protocol/devicesign` | — | connector、SDK、simulator |
| T2-14 | `protocol/tsl` 运行时校验器 | — | processor、command、SDK |
| T2-15 | `third_party/mochi-mqtt` fork | — | connector |
| T2-16 | `api` proto 与事件样例（由 0100 完成，第 16.16 节） | — | 全部 |
| T2-17 | 授权与流参数基线 | T2-1 | 部署 |

### 16.1 T2-1 `pkg/mq` 增强

- 职责：逐条异步发布（ADR-0020 约定 1）、TIMERS 与 SCRIPT_RETRY 流与 subject、UPLINK 流增加调试注入 subject、新事件类型常量、ce-type 常量；批量消费与暂停 / 恢复拉取（第 6.4 节的批量模式与熔断暂停依赖这两项）。
- 批量消费：`ConsumerSpec` 新增与 `Handler` 互斥的 `BatchHandler`：
  - 按批交付：凑满 `MaxBatch` 条或等满 `MaxWait`（`data-writer-tdengine` 取 1000 条 / 100 ms，与 TD-34 一致），由 `pkg/mq` 交给 handler；`Concurrency` 表示每个 stream 的并发批数。
  - 逐条确认：handler 返回与输入同序的逐条结果，`pkg/mq` 按结果逐条 Ack、按退避 Nak、Term 或转 DLQ，沿用现有的普通错误 / `Permanent` / MaxDeliver / DLQ 语义。
  - 超时与续期：`HandlerTimeout` 按整批计；攒批期间已拉取的消息照常 `InProgress` 续期。
  - 不支持 inbox：`Dedup` 与 `BatchHandler` 不能同时配置（P2 的批量模式消费者都不使用 inbox，第 6.4 节）。
- 暂停 / 恢复拉取：`Consumer.Pause()` / `Resume()`，供熔断使用：
  - 暂停期间不发拉取请求；本地已拉取、尚未开始处理的消息不 Nak，留在本地，按小于 AckWait 的间隔（AckWait 的三分之一）调用 `InProgress` 续期，Resume 后按原顺序交给 handler。保留的条数受 MaxAckPending 限制，投递次数（NumDelivered）不变。
  - 正在处理的消息：handler 对某条消息返回 `mq.Hold(err)` 包装的错误（使用方在熔断打开时，对该熔断对应的整体故障类错误这样包装）时，这条消息同样不 Nak，与上一条一样保留与续期，Resume 后重新交给 handler；其他结果照常确认。消费者未处于暂停状态时，`Hold` 按普通错误 Nak 退避，因此使用方先打开熔断（调用 Pause），再返回 `Hold`。
  - 进程在暂停期间退出时，保留的消息不确认，AckWait 到期后由服务端重投，NumDelivered 只在这种情况下加 1。
  - 恢复后继续拉取，不重新确保 durable。
  - 暂停状态输出为指标 `iot_mq_consumer_paused{consumer}`，供第 14 节的告警使用。
- 在途上限（MQ-53）：逐条模式每副本每 stream 约 BatchSize + Concurrency；批量模式约 BatchSize + Concurrency × MaxBatch。
- 接口草案：

```go
// PublishMsgAsync 逐条异步发布已构造的消息；发布前校验标准头，future 完成时记录耗时、span 与错误。
// 达到 AsyncMaxPending 时立即返回 ErrPendingLimit，不阻塞调用方。
func (p *Publisher) PublishMsgAsync(ctx context.Context, msg *nats.Msg) (*PubFuture, error)

type PubFuture struct{ /* … */ }

func (f *PubFuture) Done() <-chan struct{}
func (f *PubFuture) Result() (PubAck, error)

var ErrPendingLimit = errors.New("mq: 异步发布在途数已达上限")

func TimerStream(o StreamOptions) jetstream.StreamConfig // TIMERS，timer.>，WorkQueue，7d，Discard new，去重 10m
func TimerSubject(svc, kind string) string            // timer.{svc}.{kind}
func UplinkSimSubject(p int) string                   // iot.up.{p}.sim；UplinkStream 的 subjects 同时包含 iot.up.{p} 与 iot.up.{p}.sim
func ScriptRetryStream(o StreamOptions) jetstream.StreamConfig // SCRIPT_RETRY，iot.scriptretry.>，WorkQueue，24h，Discard new，去重 2m
func ScriptRetrySubject(pool string, sim bool) string           // iot.scriptretry.{pool} 或 iot.scriptretry.{pool}.sim

// BatchHandler 处理一批消息，返回与 ds 同序、等长的逐条结果（nil 为成功；语义同 Handler 的返回值）。
type BatchHandler func(ctx context.Context, ds []*Delivery) []error

// ConsumerSpec 新增字段（与现有字段并列）：
//   BatchHandler BatchHandler  // 与 Handler 互斥；不能与 Dedup 同时配置
//   MaxBatch     int           // 批量模式每批最多条数
//   MaxWait      time.Duration // 批量模式凑批的最长等待

// Pause 停止拉取；已拉取、尚未开始处理的消息与 handler 返回 Hold 的消息留在本地，按小于 AckWait 的间隔
// InProgress 续期，不 Nak、不增加投递次数；Resume 恢复拉取并按原顺序交还这些消息给 handler。二者幂等，可并发调用。
func (c *Consumer) Pause()
func (c *Consumer) Resume()

// Hold 标记熔断打开期间的整体故障类错误：消费者处于暂停状态时该消息保留到 Resume 后重新处理，不 Nak；
// 未暂停时按普通错误处理。
func Hold(err error) error

const EventTypeDelivery = "delivery"

// ce-type 常量，与第 6.3 节一致。
const (
    CETypeUplinkReceived       = "iot.connector.uplink.received.v1"
    CETypePropertyReported     = "iot.device.property.reported.v1"
    CETypeEventReported        = "iot.device.event.reported.v1"
    CETypeStatusChanged        = "iot.device.status.changed.v1"
    CETypeServiceReplied       = "iot.device.service.replied.v1"
    CETypeRawReported          = "iot.device.raw.reported.v1"
    CETypeCommandDelivered     = "iot.device.command.delivered.v1"
    CETypeCommandStateChanged  = "iot.command.command.state_changed.v1"
    CETypeMessageTraced        = "iot.device.message.traced.v1"
    CETypeConnectionTraced     = "iot.device.connection.traced.v1"
    CETypeTimerFired           = "iot.scheduler.timer.fired.v1"
    CETypeDownlinkRequested    = "iot.connector.downlink.requested.v1"
    CETypeDownlinkAcknowledged = "iot.connector.downlink.acknowledged.v1"
    CETypeNodeControlRequested = "iot.connector.node.control_requested.v1"
    CETypeNodeControlCompleted = "iot.connector.node.control_completed.v1"
)

func TaskUpdatedType(svc, kind string) string // iot.<svc>.<kind>.task_updated.v1
```

- 验收：`StandardStreams` 含 TIMERS 与 SCRIPT_RETRY，UPLINK 的 subjects 含 `iot.up.{p}.sim`，`EnsureStreams` / `VerifyStreams` 覆盖（已有 UPLINK 流按兼容方式增加 subject）；异步发布的单元与集成测试覆盖成功、超时、达到上限、头缺失；`ValidEventType("delivery")` 为真；批量消费覆盖凑满与超时两种交付、逐条 Ack / Nak / Term / DLQ、整批超时、攒批期间续期、`Dedup` 与 `BatchHandler` 同时配置时校验失败；暂停 / 恢复覆盖暂停期间不拉取、已拉取未处理的消息与返回 `Hold` 的消息不 Nak 且 NumDelivered 不变、暂停时长超过多个 AckWait 时按时 `InProgress` 续期且不被服务端重投、恢复后按原顺序处理这些消息并继续消费、未暂停时 `Hold` 按普通错误处理、暂停指标；反复 Pause / Resume N 次（N ≥ 10）后同一条消息的 NumDelivered 仍为 1。

### 16.2 T2-2 `pkg/idgen.Derive`

```go
// Derive 按 MQ-28 确定性派生：保留 src 的 48 位毫秒时间前缀与 UUIDv7 版本、变体位，
// 其余位取 SHA-256(src 16 字节 ‖ 大端 uint32 seq) 的前 74 位。seq 为 0 时返回 src。
func Derive(src uuid.UUID, seq uint32) uuid.UUID
```

验收：同输入同输出；结果是合法 UUIDv7 且时间前缀与 src 相同；10 万个 seq 无碰撞；fuzz。

### 16.3 T2-3 `pkg/session`

- 职责：会话注册表与节点索引的键构造、字段编解码与只读访问（第 9.2 节）；connector 的写入 Lua 不在本包。
- 接口草案：

```go
func Key(productKey, deviceName string) string
func EpochKey(productKey, deviceName string) string
func NodeIndexKey() string
func NodeSessionsKey(node string) string

type Session struct {
    TenantID, DeviceID, GatewayID uuid.UUID
    Epoch                         int64
    Node, ConnectionID            string
    Revision                      int64
    ConnectTime                   time.Time
    MQTTVersion                   string
}

func Encode(s Session) map[string]string        // 供 connector 写入
func Decode(fields map[string]string) (Session, error)

type Reader struct{ /* … */ }

func NewReader(c *cache.Client) *Reader
func (r *Reader) Lookup(ctx context.Context, productKey, deviceName string) (Session, error) // ErrNotFound
func (r *Reader) LookupMany(ctx context.Context, keys []DeviceKey) ([]Lookup, error) // Lookup{Session, Found}
func (r *Reader) Nodes(ctx context.Context) ([]string, error)
```

验收：与 Valkey 8 的集成测试（Cluster 模式同 slot）；字段缺失、类型错误返回解码错误；只读 ACL 用户下可用。

### 16.4 T2-4 `pkg/downlink`

- 职责：`iot.down.{node}` 的请求、只发布与服务端订阅，统一 ce-type、超时、待处理上限与指标（MQ-02）。
- 接口草案：

```go
type Client struct{ /* … */ }

func NewClient(conn *mq.Conn, opts ClientOptions) *Client // 默认请求超时 2s

// Send 投递指令类下行并等待回执；无响应者返回 ErrNoResponders（按无会话处理），超时返回 ErrAckTimeout（结果未知）。
func (c *Client) Send(ctx context.Context, node string, msg *eventv1.DownlinkMessage) (*eventv1.DeliveryAck, error)
// Reply 发布系统应答，不设 reply subject。
func (c *Client) Reply(ctx context.Context, node string, msg *eventv1.DownlinkMessage) error
// Broadcast 向每个节点发送同一条广播并汇总回执。
func (c *Client) Broadcast(ctx context.Context, nodes []string, msg *eventv1.DownlinkMessage) []BroadcastResult

type Handler func(ctx context.Context, msg *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck

func Serve(ctx context.Context, conn *mq.Conn, node string, h Handler, opts ServeOptions) (*Subscription, error)
```

验收：进程内 NATS 测试覆盖回执、无响应者、超时、待处理上限丢弃计数、系统应答不回执。

### 16.5 T2-5 `pkg/deviceclient`

- 职责：ADR-0035 约定 3 的认证上下文缓存与 `dom.device.device.changed` 广播失效（`pkg/mq/broadcast`）。
- 接口草案：

```go
func Dial(cfg grpcx.ClientConfig, ts grpcx.TokenSource, opts ...grpc.DialOption) (*Client, error)

type Cache struct{ /* app.Component "device-auth-cache" */ }

func NewCache(r Resolver, o Options) *Cache // 正缓存 ≥ 节点连接上限，负缓存 ≤ 30s，TTL 5m ±10%
func (c *Cache) AuthContext(ctx context.Context, productKey, deviceName string) (*devicev1.DeviceAuthContext, error)
func (c *Cache) Recheck(ctx context.Context, productKey, deviceName string) (*devicev1.DeviceAuthContext, error) // 签名失败按键限速回源
func NewBroadcast(conn *mq.Conn, logger *slog.Logger, cache *Cache, opts ...broadcast.Option) (*broadcast.Broadcast, error)
```

验收：ADR-0035 确认方式中与缓存相关的用例；明文密钥不出现在日志与错误中（测试断言）。

### 16.6 T2-6 `pkg/productclient` 增强

- 职责：按失败触发的复核（ADR-0033 约定 2）；编译校验器缓存；`ResolveProductScript` 客户端；默认容量与注释修订（0099）。
- 接口草案：

```go
// Recheck 绕过缓存回源一次（每副本每 productKey 每 10s 最多 1 次，singleflight），返回是否得到更大的 revision 或物模型版本。
func (c *Cache) Recheck(ctx context.Context, key Key) (cfg *productv1.ProductConfig, changed bool, err error)

// CompiledCache 按（租户, 产品, 版本）缓存由物模型文档编译的对象，按条数与字节数淘汰；compile 由调用方注入（pkg 不依赖 protocol）。
func NewCompiledCache[T any](c *Cache, compile func(doc string) (T, int64, error), o CompiledOptions) *CompiledCache[T]
func (c *CompiledCache[T]) Get(ctx context.Context, tenantID, productID uuid.UUID, version int64) (T, error)

func (c *Client) ResolveProductScript(ctx context.Context, tenantID, productID uuid.UUID, version int64) (*productv1.ProductScript, error)
```

验收：复核限速与「确有更新」计数；默认容量满足 2 万产品基线；`client.go` 中 `ResolveStorageSchema` 注释与 ADR-0033 约定 7 一致。

### 16.7 T2-7 `pkg/latest`

```go
func Key(tenantID, deviceID uuid.UUID) string // iot:dp:<tenant32>:{<device32>}

type Writer struct{ /* 只供 data-writer */ }

// Apply 以 Lua 按属性比较 sample_time，大于或等于才覆盖，并把键 TTL 续为 30 天。
func (w *Writer) Apply(ctx context.Context, tenantID, deviceID uuid.UUID, points []*eventv1.PropertyPoint) error

type Reader struct{ /* data-api、rule */ }

func (r *Reader) Get(ctx context.Context, tenantID, deviceID uuid.UUID, propertyIDs []string) (map[string]Value, error)
func (r *Reader) GetMany(ctx context.Context, tenantID uuid.UUID, deviceIDs []uuid.UUID) (map[uuid.UUID]map[string]Value, error)
```

验收：乱序与重复写入后结果相同；相等时间覆盖；集成测试覆盖 Cluster 同 slot。

### 16.8 T2-8 `pkg/scriptclient`

- 职责：按租户哈希与专属表路由到 script-runner 池；按 256 条与 4 MiB 切批；按 reason（而不是 gRPC code）区分整批错误：`SCRIPT_CIRCUIT_OPEN`、`SCRIPT_TENANT_BUSY` 映射为逐条 6801、不重投，`SCRIPT_NOT_FOUND` 为 6800，`SCRIPT_COMPILE_FAILED` 为 6801，依赖故障的 `UNAVAILABLE`、连接被拒绝、池内没有可用副本、在途中断与 `DEADLINE_EXCEEDED` 返回给调用方作为平台侧故障（带池名，供 processor 转存 SCRIPT_RETRY）；逐条状态映射为设备码（6801、6802）；按池的调用方熔断与按（租户, 产品, 脚本版本）的调用方侧熔断（第 8.3 节）。每个池的 `grpcx.Dial` 强制 `MaxAttempts = 1`，不生成 `retryPolicy`，配置中 `max_attempts` 大于 1 时校验失败；每次调用只发往一个副本，`pkg/scriptclient` 不自行重试。按池熔断的半开关闭带滞回（连续 N 次探测成功才关闭，第 6.4 节）。注册 `iot_scriptclient_*` 指标（`pool_circuit_open`、`suspect_total`、`tenant_circuit_open_total`，子系统 `scriptclient`，OBS 第 2.3 节「`pkg/scriptclient` 指标」），Registerer 为 nil 时不注册，做法同 `pkg/productclient`。
- 接口草案：`New(pools map[string]grpcx.ClientConfig, dedicated map[uuid.UUID]string, ts grpcx.TokenSource, reg prometheus.Registerer)`；`Decode`、`Encode`、`Transform(ctx, ref ScriptRef, inputs []Input) ([]Output, error)`；`Pool(tenantID uuid.UUID) string`（租户所在的池名）；`PoolAvailable(pool string) bool`（按池熔断是否关闭，供 `processor-script-{pool}` 决定暂停或恢复拉取）；`RunDraft(ctx, tenantID uuid.UUID, productID uuid.UUID, source string, fn scriptv1.RunDraftScriptRequest_Function, in Input) (Output, error)`；`DeviceCode(status scriptv1.ScriptOutput_Status) int32`；调用方侧租户熔断的手动重置 `ResetCircuit(tenantID, productID uuid.UUID, version int64)` 与手动打开 `OpenCircuit(tenantID, productID uuid.UUID, version int64)`，供调用方服务的管理入口使用。
  - `RunDraft` 复用 `New` 的池路由（`fnv1a32(tenant_id) % 池数` 加专属表），草稿运行与该租户的数据面调用落在同一个池；超时 5 s，不自动重试，不切批；输出保留原始 `ScriptOutput.Status`（含 `STATUS_COMPILE_ERROR`），不经 `DeviceCode`，由 product 映射为自己的北向响应；`SCRIPT_TENANT_BUSY` 与 `INVALID_ARGUMENT` 原样返回调用方。
- 验收：同一租户总是路由到同一池，`RunDraft` 与 `Decode` / `Encode` / `Transform` 路由到同一池，专属租户进入专属池；切批边界；错误映射表单测；只调用一次：
  - 测试服务端在 handler 内关闭连接，或返回 `UNAVAILABLE` 时，服务端只收到一次请求；
  - 池内有多个副本时，在途时流被 reset 不会向第二个副本发出请求；
  - 池配置 `max_attempts` 大于 1 时 `New` 返回配置错误；熔断错误只调用一次。
- 验收：按池熔断：
  - 连接被拒绝、池内没有可用副本、`UNAVAILABLE`、`DEADLINE_EXCEEDED` 连续达到阈值后该池熔断打开，打开期间调用立即返回平台侧故障，不发出请求；半开探测成功后关闭；
  - 一个池熔断打开不影响其他池的调用。
- 验收：调用方侧租户熔断（第 8.3 节）：
  - 普通批中的在途中断只把键标为疑似、不计数，被中断的请求作为平台侧故障返回；疑似键的调用为单条输入，同一副本内各疑似键的隔离调用串行、不同时在途；
  - 同一（租户, 产品, 版本）连续 3 次隔离调用被中断后打开，被计数的这 3 次本身作为平台侧故障返回，打开后逐条 6801；
  - 反例：连接被拒绝或池内没有可用副本时，连续失败任意次，各租户的熔断都不打开，错误作为平台侧故障返回；
  - 隔离调用成功即清零并退出疑似状态，恢复普通批；
  - 反例：B 的长批与 A 造成的进程退出反复重叠（每次都中断 B 的普通批）时，B 不会仅因混批中断而打开；同池两个租户同时遭遇进程退出，但 B 的隔离调用成功时，只有 A 的熔断打开；
  - 同一租户的两个产品使用相同版本号时，一个产品的熔断打开不影响另一个；产品 X 升级版本后，产品 Y 不受 X 旧键的影响；
  - 半开：打开后时间推进到 5 min，单条探测成功即关闭并清零；探测被中断则重新打开，下一次探测在 10 min 后，退避翻倍到 1 h 封顶；该产品的脚本版本变化（新的（租户, 产品, 版本））或 `ResetCircuit` 后立即关闭，`OpenCircuit` 后立即打开。

### 16.9 T2-9 `pkg/lro` 实时推送与 durable 默认名

- 职责：任务状态或进度变化提交后，经 `mq.RealtimeSubject(tenant, "task")` 发布 `TaskUpdate`（ADR-0036 约定 10），发布失败只计指标。
- durable 默认名：`consumerDefaults` 在 `Durable` 为空时取 `svc + "-task-" + strings.ReplaceAll(kind, "_", "-")`，使 kind 含下划线时仍符合 MQ-45 的 kebab-case（`dlq_replay` 得到 `data-task-dlq-replay`，与第 11.1 节的 NATS 授权一致）；subject 与 ce-type 仍保留下划线。同步更新 `RunnerOptions.Consumer` 的文档注释（「durable 默认 `<svc>-task-<kind>`，kind 中的下划线换成连字符，MQ-45」）。
- 验收：device 导入任务进度与终态在 5 s 内被订阅方收到（e2e 由 push 交付后补）；`runner_test` 覆盖 kind 为 `dlq_replay` 时默认 durable 为 `data-task-dlq-replay`。

### 16.10 T2-10 `pkg/tdx` 修订

- `write.go` 中 `WriteBatch` 的「调用方可二分定位」注释改为引用 TD-36；增加语句缓存命中与 prepare 次数指标（ADR-0019 确认方式，登记 TD-62）。

### 16.11 T2-11 `protocol/alink`

- 职责：类 Alink 请求与应答的编解码（协议 §4）：`id` 兼容字符串与整数、`version` 主版本检查、`ts` 解析、重复键检测、嵌套深度 16、`sys.ack`；设备错误码常量（§4.4）与 errorx reason 到设备码的映射表（§4.5，按 reason 字符串）。
- 接口草案：`ParseRequest(payload []byte, limits Limits) (*Request, error)`、`EncodeReply(Reply) []byte`、`EncodeRequest(Request) []byte`、`ParseReply(payload []byte) (*Reply, error)`、`CodeForReason(reason string, grpcCode int) int32`。
- 验收：fuzz（TEST-32）；协议示例报文全部通过；超限返回 413 / 400 的判定表。

### 16.12 T2-12 `protocol/topic` 增强

- 职责：系统 Topic 分类与 method 推导（协议 §3.2）、自定义 Topic 类匹配、`MatchFilter`、订阅与发布 ACL 判定（直连与 P4 网关代理的接口一并定义）。
- 接口草案：`Classify(topic string) (Info, error)`（`Info{Kind, Method, ProductKey, DeviceName, Identifier, Reply bool}`）、`MatchFilter(filter, topic string) bool`、`ACL{…}.CanPublish(topic)`、`CanSubscribe(filter)`。
- 验收：P-N-4 的 fuzz 与 ACL 越界用例（`#`、`/sys/#`、`/sys/{pk}/+/…`、`/broadcast/#`、`$share`）。

### 16.13 T2-13 `protocol/devicesign`

- 职责：一机一密口令的生成、解析与校验（协议 §2.4）；常量时间比较；`et` 窗口判定由调用方传入当前时间。
- 接口草案：`Sign(clientID, username string, et int64, secret []byte) string`、`Parse(password string) (Password, error)`、`Verify(p Password, clientID, username string, secret []byte) bool`、`CheckExpiry(et int64, now time.Time, maxTTL time.Duration) error`。
- 验收：TV-1～TV-5 测试向量（协议 §2.5）；fuzz。

### 16.14 T2-14 `protocol/tsl` 运行时校验器

- 职责：P-N-3：按 product §5.6 的 API 逐数据点校验属性、事件参数、服务输入输出，产出 6101～6108 与规范化取值；宽松模式的丢弃列表；`prop_ext` 单值 16 KiB 与参数 16000 字节的防御校验。
- 验收：fuzz；与 product 发布时的校验规则一致的对照测试。

### 16.15 T2-15 `third_party/mochi-mqtt`

- 职责与验收按 ADR-0020 约定 6：基线 `5b7f94bd`、必需补丁四项、README 记录、archcheck 校验 `replace`、`make test-third-party` 纳入 `make ci`；订正 `test/spike/mqtt` 中对账的原型注释（0099）。

### 16.16 T2-16 `api` proto 与事件样例

- 由 0100 完成：按第 7.6 节修改与新增 proto 并提交生成代码与错误码文档；在 `api/events_sample_test.go` 登记第 6.3 节「补」与「新增」的 ce-type 并提交 `.binpb`（TEST-37）；product 的 `PRODUCT_SCRIPT_NOT_FOUND` 已在 0100 登记哨兵与英文模板（ERR-41）。script-runner 的 `SCRIPT_*` reason 英文模板随该服务实现注册（第 17.1 节）。依赖本项的任务改为依赖 0100。

### 16.17 T2-17 授权与流参数基线

- `deploy/nats/nats-server.conf`：第 11.1 节的独立用户与 `SERVICE_PERMISSIONS` 收紧；`deploy/valkey/start.sh` 与 `.env.example`：第 11.2 节用户；`smoke.sh` 正反例；`iotctl nats init` 支持 TIMERS、SCRIPT_RETRY 与压测环境的 MaxBytes；本机压测环境的 NATS `max_file_store` 与 Valkey `maxmemory`（第 13 节）。
- `deploy/observability/prometheus/rules/mq.rules.yaml` 的有效缓冲告警按流分工：
  1. `IotMqStreamBufferLow` 改为 `iot_mq_stream_buffer_seconds{stream!~"EVENTS_[0-9]+"} < 86400`，只覆盖 DOMAIN、AUDIT、TASKS、DLQ。
  2. 新增 `IotDataEventsBufferLow`：`iot_mq_stream_buffer_seconds{stream=~"EVENTS_[0-9]+"} < 1800`，`for: 2m`，`service: data`，带 `runbook_url`，单独负责 EVENTS，与 OBS 规范的告警表一致。
  3. UPLINK、TRACE、TIMERS、SCRIPT_RETRY 纳入记录规则时扩展各记录规则的 `stream_name` 正则，并按 [JetStream 容量](jetstream.md) 第 5 节的设计停顿时长给出各自的阈值。
  4. 同步更新 `deploy/observability/prometheus/rules/tests/mq.rules.test.yaml`（EVENTS 在 1800 秒附近不触发 `IotMqStreamBufferLow`、只触发 `IotDataEventsBufferLow`），更新 `docs/ops/runbooks/mq/iot-mq-stream-buffer-low.md` 的表达式与适用流，新增 `IotDataEventsBufferLow` 的 runbook。
- 验收：各用户越权发布与订阅被拒（含 data 以外的用户发布 `task.data.>`、拉取 `data-task-dlq-replay`；device 发布 `iot.up.0`、connector 发布 `iot.up.0.sim` 被拒，processor 与 data-api 以外的用户发布 `iot.scriptretry.>` 被拒）；`iotctl nats status` 显示 TIMERS、SCRIPT_RETRY、UPLINK 的 `.sim` subject 与新 MaxBytes；`promtool test rules` 覆盖上述告警分工。

## 17. 各服务设计的接手事项与开放问题

### 17.1 接手事项

| 服务设计 | 必须给出的内容 |
|---|---|
| connector | mochi 适配层；epoch、CAS、吊销水位与代标记的 Lua 与键布局；对账与上线复核（ADR-0020 约定 4）；节点租约、节点索引与回收者；对账重新登记节点会话索引、续约以 `ZADD` 重新登记节点索引（第 5.3 节），集成测试覆盖 FLUSHALL 后经过一个对账周期再 kill -9 节点、以及只丢失索引分片写入时，回收者仍能回收全部会话；`connector-dom-device`、`connector-dom-pki`、`connector-dom-tenant`；Topic 类 ACL；限流与连接频率；`DELIVERED` 与下行在途预检；下行按会话 `tenant_id`、`device_id` 核对（第 7.3 节）；MQTT 5 用户属性的键名映射与契约测试（第 7.2 节）；`ConnectionTrace` 的聚合窗口；每节点 NATS 凭据；北向管理 API 是否在 P2；指标、告警、压测规模证据；P4 接手：子设备登录先 `SADD` 节点会话索引、对账重新登记子设备会话、回收者为子设备会话发 `SUB_LOGOUT(gateway_offline)`（第 5.3、5.12 节），集成测试覆盖「网关所在节点被 kill -9、网关在防抖期外未重连」时子设备按 `gateway_offline` 防抖后离线，「网关在防抖期内重连并重新 `combine/login`」时不产出子设备离线事件；经网关下发的会话核对（第 7.3 节）与 `DELIVERED` 的子设备身份（第 7.2 节）；UPLINK 不可提交时的准入、连接事件待发上限与恢复速率（第 5.1 节，含 N 与阈值）；证书吊销的踢线（第 8.5 节）：`KICK_CERTIFICATE` 的扇出与等待时限、本地连接状态中保存认证所用叶证书指纹、绑定缓存时长、CRL 拉取周期、复核本地 X.509 会话与绑定缓存的周期、吊销生效时限（规则见 ADR-0039） |
| processor | 处理流水线与并发（批量模式的 MaxBatch、MaxWait 与并发批数）；编译校验器缓存容量；去重窗口实现；防抖定时器登记与到期复核（含 `QUOTA_EXCEEDED` 与取不到产品配置时的降级）；product 调用方熔断的阈值与探测、熔断打开时暂停拉取（第 6.4 节）；`get_reply` 派生 PROPERTY 的产出条件（第 5.6 节）；脚本调用切批与错误映射；按池熔断的阈值与探测、SCRIPT_RETRY 转存与 `processor-script-{pool}`；模拟 `up_raw` 丢弃应答元素的反例测试（第 5.13 节）；501 / 412 应答表；`MessageTrace` 的 payload 取舍；`rt` 发布；数字 ID 兼容与 `bool_as_int` 的上行处理；processor 侧 Valkey 熔断的阈值、防抖到期复核读会话失败时的降级与告警 `IotProcessorTimerSessionDegraded`（第 5.2 节）；池熔断、product 熔断与 EVENTS 熔断半开关闭的滞回次数（第 6.4 节）；`processor-script-{pool}` 的 MaxDeliver 与 NAK 余量核算（第 6.4 节）；调用方侧脚本熔断（第 8.3 节）的管理入口：按（租户, 产品, 脚本版本）手动重置与手动打开，经 `pkg/scriptclient` 的 `ResetCircuit` / `OpenCircuit` 作用到全部 processor 副本（熔断状态按调用方副本保存），并给出权限码与审计；`iot_scriptclient_suspect_total` 告警的处置指向该入口 |
| data | writer 熔断（阈值与探测，经 `pkg/mq` 暂停拉取，`data-writer-trace` 共用）与 `data-dom-tsl` MaxDeliver；DDL 执行方（受 ADR-0005 约定 5 约束，第 10.2 节）；`prop_ext` 的 mid 派生；`cmd_log` 的 `revision` 写入与同一 `command_mid` 的串行方式（第 10.2 节）；schema 缓存；档位路由；最新值；data-api 查询、按 mid 查全链路（`msg_log` → 事件表 → `cmd_log`；指令状态取 `cmd_log` 中同一 `command_mid` 的 `revision` 最大的一行；`cmd_log` 经 `cmd` 事件异步写入，展示的状态可能落后于 command 的 PG，TDengine 不可用期间落后更多，恢复后补齐（第 10.2 节、G4））、DLQ 接口、批量重放任务（`data-task-dlq-replay` 的参数取值与每步条数，授权以第 11.1 节为准）、访问控制与告警；data 的读权限码（供 push 引用）；专用 taosAdapter 验证 |
| command | PG 指令表与状态机（含第 5.7 节离线队列溢出、补发失败与结果未知的转移）；离线队列与数字 ID 映射的键布局；补发与重试（含结果未知的首次下发时间与设备去重窗口检查）；同一设备 `PROPERTY_SET` 后写者生效的做法（第 5.5 节，补发前复核或按队列排序二选一，待定）；同步等待；广播（权限码登记、第 5.8 节的租户归属与 ALL 范围校验、审计；SEC-56 越权矩阵用例：非 ALL 范围的用户、他租户的 productKey、没有广播权限码的用户各发起广播，都被拒且不向任何节点发布 `iot.down.*`）；透传编码；服务间 `request_id`；北向 API 与审计；outbox；定时器登记意图表（`rrpc`、`expire`、`retry` 的写入时机与同一事务的状态变化，`expire` 终态取消意图，`resend` 降级意图的唯一键）、登记者（选主键、按条目完成、`QUOTA_EXCEEDED` 按租户隔离与告警）、`command-status` 降级的指标与告警；入队后复核会话（第 5.5 节：无会话、`NO_SESSION`、`node_draining` 入队后再读一次会话，出现更新的会话时按其 epoch 登记 resend；集成测试使新会话的 ONLINE 先于旧节点的 `NO_SESSION` / `node_draining` 回执被处理，断言指令在当前会话内被补发）；同步调用超时由等待副本条件更新置 TIMEOUT、落空时返回已记录结果（第 5.6 节）；Valkey 离线队列丢失的检测与重建（与 `iot:cq` 同 slot 的代标记或复用 ADR-0035 的代标记机制，经 `pkg/leader`（选主键 `cq-rebuild.command`）选主从 PG 的 QUEUED 记录按设备限速重建，跳过已 FAILED（`QUEUE_EVICTED`）或已终结的记录；集成测试覆盖 FLUSHALL 之后，以及只丢失部分队列条目之后，设备上线仍能补发全部有效的 QUEUED 指令，第 12.5 节）；终结扫描的周期、宽限与 (state, deadline) 索引；指令读取权限码（供 push 引用）；`error_reason` 的 `QUEUE_EVICTED`、`QUEUE_FULL`、`DELIVERY_UNKNOWN` 与 `PROPERTY_SET` 被取代时的最终命名与错误码登记；`CommandRecord` 内容规则的契约测试（第 7.4 节）；调用方侧脚本熔断的手动重置与手动打开入口（作用到全部 command 副本，权限码与审计同 processor）；command 侧 `iot_scriptclient_*` 指标纳入看板与 `IotScriptRunnerUnavailable`、`IotScriptCircuitOpen` 告警（第 14 节） |
| scheduler | PG 定时器表、分片与租约（P2 压测至少 2 个副本）、到期扫描、Valkey 近端索引、逐条配额判定与 `high_version` 保留；长期挂起定时器的存量、PG 容量与 `iot_scheduler_timers_pending` 告警阈值（第 13.3 节）；SEC-120 内部变更例外的条件落实（调用计数与拒绝、突增告警）；指标与 SLO |
| script-runner | goja 加固与内建函数白名单、池划分、并发与熔断参数、整批时间预算、内存上限与 OOM 后的恢复、草稿运行限制；`SCRIPT_*` reason 的英文模板在服务装配时注册（ERR-41） |
| push | WebSocket / SSE 协议；鉴权按第 5.15 节：`RemoteJWKS` 与 `UserTokenVerifier` 校验令牌，建立连接与令牌续期时检查 `sid`、`tid` 不变与 `pv`，连接存活不超过令牌 `exp`，不接受 `X-Tenant-Id`；按 rt 类型的功能级授权（引用 data、command、device 登记的权限码）；订阅模型、可见性刷新（合并、抖动、fail closed）、慢连接保护、多副本扇出 |
| product（P2 修订） | 解析脚本的存储、版本与北向 API，`ResolveProductScript`，`script_version`，把 `script_enabled` 由只读改为可写（P-N-10）；经 `pkg/scriptclient` 调用 script-runner，池配置与专属表从该客户端的配置加载 |
| device（P2 修订） | 在线调试注入 API（D-N-2）；`DeviceTarget.device_name`；push 白名单 |
| SDK、simulator | 签名、订阅（CONNACK 后 5 秒内完成）、QoS1 与应用层重发、退避；下行 `id` 去重缓存的容量与 10 分钟过期（含重启后的行为）；空 `id` 应答的处理；压测负载模型（`seq` 属性、互不相同的时间戳、多源地址、第 13.1 节的批量组成）；按第 12.7 节 G1 的落库行计数规则，按「设备 × 1 分钟窗口」分别记录属性行与事件行的发送计数。契约测试：10 分钟内用同一 `id` 重复下发服务调用，设备只执行一次，两次应答的 `code` 与 `data` 相同；收到 `id` 为空的应答时不结束任何待确认请求 |

### 17.2 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | connector 的北向管理 API（会话查询、踢线、节点、连接统计）是否在 P2 交付 | 只交付会话查询与踢线，用于压测与排障 | connector 设计 |
| Q2 | P2 依赖的 ADR-0023（GCRA 限流）、ADR-0036（`pkg/lro`）、ADR-0039（证书绑定）、ADR-0040（scheduler 定时器登记与 TIMERS 流）、ADR-0041（状态条件更新与下游幂等代替 inbox）是否接受 | 已决定：五份均已接受（2026-12-22） | 仓库所有者 |
| Q3 | Valkey 丢失写入之后、下一轮对账完成之前（≤ 30 s）connector 节点宕机时的残留在线状态 | P5 评估由 device 按节点存活巡检在线状态 | P5 |
| Q4 | 生产 UPLINK、EVENTS 是否设置 `sync_interval: always` | 按 P5 压测的吞吐代价决定 | P5 |
| Q5 | 去重窗口在百万设备下约 1.3 GB | P5 按实测重发率评估缩短窗口或只对事件类与应答去重 | P5、processor |
| Q6 | push 多副本时每个副本收到全部活动租户的消息 | P2 单副本足够；P5 评估按租户分配副本 | push 设计、P5 |
| Q7 | push 上的会话吊销与租户停用最晚在一个访问令牌有效期（15 分钟）内生效，慢于 apigw 的 5 s（剩余风险） | 如需 5 s 内生效，二选一：新写 ADR，把 `dom.iam.token.revoked`、`dom.iam.tenant.disabled` 作为 MQ-19 受控例外发给 push 的每个副本（丢失时以令牌 `exp` 兜底）；或 push 每 30 s 按连接上的 `sid` 与租户向 iam 新增的内部只读方法批量复核。不得让多个副本共用一个 durable | 仓库所有者、push 设计 |

## 18. 需同步修订的文档

| 文档 | 修订 |
|---|---|
| `docs/standards/messaging-nats.md` | 第 2 节流表加 TIMERS 与 SCRIPT_RETRY，UPLINK 加 `iot.up.{p}.sim`；MQ-03 登记同步调用的受控例外（scheduler 一项依据 ADR-0040）；第 4 节 subject 表加 `timer.{svc}.{kind}`、`iot.up.{p}.sim`、`iot.scriptretry.{pool}`、`delivery` 类型段，改 `iot.rpc.reply.{mid}` 发布方，补 `rt` 类型；第 6 节 ce-type 表加第 6.3 节新增项；第 7 节 MQ-32 表加「按状态 / 版本条件更新」类与「下游幂等或确定 mid」类（依据 ADR-0041；processor 的派生事件部分依据 ADR-0008 提交点第 2 条，定时器部分与 `processor-timer` 依据 ADR-0040）与 connector 的「按版本合并 Valkey 状态或失效缓存，并据此断开会话」类（依据 ADR-0035 约定 4、ADR-0039 约定 5），MQ-34 与第 16 节评审速查写明这些例外；MQ-53 按 `pkg/mq` 的逐条与批量模式重写在途上限；MQ-54 的「processor 对 UPLINK 消息 NAK」改为覆盖 processor 的全部 EVENTS 发布方消费者（含 TIMERS 上的 `processor-timer`）共用 EVENTS 整体故障熔断；MQ-72 指标表加 `iot_mq_consumer_paused`；第 9 节消费者表加第 6.4 节新增项并补 MaxDeliver；第 13 节授权表加第 11.1 节各用户（device 只发布 `iot.up.*.sim`，`iot.scriptretry.>` 只授予 processor 与 data-api；command 的选主键含 `cq-rebuild.command`）；MQ-54 写明暂停期间已拉取与发布失败的消息续期、不 NAK；第 9 节 `processor-script-{pool}` 的 MaxDeliver 20、MaxAckPending 4096（MQ-50 偏差及理由），`processor-timer` 读会话失败降级为立即 OFFLINE |
| `docs/standards/database-tdengine.md` | TD-13 注明 P2 写入的超级表与来源事件；TD-25 `cmd_log` 的 `revision` 列与只写更大者；TD-27 按 data 设计统一措辞，并写明偏离 ADR-0005 约定 5 须先写 ADR；TD-36 写入可容忍宕机时长与 EVENTS MaxBytes；固定超级表清单中 `msg_log` 加 `dropped VARCHAR(16000)`（第 10.2 节） |
| `docs/standards/layering.md` | biz 禁用清单加 `pkg/session`、`pkg/downlink`、`pkg/deviceclient`、`pkg/latest`、`pkg/scriptclient`；LAY-43 登记 script-runner 与 scheduler 调用的受控例外（script-runner 一项的调用方含 command，只调 `EncodeRaw`；scheduler 一项依据 ADR-0040），processor 对 scheduler 的调用配熔断 |
| `docs/standards/code-review-checklist.md` | 性能一节的「没有同步跨服务调用」加「LAY-43 登记的例外除外」；写操作的 `request_id` 一项注明 API-80 的内部天然幂等批量方法例外；使用 inbox 一项注明 MQ-32 登记的例外 |
| `docs/standards/security.md` | SEC-131 的脚本资源耗尽验收按第 12.7 节区分死循环、超大分配与整池不可用，池进程退出次数的上界与第 12.7 节一致；存储隔离一节的 data-api 重放剩余风险加 `iot.scriptretry.>`；SEC-120 增加数据面内部变更方法不逐次审计的例外子条款（第 8.2 节；资源归属只取服务身份，请求中的 `tenant_id` 只用于 RLS 作用域与配额）；SEC-55 登记 `iot:sch:*` 键中不带租户段的受控例外 |
| `docs/standards/database-postgresql.md` | PG-24 写明内部方法的租户由请求参数给出、被调方以 `db.WithTenant` 进入租户事务；PG-28 登记持续运行的平台任务按执行周期汇总审计的受控例外（scheduler 分片到期扫描，ADR-0040） |
| `docs/standards/api-design.md` | API-124 注明例外见 SEC-120；API-80 增加内部天然幂等批量方法的受控例外（scheduler `ScheduleTimers` / `CancelTimers`，ADR-0040；条件③写明跨租户的批按租户分组执行、整批失败时可能部分提交），API-83 引用该例外 |
| `docs/design/iam.md` | 已知缺口中 data-api 的 P2 重放发布权加 `iot.up.*.sim`、`iot.scriptretry.>` |
| `docs/ops/local-environment.md` | NATS 用户表的 data-api、processor 发布权加 `iot.scriptretry.>`，command 的选主键加 `cq-rebuild.command`；共用口令在 P2 服务切换后的拒绝清单加 `iot.scriptretry.>`、`task.data.>`；第 8 节按服务授权表的 processor 行加 `iot.scriptretry.>` 与各池 `processor-script-{pool}`，data-api 行的重放目标加 `iot.scriptretry.>`，processor 示例加 SCRIPT_RETRY 的授权；P2 压测业务流合计改为约 51 GiB（含 SCRIPT_RETRY） |
| `AGENTS.md` | §6 的 NATS 条目写明 MQ-32 登记的按状态 / 版本条件更新、下游幂等或确定 mid、只追加写入三类不使用 inbox（ADR-0041） |
| `docs/standards/observability.md` | 登记第 14 节的数据面指标与告警（含按池熔断、SCRIPT_RETRY 转存、`pkg/mq` 暂停状态、下行会话不符与应答归属不符的计数、connector 拒绝准入与连接事件待发数、同步调用超时写入失败、调用方侧脚本疑似标记）；`pkg/scriptclient` 指标单独成表（子系统 `scriptclient`，由 processor、command、product 注册），`IotScriptRunnerUnavailable`、`IotScriptCircuitOpen` 覆盖全部调用方；`iot_processor_process_duration_seconds` 的统计范围与 `source` 标签；`iot_processor_debounce_degraded_total` 的 `cause` 标签与 `IotProcessorTimerSessionDegraded` |
| `docs/architecture/platform-design.md` | 架构原则 3 注明 LAY-43 登记的例外；§5.4 加 TIMERS、SCRIPT_RETRY 与 `rt` 发布方；§5.5 Valkey 表加 `iot:proc:*`、`iot:rl:command:*`，细化 `iot:node:*`，schema 演进写明 ADR-0005 约定 5 的约束；§5.6 同步调用时序改由 command 发布 `iot.rpc.reply.{mid}`，超时由等待副本条件更新置 TIMEOUT、定时器只兜底，定时器登记意图写入 command 库内的意图表；§5.5 的 `iot:ib:*` 与 §5.8 写明消费端按 MQ-32 登记的手段实现幂等；§10 写明 P2 后移项（含租户在线连接数配额），push 的 P2 行为含 device 导入导出与 data-api DLQ 批量重放的任务状态 |
| `docs/protocol/device-protocol-v1.md` | §4.2 无法取得请求 `id` 时应答 `id` 为空字符串；§4.5 `SCRIPT_TENANT_BUSY` 映射 6801；§4.6、§5.1 6109 按数据点处理；§4.8、§10.1、§14.2、§14.4 平台下行只用 QoS0 / 1、广播不产生已送达回执，设备以 QoS0 订阅时平台不跟踪「已送达」；§4.9 去重只适用于带 `id` 的报文；§5.3 `get_reply` 的 `data` 按直接取值解析，属性时间取接收时间，应答码为 200 才写入，不合法的取值逐个丢弃、与校验模式无关；§14.3 经网关下发（`gateway_id` 非空）的投递规则；§10.3 透传错误应答的格式；§14.1 MQTT 5 用户属性的键名映射；§14.3、§14.4 指令下行核对会话设备、同名重建时回 `NO_SESSION`；§14.5 派生 mid 跨数组元素全局编号，`REPLY` 与 `get_reply` 派生 `PROPERTY` 的事件时间，`PROPERTY` 行 `dropped` 的含义；§9.7、§11.7 原因 ≤ 32 字节，§11.7 增加上线事件无法提交的断开行；§5.5 同步调用时序的应答发布方，超时由等待方置 TIMEOUT、定时器只兜底；§5.6 `batch/post` 按时间组与事件点拆分、按组判定时间；§14.1 `gateway_id` 含经网关下发产生的 `DELIVERED`；§14.5 `batch/post` 的 mid 顺序、`dropped` 归属与事件时间；§14.2 `UPLINK_KIND_DELIVERED` 改为已定义；§14.5、§14.6 补 RAW、DELIVERY、COMMAND 与已冻结的缺口；§11.7 增加证书吊销以 0x98 / `certificate_revoked` 断开以该证书认证的连接；附录 B 登记 |
| `docs/design/jetstream.md` | 增加 P2 数据面流（含 SCRIPT_RETRY）的容量与有效缓冲告警阈值（EVENTS 按第 13 节含批量拆分的速率取 28 GiB），写明 `IotMqStreamBufferLow` 与 `IotDataEventsBufferLow` 的分工 |
| `docs/design/device.md` | §12 查询池的设备集合解析到达率加 command 与 push；D-N-2 调试注入发布到 `iot.up.{p}.sim`，模拟 `up_raw` 只接受请求元素，验收含应答元素被丢弃的反例 |
| `docs/adr/README.md` | 登记 ADR-0040、ADR-0041 |

## 19. 评审记录

| 日期 | 评审人 | 结论 | 主要意见 |
|---|---|---|---|
| 2026-12-19 | — | 待评审 | — |
