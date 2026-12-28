# push 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/push`（部署单元：1 个，`push serve`；没有 `migrate`） |
| 负责人 | push 设计者（P2） |
| 评审人 | 仓库所有者 + 架构组 |
| 状态 | 草稿（待评审） |
| 日期 | 2026-12-24 |
| 实施阶段 | P2 核心数据链路与 [P3 网关及实时推送](../0255-p3-entrance.md) |
| 关联 ADR | 依据：ADR-0004（NATS）、ADR-0018（grpc-gateway 不承载流式接口，实时推送由 push 提供）、ADR-0023（限流只经 `pkg/ratelimit`；push 只用按副本计数的 `ratelimit.Local`，约定 4、5 的键前缀与 Valkey 故障行为不适用）、ADR-0026（core 订阅广播的受控例外）、ADR-0027（服务身份调用）、ADR-0036（约定 8：任务可见性；约定 10：任务状态经 `mq.RealtimeSubject` 推送）、[ADR-0045](../adr/0045-push-session-revocation-broadcast.md)（会话吊销、租户停用与用户授权变化广播给每个副本）。push 不使用定时器与 JetStream 消费者，不涉及 ADR-0040、ADR-0041（索引见 [ADR 索引](../adr/README.md)） |
| 关联改动记录 | [0107 P2 push 设计与契约](../0107-push-design.md)、[0110 P2 服务设计依赖的 ADR](../0110-p2-design-adrs.md)；实现见第 19 节 |
| 上游设计 | [P2 数据面共享契约](data-plane.md) §4、§5.15、§6.2、§6.3、§6.5、§8.1、§11、§12.5、§12.7、§13、§17.1、§17.2；[总体设计](../architecture/platform-design.md) §2、§5、§6「apigw / push」、§10 P2；[device 设计](device.md) §5.3、§6.10、§6.11、附录 A D-N-3；[command 设计](command.md) §9.2；[iam 设计](iam.md) §5.2、§6.3、§9.3；[apigw 设计](apigw.md) §8.3 |

跨服务契约（subject、ce-type、消息体、授权规则、NATS 权限）以 [data-plane.md](data-plane.md) 为准，本文只引用并给出 push 内部的实现方式。

> **P3 增量设计。** [P3 接入设计](p3-integration.md) §8 定义告警、站内信的路由、权限和断线补查。规则发布与更正按 [ADR-0052](../adr/0052-p3-access-and-isolation.md) 仅直接发起人本人且有读权方可收任务提示。告警与数据导出按本人或 ALL 且有读权。托管订阅由 [rule](rule-sink.md) 处理，有独立的消费组与确认协议。

## 1. 背景

- **业务场景**：用户在控制台打开设备详情、设备列表或任务页面时，需要立即看到属性变化、上下线、指令结果与导入导出进度，而不是反复刷新。一个页面通常关注几台到上百台设备，停留几分钟到一个工作日。
- **现状**：`services/push` 不存在。P1 的任务资源只能轮询 `Get*Task`；共享契约已规定 `rt.{tenant}.{type}` 的发布方、消息体与授权规则，还缺少对外协议、连接管理与过滤的实现设计。
- **与其他服务的关系**：上游是 processor（`prop`、`status`）、command（`cmd`）与使用 `pkg/lro` 的服务（`task`，P2 为 device 与 data-api），经 NATS core 发布；push 向 device 解析设备可见性，向 iam 取用户令牌公钥与角色权限，并接收 iam 的权限、吊销与租户停用广播。下游只有控制台与北向客户端，经 Ingress 直连。push 不参与设备消息链路：它停止时，上行、存储、指令不受影响；它停止读取时，NATS 在写超时后断开这个连接，此前对发布方的影响有上限，由混沌用例验证（第 17 节）。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 实时性 | 1 万 msg/s 上行、1 万个 WebSocket 连接（各订阅 20 台设备）时：从 push 收到 `rt` 消息到写入客户端连接 P99 < 200 ms；从平台接收设备报文（`receive_time`）到客户端收到属性更新 P99 < 1.5 s。租户、用户与来源地址的布置见第 17.2 节 |
| G2 | 任务状态 | 导入、导出与 DLQ 批量重放的进度变化或终态在 5 秒内送达订阅方（D-N-3），e2e 用 WebSocket 与 SSE 客户端断言，不轮询 `Get*Task` |
| G3 | 授权正确 | 越权矩阵（SEC-56）中没有一帧越权推送：缺权限码的类型、不可见设备、他租户、他人任务都不推送。权限版本或部门树变化的广播到达后立即暂停受影响的会话，重新判定或解析之后才继续推送（device 副本较晚处理部门树广播时的例外见第 14 节「已知缺口」）；权限广播丢失时最晚 5 分钟内由定时核对发现；设备改部门最晚 5 分钟生效 |
| G4 | 故障隔离 | 10% 的客户端停止读取时，其余客户端的 G1 指标 P99 增量 < 50 ms，进程内存不超过限额；慢客户端收到 `DataLoss` 或被关闭，没有静默丢失 |
| G5 | 扩展与发布 | 2 个副本滚动更新期间，全部客户端在 60 秒内重新连接并恢复订阅（同一出口 IP 的连接数不超过每副本 3200 个，第 12 节「重连高峰」）；副本之间不通信，任一副本退出只影响自己的连接 |
| G6 | 可运维 | 指标、看板、告警、SLO、runbook、compose 部署与 e2e 齐全；NATS 日志中 push 用户的 `Permissions Violation` 为 0 |
| G7 | 及时撤销 | 从 iam 提交变更起 P99 5 秒内在全部副本生效（ADR-0045）：会话吊销与租户停用关闭连接，原令牌不能再连接；用户的角色或部门变化停止推送并要求换令牌。广播丢失或副本刚启动时，最晚在访问令牌到期时（≤ 15 分钟）生效 |

## 3. 范围与非目标

### 3.1 职责的阶段归属

| 职责 | 归属 | 说明 |
|---|---|---|
| WebSocket 订阅 | **P2 实现** | 第 6.1、9.1 节 |
| SSE 订阅 | **P2 实现** | 第 6.2、9.1 节；供不能使用 WebSocket 的客户端与脚本 |
| 属性、状态、指令结果推送 | **P2 实现** | 按设备列表订阅 |
| 任务状态推送（device 导入导出、data DLQ 批量重放） | **P2 实现** | 依赖 `pkg/lro` 的发布（共享契约 T2-9） |
| 认证、令牌更换、功能级与对象级授权 | **P2 实现** | 第 6.1、6.4、6.5 节 |
| 连接与订阅上限、发送队列、慢连接保护 | **P2 实现** | 第 5.5、6.3、11 节 |
| 会话吊销、租户停用与用户授权变化约 5 秒内生效 | **P2 实现** | 第 6.7 节 |
| 多副本与平滑退出 | **P2 实现** | 第 6.6、12 节 |
| 告警推送 | **P3 实现** | 设备告警按可见设备过滤，平台告警独立订阅 |
| 站内信推送 | **P3 实现** | 只推给同租户的登录用户本人 |
| 规则任务、数据与告警导出进度 | **P3 实现** | 按任务集合、创建者和权限过滤 |
| 按产品、分组或全部设备订阅 | P5 评估 | 按范围订阅需要在连接上维护变化的设备集合，P2 的控制台页面都能给出设备列表 |
| 单租户消息超过单副本处理能力时的拆分 | P5 评估（第 20 节 Q1） | 第 12 节给出单副本上限 |

### 3.2 非目标

- 不保证送达：core `rt` 至多一次（MQ-19），push 不保存历史，不支持断点续传。需要可靠投递的系统集成使用托管订阅（SUB 流，随 rule 在 P3 提供）。
- 不接受应用主体（AK/SK）、服务主体与设备主体，只服务已登录用户。
- 不支持平台管理员代租户订阅：携带 `X-Tenant-Id` 的请求被拒绝（共享契约 §5.15）。
- 不提供最新值快照：初始数据由客户端经 data-api、device、command 的接口读取。
- 不提供 gRPC 接口，也没有供其他服务调用的内部接口（共享契约 §8.6）。

## 4. 架构

```mermaid
flowchart LR
  subgraph clients["客户端"]
    WEB["控制台（浏览器）"]
    CLI["脚本 / 移动端"]
  end
  ING["Ingress（TLS）"]
  APIGW["apigw"]
  subgraph svc["services/push"]
    direction TB
    SRV["service 传输层<br/>WebSocket / SSE 端点、帧编解码、错误"]
    BIZ["biz 领域层<br/>会话、租户集线器、订阅索引、<br/>发送队列、可见性解析、限额"]
    DATA["data 数据层<br/>rt 订阅与解码、令牌校验、权限、<br/>设备客户端、广播、指标"]
    SRV --> BIZ
    DATA --> BIZ
  end
  subgraph deps["依赖"]
    CORE[["NATS core<br/>rt.tenant.type"]]
    IAM["iam<br/>JWKS、角色权限"]
    DEV["device<br/>ResolveDeviceTargets"]
  end
  PUB["processor、command、<br/>device、data-api"]
  WEB -->|"WSS / HTTPS"| ING
  CLI -->|"HTTPS（SSE）"| ING
  ING -->|"/api/v1/realtime/*"| SRV
  ING -->|"其他 /api/*"| APIGW
  PUB -.->|"发布 rt"| CORE
  CORE -.->|"按租户订阅"| DATA
  CORE -.->|"dom.iam 的权限与吊销广播"| DATA
  DATA -->|"HTTP / gRPC"| IAM
  DATA -->|"gRPC"| DEV
```

**组件说明**

| 组件 | 职责 |
|---|---|
| service | 两个 HTTP 端点与其检查（第 9.1 节「请求处理链」）；客户端帧解码与 protovalidate 校验；控制帧编码；领域错误到 `StreamError`、HTTP 错误体与 WebSocket 关闭码的映射 |
| biz | 会话状态机与定时器；每租户一个集线器（NATS 订阅的生命周期、设备索引、可见性解析队列）；发送队列；吊销记录；限额。不引用 `net/http`、NATS、protobuf |
| data | 实现 biz 的端口：订阅 `rt.{tenant}.>`、校验与解码消息、生成更新帧；`UserTokenVerifier`；`pkg/authz` 鉴权；device 客户端；权限与吊销广播；指标 |

**关键设计决策**

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 对外帧用 proto 定义（`iot.push.v1`），以 protojson 文本传输 | 契约由 `buf breaking` 守护、由 protovalidate 校验，前端可由 proto 生成类型；JSON 便于浏览器调试。更新帧使用 push 自己的消息，不直接暴露内部的 `DeviceEvent`，因此设备来源地址、接入节点 ID、指令入参等内部字段不会随事件扩展泄露给客户端。与公开资源对应的字段沿用资源的枚举、资源名与版本，客户端可以把推送与查询结果合并到同一个对象 |
| D2 | WebSocket 的令牌只在连接内的 `authenticate` 帧提交；SSE 用 `Authorization` 头 | 浏览器的 WebSocket API 不能设置请求头，放进 URL 会进入代理与访问日志。首次认证与到期前换令牌使用同一种帧，只有一条代码路径 |
| D3 | SSE 用 `POST` 加 JSON 请求体，令牌到期即结束 | 设备列表最多 500 个，放不进查询串；浏览器原生 `EventSource` 不能带 `Authorization` 头，客户端本来就要用 `fetch` 读流。SSE 没有上行通道，换令牌或改订阅时重新打开流 |
| D4 | WebSocket 升级后，HTTP 处理函数立即返回，连接交给会话协程 | 访问日志、`iot_http_*` 与 HTTP span 只覆盖握手，路由标签与状态码（101）正常；长连接的时长与流量由 push 自己的指标和日志记录 |
| D5 | 每个租户一个 NATS 订阅和一个集线器，收到的消息在订阅的回调中完成解码与入队，不做任何阻塞操作 | 租户之间互不影响：一个租户的突发只占用自己的待处理额度。入队是固定时间的内存操作，回调不会被慢客户端拖住 |
| D6 | 每条更新至多解码一次、编码一次，全部连接共享同一份字节 | 更新帧不含连接相关的内容（没有订阅标识、没有序号），扇出成本只有入队与写套接字 |
| D7 | 可见性解析按（租户, 范围快照）合并，不同用户与连接的设备集合并成一次 `ResolveDeviceTargets` | 解析结果只取决于租户、范围快照与设备；快照相同则结果相同。`仅本人` 范围的快照包含用户标识，自然只在同一用户内合并 |
| D8 | P2 更新在暂停期间排队，恢复前按新授权清理积压。P3 提示随授权代次失效 | 第 6.5 节按暂停原因分别处理。权限与范围重新核对后，旧代次的告警、站内信和新增任务提示不能再次发送 |
| D9 | 令牌的权限版本（`pv`）或用户授权版本（`uv`）落后时要求客户端换令牌，不在服务端拼凑新权限 | 令牌中的角色、数据范围与部门都在签发时确定（iam 设计 §5.2），服务端只能确认「已陈旧」，不能推算新值；与各业务服务返回 `TOKEN_REFRESH_REQUIRED` 的语义相同 |
| D10 | 队列溢出丢弃最旧的更新并通知客户端 | 实时数据越新越有价值；客户端按通知重新读取最新值即可恢复一致 |
| D11 | 端点放在 `/api/v1/realtime/` 之下，不使用自定义方法的冒号写法 | 两个端点不是 RPC；Ingress 用一条路径前缀即可与 apigw 的 `/api/` 分流，且部分 Ingress 控制器不接受路径中的冒号 |
| D12 | push 只转发版本，不判断新旧：状态带 `epoch`、指令带 `revision`，由客户端把推送与基线按同一规则合并 | 服务端只看得到推送，看不到客户端读取的基线，在服务端过滤不能解决两者的先后；在服务端保存每台设备的最大 `epoch` 还会随副本与重启丢失。`session_taken_over` 的离线也照常推送：新会话登记后 CONNACK 写出失败时没有对应的上线事件，这条离线就是设备的最终状态 |
| D13 | 吊销记录保存在每个副本的内存中，属于副本而不属于租户集线器（ADR-0045） | push 不需要自己的存储；集线器在最后一个会话关闭 30 秒后释放，而被吊销的用户可能在此之后用原令牌重新连接，记录必须比集线器活得更久 |

## 5. 领域模型

### 5.1 概念

| 概念 | 说明 |
|---|---|
| 会话（Session） | 一个 WebSocket 或 SSE 连接及其认证结果。标识为 `connection_id`（UUIDv7）。属于唯一的租户、用户与登录会话（`sid`） |
| 订阅（Subscription） | 会话内由客户端命名的一组「更新类型 × 设备列表」。同名订阅整体替换；多个订阅可以重叠，会话按并集接收，同一条更新只入队一次 |
| 请求集合与可见集合 | 请求集合是订阅中写明的设备；可见集合是其中经 `ResolveDeviceTargets` 确认可见的部分。会话始终保留请求集合，设备后来变为可见时自动开始推送 |
| 范围快照（ScopeSnapshot） | 由令牌的 `ds`、`orgs` 与用户标识生成，对应 device 的 `TargetScope`（第 5.4 节） |
| 租户集线器（TenantHub） | 本副本上某个租户的全部会话（含待认证）、设备索引、NATS 订阅、解析队列与授权状态 |
| 授权状态 | 集线器记录的该租户权限版本、部门树版本与可见性代次（第 5.5 节），用于发现已登记会话的判定与解析结果是否过时 |
| 吊销记录 | 本副本从 iam 的吊销广播得到的记录：已吊销的登录会话、用户的 `uv` 下限、租户的停用时间（第 6.7 节） |
| 更新（Update） | 一条已解码的 `rt` 消息：更新类型、授权判定所需的字段（设备类为设备 ID，任务为 `service`、`kind`、`created_by`），以及惰性生成的更新帧 |

### 5.2 更新类型与来源

| `UpdateType` | subject | ce-type（共享契约 §6.3） | 更新帧 | 不推送的情形 |
|---|---|---|---|---|
| `PROPERTY` | `rt.{tenant}.prop` | `iot.device.property.reported.v1` | `PropertyUpdate` | — |
| `STATUS` | `rt.{tenant}.status` | `iot.device.status.changed.v1` | `StatusUpdate` | — |
| `COMMAND` | `rt.{tenant}.cmd` | `iot.command.command.state_changed.v1` | `CommandUpdate` | `device_id` 为空（没有目标设备，无法做对象级授权） |
| `TASK` | `rt.{tenant}.task` | `iot.<svc>.<kind>.task_updated.v1` | `TaskUpdate` | （service, kind）不在第 5.3 节的登记表中 |
| `ALARM` | `rt.{tenant}.alarm` | `iot.alarm.instance.updated.v1` | `AlarmUpdate` | 无设备、设备不可见或为平台对象 |
| `PLATFORM_ALARM` | 同上 | 同上 | `AlarmUpdate` | 有关联设备、缺少 ALL 或缺少安全读权 |
| `INBOX` | `rt.{tenant}.inbox` | `iot.notify.inbox.updated.v1` | `InboxUpdate` | 收件人与当前用户不同 |

字段映射规则：

- 属性取值按类型放入 `PropertyUpdate.Value`，字段与 data 查询接口的属性取值相同，控制台用同一段解析代码；int64 在 JSON 中为字符串，`struct`、`array` 保留 JSON 文本，都不丢失大整数精度。采样时间 `ts` 由 `PropertyPoint.sample_time` 截断到毫秒得到，与 data 的最新值、原始数据相同（ADR-0018 约定 4）；状态、指令与任务的时间不是时序数据点，使用 `Timestamp`。
- `StatusUpdate` 取 `ConnectivityChange` 的 `state`、`epoch`、`reason`、`protocol` 与事件时间；`remote_addr`、`node` 不对外。`state` 转换为设备资源的 `DeviceConnectivity.State`，`CONNECTIVITY_STATE_SLEEP` 映射为 `STATE_SLEEPING`。`epoch` 只供客户端判断新旧，data 的 `StatusLog` 已经对外返回它。
- `CommandUpdate` 取 `CommandRecord` 的结果部分；入参、Topic、创建者、下发次数与各阶段时间经 command 的指令读取接口取得。`command_mid` 转换为资源名 `commands/{id}`；`type`、`state` 从事件枚举转换为指令资源的 `Command.Type`、`Command.State`，推送与查询的取值名因此相同。`output_json` 保留 JSON 文本，不丢失大整数精度，内容与 `Command.output` 相同。
- 枚举按名称对应，两侧出现对方没有的取值时单测失败；运行时遇到未知取值的消息计为 `invalid`，不推送。
- `TaskUpdate` 去掉 `tenant_id` 与 `created_by`（`created_by` 只用于过滤）。
- 告警帧只给出 `alarms/{id}`、显示修订、变化、更新时间和可见的设备名或平台标记。重复命中的 `CHANGE_COUNT` 同样递增显示修订，无需改变控制操作的 etag。
- 站内信帧只给出 `inboxMessages/{id}`、修订、变化与更新时间。收件人 ID 不出现在帧中。客户端向 notify 查询正文与未读数。
- 新提示逐条核对提交时间、发送服务、事件类型、租户、消息 ID 和载荷约束。告警与站内信不使用设备事件的解码器。
- `simulated`、`backfill` 原样带出，由客户端决定展示方式。

### 5.3 功能级授权

权限码取资源所属服务对应读接口的权限码（共享契约 §5.15），由各服务的设计登记，push 在代码中以常量表引用，不定义自己的权限码：

| 更新 | 所需权限码 | 登记方 |
|---|---|---|
| `PROPERTY` | `data:property:read` | data 设计（属性最新值与原始数据） |
| `STATUS` | `data:statusLog:read` | data 设计（上下线记录） |
| `COMMAND` | `command:command:read` | command 设计 §9.2（`GetCommand`、`ListCommands`） |
| `TASK`：（device, import） | `device:deviceImportTask:read` | device（已登记） |
| `TASK`：（device, export） | `device:deviceExportTask:read` | device（已登记） |
| `TASK`：（data, dlq_replay） | `data:dlqReplayTask:read` | data 设计；任务归属平台租户，只有平台租户的用户能收到 |
| `TASK`（data, export） | `data:dataExportTask:read` | data |
| `TASK`（alarm, export） | `alarm:alarmExportTask:read` | alarm |
| `TASK`（rule, recompute） | `rule:recomputeTask:read` | rule |
| `TASK`（rule, publish） | `rule:publishTask:read` | rule |
| `ALARM` | `alarm:alarm:read` | alarm |
| `PLATFORM_ALARM` | `alarm:alarm:read` 和 `alarm:security:read` | alarm，另需全部数据范围 |
| `INBOX` | 无权限码，允许无角色用户 | notify 本人自助接口 |

- 会话认证时对表中全部权限码各判定一次，得到「允许的类型」与「允许的任务种类」，结果保存在会话中，在换令牌与权限版本变化时重新判定。角色权限的任何变化都会递增租户的权限版本，因此集线器每 4～4.5 分钟向 iam 核对一次版本（第 6.5 节），会话保存的结果不会比 `pkg/authz` 的 5 分钟缓存用得更久。
- 订阅中没有权限的类型列入 `denied_types`，不影响同一订阅的其他类型。`TASK` 只要有一个任务种类被允许就生效，逐条消息再按种类过滤。
- 平台管理员（`padm`）在自己的租户内旁路权限码，也不受权限版本影响，与 `pkg/authz` 一致；`uv` 的核对同样适用于它，因为 `padm` 由角色绑定决定。
- 契约测试核对各资源读权限码与 proto 的 `auth` 注解。安全读权 `alarm:security:read` 由 alarm 在对象级额外校验，随 IAM 目录登记。
- 新增任务种类（P4 的种类见附录 A PS-N-4）时，在此表与代码常量中同时登记；未登记的种类不推送并计入 `iot_push_messages_total{result="unregistered"}`。

### 5.4 对象级授权

- **设备类更新**：只推送可见集合内的设备。`TargetScope` 直接由令牌声明构造：`data_scope` = `ds`，`department_ids` = `orgs`（最多 50 个，不展开），`creator` = `user:<sub>`（只在 `仅本人` 时填写）；`padm` 固定为 `DATA_SCOPE_ALL`。「本部门及下级」由 device 展开（device 设计 §6.11），push 不调用 `ExpandDepartments`。`ds` 未指定时可见集合为空，不发起调用。
- 任务更新按所属服务、任务种类和资源集合名精确匹配。设备导入导出、DLQ 重放、数据导出与告警导出允许全部数据范围或本人创建的任务。按 [ADR-0052](../adr/0052-p3-access-and-isolation.md)，规则发布和更正只对 `created_by = user:<sub>` 的直接发起人可见，管理员角色与全部数据范围均不扩大这一范围。
- 站内信按当前租户和登录用户双重匹配，不触发设备解析。平台告警不复用设备索引。多个重叠订阅对同一连接只发送一次。
- 权限、范围或登录授权失效先暂停提示投递，切换授权代次并清空旧代次的告警、站内信和新增任务。写协程在持会话锁取出消息时复核代次、所属租户、设备范围、收件人和任务创建者。已经开始写入套接字的帧无法撤回。
- **租户**：会话只加入令牌 `tid` 对应的集线器；消息的租户取自 subject，并核对 `ce-tenant` 与消息体的 `tenant_id`，三者不一致即丢弃并计为 `invalid`。

### 5.5 内存数据结构

push 没有持久数据，以下结构都在进程内：

| 结构 | 键 → 值 | 归属与并发 | 上限 |
|---|---|---|---|
| 租户表 | 租户 ID → 集线器 | 全局互斥锁，只在建立与关闭集线器时写 | 有活动连接的租户数 |
| 设备索引 | 设备 ID（16 字节）→ [（会话, 类型位图）] | 集线器读写锁；分发持读锁，可见集合变化持写锁 | 设备订阅数每副本 50 万、其中每租户 25 万，按（会话, 请求集合中的设备）计，含不可见的设备（每对约 200 B，合计约 100 MB） |
| 任务与平台告警订阅者 | 两个独立的会话集合 | 同上 | 会话数 |
| 用户索引（每个集线器一份） | 用户 ID → 会话集合，用于连接上限、吊销和站内信分发 | 同上 | 每用户 20 个会话 |
| 吊销记录（每个副本一份） | （种类, 租户 ID, 会话 ID 或用户 ID）→ 取值与到期时间，另按到期时间排成链表 | 独立的读写锁 | 10 万条，约 23 MiB（第 12 节） |
| 授权状态（每个集线器一份） | 已知的权限版本；已观测的部门树版本，可能没有；可见性代次，从 0 起只增不减 | 集线器的锁 | — |
| 会话 | 身份（含当前令牌的 `pv`、`uv`、`iat`、`exp`）与范围快照、要求的最低 `uv`、订阅、请求集合（每台设备的可见性与解析时间）、允许的类型与任务种类、暂停原因、待发的租户级 `DataLoss`、最近一次收到客户端数据的时间、定时器 | 会话自己的互斥锁 | 每副本 1 万 |
| 发送队列 | 环形缓冲，元素为 `Update` 的引用，全部会话共用同一份帧字节与授权字段 | 会话锁；写协程取出 | 每会话 256 帧、256 KiB；与控制队列合计每副本 256 MiB、其中每租户 128 MiB |
| 控制队列 | 对客户端请求的应答（含 `error`） | 会话锁；写协程优先取出 | 每会话 64 帧、256 KiB；每副本与每租户的合计上限同上 |
| 解析队列 | （范围快照）→ 待解析的（会话, 设备集合）；在途请求带发起时的可见性代次 | 集线器的解析协程独占处理 | 随会话数 |
| 通知队列 | 换令牌通知、租户级 `DataLoss` 各一个，按租户轮转 | 全局互斥锁；通知协程取出 | 每会话每类至多一条 |

两个队列的规则：

- 每帧从入队到写出完成都计入会话所属租户与副本的排队字节，两个队列合并统计。
- 控制队列的应答优先发送、从不丢弃，因此以关闭连接限制积压：队列中已有应答，而新应答会超过会话的帧数或字节上限，或租户、副本的排队字节已达上限时，按控制队列写满关闭。队列为空时总能放入一帧。一条列出 500 台不可见设备的 `subscription` 应答约 23 KB，不读取应答的客户端很快会达到上限。
- 主动的通知（`session`、`subscription`、`dataLoss`）不进入控制队列：会话只记下待发标记，控制队列排空后由写协程按当时的状态生成。可见集合变化影响一个会话的全部订阅时，内存中也只有正在写出的一帧。
- 发送队列超过帧数或字节上限时，从最旧的更新开始丢弃，直到放得下新的一条；队列为空时允许单帧超过字节上限，一条大属性报文不会因此永远发不出去。
- 一个租户的排队字节数达到上限时，该租户中已有积压的会话不再增加排队量，更新按溢出处理；全副本达到上限时，对全部租户同样处理。队列为空的会话不受影响。
- 第一次丢弃时记下时间与类型，队列排空后发送一条 `DataLoss(CAUSE_QUEUE_OVERFLOW)`。
- 授权结果变化时按新结果清理积压（第 6.5 节「暂停与积压」），这样删除的更新不计为丢弃。

## 6. 关键流程

### 6.1 WebSocket 连接、认证与订阅

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant H as push service
  participant B as push biz（会话、集线器）
  participant I as iam
  participant N as NATS core
  participant D as device
  C->>H: GET /api/v1/realtime/ws（Upgrade）
  H->>H: 端点检查（第 9.1 节）：每 IP 限速、Origin、升级请求头、容量
  H-->>C: 101，处理函数返回，连接交给会话协程
  C->>B: authenticate（access_token），等待客户端的时间累计至多 5 秒
  B->>B: 验签与 iss、aud、寿命检查，exp 晚于当前时间，tid 非空，核对吊销记录
  B->>B: 租户与用户的连接数上限，会话以「待认证」登记到集线器，再次核对吊销记录
  B->>I: 角色权限（缓存未命中时 ResolveRolePermissions）
  I-->>B: 权限码与权限版本
  opt 本副本上该租户的首个会话
    B->>N: 订阅 rt.tenant.>，等待服务器确认
  end
  opt 登记之后收到权限广播，或 pv 小于集线器已知的版本
    B->>B: 按第 6.5 节重新判定
  end
  B-->>C: session ACTIVE（connection_id、expire_time）
  C->>B: subscribe（类型、设备列表）
  B->>B: 类型授权、订阅与设备数上限
  B->>D: ResolveDeviceTargets（device_ids，范围快照）
  D-->>B: 可见设备
  B->>B: 写入设备索引
  B-->>C: subscription（active_types、denied_types、unavailable_devices）
  C->>C: 经 data-api、device、command 读取一次基线
```

- **先登记，再判定**：令牌验签后，会话立即以「待认证」状态加入集线器，之后才判定权限、等待 NATS 确认。登记之后到达的权限广播与吊销事件同样作用于它，认证期间的变化因此不会漏掉；暂停原因集合为空才能进入 `ACTIVE`。认证失败时撤销登记并释放连接数名额。
- **认证时限**分为两部分，平台故障不会被报告为客户端未认证：
  - 等待客户端：`session.authenticate_timeout`（5 秒）只累计等待客户端提交的时间。收到合法的 `authenticate` 帧时暂停计时，返回可重试的错误后以剩余时间继续，不重新开始。
  - 服务端处理：`session.authenticate_processing_timeout`（8 秒）覆盖一次认证的验签、权限加载与订阅确认，超时返回 `UNAVAILABLE`。
  - 一个未完成认证的连接最多约占用 5 + 2 × 8 = 21 秒。
- **认证失败的处理**：

  | 结果 | 处理 |
  |---|---|
  | `TOKEN_INVALID`、`PERMISSION_DENIED`（令牌没有租户）、`SESSION_REVOKED`、`TENANT_DISABLED`、`QUOTA_EXCEEDED` | 立即关闭 |
  | `TOKEN_EXPIRED`、`TOKEN_REFRESH_REQUIRED` | 返回 `closing = false` 的错误，客户端可在剩余时间内换令牌重试 |
  | `UNAVAILABLE`（依赖不可用或处理超时，带 `retry_after_ms`） | 第一次返回 `closing = false` 的错误，`retry_after_ms` 不超过剩余的等待时间；第二次以 `UNAVAILABLE`、关闭码 1011 关闭 |
  | 等待客户端超时 | 以 `UNAUTHENTICATED` 关闭；上一次提交得到 `UNAVAILABLE` 时以 `UNAVAILABLE` 关闭 |
  | 认证完成之前收到 `authenticate` 以外的帧 | 以 `UNAUTHENTICATED` 关闭 |

- **请求的次序**：读协程只负责解码、校验与投递，不等待权限加载、可见性解析或换令牌，因此 pong 与后续请求始终能被读取。同一连接的请求按接收次序生效：
  - 同一 `subscription_id` 的后一个 `subscribe` 或 `unsubscribe` 取代仍在解析的前一个，被取代的请求应答 `CONFLICT`（`closing = false`）；
  - 同一时刻只处理一个 `authenticate`，处理期间再次提交得到 `CONFLICT`；
  - 会话等待新令牌时收到的 `subscribe` 应答 `TOKEN_REFRESH_REQUIRED`（`closing = false`）。
- `UserTokenVerifier` 允许 30 秒时钟偏差；push 另要求 `exp` 晚于当前时间，否则返回 `TOKEN_EXPIRED`，因为连接的存活不超过 `exp`。`sub`、`sid` 与非空的 `tid` 必须是 UUID，否则返回 `TOKEN_INVALID`，与 apigw 相同：吊销按这三个标识匹配。
- NATS 订阅经服务器确认后才应答 `ACTIVE`（确认由 `pkg/mq` 的 `Flush` 提供，第 16 节），设备写入索引后才应答 `subscription`。客户端在收到 `subscription` 之后读取基线，从写入索引起的更新都会收到。最新值的写入与 `rt` 推送相互独立，写入索引前一瞬间的更新可能尚未进入 data-api 的最新值；这类缺口由该属性的下一次上报或客户端的低频复核（第 9.3 节）补上。
- 替换已有订阅时，旧订阅保持生效，直到新的设备集合解析成功；解析失败则返回错误，旧订阅不变。
- 解析失败时在 10 秒内按退避重试，仍失败返回 `UNAVAILABLE`（带 `retry_after_ms`），该订阅不生效。

### 6.2 打开 SSE 流

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant H as push service
  participant B as push biz
  C->>H: POST /api/v1/realtime/sse（Authorization、StreamRequest）
  H->>H: 端点检查（第 9.1 节）：每 IP 限速、Origin、容量、请求体上限；字段校验
  H->>B: 认证、授权、订阅租户、解析全部订阅（同 6.1）
  alt 任一步失败
    B-->>H: 领域错误
    H-->>C: HTTP 错误体（401 / 403 / 429 / 503 …）
  else 成功
    H-->>C: 200 text/event-stream
    H-->>C: event session（ACTIVE）、每个订阅一个 event subscription
    loop 直到令牌到期、客户端断开或服务退出
      H-->>C: event property / status / command / task，空闲时每 15 秒一行注释心跳
    end
    H-->>C: event error（closing = true）后结束响应
  end
```

- 认证、授权与首次解析在写出响应头之前完成，失败时返回标准 HTTP 错误体，客户端不需要解析半开的流。认证使用同一处理时限（8 秒），超时返回 503；首次解析至多 10 秒。
- 响应带 `X-Accel-Buffering: no`，每个事件写出后立即刷新。`http.write_timeout` 为 0，每次写入单独设置 30 秒写截止时间。
- 令牌的 `pv` 或 `uv` 落后时，SSE 以 `TOKEN_REFRESH_REQUIRED`（`closing = true`）结束，客户端换令牌后重新打开。

### 6.3 更新的分发与慢连接

```mermaid
sequenceDiagram
  autonumber
  participant P as processor / command / pkg/lro
  participant N as NATS core
  participant R as 订阅回调（每租户一个）
  participant X as 设备索引
  participant Q as 会话发送队列
  participant W as 会话写协程
  participant C as 客户端
  P-)N: rt.tenant.type
  N-)R: 消息
  R->>R: 核对 ce-type 与 subject、三处租户，解码 protobuf
  R->>X: 按设备 ID 与类型查订阅者
  alt 没有订阅者
    R->>R: 计数后返回，不编码
  else 有订阅者
    R->>R: 编码一次 ServerFrame
    loop 每个订阅者
      R->>Q: 入队（只保存字节引用）
      opt 队列已满
        Q->>Q: 丢弃最旧的更新，记录开始时间与类型
      end
    end
  end
  W->>Q: 取出（依次为应答、通知、更新）
  W-)C: 写帧（30 秒写超时）
  opt 队列排空且发生过丢弃
    W-)C: data_loss（QUEUE_OVERFLOW）
  end
```

- **连接级保护**：
  - 监听器接受连接时把套接字发送缓冲设为 64 KiB，WebSocket 与 SSE 相同。积压因此留在发送队列，由丢弃最旧与 `DataLoss` 处理，慢连接占用的内核内存也有上限。
  - 单帧写出超过 30 秒，或从第一次丢弃起 30 秒内队列一次也没有排空，按接收过慢关闭连接（`PUSH_CONSUMER_TOO_SLOW`）。暂停推送的时间不计入后者。关闭前尝试发送错误帧与关闭帧；写出仍然受阻时直接断开，客户端看到 1006（第 9.4 节）。
- **租户级保护**：每个租户订阅的待处理上限为 32768 条、32 MiB（MQ-56），单租户 1 万 msg/s 时可吸收约 3 秒停顿。超限时 NATS 客户端丢弃消息并触发 slow consumer 事件，push 对该租户的全部会话发送 `DataLoss(CAUSE_UPSTREAM_INTERRUPTED)`；之后每 10 秒核对一次该订阅的丢弃计数，仍在增长就再发送一次，直到一个周期内没有新的丢弃，因此最后一次丢弃之后一定有通知。通知按第 6.5 节限速发出，推送不因此暂停。
- **服务端发现断开**：WebSocket 每 30 秒发送协议级 ping，连续 90 秒没有收到客户端的任何帧（含 pong）时关闭。慢链路上的客户端要先读完途中缓冲的数据才会应答，pong 可以晚到几十秒（第 12 节），因此不按单个 ping 计时；此时写出受阻，或没有暂停推送而发送队列仍有积压的会话不判为断开，由连接级保护处理。ping 由独立的协程发送，不占用写协程。SSE 依靠心跳写入失败发现断开。
- **客户端发现断开**：浏览器脚本看不到协议级 ping，因此 WebSocket 空闲满 30 秒（没有写出任何帧，含暂停推送期间）时发送一帧 `heartbeat`；SSE 每 15 秒写一行注释。客户端 75 秒内没有收到任何数据时主动重连（第 9.3 节）。
- **顺序**：同一发布方、同一租户的消息按到达顺序入队；不同 processor 副本之间没有全局顺序，客户端按第 9.3 节的规则取新。
- **重复**：发布方重试可能产生相同 `mid` 的重复更新，push 不去重，客户端的取新规则对重复不敏感。

### 6.4 更换访问令牌

```mermaid
sequenceDiagram
  autonumber
  participant C as 客户端
  participant G as apigw / iam
  participant B as push 会话
  Note over C,B: expire_time 前约 2 分钟
  C->>G: 刷新令牌
  G-->>C: 新访问令牌
  C->>B: authenticate（新令牌）
  B->>B: 校验新令牌，比对 sub、tid、sid，一致时再核对吊销记录、判定权限码、生成范围快照
  alt 令牌无效或到期，或 pv、uv 仍落后
    B-->>C: error（closing = false），原会话不变
  else sub、tid、sid 不一致，或会话已吊销、租户已停用
    B-->>C: error（closing = true），关闭
  else 权限通过，快照不变
    B->>B: 替换身份，清理积压，继续推送，后台重新解析可见集合
    B-->>C: session ACTIVE（新的 expire_time）
  else 权限通过，快照变化
    B->>B: 替换身份，暂停推送
    B-->>C: session SUSPENDED（新的 expire_time）
    B->>B: 解析完成，清理积压
    B-->>C: session ACTIVE
  end
  opt 订阅的生效情况有变化
    B-->>C: 每个这样的订阅一条 subscription
  end
```

各种结果的处理：

| 新令牌的校验结果 | 是否采用新令牌 | 应答（带 `client_frame_id`） | 会话 |
|---|---|---|---|
| `TOKEN_INVALID`、`TOKEN_EXPIRED` | 否 | `error`，`closing = false` | 状态、`exp` 与换令牌期限都不变 |
| `sub`、`tid`、`sid` 任一不一致 | 否 | `error` `PUSH_SESSION_MISMATCH`，`closing = true` | 关闭 |
| 身份一致，会话已吊销或租户已停用 | 否 | `error` `SESSION_REVOKED` 或 `TENANT_DISABLED`，`closing = true` | 关闭 |
| 身份一致，`pv` 或 `uv` 仍落后 | 否 | `error` `TOKEN_REFRESH_REQUIRED`，`closing = false` | 状态、`exp` 与换令牌期限都不变 |
| 身份一致，权限判定得到 `UNAVAILABLE` 或超过 8 秒 | 是 | `session` `STATE_SUSPENDED` | 取消换令牌期限，以 `permission_check` 暂停并退避重试；恢复后主动发送 `STATE_ACTIVE` |
| 权限通过，范围快照变化 | 是 | `session` `STATE_SUSPENDED` | 以 `scope_refresh` 暂停，解析完成后主动发送 `STATE_ACTIVE` |
| 权限通过，范围快照不变 | 是 | `session` `STATE_ACTIVE` | 继续推送 |

- 会话状态只取决于当前采用的令牌，被拒绝的新令牌不改变它：原令牌仍是最新时继续推送；原令牌同样落后时，由第 6.5、6.7 节的核对暂停会话并发出带截止时间的 `STATE_REAUTHENTICATION_REQUIRED`。
- 替换身份在会话锁内完成，允许的类型、任务种类与任务可见性一并更新，并清理积压（第 6.5 节）。同一把锁内再核对一次吊销记录，命中时按上表处理、不采用新令牌；并以新令牌的 `pv` 与集线器已知的权限版本比较，仍较小时保留 `permission_check` 并按第 6.5 节核对，换令牌成功不会无条件清除它。
- 会话在 `exp` 到达时关闭（`TOKEN_EXPIRED`）；采用新令牌后按新的 `exp` 重新计时。
- iam 拒绝为已吊销的会话与停用前建立的会话刷新令牌，因此即使吊销广播丢失，吊销与停用最晚也在当前令牌到期时生效（第 6.7 节）。
- 新令牌的 `sid` 不同说明用户重新登录过，客户端应以新令牌建立新连接。

### 6.5 权限变化与可见性刷新

```mermaid
sequenceDiagram
  autonumber
  participant I as iam
  participant N as NATS core
  participant A as 鉴权器（pkg/authz）
  participant B as push 集线器
  participant D as device
  participant C as 客户端
  I-)N: dom.iam.permission.changed（perm_version、org_tree_version）
  N-)A: PermissionHandler 更新鉴权器的租户版本
  N-)B: 随后通知集线器，每条合法广播都通知
  opt perm_version 大于会话令牌的 pv
    B->>B: 会话暂停推送（permission_check）
    B->>A: 重新判定权限码
    alt 鉴权器已有基准，且跳变不超过 1000
      A-->>B: 令牌陈旧，不访问 iam
    else 没有基准，或跳变超过 1000
      A-->>B: 未判为陈旧
      B->>I: 直接读取租户当前的权限版本，每租户一次
      I-->>B: 当前版本
      B->>A: 写入当前版本
    end
    alt 令牌的 pv 落后
      B-->>C: session REAUTHENTICATION_REQUIRED（60 秒期限）
      C->>B: authenticate（新令牌），按第 6.4 节处理
    else 没有落后
      B->>B: 清理积压，恢复推送
    end
  end
  opt org_tree_version 变大，或集线器还没有记录
    B->>B: 可见性代次加 1，「本部门及下级」的会话暂停推送（scope_refresh）
    B->>B: 等待 1～2 秒
    B->>D: 按（租户，范围快照）合并后重新解析
    D-->>B: 可见设备
    B->>B: 代次仍为最新：更新索引，清理积压，恢复推送
    B->>D: 约 10 秒后再解析一次，不暂停推送
  end
```

**权限版本的核对**

- 鉴权器的判定规则与其他服务相同（ADR-0026 约定 7）：已有基准且跳变不超过 `broadcast.max_version_jump`（默认 1000）时，直接采用广播中的版本，`pv` 更小的令牌立即判为陈旧；没有基准或跳变超过上限时，只清该租户的权限缓存。
- 鉴权器没有判为陈旧，而会话的 `pv` 仍小于集线器已知的版本时，集线器直接调用 iam 的 `ResolveRolePermissions` 取得租户当前的权限版本。这次调用不使用鉴权器的缓存，也不并入在途的加载：在途加载可能在版本变化之前已经读取数据，它写回缓存的旧权限不能作为依据。
- 取得的版本写入鉴权器与集线器，以它为准：大于会话的 `pv` 时要求换令牌，否则重新判定权限码并恢复推送。查询期间又收到更大的广播版本时重新查询。
- 鉴权器在加载角色权限时也会得知更大的版本。首次认证或换令牌因此被判为陈旧，而集线器记录的版本不大于该令牌的 `pv` 时，集线器同样查询一次，使本租户其他会话随之处理。
- 查询以会话持有的角色为参数，依次尝试到第一个存在的角色。角色已被删除（`ROLE_NOT_FOUND`）说明权限版本已经递增，全部角色都不存在时按陈旧处理。`padm` 与没有任何角色的会话不参与核对。
- 每个集线器另外每 4～4.5 分钟以同样的方式核对一次，不暂停推送；发现版本变大时按收到广播处理。权限广播静默丢失时，旧权限因此最长再使用 5 分钟，只订阅任务的会话同样受此约束。
- 核对失败时按 1、2、4 … 30 秒退避重试。已因版本变化或广播可能丢失而暂停的会话保持暂停；定时核对失败不影响推送，此时 iam 不可用，会话最晚在令牌到期时关闭。每个租户同一时刻只有一个核对在途，全副本并发不超过 16。

**刷新的触发与时限**

| 触发 | 是否先暂停推送 | 说明 |
|---|---|---|
| 新订阅、替换订阅 | 否（只影响该订阅） | 优先于其他刷新；会话处于 `scope_refresh` 时并入该次重新解析 |
| 部门树版本变大，或集线器还没有部门树版本 | 是 | 只涉及「本部门及下级」的会话；其他范围不受部门树结构影响 |
| 换令牌且范围快照变化 | 是 | 第 6.4 节 |
| 换令牌且范围快照不变 | 否 | 原可见集合在有效期内 |
| 周期刷新 | 否 | 解析结果的有效期为 5 分钟，按设备计算（见下文「解析队列」）。会话中最早解析的一台满 4～4.5 分钟（随机）时刷新会话的全部设备；有任何一台到期仍未成功，就暂停会话的推送 |
| 权限广播可能丢失（NATS 重连或广播 slow consumer） | 是 | 清除部门树版本记录；每个租户核对一次权限版本，并按部门树变化处理 |

**部门树变化**：「本部门及下级」由 device 经自己的缓存展开，device 的每个副本要自己收到同一条广播（或重连）才清除缓存，与 push 收到广播的先后没有保证。

- 收到广播后固定等待 1 秒，再加 0～1 秒抖动才发起解析，使 device 各副本先处理同一条广播。等待期间会话保持暂停，新订阅也并入这次解析。
- 解析成功后，把这些会话的下一次周期刷新提前到约 10 秒后，之后恢复 4～4.5 分钟的周期。device 副本此时仍在重连时，第一次解析可能得到旧结果，10 秒大于 `pkg/mq` 默认的重连间隔加抖动（2.5 秒），由这次刷新纠正。
- 集线器还没有记录部门树版本时（建立后的第一条广播、广播可能丢失之后），按已变化处理，不会漏掉第一次变化。

**解析队列**（每个集线器一个协程）：

- 把待解析的设备按范围快照合并、去重，每次调用至多 1000 台；同一租户在本副本同一时刻只有一个 `ResolveDeviceTargets` 在途（共享契约 §5.15），全副本并发不超过 16。
- 单次调用超时 5 秒；`UNAVAILABLE` 由 `pkg/grpcx` 重试。仍失败或返回 `RATE_LIMITED` 时按 1、2、4 … 30 秒退避（带抖动，优先使用 `retry_after_ms`）。
- 每次调用记录发起的时间与当时的可见性代次。返回时同时满足以下条件，结果才对它覆盖的设备生效，否则丢弃并重新排队：
  - 会话仍持有同一范围快照；
  - 范围为「本部门及下级」时，代次没有变化。其他范围不比较代次。
- 结果生效时写入索引，并把调用的发起时间记为这些设备（含不可见的）的解析时间；一个订阅的设备全部生效后应答该订阅。
- 会话的到期时间是已生效订阅中解析时间最早的一台设备加 5 分钟。新订阅，以及分在多次调用中只成功一部分的刷新，因此都不会推后其他设备的到期时间；失败的部分单独退避重试，其余设备仍按期刷新。
- 部门树变化与范围快照变化使会话原有的解析时间全部作废，重新解析覆盖当时的全部请求集合，包括尚未应答的订阅，不与变化之前已经发出的请求合并；全部设备生效后才消除 `scope_refresh`。

**通知限速**：要求换令牌与租户级 `DataLoss` 会让客户端集中访问 apigw，因此都限速发送：

- 两类通知分别计额，每副本每秒各至多 200 个会话。每一类在有待发通知的租户之间轮转，每次取一个会话，一个租户的大量通知不会推迟其他租户。
- `DataLoss` 只延后通知，不影响推送：NATS 重连或租户订阅恢复后，权限核对完成的会话立即继续推送。每个会话至多有一条待发的租户级 `DataLoss`，重复触发时合并，`start_time` 取最早值，`types` 取并集，待发数因此不超过会话数。
- 要求换令牌（`pv` 或 `uv` 落后）的会话在通知发出之前保持 `permission_check`，发出后转为 `reauthentication`。60 秒期限从发出通知时起算，到期未换则以 `TOKEN_REFRESH_REQUIRED` 关闭。SSE 会话在轮到时直接以 `TOKEN_REFRESH_REQUIRED` 结束。

**暂停与积压**

- 暂停期间，属性、状态、指令与 P2 任务继续按队列上限入队。告警、站内信和新增任务在权限核对、范围刷新、可见性过期或等待换令牌时立即清空待写帧，拒绝继续入队。仅上游断开时仍暂存积压。暂停超过 5 秒才主动向客户端发送 `STATE_SUSPENDED`，对 `authenticate` 的应答不受此限制。
- 允许的类型、允许的任务种类、任务可见性或可见集合改变时，在写入新结果的同一把会话锁内按新结果清理积压：设备类更新检查类型与可见集合，任务更新检查任务种类与第 5.4 节的可见性规则。会话没有暂停时同样执行，例如换令牌后范围快照不变而权限码减少，或周期刷新把设备移出可见集合。暂停原因在清理之后才消除，因此恢复推送时队列中只有当前可见的更新。
- 分发持有集线器读锁直到入队完成，入队在会话锁内按当前授权结果判定，清理之后不会再有按旧结果入队的更新。

### 6.6 副本退出与重连

```mermaid
sequenceDiagram
  autonumber
  participant K as Kubernetes
  participant S as push 副本
  participant C as 客户端
  participant T as 其他副本
  K->>S: SIGTERM
  S->>S: /readyz 不可用，等待 drain_delay（5 秒）
  S->>S: 停止监听，新请求返回 503
  loop 20 秒内均匀关闭
    S-->>C: error UNAVAILABLE（closing，带 retry_after_ms），关闭码 1001
    C->>T: 随机退避后重连、认证、重新订阅
    C->>C: 重新读取基线
  end
  S->>S: 全部会话关闭后，取消 rt 与 iam 广播的订阅，关闭 NATS 与 gRPC 连接
```

关闭窗口内，尚未轮到的会话照常推送。`rt` 与 iam 广播的订阅都保持到最后一个会话关闭，期间发生的吊销、停用与权限变化仍按第 6.5、6.7 节立即作用于这些会话。

`app.shutdown.timeout` 取 40 秒，大于关闭窗口加 `http.shutdown_timeout` 的余量；Kubernetes 的 `terminationGracePeriodSeconds` 取 60 秒，compose 的 `stop_grace_period` 取 50 秒。滚动更新使用 `maxUnavailable: 0`、`maxSurge: 1`。

### 6.7 会话吊销、租户停用与用户授权变化

每个副本直接订阅 iam 的两类事件，按 ADR-0045 撤销已授予的推送授权。

```mermaid
sequenceDiagram
  autonumber
  participant I as iam
  participant N as NATS core
  participant H as push 每个副本的吊销处理器
  participant R as 吊销记录
  participant S as 会话
  participant C as 客户端
  I-)N: dom.iam.token.revoked、dom.iam.tenant.disabled（经 outbox）
  N-)H: 每个副本各收到一份
  H->>R: 写入或合并记录
  H->>S: 取出匹配的会话，在会话锁内按当前令牌判定
  alt 会话已吊销，或租户已停用
    S->>S: 清空发送队列
    S-->>C: error SESSION_REVOKED 或 TENANT_DISABLED（closing = true），关闭
  else uv 低于下限
    S->>S: 暂停推送（permission_check）
    S-->>C: session REAUTHENTICATION_REQUIRED（60 秒期限）
    C->>S: authenticate（新令牌），按第 6.4 节处理
  else 当前令牌不受影响
    S->>S: 不变
  end
```

| 事件 | 查找会话 | 命中条件 | 会话的处理 | 吊销记录 |
|---|---|---|---|---|
| `token.revoked`，`refresh_allowed = false` | 用户索引中 `user_id` 的会话 | 令牌 `sid` 在 `session_ids` 中 | 以 `SESSION_REVOKED` 关闭 | （租户, 会话） |
| `token.revoked`，`refresh_allowed = true` | 同上 | 令牌 `uv` 小于 `min_user_version` | 立即暂停，按第 6.5 节的限速要求换令牌；SSE 以 `TOKEN_REFRESH_REQUIRED` 结束 | （租户, 用户）→ `min_user_version` 的最大值 |
| `tenant.disabled` | 该租户集线器的全部会话 | 令牌 `iat` 早于 `change_time` 加 5 秒 | 以 `TENANT_DISABLED` 关闭 | 租户 → `change_time` 的最大值 |

- **核对**：认证与换令牌以同样的条件核对记录，同时命中时依次取会话吊销、租户停用、`uv`，与 apigw 的次序相同。
- **并发**：事件先写入记录，再查找会话；认证先登记会话，再核对记录（第 6.1 节）；换令牌的采用与核对在同一把会话锁内（第 6.4 节）。无论怎样交错，至少有一方能看到另一方，认证期间到达的事件不会漏掉。
- **`uv` 落后**：事件给出的下限就是依据，不再查询 iam。下限同时记在会话上，第 6.5 节的权限版本核对通过时也不解除暂停，只有采用 `uv` 不低于下限的新令牌才解除。会话仍待认证时，这次认证得到 `TOKEN_REFRESH_REQUIRED`（第 6.1 节）。
- **关闭**：从判定命中起不再写出更新；正在写出的一帧 2 秒内没有写完时直接断开。关闭不限速：客户端得到这两种原因后不再刷新与重连（第 9.3 节），不会集中访问 apigw。
- **记录的保留**：每条记录从收到事件起保留 20 分钟，重复的事件重新计时。总数达到上限时淘汰最早到期的一条并计数。广播重置（NATS 重连、slow consumer）时保留全部记录。
- **事件校验**：事件须带 `occur_time`，并按种类校验，不满足的计为 `invalid`：
  - `token.revoked`：`user_id` 是 UUID；`refresh_allowed = false` 时 `session_ids` 非空且都是 UUID，`refresh_allowed = true` 时 `min_user_version` 为正数。另一个字段在该种类中没有意义，不检查。与 apigw 的规则相同；
  - `tenant.disabled`：`disabled` 为 true，且有 `change_time`。
- **过期的事件**：发生时间早于 20 分钟前的事件计为 `ignored`。受影响的令牌都已到期，从 DLQ 重放的旧事件因此不会占用记录。
- **丢失的兜底**：NATS 断开或 slow consumer 期间错过的事件、副本启动之前的吊销，以及被淘汰的记录，都以令牌到期为准（最长 15 分钟）。前一项由 `iot_iamclient_broadcast_resets_total` 反映，与淘汰计数一起告警（第 15.3 节）。

## 7. 状态机

### 7.1 会话

```mermaid
stateDiagram-v2
  state "待认证" as Pending
  state "推送中" as Active
  state "暂停，等待平台恢复" as Suspended
  state "暂停，等待新令牌" as Reauth
  state "关闭中" as Closing
  [*] --> Pending : 连接建立
  Pending --> Active : 认证成功、租户订阅已确认且没有暂停原因
  Pending --> Closing : 认证失败（第 6.1 节），或共同的关闭原因
  Active --> Suspended : 权限或可见性待确认、上游中断
  Suspended --> Active : 全部暂停原因消除
  Suspended --> Reauth : 令牌的 pv 或 uv 已落后，通知已发出
  Reauth --> Suspended : 采用新令牌，权限或可见集合待确认
  Reauth --> Active : 采用新令牌，权限通过且范围快照不变
  Reauth --> Closing : 60 秒内未换令牌，或共同的关闭原因
  Active --> Closing : 客户端过慢，或共同的关闭原因
  Suspended --> Closing : 共同的关闭原因
  Closing --> [*] : 发送错误帧并释放资源
```

共同的关闭原因：令牌到期、登录会话已吊销、租户已停用、新令牌属于其他会话、控制队列写满、对端断开、服务退出。

暂停以「原因集合」记录，集合为空才推送：

| 暂停原因 | 进入 | 消除 |
|---|---|---|
| `permission_check` | 集线器已知的权限版本大于令牌的 `pv`；令牌的 `uv` 低于下限；权限广播可能丢失；换令牌时权限判定得到 `UNAVAILABLE` | `uv` 不低于下限且重新判定通过；或判为陈旧且换令牌通知已发出，转为 `reauthentication` |
| `scope_refresh` | 部门树变化，或换令牌后范围快照变化 | 该会话的全部设备以当前可见性代次重新解析完成 |
| `visibility_expired` | 已生效订阅中有设备的解析时间超过 5 分钟 | 这些设备全部在 5 分钟内重新解析过 |
| `upstream_down` | NATS 断开超过 10 秒 | 重连；`DataLoss(CAUSE_UPSTREAM_INTERRUPTED)` 另行限速发送，不影响恢复 |
| `reauthentication` | 判定令牌的 `pv` 或 `uv` 已落后，且换令牌通知已发出 | 采用同一会话的新令牌 |

判定令牌是否落后的规则见第 6.5 节「权限版本的核对」（`pv`）与第 6.7 节（`uv`）。SSE 没有「暂停，等待新令牌」状态：判为陈旧后直接关闭。

### 7.2 租户订阅

```mermaid
stateDiagram-v2
  state "无订阅" as None
  state "订阅中" as Subscribing
  state "已订阅" as Subscribed
  state "等待退订" as Lingering
  [*] --> None
  None --> Subscribing : 首个会话的令牌校验通过
  Subscribing --> Subscribed : 服务器确认订阅
  Subscribing --> None : 5 秒内未确认，等待的会话得到 UNAVAILABLE
  Subscribed --> Lingering : 最后一个会话关闭
  Lingering --> Subscribed : 30 秒内有新会话
  Lingering --> None : 满 30 秒，取消订阅
```

确认上限 5 秒小于一次认证的处理时限 8 秒，未确认时取消该订阅，客户端得到 `UNAVAILABLE` 而不是认证超时。延迟 30 秒退订使单用户租户刷新页面时不必反复建立订阅；集线器及其授权状态随订阅一起保留到退订。NATS 重连后由客户端库恢复订阅，状态保持「已订阅」。

## 8. 数据模型

- **PostgreSQL、TDengine、S3**：不涉及，push 没有持久数据。
- **Valkey**：不涉及，push 没有 Valkey 账号（共享契约 §11.2）；限额与限速都在进程内按副本计算。
- **进程内结构**：见第 5.5 节。进程退出即丢弃，客户端重连后重建。

## 9. API

### 9.1 端点

契约：`api/proto/iot/push/v1/realtime.proto`（帧）与 `errors.proto`（错误原因）。两个端点不是 gRPC 方法，不进入聚合 OpenAPI。

| 端点 | 协议 | 认证 | 调用方 | 说明 |
|---|---|---|---|---|
| `GET /api/v1/realtime/ws` | WebSocket（RFC 6455，HTTP/1.1 升级） | 首帧 `authenticate` | USER 主体 | 每个文本帧一个 JSON 对象；二进制帧以 1003 关闭；不启用压缩扩展 |
| `POST /api/v1/realtime/sse` | SSE（`text/event-stream`） | `Authorization: Bearer <access_token>` | USER 主体 | 请求体 `StreamRequest`；`event` 为 `ServerFrame` 中 `frame` 的 JSON 字段名（如 `property`、`dataLoss`）；不使用 `id` 与 `Last-Event-ID` |

- 端点没有自己的权限码：能否接收某类更新由第 5.3 节的读权限码决定，没有任何读权限的用户可以连接但收不到更新。
- JSON 为 protojson 映射，取默认值的字段省略；服务端忽略客户端帧中的未知字段（API 规范第 11 节），客户端忽略不认识的 `frame` 类型，双方都能兼容新增。
- 未知的枚举名称与未知字段一样在解码时被忽略。请求过、但既不在 `active_types` 也不在 `denied_types` 中的类型，表示服务端不支持；去掉它们之后订阅不再合法（没有类型，或只剩任务却带有设备）时返回 `INVALID_ARGUMENT`。
- 携带 `X-Tenant-Id` 头的请求返回 `TENANT_MISMATCH`，避免代管多个租户的管理员误以为订阅了目标租户。
- `Origin` 存在时必须在 `http_edge.cors.allowed_origins` 中或与请求主机相同，否则返回 403；没有 `Origin` 的非浏览器客户端放行。

**请求处理链**（外层在前）

| 顺序 | 组件 | 作用 |
|---|---|---|
| 1 | `httpx.RequestID` | 校验或生成请求 ID |
| 2 | `httpx.Tracing`，传播器只用 `propagation.TraceContext{}` | 续接 `traceparent`，不续接客户端的 `baggage`（信任边界，与 apigw 相同）；SSE 端点除外（第 15.2 节） |
| 3 | `httpx.Metrics(reg, "realtime")`、`httpx.AccessLog(app.AccessLogger(), slog.LevelInfo)` | 指标与完整访问日志 |
| 4 | `httpx.Recover`、`httpx.SecurityHeaders`、`httpx.CORS` | — |
| 5 | `httpx.ClientIP` | 还原客户端 IP（SEC-67） |
| 6 | `http.ServeMux` | 两个端点以 `httpx.ServeMuxRoute` 包装；同一路径的其他方法返回 `METHOD_NOT_ALLOWED`，其余路径返回 `ROUTE_NOT_FOUND` |
| 7 | 端点检查（`service/edge.go`） | 依次为每 IP 限速、`X-Tenant-Id`、`Origin`、升级请求头（WebSocket）、副本容量与未认证连接数、`httpx.BodyLimit`（SSE）。拒绝时计入 `iot_push_handshakes_total` |

第 4～7 步的错误都经 `httpx.ErrorWriter` 输出标准错误体。`websocket.Accept` 失败时自行写出纯文本，因此升级请求头（`Connection`、`Upgrade`、`Sec-WebSocket-Version`、`Sec-WebSocket-Key`）与 `Origin` 在调用它之前已检查完毕，它自带的来源检查关闭。

### 9.2 帧

`types` 最多包含 7 个不同类型。只要请求了属性、状态、指令或设备告警，`devices` 就必须非空。纯任务、站内信或平台告警订阅必须省略设备。每连接合计最多 500 台设备，每次 SSE 请求最多 20 个订阅。

| 方向 | 帧 | 用途 |
|---|---|---|
| 客户端 → 服务端 | `authenticate` | 首次认证与更换令牌 |
| 客户端 → 服务端 | `subscribe` | 新建或替换订阅 |
| 客户端 → 服务端 | `unsubscribe` | 取消订阅，幂等 |
| 服务端 → 客户端 | `session` | 会话状态、到期时间、换令牌期限 |
| 服务端 → 客户端 | `subscription` | 生效类型、无权限的类型、不推送的设备；变化时重发 |
| 服务端 → 客户端 | `property`、`status`、`command`、`task` | 更新 |
| 服务端 → 客户端 | `alarm`、`inbox` | 设备告警与平台告警共用字段 11，站内信使用字段 12，SSE 使用同名事件 |
| 服务端 → 客户端 | `dataLoss` | 更新可能丢失，应重新读取 |
| 服务端 → 客户端 | `error` | 请求失败，或关闭连接的原因（`closing = true`）；`code` 与 HTTP 错误体的 `code` 含义相同，每个错误帧都带 `connectionId` 供排障 |
| 服务端 → 客户端 | `heartbeat` | WebSocket 空闲满 30 秒时发送；SSE 以注释行代替 |

示例：

```json
{"id":"1","authenticate":{"accessToken":"eyJhbGciOiJFZERTQSIs…"}}
{"clientFrameId":"1","session":{"state":"STATE_ACTIVE","connectionId":"0193f1c2-7b5e-7c3a-9f10-2b6d8e4a1c55","expireTime":"2026-12-22T08:15:00Z"}}
{"id":"2","subscribe":{"subscriptionId":"detail","types":["UPDATE_TYPE_PROPERTY","UPDATE_TYPE_STATUS"],"devices":["devices/0190f3c2-7a4b-7c3d-8e5f-0123456789ab"]}}
{"clientFrameId":"2","subscription":{"subscriptionId":"detail","activeTypes":["UPDATE_TYPE_PROPERTY","UPDATE_TYPE_STATUS"]}}
{"property":{"device":"devices/0190f3c2-7a4b-7c3d-8e5f-0123456789ab","mid":"0193f1c2-8c11-7d02-b1aa-3f5e6d7c8b90","samples":[{"propertyId":"temperature","value":{"doubleValue":21.5},"ts":"1797926462345"}]}}
```

### 9.3 客户端约定

| 场景 | 客户端行为 |
|---|---|
| 首次加载 | 先订阅，收到 `subscription` 后读取一次基线（属性经 data-api 最新值、状态经设备资源的 `connectivity`、指令与任务经各自的读取接口），再与之后的更新合并 |
| 收到 `subscription` | 核对请求的每个类型都在 `activeTypes` 或 `deniedTypes` 中；两者都没有的类型是服务端不支持的，按没有推送处理 |
| 授权或设备范围变化、暂停后恢复 | 按当前可见集合重新读取告警、站内信与新增任务的基线。授权失效时丢弃的提示不重放，也不逐条提示变更，避免泄露原有范围内的活动 |
| 合并 | 推送之间、推送与基线之间使用下面的同一规则，不按到达次序判断新旧 |
| 换令牌 | 在 `expireTime` 前约 2 分钟，或收到 `STATE_REAUTHENTICATION_REQUIRED` 时立即取得新令牌并提交。得到 `closing = false` 的错误时原会话不变，可以取得新令牌后再次提交 |
| 取得新令牌 | 同一登录会话的全部连接（含多个标签页与 SSE）共用一份令牌，刷新合并为一次：共用的令牌比本连接已提交的签发更晚时，直接提交，不调用刷新接口；否则由一个连接刷新，其他连接等待并使用其结果。刚取得的令牌仍得到 `TOKEN_REFRESH_REQUIRED` 时才再次刷新，按「断线」的间隔退避 |
| 得到 `SESSION_REVOKED` 或 `TENANT_DISABLED` | 不再重连，也不刷新令牌；同一登录会话的全部连接一起停止，回到登录页 |
| `dataLoss` | 随机延迟 0～5 秒后重新读取受影响类型 |
| 断线 | 从 1 秒起指数退避、上限 30 秒、带随机抖动，连接保持 60 秒以上才重新从 1 秒开始；错误带 `retry_after_ms` 时不早于该时间。重连后重新认证、订阅并读取基线 |
| 没有数据 | 75 秒内没有收到任何数据（帧、SSE 事件或注释行）时主动关闭，按「断线」重连 |
| 订阅得到 `UNAVAILABLE` | 不早于 `retry_after_ms` 重试；连续 3 次时按「断线」重连，由其他副本承接 |
| 请求没有应答 | 提交后 20 秒没有应答、期间也没有收到其他数据，或 90 秒没有应答时，按「断线」重连。20 秒大于订阅解析（10 秒）与认证处理（8 秒）的时限；仍在收到数据时，应答可能排在途中缓冲的数据之后 |
| 不认识的 `reason` | 按 `code` 判断能否重试（错误码规范第 3 节） |
| 长时间停留的页面 | 每 5 分钟复核一次基线，覆盖没有通知的个别丢失 |

各连接不能各自刷新：iam 对每个登录会话的刷新限流为 10 次/分钟，refresh token 每次刷新都会轮换，旧的一代超过 5 秒宽限后再次使用会吊销整个登录会话（iam 设计 §6.2）。

合并规则：

| 更新 | 基线字段 | 取新规则 |
|---|---|---|
| 属性 | 属性最新值的 `ts` | 按（设备, 属性）取 `ts` 较大者，相等时以后到的为准；`simulated` 的更新不写入最新值 |
| 状态 | 设备资源的 `connectivity.epoch`、`connectivity.state` | `epoch` 较大者；相同时按 ONLINE < SLEEPING < OFFLINE 取后者。不比较 `changeTime`：会话被其他节点接管时，旧会话的离线时间可能晚于新会话的上线时间 |
| 指令 | 指令资源的 `revision` | `revision` 较大者。状态不变时也会有更新，例如超时之后补记迟到的应答 |
| 任务 | 任务资源的 `state`、`progressPercent` | QUEUED < RUNNING < 终态，取后者，终态不再改变；同为 RUNNING 时取 `progressPercent` 较大者。两条推送之间按 `updateTime` 保留较新的一条 |
| 告警 | 告警的 `displayRevision` | 按 `alarm` 保留推送中 `revision` 较大的一条，详情与处置前重新读取告警 |
| 站内信 | 本人消息的 `revision` | 按 `inboxMessage` 取较大修订，删除后也保留已知修订，避免乱序提示恢复已删除项 |

`ts`、`epoch` 与 `revision` 是 int64，在 JSON 中为字符串，先转为整数再比较。`Command.revision` 见 [command 设计](command.md) §9.1，`DeviceConnectivity.epoch` 由 device 随 P2 增加（第 19 节）。

### 9.4 关闭码

| 关闭码 | 含义 | 客户端动作 |
|---|---|---|
| 1000 | 客户端主动关闭 | — |
| 1001 | 服务退出或副本容量调整 | 退避后重连 |
| 1006（客户端本地产生） | 没有收到关闭帧：网络断开、心跳超时，或写出受阻时的关闭（接收过慢、会话吊销、租户停用） | 退避后重连；此前收到过 `CAUSE_QUEUE_OVERFLOW` 时同 4408 |
| 1003、1007、1009 | 二进制帧、非 UTF-8 或非 JSON、帧超过 64 KiB | 修正客户端 |
| 1011 | 服务内部错误，或首次认证时依赖不可用 | 退避后重连，不需要刷新令牌 |
| 4401 | 未按时认证、令牌无效或到期、要求换令牌未完成 | 取得新令牌后重连（第 9.3 节）；刷新失败则重新登录 |
| 4401，`reason` 为 `SESSION_REVOKED` | 登录会话已吊销：注销、强制下线、改密、禁用或删除用户等 | 回到登录页（第 9.3 节） |
| 4403 | 没有租户上下文，或新令牌属于其他会话 | 以当前令牌重新建立连接 |
| 4403，`reason` 为 `TENANT_DISABLED` | 租户已停用 | 回到登录页（第 9.3 节） |
| 4408 | 客户端接收过慢 | 减少订阅，退避后重连 |
| 4429 | 连接数超过上限，或控制队列写满（没有读取应答，第 5.5 节） | 关闭多余页面，退避后重连 |

关闭帧的 `reason` 为 errorx reason。关闭前先发送 `closing = true` 的 `error` 帧，便于浏览器端取得完整信息。

### 9.5 错误

| reason | 类别 | HTTP 状态 | 场景 |
|---|---|---|---|
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | 400 | 帧或请求体不合法（metadata `field.*`）；缺少升级请求头或取值不合法 |
| `ROUTE_NOT_FOUND` | `NOT_FOUND` | 404 | `/api/v1/realtime/` 下没有的路径 |
| `METHOD_NOT_ALLOWED` | `UNIMPLEMENTED` | 405 | 以其他方法访问两个端点 |
| `REQUEST_BODY_TOO_LARGE` | `INVALID_ARGUMENT` | 413 | SSE 请求体超过 64 KiB |
| `UNAUTHENTICATED` | `UNAUTHENTICATED` | 401 | 未按时认证，或认证前发送其他帧 |
| `TOKEN_INVALID`、`TOKEN_EXPIRED`、`TOKEN_REFRESH_REQUIRED` | `UNAUTHENTICATED` | 401 | 令牌校验失败、到期、`pv` 或 `uv` 落后（`iot.authn.v1`） |
| `SESSION_REVOKED` | `UNAUTHENTICATED` | 401 | 令牌所属的登录会话已吊销（`iot.authn.v1`） |
| `TENANT_DISABLED` | `FAILED_PRECONDITION` | 400 | 租户已停用，令牌签发于停用之前（`iot.iam.v1`） |
| `PERMISSION_DENIED` | `PERMISSION_DENIED` | 403 | `Origin` 不在允许列表；令牌没有租户 |
| `TENANT_MISMATCH` | `PERMISSION_DENIED` | 403 | 携带 `X-Tenant-Id` |
| `CONFLICT` | `ABORTED` | 409 | 请求被同一连接的后一个请求取代，或前一个 `authenticate` 尚未应答（第 6.1 节） |
| `PUSH_SESSION_MISMATCH` | `FAILED_PRECONDITION` | 400 | 换令牌时用户、租户或登录会话不同（metadata `claim`） |
| `PUSH_CONSUMER_TOO_SLOW` | `RESOURCE_EXHAUSTED` | 429 | 客户端接收过慢，连接关闭（metadata `retry_after_ms`） |
| `QUOTA_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 连接数、订阅数或设备数超过上限，或控制队列写满（metadata `quota`、`limit`） |
| `RATE_LIMITED` | `RESOURCE_EXHAUSTED` | 429 | 每 IP 建立连接过快，或连接内请求过快（metadata `retry_after_ms`） |
| `UNAVAILABLE` | `UNAVAILABLE` | 503 | iam、device、NATS 不可用，认证处理超时，副本的连接数或设备订阅数已满，或正在退出 |
| `INTERNAL` | `INTERNAL` | 500 | 服务内部错误，连接关闭 |

「HTTP 状态」同时是 `StreamError.code` 的取值。只有 WebSocket 握手失败与 SSE 打开失败以该状态返回标准 HTTP 错误体，之后的错误都在 `error` 帧中返回。

`message` 按握手请求的 `Accept-Language` 从 `errorx.Catalog` 取中文或英文；装配时为上表的全部 reason 注册英文模板，令牌类由 `authn.RegisterMessages` 提供（ERR-41、ERR-42）。内部错误只返回通用文案。

### 9.6 调用的内部接口

| 被调方 | 方法 | 权限码 | 超时 / 重试 | 用途 |
|---|---|---|---|---|
| iam（HTTP） | `/.well-known/jwks.json` | — | 5 s | `authn.RemoteJWKS`，参数同 apigw |
| iam | `ResolveRolePermissions` | `iam:rolePermission:resolve` | 1 s / `UNAVAILABLE` 重试 | `pkg/authz` 加载角色权限；集线器核对租户的权限版本（第 6.5 节，不经缓存） |
| device | `ResolveDeviceTargets` | `device:deviceTarget:resolve` | 5 s / `UNAVAILABLE` 重试 | 设备可见性 |

调用以 push 的服务身份发出（`authn.ServiceTokenSource`，发往 iam 的受众为 `iot-internal-iam`，发往 device 为 `iot-internal`），不携带用户令牌。

### 9.7 兼容性

`iot.push.v1` 为新增包，没有破坏性变更。P3 新增告警与站内信时，在 `UpdateType` 与 `ServerFrame.frame` 兼容新增；旧客户端不会订阅新类型，也会忽略未知帧。push 的全部副本升级之后，控制台才启用新类型，并为它单独建立订阅：WebSocket 连接到旧副本时，只有这个订阅得到 `INVALID_ARGUMENT`，其他类型不受影响。

## 10. 事件

**生产**：无。

**消费**（全部为 core 订阅，无队列组，每个副本各收一份，不建 durable）：

| Subject | 消息体 | 待处理上限 | 丢失时的处理 |
|---|---|---|---|
| `rt.{tenant}.>`（逐租户订阅，由 `mq.RealtimeFilter` 生成） | `DeviceEvent`、`TaskUpdate`、`AlarmUpdate`、`InboxUpdate` | 每个租户订阅 32768 条 / 32 MiB | 向该租户的会话发送 `DataLoss(CAUSE_UPSTREAM_INTERRUPTED)` |
| `dom.iam.permission.changed` | `DomainEvent` + `PermissionChangedPayload` | `pkg/mq` 默认 | NATS 重连或 slow consumer 时对全部会话重新核对权限版本与可见集合（第 6.5 节） |
| `dom.iam.token.revoked` | `DomainEvent` + `TokenRevokedPayload` | 同上 | 保留已有的吊销记录，以令牌到期为准（第 6.7 节） |
| `dom.iam.tenant.disabled` | `DomainEvent` + `TenantStateChangedPayload` | 同上 | 同上 |

- 三种 iam 广播由同一个 `iamclient.NewBroadcast` 订阅，每个 subject 一个处理器；订阅在 5 秒内没有得到服务器确认时进程退出并由平台重启。它随集线器运行，不单独注册为 `app.Component`，退出时晚于全部会话取消（第 16 节「协程归属」）。
- 权限广播的处理器先委托 `iamclient.PermissionHandler`（`expander` 为 nil）更新鉴权器；委托返回 nil 或 `broadcast.ErrIgnored` 时，用 `broadcast.DecodeDomainEvent` 取出载荷，把 `perm_version` 与 `org_tree_version` 交给集线器。没有 `expander` 时，只有部门树变化的广播总是返回 `ErrIgnored`，因此是否通知集线器不取决于该返回值。`Reset` 同样先委托，再通知集线器「广播可能丢失」。
- 版本的判定规则见第 6.5 节。跳变超过 1000 的版本不会使令牌陈旧；1000 以内的版本直接生效，与其他使用 `pkg/authz` 的服务相同（ADR-0026 约定 7，`dom.iam.permission.changed` 只有 iam 能发布）。
- 吊销与停用的处理器校验并解码载荷后交给集线器（第 6.7 节），不按 `aggregate_version` 丢弃；`Reset` 不做任何事。
- **顺序与时间语义**：对 `rt` 更新，push 不判断新旧，状态带 `epoch`、指令带 `revision` 交给客户端合并（第 9.3 节）；补传与模拟数据带标记推送。

## 11. 配置

`services/push/conf.Config`（内嵌 `app.Config`；环境变量前缀 `IOT_PUSH_`，层级用 `__`；密钥经 `*_FILE` 注入）：

| 键 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `app` | `app.Config` | `name=push`；`shutdown.drain_delay` 5s、`shutdown.timeout` 40s | 校验 `shutdown.timeout ≥ session.drain_window + 10s` |
| `http` | `httpx.ServerConfig` | `:8080`；`write_timeout` 0、`shutdown_timeout` 30s、`max_header_bytes` 32 KiB | `write_timeout` 必须为 0，写截止时间由会话控制 |
| `http_edge.trusted_proxies` | []string | 空 | 可信代理 CIDR（SEC-67）；生产不得含前缀长度 0 |
| `http_edge.cors` | `httpx.CORSConfig` | 空 | 同时作为 WebSocket 的 `Origin` 允许列表；生产不得含 `*`，`allow_credentials` 必须为 false |
| `jwks` | `authn.RemoteJWKSConfig` | pkg 默认 | iam 的 JWKS 地址 |
| `user_token` | `authn.UserTokenConfig` | `starling`、`iot-api`、15m、30s | 必须与 iam 的签发配置一致 |
| `iam`、`device` | `grpcx.ClientConfig` | 1s、5s | 内部 gRPC 客户端 |
| `service_token` | 签发配置 | 本地 `active: pushdev1` | 服务身份私钥，用于调用 iam 与 device；push 没有内部接口，不配置 `principal_token` |
| `nats` | `mq.Config` | `user=push` | 独立 NATS 用户 |
| `broadcast.max_version_jump` | int | 1000 | iam 权限广播单次版本跳变上限，≥ 1（ADR-0026 约定 7） |
| `revocation.retention` | duration | 20m | 吊销记录的保留时长（ADR-0045），不得小于 `user_token.ttl` 与 `user_token.leeway` 之和 |
| `revocation.max_records` | int | 100000 | 每副本的吊销记录上限，依据见第 12 节 |
| `limits.connections` | int | 10000 | 每副本连接数，1～50000；超过返回 503 |
| `limits.unauthenticated` | int | 1000 | 每副本未完成认证的连接数 |
| `limits.connections_per_tenant` | int | 5000 | 每副本每租户，不得超过 `limits.connections` |
| `limits.connections_per_user` | int | 20 | 每副本每用户 |
| `limits.handshakes_per_ip` | 速率 | 50/s，突发 200 | 进程内令牌桶；数值容纳同一出口 IP 的多用户同时重连 |
| `limits.device_subscriptions` | int | 500000 | 每副本（会话, 设备）对总数，按请求集合计，含不可见的设备；达到后新订阅返回 `UNAVAILABLE`，`/readyz` 不可用 |
| `limits.device_subscriptions_per_tenant` | int | 250000 | 每副本每租户，计数方式同上，不得超过 `limits.device_subscriptions`；超过时返回 `QUOTA_EXCEEDED` |
| `limits.subscriptions_per_connection` | int | 50 | |
| `limits.devices_per_connection` | int | 500 | 去重后的设备数 |
| `limits.frame_bytes` | int | 65536 | 客户端帧与 SSE 请求体上限 |
| `limits.requests_per_connection` | 速率 | 10/s，突发 20 | 连接内请求；超过返回 `RATE_LIMITED`，不关闭 |
| `session.authenticate_timeout` | duration | 5s | 首次认证中等待客户端提交令牌的累计时间 |
| `session.authenticate_processing_timeout` | duration | 8s | 一次认证或换令牌的服务端处理时限，必须大于订阅确认上限 5 秒 |
| `session.reauthenticate_timeout` | duration | 60s | 从发出通知时起算 |
| `session.ping_interval` / `session.receive_timeout` | duration | 30s / 90s | 服务端发现断开：发送 ping 的间隔，与多久没有收到客户端数据判为断开。间隔须小于 Ingress 的空闲超时，后者不得小于间隔的 3 倍 |
| `session.ws_heartbeat` | duration | 30s | WebSocket 空闲多久发送 `heartbeat` 帧；客户端以 75 秒判定断开，不得超过 30s |
| `session.sse_heartbeat` | duration | 15s | |
| `session.send_buffer` | int | 65536 | 每个连接的套接字发送缓冲（字节），内核按两倍计账 |
| `session.write_timeout` | duration | 30s | 单帧，依据见第 12 节 |
| `session.slow_close_after` | duration | 30s | 从第一次丢弃起未排空的时长 |
| `session.suspend_notice_after` | duration | 5s | 暂停多久后通知客户端，须大于 `visibility.org_tree_delay` 与 `visibility.org_tree_jitter` 之和 |
| `session.drain_window` | duration | 20s | 退出时关闭连接的时间窗 |
| `queue.frames` / `queue.bytes` | int | 256 / 262144 | 每会话的发送队列；控制队列的字节上限取同一个 `queue.bytes`，帧数固定为 64 |
| `queue.total_bytes` / `queue.tenant_bytes` | int | 268435456 / 134217728 | 每副本 / 每副本每租户，两个队列合计，后者不得超过前者 |
| `visibility.ttl` | duration | 5m | 每台设备解析结果的有效期，不得超过 5m |
| `visibility.refresh_after` | duration | 4m，另加 0～30s 抖动 | 周期刷新与权限版本定时核对的间隔，必须小于 `visibility.ttl` |
| `visibility.max_concurrency` | int | 16 | 每副本 `ResolveDeviceTargets` 的并发，权限版本核对另计同样的上限；每租户固定为 1 |
| `visibility.org_tree_delay` / `visibility.org_tree_jitter` | duration | 1s / 1s | 部门树变化后重新解析之前的固定等待与随机抖动 |
| `visibility.org_tree_recheck_after` | duration | 10s | 部门树变化后再次解析的间隔 |
| `realtime.pending_messages` / `realtime.pending_bytes` | int | 32768 / 33554432 | 每个租户订阅 |
| `realtime.unsubscribe_delay` | duration | 30s | |
| `realtime.down_after` | duration | 10s | NATS 断开多久后暂停会话 |
| `notice.per_second` | int | 200 | 每副本的通知速率，换令牌与租户级 `DataLoss` 分别计额，在租户之间轮转 |

生产校验沿用 `pkg/conf` 的密钥检查，另要求 `http_edge.cors.allowed_origins` 非空。限额都是单副本取值：全局上限等于单副本取值乘以副本数，副本数变化时需要重新核对。

## 12. 容量评估

以 2026-12-22 的原型测量为依据：Go 1.27.5、coder/websocket v1.8.15，本机 Ryzen 7 9800X3D，明文回环，不含追踪、指标与授权逻辑；1 万个 WebSocket 连接各订阅 10 万台设备中的 20 台，属性报文含 10 个属性（protobuf 576 B）。“压测实测”列待推送专项完成后回填，见 [0243](../0243-p2-merge-open-verification.md) B1、C2。

| 维度 | 估算值 | 依据 | 压测实测 |
|---|---|---|---|
| 单连接内存 | 约 22 KB（空闲，读、写两个协程）；加上心跳协程与会话状态按 40 KB 规划 | 原型 1 万连接 RSS 222 MiB；每个新增协程的栈从 2 KB 起 | P2 压测回填 |
| 1 万 msg/s、2 万帧/秒扇出 | 约 1.1 核、RSS 约 390 MiB | 原型稳态；扇出 = 连接数 × 20 台 × 0.1 msg/s | 同上 |
| 单租户分发上限 | 约 4 万 msg/s（单个回调协程） | 原型加压至约 8 万帧/秒、4 核时饱和；每条解码约 3 µs、编码约 14 µs | 同上 |
| NATS 入流量 | 约 9700 条/秒、9.5 MiB/s（每副本） | 共享契约 §13.2：每个副本收到有活动连接的租户的全部消息 | — |
| 客户端出流量 | 约 20 MiB/s | 2 万帧/秒 × 约 1 KB JSON | — |
| 可见性刷新 | 通常 < 5 次/秒；最坏约 40 次/秒 | 1 万会话在 4～4.5 分钟内各刷新一次；按范围快照合并后每次至多 1000 台设备。每个用户的快照都不同时无法合并 | — |
| 角色权限加载与版本核对 | 每千个活动租户约 4 次/秒 | `pkg/authz` 按（租户, 角色, 权限版本）缓存 5 分钟；版本核对每租户每 4～4.5 分钟一次 | — |
| 换令牌 | 约 11 次/秒 | 1 万会话 ÷ 15 分钟；Ed25519 验签为微秒级 | — |
| 吊销记录 | 20 分钟内不超过 6 万条；上限 10 万条，约 23 MiB | iam 登录峰值 50 次/秒（iam 设计第 12 节），每个会话至多被吊销一次，注销与强制下线不会持续多于登录。原型实测每条约 243 B，写入约 0.3 µs；标记一个租户的 5000 个会话约 0.3 ms | 同上 |
| 慢客户端 | 能以 30 KB/s 以上持续读取的客户端，不会被写超时（30 秒）或接收时限（90 秒）误判 | 2026-12-24 单连接实测，发送缓冲 64 KiB、服务端持续写满。经一层 TCP 代理（代替 Ingress）、以 30 KB/s 读取：pong 最晚 68 秒，单帧写出最长 28 秒；100 KB/s 时为 32 秒、8.6 秒。不经代理、100 KB/s 时为 2.5 秒、1.4 秒，不限制发送缓冲则为 20 秒、8.9 秒 | 同上 |
| 实例规格 | 请求 1 核 / 512 MiB，限制 4 核 / 1.5 GiB，`GOMEMLIMIT` 1228 MiB | 连接 400 MiB + 发送队列与控制队列合计上限 256 MiB + 索引 100 MiB + 吊销记录 23 MiB + 10% 慢连接的内核发送缓冲 125 MiB + 运行时余量 | — |
| 副本数 | P2 本机 1 个；生产至少 2 个 | HPA 按 CPU 70%；连接数或设备订阅数达到单副本上限的 80% 时告警扩容 | — |

**重连高峰**：一个满载副本退出时，1 万个客户端在约 20～50 秒内重连，即每秒 200～500 次认证与订阅。验签与索引写入不是瓶颈；同一租户的解析串行执行，每次约 20 ms、至多 1000 台设备：范围快照相同的用户合并后每秒可处理数千台设备，首个 `subscription` 应答在 1 秒内。一个租户若有上千个「仅本人」范围的用户同时重连，合并不起作用，每秒约 50 个用户，排在后面的订阅可能超过 10 秒而返回 `UNAVAILABLE`，由客户端退避重试。

每 IP 限速决定同一出口 IP 的恢复时间：默认 50/s、突发 200 时，一个副本在 60 秒内至多接受同一 IP 的 200 + 50 × 60 = 3200 次握手。同一企业出口在单个副本上的连接超过 3200 个时，按「(连接数 − 200) ÷ 60」调高 `limits.handshakes_per_ip`。

**瓶颈与扩展**：首个瓶颈是单副本对全部活动租户消息的解码（1 万 msg/s 约 3% 核，10 万 msg/s 约 0.3 核）与 NATS 出流量（10 万 msg/s 时每副本约 95 MiB/s），两者随副本数增加而重复；其次是单租户超过 4 万 msg/s 时的分发协程。扩展方式见第 20 节 Q1。

## 13. 可靠性

**失败模式与降级**

| 故障场景 | 影响 | 检测 | 处置与降级 |
|---|---|---|---|
| NATS 断开 | 没有新的更新 | `/readyz` 不可用、`iot_mq_connection_events_total` | 新连接返回 `UNAVAILABLE`；已有会话在 10 秒后变为 `STATE_SUSPENDED`；重连后核对权限版本、重新解析「本部门及下级」的会话，完成即恢复推送，`DataLoss` 另行限速发送 |
| 吊销广播丢失（NATS 断开、slow consumer、副本刚启动、记录被淘汰） | 已吊销会话、停用租户的连接与角色变化前的令牌在该副本上最长再使用 15 分钟 | `iot_iamclient_broadcast_resets_total`、`iot_push_revocation_evictions_total` | 令牌到期时关闭，iam 不再为其刷新；保留已有的吊销记录（第 6.7 节） |
| iam gRPC 不可用 | 角色缓存过期后无法判定权限 | `iot_authz_decisions_total{result="error"}`、`iot_push_sessions{state="suspended"}`、`iot_push_handshakes_total{result="unavailable"}` | 新连接返回 `UNAVAILABLE`；已有会话继续推送，定时核对失败只退避重试；换令牌、权限变化或 NATS 重连需要重新判定时暂停 |
| iam JWKS 不可用 | — | `iot_authn_jwks_last_success_timestamp_seconds` | 24 小时内沿用已缓存的公钥 |
| device 不可用或 `RATE_LIMITED` | 不能新建订阅；可见集合逐步过期 | `iot_push_visibility_resolves_total{result!="ok"}` | 已有会话在可见集合 5 分钟有效期内照常推送，到期后暂停；恢复后自动刷新并继续 |
| processor、command 停止发布 | 对应类型没有更新 | 各服务自己的告警 | push 无感知，客户端可经查询接口读取 |
| 客户端过慢 | 只影响自己 | `iot_push_dropped_total{reason="queue_overflow"}` | 丢最旧、通知、关闭（第 6.3 节） |
| 客户端网络中断而没有收到断开 | 页面停止更新 | 服务端接收超时，`iot_push_closes_total{reason="heartbeat"}` | 服务端在最后一次收到数据 90 秒后关闭会话；客户端 75 秒没有数据时重连（第 9.3 节） |
| 单租户消息突发 | 该租户丢失部分更新 | `iot_push_dropped_total{reason="upstream"}` | 只丢弃该租户订阅的消息并通知，通知按租户轮转发出，其他租户不受影响 |
| 副本被杀 | 该副本的连接断开 | 连接数骤降 | 客户端退避后连到其他副本，重新读取基线 |
| 内存接近上限 | — | `iot_push_queued_bytes` | 有积压的会话停止增加排队，不读取应答的会话被关闭（第 5.5 节）；连接数上限阻止继续接入 |

**超时与重试**

| 调用 | 超时 | 重试 | 幂等 |
|---|---|---|---|
| `ResolveDeviceTargets` | 5 s | `pkg/grpcx` 对 `UNAVAILABLE` 重试；之后由解析队列退避 | 只读 |
| `ResolveRolePermissions` | 1 s（`pkg/authz` 加载上限 3 s） | `pkg/grpcx` 对 `UNAVAILABLE` 重试；版本核对另按 1～30 秒退避 | 只读 |
| NATS 订阅确认 | 5 s | 由客户端重新认证触发 | 重复订阅经单飞合并 |
| 一次认证或换令牌的处理 | 8 s，覆盖验签、权限加载与订阅确认 | 首次认证由客户端重试一次；换令牌由会话退避重试（第 6.4 节） | 只改变本会话 |
| 客户端写入 | 30 s；会话吊销或租户停用时缩短为 2 s | 不重试，关闭连接 | — |

**交付语义**：至多一次。没有提交点，客户端以查询接口的结果为准。`DataLoss` 覆盖 push 能够感知的丢失：发送队列溢出、上游待处理超限与 NATS 重连；发布方的发布失败与连接断开期间的更新由重连后的基线读取与低频复核覆盖。

**副本间一致性**：副本各自独立，同一用户的多个连接可以落在不同副本，收到更新的先后可能不同。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 认证 | 只接受 iam 签发的用户访问令牌：EdDSA 验签、`iss`、`aud`、`exp − iat ≤ 15 分钟`，与 apigw 使用同一校验器。认证完成前只处理 `authenticate` 帧，等待客户端累计不超过 5 秒，每次处理不超过 8 秒 |
| 撤销 | 会话吊销、租户停用与用户授权变化广播给每个副本，约 5 秒内关闭连接或暂停推送，原令牌不能再连接（第 6.7 节，ADR-0045） |
| 授权 | 按更新类型校验资源所属服务的读权限码（SEC-53）；鉴权器启用 `WithStrictServiceScopes`，push 只构造 USER 主体 |
| 多租户 | 租户只取自令牌 `tid`（SEC-51）；集线器按租户隔离；消息核对 subject、`ce-tenant` 与消息体三处租户；不接受 `X-Tenant-Id` |
| 对象级权限（BOLA） | 设备经 `ResolveDeviceTargets` 过滤，不可见与不存在不区分；任务按创建者与数据范围过滤。不能确认时停止推送 |
| 敏感数据 | 令牌只在内存中存活到校验结束，不写日志、指标与追踪；帧内容不写日志。更新帧不含设备来源地址、节点 ID 与指令入参 |
| 输入 | 客户端帧 64 KiB、设备 500 台、订阅 50 个、令牌 8 KiB 上限，protovalidate 校验，解码有 fuzz（SEC-60、SEC-62） |
| 跨站 | 令牌不放在 Cookie 中，跨站页面无法借用用户身份建立连接；另检查 `Origin`（SEC-111） |
| 传输 | 北向 TLS 由 Ingress 终止；到 iam、device、NATS 的连接由网格 mTLS 与 NetworkPolicy 保护 |
| 出站请求 | 只访问配置中的 iam、device 与 NATS，没有租户可控的地址；JWKS 客户端的使用按 SEC-72 的受控例外逐行说明 |
| 审计 | 没有变更操作，不产生业务审计；连接的建立与关闭写访问日志（第 15 节） |

**STRIDE 威胁分析**

| 类别 | 威胁场景 | 对策 |
|---|---|---|
| S 伪装 | 伪造或重放令牌；用他人的令牌在已有连接上换身份；跨站页面冒用登录态 | 验签与寿命检查；换令牌时比对 `sub`、`tid`、`sid`；令牌不经 Cookie 与 URL 传递 |
| T 篡改 | 被攻破的服务向 `rt.>` 发布伪造更新，诱导用户误判设备状态 | `rt` 的发布权按类型只授予 processor、command 与使用 `pkg/lro` 的服务（共享契约 §11.1）；三处租户与 ce-type 核对；push 只展示，不改变平台数据，以查询接口为准 |
| R 抵赖 | 否认曾经查看实时数据 | 认证成功与连接关闭各记一条日志，包含用户、租户、来源 IP、连接 ID，关闭时另有时长、订阅数与设备数；副本被强制终止时，认证日志仍能说明谁建立过连接 |
| I 信息泄露 | 跨租户推送；权限收回后继续收到数据；借订阅枚举设备；令牌进入代理日志 | 第 5.3、5.4 节的两级过滤；权限广播到达即暂停，吊销与停用事件到达即关闭；`unavailable_devices` 不区分原因；令牌只在帧或请求头中传递 |
| D 拒绝服务 | 大量未认证连接；大量订阅；只连接不读取；超大帧；集中重连；伪造吊销事件使连接断开 | 吊销与停用事件只有 iam 与 data-api（DLQ 重放）能发布，push 没有发布权（ADR-0045 约定 6）；每 IP 限速、未认证连接数与认证超时；连接数按用户、租户、副本设上限，设备订阅数（含不可见的设备）与排队字节（含应答）按会话、租户、副本设上限，单个租户不能占满副本；读上限；退出时分散关闭与通知限速 |
| E 权限提升 | 只有设备读权限的用户经推送看到指令输出或任务；低范围用户订阅范围外设备 | 每种更新独立校验权限码；范围快照来自已验签的令牌，device 按快照取交集 |

**已知缺口**

- 吊销广播至多一次。NATS 断开或 slow consumer 期间错过的事件、副本启动之前的吊销以及被淘汰的记录，在该副本上最晚于访问令牌到期时（15 分钟）生效。这段时间内的影响是只读的实时数据（ADR-0045 约定 5）。
- 设备被移到其他部门没有广播，最晚 5 分钟后随周期刷新生效。
- 部门树变化时，push 等待 1～2 秒再解析。某个 device 副本更晚才处理同一条广播时，解析可能仍得到旧范围，由约 10 秒后的再次解析纠正；device 副本更晚才重连时，由周期刷新在 5 分钟内纠正；device 副本静默漏收广播时，要等它的展开缓存（5 分钟）过期后再刷新，最晚约 10 分钟。`ResolveDeviceTargets` 的响应不带部门树版本，push 无法识别旧结果。
- 权限广播沿用 ADR-0026 约定 7 的取舍：跳变不超过 1000 的版本直接生效。iam 误发偏大的版本时，该租户的会话会被要求换令牌，且新令牌仍被判陈旧，影响与其他使用 `pkg/authz` 的服务相同。
- 进程内限额按副本计算，攻击者把连接分散到多个副本时，可用额度随副本数增加。

## 15. 监控告警

### 15.1 指标

子系统为 `push`，标签有界，不含租户、用户、设备与连接 ID（OBS-11）。下列指标与第 15.3 节的告警登记在[可观测性规范](../standards/observability.md)第 2.3 节。

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `iot_push_connections` | gauge | `transport`（`websocket` / `sse`） | 当前连接数 |
| `iot_push_connection_limit`、`iot_push_device_subscription_limit` | gauge | — | `limits.connections`、`limits.device_subscriptions` |
| `iot_push_sessions` | gauge | `state`（`pending` / `active` / `suspended` / `reauthentication_required`） | 会话状态分布 |
| `iot_push_handshakes_total` | counter | `transport`、`result`（`ok` / `unauthenticated` / `denied` / `quota` / `rate_limited` / `invalid` / `unavailable` / `internal`） | 从接受请求到首次认证结束的结果，每个连接一次。最后一次提交得到 `UNAVAILABLE`、之后没有成功的连接计为 `unavailable`，不计为 `unauthenticated`；租户已停用计为 `denied` |
| `iot_push_handshake_duration_seconds` | histogram | `transport` | 收到令牌到 `STATE_ACTIVE` 的耗时 |
| `iot_push_closes_total` | counter | `reason`（`client` / `token_expired` / `reauthentication_timeout` / `session_mismatch` / `session_revoked` / `tenant_disabled` / `slow_consumer` / `heartbeat` / `protocol` / `quota` / `shutdown` / `internal`） | 首次认证成功之后的连接关闭原因。`slow_consumer` 含写超时；`heartbeat` 为 90 秒没有收到客户端数据 |
| `iot_push_messages_total` | counter | `type`、`result`（`matched` / `unmatched` / `invalid` / `unregistered`） | 收到的 `rt` 消息 |
| `iot_push_frames_total` | counter | `type` | 写出的更新帧 |
| `iot_push_dropped_total` | counter | `reason`（`upstream` / `queue_overflow` / `tenant_memory` / `replica_memory`） | 丢弃的更新：`upstream` 取自订阅的丢弃计数，其余依次为会话、租户、副本的排队上限 |
| `iot_push_data_loss_notices_total` | counter | `cause` | 发送的 `DataLoss` |
| `iot_push_delivery_duration_seconds` | histogram（带 exemplar） | `type` | 从回调收到消息到写入连接完成；含排队，不含暂停期间；0.2 秒附近加密桶 |
| `iot_push_event_age_seconds` | histogram | `type`（不含 `status`） | 分发时刻减去平台时间（属性取 `receive_time`，指令与任务取状态变化时间）。状态事件含离线防抖，不统计 |
| `iot_push_p3_update_age_seconds` | histogram（带 exemplar） | `kind`（`alarm`、`platform_alarm`、`inbox`、`task`） | 新提示从上游提交到成功写入连接的总耗时，含积压与暂停，含 5 秒桶 |
| `iot_push_p3_dropped_total` | counter | `kind`、`reason` | 无效提示、授权变化、队列溢出、内存超限、写失败或关闭丢弃 |
| `iot_push_queued_bytes` | gauge | — | 全部发送队列与控制队列的字节数 |
| `iot_push_device_subscriptions`、`iot_push_tenant_subscriptions` | gauge | — | 设备订阅对数（含不可见的设备）、NATS 租户订阅数 |
| `iot_push_visibility_resolves_total` | counter | `trigger`（`subscribe` / `periodic` / `permission` / `renewal`）、`result`（`ok` / `rate_limited` / `unavailable` / `error`） | `ResolveDeviceTargets` 调用；`periodic` 含部门树变化后的再次解析，`permission` 为部门树变化或权限广播可能丢失 |
| `iot_push_visibility_resolve_duration_seconds` | histogram | — | 单次调用耗时 |
| `iot_push_revocation_lag_seconds` | histogram | — | 吊销与停用事件的 `occur_time` 到本副本处理完全部匹配会话；桶与 `iot_apigw_revocation_lag_seconds` 相同 |
| `iot_push_revocation_records` | gauge | — | 当前保留的吊销记录数 |
| `iot_push_revocation_evictions_total` | counter | — | 达到上限而提前淘汰的吊销记录 |

- 告警按增长判断的标签组合在启动时预置为 0：`dropped{reason}`、`messages{result="invalid"}`、`closes{reason="internal"}`；`iot_iamclient_broadcast_resets_total` 由 `pkg/mq/broadcast` 预置（第 16 节）。
- `iot_http_requests_total{server="realtime"}` 的 `route` 为两个端点的模板。SSE 请求的 `iot_http_request_duration_seconds` 是流的存续时间，不用于延迟告警与 SLO；WebSocket 只含握手。
- 依赖的 pkg 指标：`iot_authn_jwks_*`、`iot_authz_*`、`iot_iamclient_broadcast_*`、`iot_mq_connection_events_total`、`iot_ratelimit_requests_total{limiter="push_ip"}`。

### 15.2 日志与追踪

- 访问日志：push 是北向入口，与 apigw 一样以 `httpx.AccessLog(app.AccessLogger(), slog.LevelInfo)` 完整留存、不采样（LOG-71）。WebSocket 握手与 SSE 请求各一条，经 `httpx.AddLogAttrs` 带 `connection_id` 与 `client_ip`。WebSocket 的身份在 101 之后才确定，SSE 的访问日志在流结束时才输出，因此两种连接另用同一个日志器输出：
  - 首次认证成功时 INFO「实时连接已认证」：`connection_id`、`transport`、`tenant_id`、`user_id`、`client_ip`；
  - 会话关闭时 INFO「实时连接已关闭」：以上字段加 `duration_ms`、`close_code`、`close_reason`、`frames_sent`、`frames_dropped`、`subscriptions`、`devices`。
- 连接内认证或换令牌失败记 WARN，带 `connection_id`、`client_ip` 与 `error_reason`；换令牌成功不记日志。
- 可见性解析失败、广播重置、上游丢弃记 WARN，按租户合并输出。
- 追踪：WebSocket 握手使用 HTTP span；SSE 端点以 `otelhttp.WithFilter` 从 `httpx.Tracing` 中排除，改为只覆盖「认证到首个事件」的 span，避免持续数分钟的 span 被尾部采样丢弃，它同样只从请求头提取 `traceparent`。认证、解析各自为独立的 root span，以 span link 关联握手。`rt` 消息续接上游 traceparent，span 覆盖解码与入队，不逐连接建 span。

### 15.3 看板、告警与 SLO

看板 `deploy/observability/grafana/dashboards/iot-push.json`：概览（连接、会话状态、握手结果、关闭原因）、分发（消息、帧、时延、事件年龄、丢弃）、撤销（生效延迟、记录数、淘汰、广播重置）、依赖（可见性解析、鉴权、JWKS、NATS）、运行时。

| 告警 | 表达式摘要 | 持续 | 级别 | 处置 |
|---|---|---|---|---|
| `IotPushAvailabilityBudgetBurn` | 握手可用性 SLO 燃烧率（多窗口） | 按规格 | critical / warning | 查 iam、device、NATS 与副本容量 |
| `IotPushDeliveryLatencyBudgetBurn` | 投递时延 SLO 燃烧率 | 按规格 | critical / warning | 查 CPU、排队字节与慢连接占比 |
| `IotPushUpstreamDropped` | `increase(iot_push_dropped_total{reason="upstream"}[5m]) > 0` | 0m | warning | 单租户突发或 CPU 不足：扩容或限制来源 |
| `IotPushSessionsSuspended` | `suspended` 会话占比 > 10% 且 > 20 个 | 5m | warning | device、iam 或 NATS 不可用，实时推送暂停 |
| `IotPushCapacityNearLimit` | 连接数或设备订阅数 ÷ 各自的副本上限 > 0.8 | 10m | warning | 扩容，核对异常来源 |
| `IotPushInvalidMessages` | `increase(iot_push_messages_total{result="invalid"}[10m]) > 0` | 0m | warning | 发布方契约错误或伪造消息 |
| `IotPushJWKSStale` | 距上次成功拉取 > 1 小时 | 5m | warning | 同 apigw 的 JWKS 处置 |
| `IotPushRevocationLagHigh` | `iot_push_revocation_lag_seconds` 的 P99 > 5 s | 10m | warning | 查 iam 的 outbox 积压与 NATS |
| `IotPushRevocationMissed` | 吊销与停用两个 subject 的 `iot_iamclient_broadcast_resets_total{service="push"}` 或 `iot_push_revocation_evictions_total` 在 5 分钟内增长 | 0m | warning | 该副本可能漏掉吊销，最晚在令牌到期时生效；需要立即切断时停止 push 15 分钟 |

runbook 位于 `docs/ops/runbooks/push/`。

| SLO（`deploy/observability/slo/push.yaml`） | 目标 | SLI |
|---|---|---|
| handshake-availability | 99.9%（30 天） | `iot_push_handshakes_total` 中 `result` 不为 `unavailable`、`internal` 的比例 |
| delivery-latency | 99%（30 天） | `iot_push_delivery_duration_seconds` ≤ 0.2 s 的比例 |

### 15.4 健康检查

`/healthz` 只反映进程存活。`/readyz` 包含：NATS 已连接、JWKS 至少成功拉取过一次、未进入退出流程、连接数与设备订阅数都未达副本上限。iam 与 device 的 gRPC 不计入：它们短时不可用时已有连接仍能推送，摘除副本只会引发重连。就绪失败只停止新连接，已有连接不受影响。

## 16. 包结构

```text
services/push/
├── cmd/push/main.go           serve、version
├── conf/                      Config、默认值、校验、开发密钥指纹
├── server/                    装配：infra.go、http.go（含设置发送缓冲的监听器）、components.go
└── internal/
    ├── service/               传输层
    │   ├── connect.go         WebSocket 端点：升级、交接、读写循环
    │   ├── stream.go          SSE 端点
    │   ├── frame.go           ClientFrame 解码与校验、控制帧编码（fuzz）
    │   ├── closing.go         领域错误 → StreamError、关闭码、HTTP 错误
    │   └── edge.go            端点检查（第 9.1 节）、404 与 405
    ├── biz/                   领域层
    │   ├── hub.go             租户表、副本级限额、退出
    │   ├── tenant.go          租户订阅生命周期、设备索引、分发
    │   ├── session.go         会话状态机、定时器、暂停原因
    │   ├── subscription.go    订阅合并、请求集合与可见集合
    │   ├── queue.go           发送队列与控制队列
    │   ├── resolver.go        可见性解析队列
    │   ├── access.go          类型与任务种类的授权、任务可见性
    │   ├── revocation.go      吊销记录、匹配会话与核对（第 6.7 节）
    │   ├── update.go          Update 与更新类型
    │   ├── ports.go           端口（mock 生成源）
    │   └── errors.go
    └── data/                  数据层
        ├── realtime.go        rt 订阅、核对、解码
        ├── encode.go          事件 → 更新帧
        ├── usertoken.go       令牌校验
        ├── permission.go      pkg/authz 适配与权限广播
        ├── revocation.go      吊销与停用广播的处理器
        ├── device.go          ResolveDeviceTargets 客户端
        └── metrics.go
```

biz 的主要端口：

```go
// Realtime 订阅租户的实时更新。Subscribe 在服务器确认订阅后返回；handle 在订阅的回调中调用，不得阻塞。
type Realtime interface {
    Subscribe(ctx context.Context, tenantID uuid.UUID, handle func(*Update)) (TenantStream, error)
}

// TenantStream 是一个租户的订阅。Dropped 返回因待处理超限而丢弃的累计条数。
type TenantStream interface {
    Dropped() (uint64, error)
    Close() error
}

// TokenVerifier 校验用户访问令牌并返回调用主体、用户授权版本（uv）、签发时间与到期时间。
type TokenVerifier interface {
    Verify(ctx context.Context, token string) (Identity, error)
}

// Permissions 判定用户主体的权限码与令牌的权限版本。
type Permissions interface {
    // Allowed 经鉴权器判定一组权限码；令牌的权限版本落后时返回 TOKEN_REFRESH_REQUIRED。
    Allowed(ctx context.Context, p *principal.Principal, codes []string) (map[string]bool, error)
    // CurrentVersion 直接向 iam 查询租户当前的权限版本并写入鉴权器，不使用缓存，也不并入在途的加载。
    // roles 为会话持有的角色，依次尝试到第一个存在的；全部不存在时 ok 为 false。
    CurrentVersion(ctx context.Context, tenantID uuid.UUID, roles []string) (version int64, ok bool, err error)
}

// DeviceDirectory 返回 devices 中在范围快照内可见的部分，每次至多 1000 台。
type DeviceDirectory interface {
    Visible(ctx context.Context, tenantID uuid.UUID, scope ScopeSnapshot, devices []uuid.UUID) ([]uuid.UUID, error)
}

// Transport 是会话与客户端之间的传输（WebSocket 或 SSE），由 service 实现。
type Transport interface {
    // Write 写出一帧，只由会话的写协程调用。ctx 到期时连接已由所用的库关闭，不能再发送关闭帧。
    Write(ctx context.Context, frame Frame) error
    // Ping 发出一个 ping，由会话的心跳协程调用，可与 Write 并发；SSE 没有心跳协程。返回的错误不表示对端断开：
    //   - 没有等到 pong：晚到的 pong 仍由读协程上报，会话据此更新最近一次收到数据的时间；
    //   - 5 秒内没有取得写锁：写协程正在写出，连接不受影响。
    // 取得写锁后写出受阻超过 5 秒（库对控制帧的固定时限）时，库会关闭连接，按写超时处理。
    Ping(ctx context.Context) error
    Close(cause error)
}
```

data 层经下面的接口通知集线器，由 `*Hub` 实现：

```go
// Signals 接收 NATS 连接事件、权限广播与吊销广播。全部方法在 NATS 的回调协程中同步调用，只记录状态、标记会话并唤醒集线器，
// 不阻塞，也不发起远程调用。
type Signals interface {
    // UpstreamDown 在 NATS 断开时调用；断开多久后暂停会话由集线器计时。
    UpstreamDown()
    // UpstreamRestored 在 NATS 重连后调用。
    UpstreamRestored()
    // TenantOverflow 在某个租户的订阅超出待处理上限时调用；之后的丢弃由集线器经 TenantStream.Dropped 核对。
    TenantOverflow(tenantID uuid.UUID)
    // PermissionChanged 在收到每条合法的权限广播时调用，与鉴权器是否采用该版本无关。
    PermissionChanged(tenantID uuid.UUID, permVersion, orgTreeVersion int64)
    // PermissionReset 在权限广播可能丢失时调用（广播订阅确认、NATS 重连、广播 slow consumer）。
    PermissionReset()
    // SessionsRevoked 在用户的登录会话被吊销时调用。
    SessionsRevoked(tenantID, userID uuid.UUID, sessionIDs []uuid.UUID)
    // UserVersionRaised 在用户的角色或部门变化时调用，minVersion 为令牌 uv 的下限。
    UserVersionRaised(tenantID, userID uuid.UUID, minVersion int64)
    // TenantDisabled 在租户停用时调用。
    TenantDisabled(tenantID uuid.UUID, changeTime time.Time)
}
```

- 前三个方法由 `mq.Conn.Watch` 的回调调用，slow consumer 事件按 `ConnEvent.Subject` 对应到租户；权限的两个由权限广播的处理器在委托 `PermissionHandler.Handle`、`Reset` 之后调用，最后三个由吊销与停用广播的处理器调用（第 10 节）。
- 协程归属：
  - 集线器持有全部会话协程与每租户一个解析协程。WebSocket 每连接三个协程：读、写、心跳（定时发送 ping，并核对最近一次收到数据的时间），同属会话的 errgroup；SSE 由请求协程写出。NATS 回调协程由客户端库持有。
  - `server` 把集线器与 iam 广播（`iamclient.Broadcast`）组合为一个 `app.Component`。`app.App` 同时取消全部组件的 ctx，因此广播使用不随它取消的 ctx：组件的 ctx 取消后，集线器先执行第 6.6 节的退出流程，全部会话关闭之后才取消广播，两者都返回后组件才返回。广播提前返回错误时，集线器同样进入退出流程，组件返回该错误。

对共享库的补充：

| 包 | 补充 | 用途 | 交付 |
|---|---|---|---|
| `pkg/mq` | `(*Conn).Flush(ctx context.Context) error`：在 ctx 期限内等待一次服务器往返，返回后此前建立的订阅已经生效 | `Realtime.Subscribe` 确认订阅。`(*Conn).NATS()` 只供基础库使用（MQ-02），业务代码需要公开的确认方法；command 的同步等待与 `pkg/mq/broadcast` 使用同一方法 | T2-1 |
| `pkg/mq` | `RealtimeFilter(tenantID uuid.UUID) string` 返回 `rt.{tenant}.>`；`(*Subscription).Dropped() (int, error)` | subject 只由 `pkg/mq` 构造（MQ-14）；统计 core 订阅丢弃的条数（MQ-56） | PU-1 |
| `pkg/mq/broadcast` | `Handler.Reset` 的约定改为由处理器决定如何应对可能的丢失（可以保留状态），重置日志的文字随之修改；每个 subject 与原因的 `broadcast_resets_total` 在创建时预置为 0 | 吊销处理器在 `Reset` 时保留记录；`IotPushRevocationMissed` 按增长判断 | PU-1 |
| `pkg/httpx` | 客户端 IP 还原（`ClientIP` 中间件、`ParseTrustedProxies`、`ClientAddrFrom`），由 `services/apigw/internal/service/clientip.go` 移入，apigw 改用 | push 是第二个北向入口，SEC-67 的还原规则只保留一份实现（LAY-45） | PU-1 |

新增第三方依赖：`github.com/coder/websocket` v1.8.15（ISC，积极维护，无间接依赖；总体设计已选定），只在 `services/push` 与 `test` 使用。

## 17. 测试策略

### 17.1 测试分层

| 层次 | 内容 |
|---|---|
| biz 单测（≥ 70%，`testing/synctest` 控制时间） | 会话状态机全部迁移与暂停原因组合；发送队列的溢出、单帧超限、应答优先；一个会话的 50 个订阅同时需要通知时，控制队列为空、逐帧发出当时的状态；租户隔离：一个租户占满自己的设备订阅数或排队字节后，另一个租户仍能订阅，有积压的会话也不丢更新，占满的方式包括 500 个会话反复提交 500 台不存在的设备而不读取应答（这些会话按控制队列写满关闭，排队字节的超出量不多于每会话一帧）；设备索引在并发订阅、替换、取消与分发下的一致性（`-race`）；解析队列的合并、切批、优先级、每租户串行、退避与过期；任务可见性真值表（三个任务种类同一规则）；各级上限；第 6.4 节换令牌的每种结果 |
| biz 单测：授权竞态 | 认证期间权限版本变化；换令牌与权限广播并发；原令牌最新时提交较旧的令牌，会话继续推送；新旧令牌都落后且广播未到时，会话暂停并收到带截止时间的 `STATE_REAUTHENTICATION_REQUIRED`；周期刷新、新订阅在途时部门树变化，旧结果都不写入、会话保持暂停；集线器收到的第一条部门树广播触发解析；第一次解析得到旧结果、约 10 秒后的再次解析得到新结果时，被移出范围的设备停止推送 |
| biz 单测：可见性有效期 | 会话每 3 分钟新建或替换一个订阅，期间把先前订阅的一台设备移出范围，5 分钟内停止推送；一个会话的设备分在两次调用中，其中一次持续失败，最早的解析时间满 5 分钟时会话暂停，恢复后全部设备都在有效期内才继续推送 |
| biz 单测：积压清理 | 暂停期间积压他人任务的更新，换成数据范围收窄的令牌后不发送；失去一个任务种类的权限码而保留另一个时，只发送仍有权限的种类；换令牌后范围快照不变而失去一个类型、周期刷新移出一台设备，会话都不暂停，相应积压不再发送；分发与清理并发时没有按旧结果入队的更新（`-race`） |
| biz 单测：权限版本 | 有基准且跳变 1：不访问 iam，直接要求换令牌；跳变 1001、没有基准：查询 iam，版本没有变大时恢复推送，变大时要求换令牌；定时核对发现丢失的广播（含只订阅任务的会话）；iam 不可用时定时核对失败不影响推送 |
| biz 单测：吊销 | 三类事件各自命中与不命中的会话，含待认证、暂停与等待新令牌的会话，以及 `padm`；重复与乱序的事件结果相同；事件分别在验签前后、登记前后、采用新令牌前后到达，都不漏掉（`-race`）；`uv` 落后时不访问 iam、立即停止推送，权限版本核对通过也不恢复；租户停用再启用后，新登录的会话不受迟到或重复的停用事件影响；记录到期、达到上限时淘汰最早到期的一条，`Reset` 之后仍然有效；写出受阻的会话 2 秒内断开 |
| biz 单测：请求与通知 | 解析期间的 `unsubscribe` 生效且没有残留订阅，被取代的请求得到 `CONFLICT`；租户级 `DataLoss` 合并后 `start_time` 取最早值，最后一次丢弃之后一定有通知；一个租户持续超限时，另一个租户的换令牌通知不推迟 |
| service 单测 | `httptest` 加真实 WebSocket 客户端：认证前发送其他帧、关闭码与错误帧、`Origin`、`X-Tenant-Id`、二进制与超大帧；鉴权延迟 4 秒时认证成功，订阅不能确认时得到 `UNAVAILABLE` 与关闭码 1011，反复提交过期令牌的连接按时关闭，三者都断言 `iot_push_handshakes_total` 的标签；请求的类型中有未知名称时，其余类型照常生效，未知类型不在 `active_types` 与 `denied_types` 中，全部未知时返回 `INVALID_ARGUMENT`；空闲 30 秒收到 `heartbeat`；SSE 的错误状态码、事件格式、注释心跳与到期结束；经第 9.1 节的完整处理链后 `route` 标签不为 `unmatched`、状态码为 101，来源不符、升级请求头不合法、404 与 405 都返回标准错误体，客户端的 `baggage` 不出现在到 iam、device 的调用中 |
| service 单测：慢连接与断开 | 读取速率低于推送速率的客户端收到 `DataLoss`，或在第一次丢弃 30 秒后收到 4408，`closes` 标签为 `slow_consumer`；限速读取但队列能排空时，pong 晚到 60 秒也不关闭，更新持续送达；停止读取时在写超时后断开；连接空闲或会话暂停而有积压时，90 秒没有收到任何帧即关闭，标签为 `heartbeat`；订阅解析超过 10 秒不影响 pong 与其他请求的读取 |
| fuzz | `FuzzClientFrame`：任意字节不 panic，超限拒绝，合法帧「编码 → 解码」往返一致；种子含未知字段与未知的 `UpdateType` 名称；`FuzzStreamRequest` 同理；`pkg/httpx` 的 `FuzzClientIP` 随代码迁移 |
| data 单测 | 七个更新类型的帧映射，含 `sample_time` 带微秒时 `ts` 向下截断；指令的类型与状态、设备状态的取值名与 `Command`、`DeviceConnectivity` 资源相同；大整数不丢精度；租户、ce-type 与 subject 不一致的拒绝；共享契约样例（`api/testdata/events`）全部可转换；吊销与停用事件的校验表：iam 实际产出的两种 `token.revoked`（会话吊销的 `min_user_version` 为 0，角色变化的 `session_ids` 为空）都计为 `applied`，第 6.7 节的每种不合法载荷计为 `invalid`；第 5.3 节各资源读权限与 `api` 模块的 `auth` 注解一致，另核对平台告警的安全读权 |
| 集成 | testcontainers 启动 NATS（含 push 用户的最小授权），bufconn 提供 device 与 iam：首个会话订阅、末个会话退订；订阅确认返回后另一连接立即发布的消息必达，NATS 断开时在 5 秒内返回错误；只有部门树版本变化的广播、本副本已先加载到新版本之后才到达的广播，都通知到集线器；NATS 断开重连后的 `DataLoss`；待处理超限的丢弃计数；两个副本同时工作 |
| 集成：吊销（两个副本） | 强制下线、停用租户后 5 秒内两个副本上的连接都关闭，用原令牌重新连接任一副本都被拒绝；用户角色变化后立即停止推送并要求换令牌，SSE 以 `TOKEN_REFRESH_REQUIRED` 结束；一个副本进入关闭窗口后才发布的会话吊销、租户停用与权限变化，同样使该副本上尚未关闭的匹配会话立即停止推送，前两者以相应原因关闭；NATS 断开期间的吊销最迟在令牌到期时生效（签发短寿命令牌），`broadcast_resets_total` 增长；超过 20 分钟的事件计为 `ignored` |
| 越权矩阵（SEC-56、TEST-48） | 类型 × 有无权限码；设备：本范围、他部门、他租户、不存在、已删除；任务：本人、他人、全部范围，七个任务种类各一遍，另核对站内信仅本人和平台告警双重权限；令牌：过期、他人会话、`pv` 或 `uv` 落后、会话已吊销、租户已停用、无租户。断言没有任何越权帧，`unavailable_devices` 不泄露原因 |
| 参考客户端（`test` 模块，e2e 与压测共用） | 实现第 9.3 节的全部约定。单测覆盖合并：旧 `epoch` 的 OFFLINE 时间更晚时，任意到达次序（含基线晚到）最终在线；只有 `session_taken_over` 的 OFFLINE 时最终离线；指令与任务的终态推送先于基线响应到达时不被基线覆盖。单测覆盖换令牌：20 个连接同时到期、或在数十秒内先后收到换令牌通知，都只刷新一次。得到 `SESSION_REVOKED` 或 `TENANT_DISABLED` 后全部连接停止，不调用刷新接口 |
| 契约 | 前端用例引用的帧样例存为 golden；`buf breaking` 守护 |
| e2e（`test/e2e/push_test.go`） | compose 全栈：模拟器上报 → 属性更新；上下线 → 状态更新；服务调用 → 指令更新；导入任务、导出任务与平台租户用户创建的 DLQ 批量重放任务 → 5 秒内收到进度与终态（每种任务 WebSocket 与 SSE 各一次）；角色权限修改、用户角色变化 → 要求换令牌，换令牌后继续推送；强制下线、停用租户 → 5 秒内连接关闭，原令牌不能再连接 |

### 17.2 压测布置

压测放在 `test/load/push/`，结果回填第 12 节。各场景的负载与稳态时长：

| 场景 | 设备与消息 | 稳态 | 主链路核对 |
|---|---|---|---|
| 基线（`baseline`），判定 G1 | 10 万台、1 万 msg/s | 30 分钟 | 与 `p2-baseline` 相同 |
| 单租户集中（`single`）、对照与慢客户端（`control`、`slow`）、单租户过载（`overload`） | 同上 | 10 分钟 | 与 `p2-baseline` 相同 |
| 停止 taosAdapter（`adapter`）、终止 connector（`connector`） | 同上 | 45、15 分钟 | 与 `p2-tdengine-outage`、`p2-connector-kill` 相同 |
| 终止与暂停 push 副本（`interrupt`） | 同上 | 15 分钟 | 与 `p2-baseline` 相同 |
| 吊销与停用（`revoke`） | 同上 | 10 分钟 | 不核对，注入会使设备下线 |
| 滚动更新（`rolling`）、黑洞（`blackhole`） | 1 万台、1000 msg/s | 10 分钟 | 与 `p2-baseline-10k` 相同 |
| 停止 device（`device`）、重启 NATS（`nats`） | 1 万台、1000 msg/s | 15、10 分钟 | 不核对，注入会使上行暂停 |

后四种场景只检验推送的恢复，消息速率不影响判定。设备数与速率同为十分之一时，每台设备的上报频率不变，1 万个连接仍共收到每秒 2 万帧。

push 不经 compose 端口映射：映射后全部连接来自网桥地址，会触发每 IP 限速。启动脚本停止 compose 的 push，改用同一镜像在宿主网络上启动实例，其余服务与 simulator 使用 SIM-6 的压测环境：

| 部署项 | 取值 |
|---|---|
| 实例 | 3 组固定端口。G1、G4 与第 12 节的容量用 1 个实例测量；G5 用 2 个实例，更新时短暂为 3 个。CPU、内存与 `GOMEMLIMIT` 同第 12 节 |
| `IOT_PUSH_HTTP__ADDR` | `127.0.0.1:18083`、`127.0.0.1:18084`、`127.0.0.1:18085` |
| `IOT_PUSH_APP__ADMIN__ADDR` | compose 网关（`host-gateway`）对应的宿主地址，端口 19096、19097、19098；宿主的 9090 已被 Prometheus 占用 |
| `IOT_PUSH_NATS__SERVERS` | `nats://127.0.0.1:4222`，使用三节点集群时为其客户端地址 |
| `IOT_PUSH_JWKS__URL`、`IOT_PUSH_IAM__TARGET` | `http://127.0.0.1:18081/.well-known/jwks.json`、`dns:///127.0.0.1:19001` |
| `IOT_PUSH_DEVICE__TARGET` | `dns:///127.0.0.1:19004` |
| `IOT_PUSH_APP__TELEMETRY__ENDPOINT` | `127.0.0.1:4317` |
| 指标抓取 | 开始时把 3 个管理地址写入 `deploy/observability/prometheus/file_sd/load-push.local.yaml`，`service` 标签为 `push`，结束时删除 |
| 客户端入口 | 参考客户端持有 3 个 HTTP 地址：每次建立连接从随机一个开始依次尝试，连接被拒绝时立即换下一个，全部失败后才按第 9.3 节退避。不经代理，来源地址保持不变，`http_edge.trusted_proxies` 为空；Ingress 的路由由 Helm 渲染测试核对 |
| 滚动更新 | 逐个替换旧实例：在空闲端口启动新实例，`/readyz` 成功后向一个旧实例发送 SIGTERM，等它退出后再替换下一个，与 `maxUnavailable: 0`、`maxSurge: 1` 的次序相同 |

负载如下，默认限额不调高：

| 项目 | 取值 |
|---|---|
| 来源地址 | 客户端轮流绑定 `127.0.64.0/26` 的 62 个地址（与 simulator 相同），每 IP 突发 200，足够 1 万个连接一次建立 |
| 租户与用户 | 2 个租户，各 250 个用户（全部数据、「本部门及下级」各半）；每用户登录一次，用同一会话建立 20 个连接，每连接订阅 20 台设备。同一次执行的多个场景共用登录会话，每个场景开始前各换一次令牌 |
| 设备归属 | 均分：两个租户各一半，用于判定 G1；集中：全部设备属于一个租户，用于验证单个回调协程 |
| 换令牌 | 到期前约 2 分钟，每个登录会话经 apigw 刷新一次，结果由它的 20 个连接各自提交；全程没有刷新被限流，也没有 `token_expired` 与 `reauthentication_timeout` 关闭 |
| 慢客户端 | 10% 的连接读取过慢，与同样订阅但全部正常读取的一次对照，判定 G4：其中 100 个各订阅 500 台设备（推送约 50 KB/s）、以 30 KB/s 读取，应收到 `DataLoss` 或以 `slow_consumer` 关闭，不得以 `heartbeat` 关闭；其余停止读取 |
| 单租户过载 | 直接向一个租户的 `rt.{tenant}.prop` 发布超过单副本处理能力的消息；另一个租户的投递时延仍满足 G1，换令牌通知按时发出 |

### 17.3 P2 验收与混沌

故障注入与共享契约 §12.7 的同名场景同场执行，混沌用例放在 `test/chaos`：

| 场景 | push 侧的判定 |
|---|---|
| 停止全部 taosAdapter 30 分钟（共享契约 §12.7，`p2-tdengine-outage.yaml`） | 订阅客户端持续收到属性、状态与指令更新，两项时延满足 G1，`iot_push_dropped_total{reason="upstream"}` 不增长 |
| kill -9 一个 connector 节点（共享契约 §12.5） | 已订阅且没有重连的设备在 §12.5 的时限内收到 `STATE_OFFLINE`，`reason` 为 `node_down`；已在其他节点重连的设备合并后为在线 |
| 主链路 1 万 msg/s 期间 kill -9、SIGSTOP 一个 push 副本 | 上行零丢失，processor 处理时延 P99 < 1 s，`processor-uplink` 积压不持续增长；记录 NATS 断开该慢连接所用的时间 |
| 1 万个连接期间，2 个副本按第 17.2 节滚动更新 | 每个客户端从连接断开到重新收到全部 `subscription` 应答不超过 60 秒（G5） |
| 1 万个连接、2 个副本期间，停用其中一个租户（5000 个连接），并强制下线另一租户的 10 个登录会话 | 5 秒内两个副本上的相应连接全部关闭，这些客户端不调用刷新接口；其余连接仍满足 G1（G7） |
| device 停止 10 分钟 | 可见集合到期后会话暂停，恢复后继续 |
| NATS 重启 | 权限核对与重新解析完成后全部会话恢复推送，不等待 `DataLoss` 发出；`IotPushRevocationMissed` 触发 |
| 用 toxiproxy 丢弃数据而不断开连接 | 服务端在 120 秒内关闭会话；客户端在 75 秒加一次退避内重连并恢复推送 |

## 18. 发布与回滚

- **数据库迁移**：不涉及。
- **发布顺序**：iam、device 登记 push 的 kid 与内部接口白名单 → NATS 用户与授权 → `pkg/lro`、processor、command 发布 `rt` → 部署 push → Ingress 增加路由。发布方先于 push 上线没有影响：没有订阅者的 core 消息直接丢弃。
- **Ingress**：路径前缀 `/api/v1/realtime/` 转发到 push，优先于 apigw 的 `/api/`；空闲超时不小于 75 秒；关闭响应缓冲；保留 `X-Forwarded-For` 供可信代理还原。
- **灰度**：先部署 1 个副本并只对测试租户的控制台开启，观察握手成功率、投递时延与暂停会话，再扩到全部副本。
- **回滚**：回滚镜像即可，没有持久数据。控制台在连接失败时退回到手动刷新，不影响其他功能。帧契约兼容新增。滚动升级时新类型单独发起订阅，核对回执的 `activeTypes` 后补读基线。待全部副本就绪，再启用含新类型的混合订阅。
- **配置与开关**：没有功能开关；关闭实时推送时移除 Ingress 路由。

## 19. 实现任务拆分

改动记录编号在各任务开工时按顺序取得。

```mermaid
flowchart LR
  D["0107 设计与契约"] --> P1["PU-1 共享库补充"]
  D --> P2["PU-2 服务骨架"]
  T1["T2-1 pkg/mq 增强"] --> P1
  P2 --> P3["PU-3 会话、队列与索引"]
  P2 --> P4["PU-4 身份、授权与可见性"]
  P1 --> P5["PU-5 rt 订阅与更新帧"]
  P2 --> P5
  P3 --> P6["PU-6 端点、装配与集成测试"]
  P4 --> P6
  P5 --> P6
  P6 --> P7["PU-7 部署与可观测"]
  T17["T2-17 授权基线"] --> P7
  T9["T2-9 pkg/lro 推送"] --> P8["PU-8 e2e 与压测"]
  P7 --> P8
  EXT["connector、processor、scheduler、<br/>command、data、device 的 P2 修订"] --> P8
  SIM["SIM-6 场景与压测环境"] --> P8
```

| 任务 | 依赖 | 内容 | 验收标准 |
|---|---|---|---|
| PU-1 共享库补充 | T2-1（含 `(*Conn).Flush`） | 第 16 节中由 PU-1 交付的 `pkg/mq`、`pkg/mq/broadcast`、`pkg/httpx` 补充；apigw 改用 `pkg/httpx` 的客户端 IP 还原 | 丢弃计数在集成测试中与实际丢弃一致；重置计数在首次重置之前已输出为 0；apigw 的客户端 IP 单测与 fuzz 迁移后全部通过，行为不变 |
| PU-2 服务骨架 | 0107 | 模块、`go.work` 与 archcheck 登记；`conf`；`server` 的骨架：JWKS、gRPC 客户端、NATS 连接、健康检查；`biz` 的端口（含指标）、`Signals`、领域类型与错误；depguard 禁止 biz 引用 WebSocket 库 | `push serve` 可启动并就绪；配置校验表驱动测试覆盖第 11 节的约束；错误哨兵与 proto 一致性测试通过 |
| PU-3 会话、队列与索引 | PU-2 | 集线器、租户订阅生命周期、会话状态机、发送队列与控制队列、设备索引、限额、通知队列、退出流程；连接、会话、订阅、关闭、写出、排队、丢弃与投递时延的指标 | 第 17.1 节的状态机、队列、请求与通知单测；`-race` 下并发订阅与分发 100 万次无竞态；基准：单条更新扇出到 100 个会话 < 50 µs（不含编码） |
| PU-4 身份、授权与可见性 | PU-2 | 令牌校验、换令牌、权限码与任务种类判定、权限广播处理器与版本核对、吊销与停用广播处理器和吊销记录、解析队列与 device 客户端；可见性解析与吊销的指标，认证与解析的追踪 | 第 17.1 节「授权竞态」「可见性有效期」「积压清理」「权限版本」「吊销」单测与越权矩阵的 biz 部分通过；权限码常量表与 proto 注解一致；device 限流时按退避重试且到期后暂停 |
| PU-5 rt 订阅与更新帧 | PU-1、PU-2 | 逐租户订阅与确认、连接事件通知、消息核对、解码、四类更新帧的转换；收到的消息、事件年龄与上游丢弃的指标，`rt` 消息的追踪 | golden 覆盖四类事件、枚举取值名与大整数；共享契约样例全部可转换；不一致消息全部拒绝 |
| PU-6 端点、装配与集成测试 | PU-3、PU-4、PU-5 | 两个端点、帧编解码与校验、错误与关闭码、本地化、访问日志；握手的指标与追踪；完整装配，含集线器与 iam 广播的组合（第 16 节） | 第 17.1 节的 service 单测与 fuzz、「集成」「集成：吊销」、经两个端点执行的完整越权矩阵；`route` 标签正确；认证超时、过慢与已吊销的连接在规定时间内关闭；预置的标签组合在启动时即为 0，集成测试之后 `/metrics` 含第 15.1 节的全部指标 |
| PU-7 部署与可观测 | PU-6、T2-17 | Dockerfile 参数、compose、NATS 用户、iam 与 device 白名单、Helm（Ingress、HPA、PDB、NetworkPolicy）、看板、告警、SLO、runbook、本机环境文档 | `make up` 后 push 就绪；NATS 授权正反例通过；`promtool test rules` 覆盖全部告警 |
| PU-8 e2e 与压测 | PU-7、T2-9，connector（含回收者）、processor、scheduler、command、data（writer 与 api）、device 的 P2 修订，[device-sdk 设计](device-sdk.md) SIM-6（SDK 与 simulator、场景文件、多节点压测环境） | 参考客户端；第 17.1 节的 e2e；第 17.2 节的压测部署（`test/load/push/` 的启动、抓取登记与滚动更新脚本，本机环境文档）与负载；第 17.3 节的验收与混沌场景 | G1～G7 与第 17.3 节全部场景达标，第 12 节回填实测值 |

PU-3、PU-4、PU-5 都以 PU-2 给出的端口、`Signals` 与领域类型为依据，可以并行；PU-5 另依赖 PU-1 的 `pkg/mq` 补充。

PU-8 之前，device 为公开资源 `iot.device.v1.DeviceConnectivity` 增加只读字段 `epoch`，供状态推送与基线合并（第 9.3 节、附录 B.2）。

各任务对共享代码、配置、部署文件与本机环境文档的修改见附录 B。

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 单租户或全部活动租户的消息超过单副本处理能力（共享契约 §17.2 Q6） | P5 按压测结果二选一：由 Ingress 按租户做一致性哈希，使一个租户只落在少数副本；或在 `rt` subject 中增加设备分区段，push 只订阅本副本会话涉及的分区。后者可拆分单个大租户，但需要修改共享契约 | P5 |
| Q2 | 按产品或分组订阅 | P5 按控制台需求评估；需要 device 提供集合变化通知，否则新增设备最晚 5 分钟后才出现在推送中 | P5 |

## 21. 评审记录

尚未评审。

## 附录 A 遗留事项

### A.1 接手事项的处理

| 编号 | 事项 | 处理 |
|---|---|---|
| D-N-3 | 任务状态推送，5 秒内收到 | 第 5.2、5.3 节；验收在 PU-8 |
| L-12 | WebSocket / SSE 路由接入 OBS 规范，`route` 不为 `unmatched` | 第 4 节 D4、第 15.1 节 |
| push 的 `ResolveDeviceTargets` | 登记白名单与 kid | 第 9.6 节；部署登记在 PU-7 |
| iam N-13 | 启用 `authz.WithStrictServiceScopes` | 第 14 节 |
| 共享契约 §17.2 Q7 | 会话吊销、租户停用与用户授权变化约 5 秒内生效 | 第 6.7 节（ADR-0045）；验收在 PU-8 |
| 共享契约 §17.1 push 行 | 协议、令牌校验与更换、不接受 `X-Tenant-Id`、按类型授权、订阅模型、可见性刷新、慢连接保护、多副本 | 第 5、6、9、12 节 |
| PS-N-1 | 设备与平台告警提示 | 第 5.2～5.4 节实现类型隔离、设备可见性和平台安全读权。健康连接的 5 秒目标按 [P3 验收](p3-acceptance.md) 核对 |
| PS-N-2 | 站内信提示 | 第 5.4 节按同租户登录用户匹配，接收人以外的会话不可见 |

### A.2 移交后续阶段

| 编号 | 事项 | 承接阶段与验收 |
|---|---|---|
| PS-N-3 | 大租户拆分 | P5，Q1。验收：10 万 msg/s 下单副本 CPU 与 NATS 出流量不随副本数重复增长 |
| PS-N-4 | iam 用户导入等新任务种类，任务状态 `STATE_PAUSED` | 随对应服务（P4）在第 5.3 节登记。iam 的三种见 [P4 IAM 设计](p4-iam.md)第 9 节，`(command, job)` 见 [Jobs 设计](p4-jobs.md)第 8.1 节，`(data, message_replay)` 见 [P4 数据面](p4-dataplane.md)第 10.3 节。`STATE_PAUSED` 须在 command 发布之前支持（[P4 跨服务契约](p4-contracts.md)第 7.1 节） |

## 附录 B 随实现任务登记的共享配置与代码

### B.1 T2-17：NATS 授权

`deploy/nats/nats-server.conf` 已有 `push` 用户，使用共用口令 `IOT_NATS_SERVICE_PASSWORD` 与 `SERVICE_PERMISSIONS`，改为独立口令 `IOT_NATS_PUSH_PASSWORD` 与新的 `PUSH_PERMISSIONS`：

| 方向 | 允许 |
|---|---|
| publish | `$JS.API.INFO` |
| subscribe | `rt.>`、`dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`、`_INBOX.>` |

NATS 对越权的订阅只返回异步的 `Permissions Violation`，push 仍会就绪，因此缺少一个 subject 不会在启动时暴露，由 `deploy/compose/smoke.sh` 检查：

- `shared()` 现以 push 代表共用口令账号，改用仍共用口令的 `rule`，注释与两处输出文字（`from-push`、「push、device、data-api 连接成功」）同步修改。
- 增加 push 的正例：订阅 `dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled` 成功。
- 增加 push 的反例：发布 `rt.<tenant>.prop`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`，订阅 `iot.evt.>`、`iot.down.>`、`dom.iam.>`，以及创建任意 durable 均被拒。

### B.2 device 的 P2 修订（PU-8 之前）：`DeviceConnectivity.epoch`

`api/proto/iot/device/v1/types.proto` 的 `DeviceConnectivity` 末尾增加。这是 P1 资源的兼容新增，`device_connectivity` 表已有 `epoch` 列，不需要迁移；data 的公开资源 `StatusLog` 返回同一个值：

```proto
  // 会话 epoch：设备每次建立会话时取得更大的值，只用于判断连接状态的新旧（设计文档第 5.3 节的合并规则），与实时推送
  // iot.push.v1.StatusUpdate.epoch 相同。
  int64 epoch = 5 [(google.api.field_behavior) = OUTPUT_ONLY];
```

### B.3 PU-1：共享库

- `pkg/mq`（`(*Conn).Flush` 由 T2-1 提供，见共享契约 §16.1，command 与 `pkg/mq/broadcast` 共用）：

  ```go
  // RealtimeFilter 返回一个租户全部实时更新的订阅 subject：rt.{tenant}.>。
  func RealtimeFilter(tenantID uuid.UUID) string

  // Dropped 返回该 core 订阅因待处理超限而丢弃的累计条数（MQ-56）。
  func (s *Subscription) Dropped() (int, error)
  ```

- `pkg/mq/broadcast`：`New` 在注册指标后把每个处理器的 `resets_total{subject, reason}` 两个组合预置为 0；`reset` 的日志文字改为「广播可能丢失消息，已通知处理器」；包注释「缓存失效广播的订阅组件」改为「缓存失效与授权撤销广播（MQ-19 受控例外）的订阅组件」；`Handler.Reset` 的注释改为：

  ```go
      // Reset 在消息可能丢失时调用：每次订阅经服务器确认之后（订阅生效之前的消息收不到）、NATS 重连、本订阅 slow consumer。
      // 缓存失效的处理器清空（或标记待复核）本地状态，由缓存 TTL 与回源保证正确性；授权撤销的处理器保留已有记录，
      // 由令牌到期兜底（ADR-0045）。
      Reset()
  ```

- `pkg/authn/user.go`：`UserClaims.SessionID`、`UserVersion` 与 `UserTokenVerifier` 注释中的「apigw」改为「apigw 与 push」。
- `pkg/httpx`：`ClientIP` 中间件、`ParseTrustedProxies`、`ClientAddrFrom`，由 `services/apigw/internal/service/clientip.go` 连同单测与 `FuzzClientIP` 移入，apigw 改用。
- `docs/design/apigw.md` 同步，还原规则与行为不变：第 4 节中间件表第 6 行与 §8.3 的 `service.ClientIP` 改为 `httpx.ClientIP`，第 15 节包结构删去 `clientip.go（+ fuzz）`，第 16 节的 `FuzzClientIP` 改为归属 `pkg/httpx`。

### B.4 PU-2：模块与 depguard

- `go.work` 增加 `./services/push`；archcheck 按 `services/*` 规则校验，不需要新增矩阵行。`apps/allinone` 的装配按 allinone 的安排增加。
- `.golangci.yml` 的 `biz-layer` 规则，在 `net/http` 之后增加下面一项。[分层规范](../standards/layering.md) §5.1 已登记：

  ```yaml
              - pkg: github.com/coder/websocket
                desc: biz 层禁止依赖传输层
  ```

- 第三方依赖 `github.com/coder/websocket` v1.8.15（ISC，在允许清单内，无间接依赖）在 PU-2 的改动记录中写明理由与许可证。

### B.5 PU-7：本机环境、compose 与 Makefile

- `docs/ops/local-environment.md` 第 5 节端口表，apigw 行之后增加：

  ```markdown
  | push | 18083 / 19096 | `IOT_PUSH_HTTP_PORT` / `IOT_PUSH_ADMIN_PORT` | 8080 / 9090 | 固定 127.0.0.1 | 实时订阅（`/api/v1/realtime/ws`、`/api/v1/realtime/sse`）/ 管理端口（`/metrics`、`/readyz`）；没有 gRPC 端口 |
  | push（压测，宿主网络，停止 compose 的 push 后启动） | 18083～18085 / 19096～19098 | 由 `test/load/push` 设置 | 同宿主端口 | HTTP 固定 127.0.0.1；管理端口绑定 compose 网关对应的宿主地址 | 最多 3 个实例，供滚动更新使用 |
  ```

- `Makefile` 的固定清单：

  | 变量 | 增加 |
  |---|---|
  | `COMPOSE_SECRET_VARS` | `nats_push_password=IOT_NATS_PUSH_PASSWORD` |
  | `COMPOSE_KEY_IDS` | `pushdev1` |
  | `DEMO_IMAGES` | `push` |
  | `IOT_E2E_HTTP_CHECKS`（`e2e` 目标） | `push=http://$$h:$${IOT_PUSH_ADMIN_PORT}/readyz` |

- `deploy/compose/.env.example`：`IOT_PUSH_HTTP_PORT=18083`、`IOT_PUSH_ADMIN_PORT=19096`；`IOT_NATS_PUSH_PASSWORD` 与 B.1 的授权同时加入。
- `deploy/compose/docker-compose.yaml`：
  - push 服务为 `read_only`、`cap_drop: [ALL]`、`no-new-privileges`，`cpus: 4`、`mem_limit: 1536m`、环境变量 `GOMEMLIMIT=1228MiB`（第 12 节）。
  - `stop_grace_period: 50s`，大于 `drain_delay` 与 `shutdown.timeout` 之和 45 秒；compose 默认 10 秒会中断分散关闭。
  - `nats` 与 `nats-box`（`smoke.sh` 使用）的环境变量增加 `IOT_NATS_PUSH_PASSWORD`。
- 新增 `configs/push.yaml`。
- iam 与 device 的登记：
  - `configs/iam.yaml`、`configs/device.yaml` 的 `principal_token.keys` 登记公钥 `pushdev1`（`service: push`，`principal_types: [service]`）。私钥 `keys/pushdev1.key` 只挂载给 push（`service_token.keys.pushdev1.private_key`）。
  - 调用方白名单取代码默认值：`services/iam/conf/conf.go` 的 `Internal.Callers` 增加 `push: [iam:rolePermission:resolve]`，`services/device/conf/conf.go` 增加 `push: [device:deviceTarget:resolve]`，两处 `conf_test.go` 同步。

本地没有 Ingress，客户端直接访问 push 的宿主端口。push 没有 PostgreSQL、Valkey 与对象存储账号，没有 `migrate` 一次性服务。

### B.6 PU-7：生产部署与可观测

Ingress：前缀 `/api/v1/realtime/` 转发到 push 的 8080 端口，优先于 apigw 的 `/api/`；空闲超时不小于 75 秒；关闭响应缓冲；保留 `X-Forwarded-For`。

`deploy/helm/starling` 的服务清单与调用关系是固定的，需要修改：

| 文件 | 修改 |
|---|---|
| `templates/services.yaml`、`templates/external-secrets.yaml` | 服务列表增加 `push`；push 只有 HTTP 8080 与管理端口，没有 gRPC 端口；迁移访问层排除 push |
| `templates/_pod.tpl` | 端口同上；push 使用独立的资源规格（请求 1 核 / 512 MiB，限制 4 核 / 1.5 GiB），并设置环境变量 `GOMEMLIMIT=1228MiB`。按服务覆盖资源与 `GOMEMLIMIT` 和 data、processor、script-runner 的登记是同一处修改 |
| `templates/network.yaml` | `$calls` 增加 `"push" (list "iam" "device")`；`$deps` 增加 push，列表为空（`otel`、`nats` 由模板统一追加）；网关入站放行 push 的 8080；iam 的 8080（JWKS）在 iam 入站与 push 出站两侧放行；迁移访问层排除 push |
| `templates/_helpers.tpl` | push 只取 NATS 口令与 `SERVICE_TOKEN` 私钥，不含数据库、KMS 与分页密钥；iam、device 的 `$issuers` 增加 `push` |
| `templates/ingress.yaml` | 新增：同一主机名下的 push 与 apigw 路由 |
| `values.yaml`、`values.schema.json` | `keyIDs`、`image.digests` 增加 `push`；push 的资源规格 |
| `README.md`、`test/helm/*_test.go` | 工作负载表与固定的服务列表增加 push |

`terminationGracePeriodSeconds: 60`、`maxUnavailable: 0`、`maxSurge: 1`、最少 2 个副本与 CPU 70% 的 HPA 已由现有模板满足。

新增文件：`deploy/observability/grafana/dashboards/iot-push.json`、`deploy/observability/prometheus/rules/push.rules.yaml` 与规则测试、`deploy/observability/slo/push.yaml`、`docs/ops/runbooks/push/`；`deploy/observability/prometheus/prometheus.yaml` 增加抓取任务 `push`。

### B.7 PU-8：压测环境

- 新增 `test/load/push/`。
- `docs/ops/local-environment.md` 的「本机压测环境」一节由 SIM-6 建立（[device-sdk 设计](device-sdk.md)附录 B），PU-8 在其末尾增加：

  ```markdown
  - push 停止 compose 的实例，由 `test/load/push` 以同一镜像在宿主网络上启动 1～3 个实例，依赖地址改为各服务映射到 127.0.0.1 的端口（[push 设计](../design/push.md) §17.2）。抓取目标在开始时写入 `deploy/observability/prometheus/file_sd/load-push.local.yaml`，结束时删除。
  ```
