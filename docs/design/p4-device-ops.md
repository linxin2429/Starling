# P4 设备数据与文件设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/device`（沿用现有部署单元），共享库 `protocol`、`pkg/oss`，规则动作接入 `services/rule`，设备 SDK 与模拟器 |
| 负责人与评审人 | device 设计者 / 架构组、rule、command、运维 |
| 状态与日期 | 设计已确定，2026-12-28。文件到期清理与完成并发的判定来自 [0300](../0300-tla-findings.md)，由 [0382](../0382-adr-review.md) 确认，DO-11 待实施 |
| 实施阶段 | P4，批次 1 交付见[DO-1](../0274-p4-device-operations-contracts.md)、[DO-2](../0279-p4-device-file-storage.md) |
| 关联决策 | [ADR-0060 设备影子的存储与下发](../adr/0060-device-shadow-storage-and-delivery.md)、[ADR-0056 设备请求事件](../adr/0056-device-request-events.md) |
| 契约 | [P4 跨服务契约](p4-contracts.md)，字段、权限码、durable、键与开关以它为准，本文只写 device 内部怎样实现 |
| 上游设计 | [device 服务设计](device.md)、[设备接入协议](../protocol/device-protocol-v1.md) 第 6、7.1、7.3、7.5、8.5 节 |
| 改动记录 | [0265](../0265-p4-detailed-design.md) |

## 1. 背景

一台只在夜间联网的灌溉控制器，白天收不到「把水量调到 80」的指令。运维人员要给十万台设备换一份参数文件，又不能让每台都等人点一次。设备死机后，厂家需要它上次运行的日志包。这三件事分别对应设备影子、远程配置和设备文件，协议已经定义了报文，平台目前对它们统一回 501。

- **业务场景**：保存设备离线期间的期望状态并在上线后同步。按产品发布配置文件，设备主动拉取或由任务推送。设备上传日志与图片，没有 HTTPS 能力的设备经 MQTT 分片取文件。设备上报自己的标签，用于检索与分组。
- **P3 基线**：Topic 已能识别，processor 不产出事件，device 没有相应的表、消费者和接口。`pkg/downlink` 只允许 command 与 processor 发送，`pkg/oss` 不返回对象摘要，规则动作目录里没有写影子这一种。
- **与其他专题的关系**：请求事件由 processor 产出，见[数据面](p4-dataplane.md)。通知表与派发器由[网关](p4-gateway.md)定义，影子只写入意图。批量推送配置与批量写影子由 [Jobs](p4-jobs.md) 发起。限额来自[配额与计量](p4-quota.md)，删除后的数据由[清理与注销](p4-purge.md)收回，升级包的分片下载归 [OTA](ota.md)。

## 2. 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| DO-G1 | 影子的四种写入（设备、北向、规则、任务）在同一台设备上串行生效，重复投递不改变结果 | 协议第 6 章每条规则一个用例。每个提交点之后终止进程再重投，`version` 与内容不变，设备仍收到应答 |
| DO-G2 | 期望值不丢。设备离线期间的修改在上线后同步，在线时立即下发 | 在线设备在修改提交后 2 秒内收到 `control`。离线设备连接满 5 秒后收到一次 `delta`。补发丢失时设备主动 `get` 仍能取得同样内容 |
| DO-G3 | 配置文件可以发布、拉取、经任务推送和回退 | 协议 §7.1 的用例通过。发布新版本后 60 秒内，旧任务不再推送旧版本 |
| DO-G4 | 设备文件的大小与 SHA-256 由对象存储在接收时校验，完成后内容不可替换 | 损坏、改头、换内容三种上传均失败。`complete` 不读取文件内容 |
| DO-G5 | 单台设备不能耗尽租户的存储、对象存储带宽或数据库 | 每台设备的影子大小、标签次数、上传会话数、文件总量和分片速率都有上限，超限的错误码可区分 |
| DO-G6 | 上报标签可用于检索、动态分组和任务目标，且不影响用户标签 | 设备上报后 10 秒内动态分组生效。用户标签内容不变 |
| DO-G7 | 正常负载下设备请求 99% 在 2 秒内应答 | 从接入时间到发出应答计时，见第 14 节的 SLO |

## 3. 范围与非目标

| 不做 | 原因或归属 |
|---|---|
| 影子历史版本、影子变更事件与订阅 | 没有使用方。`shadow` 事件类型按契约第 3.1 节保留不发布 |
| 命名影子（一台设备多份文档） | 协议只有一份文档，没有需求 |
| 物模型校验影子内容 | 协议规定影子与物模型属性相互独立 |
| 设备级、分组级的配置 | 协议的 `configScope` 只有 `product`。按设备差异化的参数用影子期望值 |
| 发布后自动推送给全部设备 | 误发布会立即影响整个产品。推送必须单独创建任务，可暂停、可限速 |
| 经 MQTT 分片上传、上传文件的病毒扫描、在线预览与解包 | 协议 v1 只支持 HTTPS 直传。平台不打开文件，界面与接口注明「由设备上传，未经扫描」（契约第 13 节 Q5） |
| 设备上传的文件再经分片下载发给设备 | 协议没有这一用途 |
| `req.topo`、`iot.evt.*.ota.>` 的处理 | 分别见[网关](p4-gateway.md)与 [OTA](ota.md)，与本文共用请求连接池 |

## 4. 架构

### 4.1 组件

```mermaid
flowchart LR
  subgraph access["接入与数据面"]
    DEV["设备"] <-->|"MQTT"| CON["connector"]
    CON -->|"UPLINK"| PROC["processor"]
    PROC -->|"iot.evt.{p}.req.*"| EVT[["EVENTS"]]
  end
  subgraph svc["services/device"]
    direction TB
    SRV["service<br/>device-shadow、device-request、device-file<br/>北向与内部 gRPC"]
    BIZ["biz<br/>影子合并、配置与文件状态、标签比较、分片授权"]
    DAT["data<br/>仓储、对象存储、限流、下行"]
    NTC["通知派发器<br/>（网关专题）"]
    CLN["选主清理<br/>file-cleanup.device"]
    SRV --> BIZ
    DAT --> BIZ
    NTC --> BIZ
    CLN --> BIZ
  end
  subgraph deps["依赖"]
    PG[("PostgreSQL<br/>iot_device")]
    VK[("Valkey<br/>会话只读、限流")]
    S3[("SeaweedFS<br/>iot-files")]
    IAM["iam"]
  end
  EVT --> SRV
  APIGW["apigw"] -->|"gRPC"| SRV
  RULE["rule"] -->|"WriteRuleShadow"| SRV
  CMD["command"] -->|"WriteJobShadow、BuildConfigPush"| SRV
  DAT --> PG
  DAT --> VK
  DAT -->|"预签名、HEAD、GET、PUT"| S3
  DAT -->|"授权复核、限额"| IAM
  DAT -->|"SYSTEM_REPLY、NOTIFY<br/>iot.down.{node}"| CON
  DEV -->|"HTTPS 预签名 URL"| S3
```

| 组件 | 职责 | 包 |
|---|---|---|
| 三个消费者 | 解码 `DeviceRequest`，按租户合批，调用用例，提交后应答 | `internal/service/consumer_{shadow,request,file}.go` |
| 北向服务 | `DeviceShadowService`、`ProductConfigService`、`DeviceFileService` | `internal/service/{shadow,product_config,device_file}.go` |
| 影子用例 | 文档合并、版本、重复判定，四种写入共用 | `internal/biz/shadow*.go` |
| 配置、文件、标签用例 | 状态迁移、配额、对象键、标签比较 | `internal/biz/{product_config,device_file,reported_tags}.go` |
| 分片编解码 | 二进制帧与请求校验，device、ota、SDK、模拟器共用 | `protocol/chunk` |

### 4.2 关键决策

| 决策 | 理由 |
|---|---|
| 影子存 PostgreSQL，每台设备一行，不加缓存 | 影子更新要与规则幂等记录、通知意图同事务。实测批量写入每秒数千次，见第 11 节与 [ADR-0060](../adr/0060-device-shadow-storage-and-delivery.md) |
| 影子的 `desired`、`reported` 存规范化后的 JSON 文本，不用 `jsonb` | `jsonb` 会改写数值写法，且拒绝合法的 `\u0000`。实测 16,317 字节的合法输入转成 `jsonb` 文本后为 764,247 字节，大小上限失去意义。作为 PG-17 的登记例外 |
| `device` 直接发送 `control`、`delta`，不建指令 | 影子行就是事实来源，连续修改只需发送最新内容。经 command 会产生过期的离线指令 |
| 配置发布与推送分开 | 发布只改变 `config/get` 的结果。推送由任务控制速率、失败与暂停 |
| 上传校验交给对象存储 | 摘要签入预签名头，接收时校验，完成后同一地址不能换内容。device 不搬运文件 |
| 上报标签存在设备行上 | 检索条件与范围日志都以设备行为单位，单独建表会多一次关联 |

### 4.3 设备请求的公共处理

三个消费者共用一段骨架，网关的 `req.topo` 处理函数也挂在 `device-request` 上，按 `req.<name>` 分派。

1. **核对**：subject 尾部的租户与产品、载荷的租户与产品必须一致，类型必须为 `REQUEST`。不一致时返回 `mq.Permanent`，进入 DLQ 并计数。
2. **跳过模拟**：`simulated=true` 返回 `mq.ErrSkip`。
3. **限流**：按设备与请求种类判定（第 10 节）。超限的请求应答 429，不进入事务。只判定首次投递且未超过 30 秒的消息：故障恢复后积压的消息已经得不到应答，此时拒绝会先处理旧报文、丢掉最新的上报，而设备并不知道。积压的总量由 processor 的租户额度限制。
4. **事务**：`device-shadow` 合批处理，按租户分组，每个租户一个事务，设备行按 `id` 升序加锁，某个租户失败只重投该租户的消息。`device-request`、`device-file` 逐条处理，每条请求单独一个事务。
5. **提交后应答**：`want_ack=true` 且当前时间不晚于 `receive_time` 30 秒时，经 `pkg/downlink` 的 `Reply` 发往 `node`、`connection_id`，子设备带请求中的 `gateway_id`。同一影子批次内，同一设备按投递次序发送，不同设备并发 16。逐条处理的请求和跨副本重投可能乱序，设备按请求 ID 匹配应答。超过 30 秒的请求照常执行、不应答，有两类例外，过期后直接确认、不执行：分片下载的期限为 10 秒，见第 5.6 节；`sub/register` 超过 30 秒不注册，见[网关](p4-gateway.md)第 5.2 节。
6. **应答失败不重投**。发布失败只计数。原事件重投保留 `mid` 和 `receive_time`。设备重发是新的上行，即使沿用相同 `id` 也有新的 `mid` 和接收时刻。按各业务的幂等条件与当前状态应答，结果可能改变。`sub/register` 重发必须换用新的 `id`。

业务错误（格式、版本、配额、不存在）都属于已处理，应答错误码后确认消息。对象存储不可用时应答 503 并确认，由设备重试。PostgreSQL 等其他暂时故障退避重投，超过次数进入 DLQ。

#### TLA+ 模型

[RequestDeadline](tla/device-request/RequestDeadline.tla) 检查一条请求和两次投递在处理前后过期的交错，共 24 个不同状态。特殊请求过期后不执行，全部请求过期后不应答，重投不再扣减单设备名额。三个反例分别移除执行前时限、发布前时限与首次投递条件。时间抽象为是否越过截止，业务事务和网络送达不在模型中。

### 4.4 加锁顺序

在 [device.md](device.md#61-创建设备) 的顺序上追加影子、文件与通知，任何事务只能按下列方向取锁：

产品排队锁与产品状态行 → 设备行（`id` 升序）→ 分组行 → 成员行与连接状态行 → **影子行（`device_id` 升序）→ 配置行、文件行（`id` 升序）** → 产品自动注册计数行（[设备凭据](p4-credentials.md)）→ 租户用量行 → **影子的通知行（`device_id` 升序）** → 规则范围时钟行。

影子写入对设备行只取 `FOR KEY SHARE`，与状态落库、挂载互不阻塞，但能挡住同时发生的软删除。北向编辑与上报标签以 `FOR UPDATE` 锁设备行，影子写入会等它们提交，通常只有几毫秒。

## 5. 关键流程

### 5.1 影子文档与合并规则

| 规则 | 内容 |
|---|---|
| 粒度 | 只合并 `desired`、`reported` 的顶层键。对象与数组整体替换，不逐层合并 |
| 规范化 | 写入前按 RFC 8785 规范化（`encoding/json/jsontext` 的 `Canonicalize`），之后按字节比较是否相等。`80`、`80.0`、`8e1` 视为同一个值 |
| 数值 | 绝对值超过 2^53−1 的数一律拒绝，回 6301，大整数用十进制字符串。规范化会把 `9007199254740993` 静默改成 `9007199254740992`，把 `1e400` 改成最大浮点数，所以必须在规范化之前检查 |
| 键名 | 1～64 字节，不含控制字符。字符串中孤立的代理项、重复键拒绝 |
| 上限 | `desired` 与 `reported` 各 128 键，嵌套 6 层（顶层对象算第 1 层）。16 KB 计规范化后 `desired` 与 `reported` 两段文本的字节之和，不计时间与版本。单次 `params` 超过 64 KiB 直接回 6302 |
| 顶层 `null` | `report` 与北向合并中表示删除该键。更深层的 `null` 是普通值 |
| `version` | 没有行时为 0。内容变化时加 1，一次请求同时合并 `reported` 与删除已达成的期望只加一次。清空文档后继续递增，不归零 |
| 时间 | `metadata` 记录每个键最近一次写入的时间。设备上报取 `receive_time`，平台写入取 device 的时钟。值相同的重复写入只更新时间，不加版本、不通知 |
| 期望与上报相等 | 每次提交前删除与 `reported` 相等的 `desired` 键，不论是哪一方写入。因此 `delta` 恒等于当前的 `desired`，不另存储 |

设备请求按下面的次序判定。前一步命中即结束：

| 步骤 | 条件 | 结果 |
|---|---|---|
| 1 | 设备不存在或已删除 | 404 |
| 2 | 设备已禁用 | 6901 |
| 3 | 格式或上限不符 | 6301、6302 |
| 4 | `id` 与 `SHA-256(method‖0x00‖params)` 都等于行上保存的最近一次成功写入 | 200，返回保存的版本，不重复执行 |
| 5 | 带 `params.version` 且不等于当前版本 | 6300，`data.version` 为当前版本 |
| 6 | 不带版本，且要写入的键在文档中不存在，而 `receive_time` 早于最近一次删除时间 | 6300。无法判断该键是否在这条报文之后被删除，由设备重新 `get` |
| 7 | 不带版本，键已存在且其时间晚于 `receive_time` | 跳过这个键。它已被同一设备更新的上报覆盖 |
| 8 | 其余 | 应用 |

- 第 6、7 步处理的是乱序：同一设备的两条报文可能由两个副本处理，退避重投的旧报文也会晚到。`get` 不受影响。
- 设备删除 `desired` 的键时用同样的时间比较，平台在这条报文之后写入的期望值不会被删掉。
- 北向、规则和任务的写入不按时间比较，以取得行锁的次序为准。

### 5.2 影子的四种写入

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant P as processor
  participant S as device-shadow
  participant PG as PostgreSQL
  participant N as 通知派发器
  participant C as connector
  participant U as 用户、规则或任务
  U->>PG: 合并 desired，version=8，写入 control 意图（同一事务）
  N->>PG: 领取意图并读取最新影子
  N->>C: 查会话后发 NOTIFY control（version=8）
  C-->>D: shadow/get method=control
  D->>P: shadow/update method=report，version=8
  P->>S: req.shadow
  S->>PG: 设备行 KEY SHARE，影子行 FOR UPDATE
  S->>PG: 合并 reported，删除已达成的 desired，version=9，保存 id 与摘要
  PG-->>S: 提交
  S->>C: SYSTEM_REPLY 200，data.version=9
  C-->>D: shadow/get method=reply
  Note over S,PG: 提交后、确认前崩溃：消息重投，步骤 4 命中，返回同样的 version=9
```

| 写入方 | 入口 | 幂等 | 通知 | 审计 |
|---|---|---|---|---|
| 设备 | `shadow/update` 的 `report`、`delete` | 最近请求标识、版本、键时间 | `report` 使内容变化且 `desired` 仍非空时写 `delta` 意图，`delete` 只应答 | 不写 |
| 北向 | `MergeDeviceShadowDesired` | `etag` 可选，重复执行结果相同 | `desired` 变化时写 `control` 意图 | 写，记录键名与前后版本，不记录取值 |
| 规则 | `WriteRuleShadow` | `action_id` 的写入记录 | 同上 | 不写，执行记录在 rule |
| 任务 | `WriteJobShadow` | `execution_id` 的写入记录 | 同上 | 不写，创建任务时由 command 审计 |

- 平台的三种写入不检查设备是否启用，也不要求在线。期望值保存后，设备启用并上线时再取得。
- 平台写入使 `desired` 变空时同样写 `control` 意图，设备据此放弃尚未执行的旧期望。
- 单次写入的结果超过上限时，只拒绝这一次请求，同批其他设备不受影响。

**规则写入**按下列次序执行，每一步的失败都有明确结果：

1. 查 `device_shadow_write`。已有同一 `action_id` 且摘要相同：返回原来的 `version`、`changed`、`write_time`。摘要不同：`CONFLICT`。
2. 当前时间晚于 `deadline_time`：`DEVICE_SHADOW_WRITE_EXPIRED`。
3. 用 `pkg/iamclient` 的 `GrantLeases` 复核原授权的三个代次，授权人须仍有全部数据范围。复核的权限固定为 `device:device:read` 与 `device:deviceShadow:update`，请求携带的权限集合必须包含这两项，其余权限由 rule 在派发前复核。iam 不可用返回 `UNAVAILABLE`，由规则按原动作重试。
4. 事务内插入写入记录并合并影子。唯一索引冲突说明另一次调用先提交，回滚后转第 1 步。提交前再次确认许可仍有效，期间收到撤权广播则回滚并返回 `PERMISSION_DENIED`。

规则调用超时后先查 `GetRuleShadowWrite`。有记录即成功，返回 `NOT_FOUND` 且仍在截止时间内才重新写入。成功只表示期望值已写入，不表示设备已执行。

**任务写入**一次至多 200 台，一个事务内按 `device_id` 升序加锁。授权人的权限由 command 在放行前复核，device 按请求中的 `scope`（授权人的当前范围）核对数据范围。设备不存在、已删除或不在该范围内，该项返回 `DEVICE_NOT_FOUND`。合并后超限返回 `DEVICE_SHADOW_TOO_LARGE`。逐项失败不影响其他项。`desired` 自身超过 16 KiB 或格式错误时整个请求返回 `INVALID_ARGUMENT`，由 command 暂停任务。

### 5.3 影子通知与上线补发

影子使用[网关设计](p4-gateway.md)第 5.10 节定义的 `device_notice` 表与派发器，每台设备至多一行 `kind = 'shadow'` 的记录，下称影子意图。`shadow_method` 列取 `control` 或 `delta`，`method`、`topic`、`payload` 为空，其余列按网关设计填写：

| 触发 | 写入时机 | `due_at` | `shadow_method` |
|---|---|---|---|
| 平台写入使 `desired` 变化 | 影子事务内 | 立即 | `control` |
| 设备 `report` 使内容变化且 `desired` 仍非空 | 影子事务内 | 立即 | `delta` |
| 设备上线 | `device-status` 事务末尾，写激活时间之后，针对 `MergeConnectivity` 返回的 ONLINE 设备中 `desired_count > 0` 的 | 5 秒后 | `delta` |

设备在离线防抖期内重连时，连接状态一直是 ONLINE，但新会话的 `epoch` 更大，ONLINE 事件照样写入并登记补发。断线期间因没有会话而删除的意图由此补上。

已有未发送的意图时合并为一行：`generation` 加 1，更换 `message_id`，`due_at` 取本次触发的值，`shadow_method` 只要有一次为 `control` 就保持 `control`。`expire_at` 取写入后 24 小时，内容总是最新的，晚发没有害处。派发器领取后调用影子的内容函数，传入该行与刚读到的会话条目，函数读取最新影子并返回「发送」「推迟」或「不再需要」：

| 情况 | 处理 |
|---|---|
| 没有会话 | 删除意图。下次上线会重新登记 |
| 会话连接（子设备为登录）不满 5 秒 | 把 `due_at` 改到满 5 秒的时刻，不发送。设备此时通常还没完成订阅 |
| `desired` 为空且 `shadow_method` 为 `delta` | 删除意图 |
| 其余 | 发送 `control` 或 `delta`，有效期 10 秒。`control` 含完整 `desired`、`version`，以及只有 `desired` 部分的 `metadata`，结构与影子文档相同：`{"desired":{"<键>":{"timestamp":<毫秒>}}}`。`delta` 的内容即 `desired` |
| 结果为 `WRITTEN`、`NOT_SUBSCRIBED`、`NO_SESSION` | `generation` 未变则删除，已变则立即发送新内容 |
| 节点无响应者、回执超时、`RATE_LIMITED` 等暂时错误，Valkey 或 PostgreSQL 出错 | 保留，由派发器 1 秒后重新读会话并重试。重复下发的版本相同，设备会丢弃 |

- 不保证送达。设备应在每次连接订阅完成后主动 `get`，这是同步的最终依据。
- 设备重连后，旧意图按新会话的连接时间重新计时，不会发给旧连接，因此意图里不需要保存 epoch。
- 设备应答中的 `version` 只用于下次写入的乐观锁。只有应用了 `control`、`delta` 或 `get` 返回的期望之后，设备才更新「已应用版本」。两者混用会使设备丢弃与应答版本相同的 `delta`。

### 5.4 远程配置

```mermaid
sequenceDiagram
  autonumber
  participant U as 用户
  participant DV as device
  participant S3 as 对象存储
  participant J as command
  participant D as 设备
  U->>DV: CreateProductConfig（内容 ≤ 1 MiB）
  DV->>DV: 事务：分配版本号，预留容量，写 UPLOADING 行
  DV->>S3: PUT configs/{configId}
  DV->>DV: UPLOADING 转为 DRAFT
  U->>DV: PublishProductConfig
  DV->>DV: 事务：原 ACTIVE 转为 RETIRED，本版本转为 ACTIVE，写审计
  U->>J: CreateJob（config_push，config 为配置资源名）
  J->>DV: BuildConfigPush
  DV-->>J: 公共 params、url_expire_time、refresh_time
  J->>D: NOTIFY thing/config/push
  D->>S3: HTTPS GET 预签名 URL
  D->>D: 校验 SHA-256 后应用
  Note over D,DV: 没收到推送的设备启动时发送 thing/config/get，取得同样的内容
```

- **创建**：先提交行与容量，再写对象，最后转 `DRAFT`。任何一步中断都会留下可清理的 `UPLOADING` 行，不会出现没有登记的对象。写对象失败返回 `UNAVAILABLE`。
- **发布**：先取产品排队锁的独占模式，使同一产品的创建、发布与删除串行，再更新两行。同一产品只有一个 `ACTIVE`，由部分唯一索引作最后保证。对 `RETIRED` 的版本再次发布就是回退。对 `ACTIVE` 重复发布返回当前资源，不写审计。
- **拉取**：`config/get` 的 `configScope` 不是 `product`、`getType` 不是 `file` 时回 460，没有 `ACTIVE` 版本回 6700。每次都读数据库，发布后立即生效。预签名在本地计算，不请求对象存储。
- **推送**：`BuildConfigPush` 要求配置处于 `ACTIVE`，否则返回 `DEVICE_PRODUCT_CONFIG_STATE_INVALID`。`refresh_time` 取「当前时间加 60 秒」与「URL 到期前 10 分钟」中较早的一个，command 到时重新调用。
- **换版**：发布新版本后，旧任务在下一次 `BuildConfigPush` 时得到错误并暂停，最迟 60 秒。Jobs 保证同一产品同时只有一个未结束的配置推送任务（契约第 6.1 节），用户取消旧任务后再创建新任务。旧任务在这 60 秒内推送的旧配置由新任务覆盖。
- **应答与推送增加可选字段** `fileId`，值为 `cfg-{configId}`，供没有 HTTPS 能力的设备分片下载。

### 5.5 设备文件

**到期后留一小时处理按时收到的完成请求。** 处理时延没有上界时，「按时收到就不作废」与「有限期内自动回收」无法同时保证。`device-file` 最多投递 10 次，按 MQ-49 退避累计约 8.5 分钟，加上每次处理超时或副本退出后等待 AckWait，仍在 15 分钟以内，死信又禁止重放，一小时足以覆盖正常重投。只有消费者整体停止超过约 45 分钟时，按时收到的请求才可能作废，设备按协议第 7.5 节重新上传。评审依据见 [0382](../0382-adr-review.md)。

```mermaid
sequenceDiagram
  autonumber
  participant D as 设备
  participant DV as device-file
  participant PG as PostgreSQL
  participant S3 as 对象存储
  D->>DV: op=init（文件名、大小、sha256、用途）
  DV->>PG: 设备行 FOR NO KEY UPDATE，核对会话数与单设备容量，写 PENDING，预留租户容量
  DV-->>D: uploadId、预签名 PUT、headers（含 x-amz-checksum-sha256）
  D->>S3: PUT 内容
  alt 内容与摘要不符
    S3-->>D: 400，不保存对象
  else 相符
    S3-->>D: 200
  end
  D->>DV: op=complete
  DV->>S3: HEAD（ChecksumMode=ENABLED）
  DV->>PG: 行锁内核对状态，PENDING 转为 READY
  DV-->>D: 200
```

- **init**：`fileName` 1～255 字节，不含控制字符与 `/`、`\`。`sha256` 为 64 位小写十六进制。`purpose` 匹配 `^[a-z0-9_-]{1,32}$`，缺省为 `other`。`size` 为 1 字节至 100 MB，超过回 6500。
- **重发 init**：以 `SHA-256(id‖0x00‖params)` 为键，在设备内唯一。会话仍为 `PENDING` 且未过期时返回同一 `uploadId` 与重新签名的地址，到期时间不延长，不重复预留容量。已 `READY` 回 409，已放弃或过期回 6501。
- **complete** 先核对设备和会话，再在事务外执行 HEAD。取行锁后按当前状态判定。已 `READY` 的重发回 200，行不存在、归属不匹配或已 `DELETING` 回 6501。仅对 `PENDING` 判断报文的 `receive_time`，晚于 `expire_time` 回 6501。按时收到且 HEAD 相符时转为 `READY`。对象不存在回 460 并保留会话，设备可在期限内重传后再次 `complete`。大小或摘要不符回 460，并标记删除。对象存储没有返回摘要时回 500，不改为读取内容自行计算。
- **到期与清理** 使用两个时刻。到 `expire_time` 截止接收新完成请求，超时清理到 `delete_after = expire_time + 1h` 才能把等待中的行标记删除。这一小时内，原请求可以跨过上传期限完成核验和提交。之后以行锁串行的结果为准，先标记删除时，即使报文按时收到且 HEAD 已通过，也不能恢复。先转为 `READY` 时，清理者按新的保留期限复核。按[跨服务契约 §3.2](p4-contracts.md)处理积压，超过 30 秒照常执行但不再应答。
- **abort** 在锁内将 `PENDING` 转为 `DELETING` 并回 200，即使已过期也要标记，阻止在途的 `complete` 再次启用会话。已 `DELETING` 回 200，已 `READY` 回 409。`uploadId` 不存在或不属于该设备回 6501。
- **先入库再签发**：对象键在提交后才交给设备，因此每个可能存在的对象都有对应的行。
- **删除时机**：对象在 `max(当前时间, 会话到期 + 1 小时)` 之后才删除。会话到期前开始的上传可能更晚才写完，过早删除会留下无主对象。

### 5.6 分片下载

前缀的分派由 processor 完成（契约 R4）：`fileId` 以 `fw-` 开头的归 ota，其余都到 `device-file`，包括 `fileId` 缺失或类型错误的请求，由本节给出具体错误。

1. 处理时刻晚于 `receive_time` 10 秒的请求直接确认，不读取也不应答，因为设备已经重发（契约第 3.2 节）。
2. 用 `chunk.ParseRequest` 校验。`fileId`、`offset` 缺失或任一字段类型不符回 460，`size` 省略时取 65536，`size` 不在 256～131072 或 `offset` 为负回 6401。
3. `fileId` 必须是 `cfg-{configId}`，且配置属于该设备的产品、状态为 `ACTIVE` 或 `RETIRED`，否则回 404。允许 `RETIRED` 是为了让下载中的设备在换版后能取完。
4. `offset` 不小于文件长度回 6401。
5. 整份配置（≤ 1 MiB）从对象存储读入进程内缓存，键为 `configId`，同一对象的并发读取合并为一次，缓存上限 64 MiB。
6. 编码后以 `SYSTEM_REPLY` 发送。每副本 100 片/秒，每租户 50 片/秒，超限回 429。

二进制帧由 `protocol/chunk` 提供，错误应答也使用同一格式：

| 函数 | 签名 |
|---|---|
| 解析请求 | `func ParseRequest(params []byte) (Request, error)`，`Request{FileID string; Offset int64; Size int}`。结构错误返回 `ErrInvalidRequest`（460），`size` 或 `offset` 越界返回 `ErrOutOfRange`（6401） |
| 裁剪范围 | `func (r Request) Range(length int64) (offset int64, size int, err error)`，`offset ≥ length` 返回 `ErrOutOfRange` |
| 编码分片 | `func Encode(id string, r Request, length int64, data []byte) ([]byte, error)`，自动计算 `size` 与 `crc32` |
| 编码错误 | `func EncodeError(id string, code alink.Code, msg string) ([]byte, error)` |
| 解码 | `func Decode(frame []byte) (Reply, error)`，`Reply{ID, Code, Msg, FileID, Offset, Size, Length, Data}`，校验头长、`size` 与 `crc32` |

常量为 `MinSize=256`、`MaxSize=131072`、`MaxHeader=1024`、`MaxFileID=64`。JSON 头不转义 HTML 字符，字段次序固定。以下向量已用原型代码核对：

| 编号 | 输入 | JSON 头 | 头长 | 全长 |
|---|---|---|---:|---:|
| V1 | `id=1001`，`fw-0190f3f0`，偏移 0，全文 9 字节，数据 ASCII `123456789` | `{"id":"1001","code":200,"data":{"fileId":"fw-0190f3f0","offset":0,"size":9,"fileLength":9,"crc32":"cbf43926"}}` | 110（`0x006E`） | 121 |
| V2 | `id=d-602`，`cfg-0190f3f1-0a1b-7c2d-8e3f-405162738495`，偏移 65536，全文 65792 字节，数据为 0x00 至 0xFF | `crc32` 为 `29058c73`，其余字段同上 | 150（`0x0096`） | 408 |
| V3 | `id=d-603`，错误 6401 | `{"id":"d-603","code":6401,"msg":"offset out of range"}` | 54（`0x0036`） | 56 |
| V4 | 取不到 `id`，错误 400 | `{"id":"","code":400}` | 20（`0x0014`） | 22 |

### 5.7 上报标签

- `update` 的 `params` 是 `[{"attrKey","attrValue"}]`，`delete` 是 `[{"attrKey"}]`，1～100 项，同一报文内键不能重复。键值规则复用 `protocol/tag`，`sys_` 开头的键回 460。
- 每台设备最多 100 个上报标签，键值合计 4096 字节，与用户标签分开计算，超限回 460。
- 合并后内容不变：只应答 200，不写库。
- 内容变化：`device.reported_tags` 与 `reported_tags_time` 更新，`revision` 加 1，同事务写规则范围日志与 `dom.device.device.updated`，`changed_fields` 为 `reported_tags.<key>`。范围时钟每个租户一行，锁持有到提交，因此同一租户的标签变更串行。
- 报文的 `receive_time` 早于 `reported_tags_time`：要求的结果已经成立时回 200，否则回 409，由设备重报。内容不变的上报不更新 `reported_tags_time`，由此留下的乱序情形见第 19 节 DO-Q5。
- `revision` 增加会使用户手中设备资源的 `etag` 失效，用户更新时收到 `CONFLICT` 并重读。内容比较与单设备限流把发生次数降到最低。

检索字段为 `reported_tags.<key>`，运算符与 `tags.<key>` 相同，同样不建索引。标签由设备自行上报，被攻破的设备可以把自己移入或移出按它筛选的分组。用于告警范围、权限范围的分组应使用用户标签，接口文档写明。

### 5.8 规则动作 `write_shadow`

规则定义中新增 `RuleShadowAction`，只有 `selector`（固定设备或当前设备），键值沿用动作节点的 `inputs`：1～32 个顶层标量键，键名 `^[a-z][a-z0-9_]{0,31}$`。日期与时长按毫秒整数写入，资源引用类型在编译时拒绝。规则只能写入或覆盖期望键，不能删除。

| 位置 | 改动 |
|---|---|
| `pkg/ruleengine` 的 `definition.go`、`catalog.go`、`action_check.go` | 新增 `WriteShadow` 种类与目录项，权限为 `device:deviceShadow:update`。编译时要求目标、至少一个输入、不允许 `method`，完成条件只接受「已受理」。`compile_test.go` 中以 `SHADOW` 作为未知动作的用例换成其他名称 |
| `services/rule/internal/service/engine/action.go` | proto 与内部动作互转 |
| `biz/catalog`：`binding.go`、`resolve.go`、`preview.go`、`targets.go`、`selection.go` | 把「目标是设备」的判断从 `isCommand` 中分出为 `targetsDevice`，指令四种与 `WriteShadow` 都为真。目标可见性、成员段、数据范围的检查对两者一致 |
| `biz/catalog`：`models.go`、`authority.go` | `modelReferences` 对 `WriteShadow` 只要求目标设备的产品已冻结，不要求物模型。`compatibleModel` 与 `verifyRisk` 仍只对指令执行，影子不受物模型约束 |
| `biz/catalog/grants.go` | 发布者须有 `device:deviceShadow:update` 与 `device:device:read` |
| `biz/catalog/catalog.go`、`biz/workflow/rollout.go` | 与指令、转发一样受对外动作的租户开关控制 |
| `biz/workflow/actions.go`、`dispatch.go` | 结果未知时先查询再重发。剩余时间不足 2 秒不再派发 |
| `data/workflow/prepare.go`、`remote.go` | 首次派发前冻结规范化的 `desired`，数值超过 2^53−1 时记为准备失败。调用 `WriteRuleShadow`、`GetRuleShadowWrite`，超时 3 秒 |

固定目标的动作不产生反馈边：影子不是规则的输入。设备收到期望后再上报属性、又触发同一规则的循环无法静态识别，靠规则的冷却时间和「相同取值不加版本、不通知」限制。

### 5.9 SDK 与模拟器

SDK 收到 `shadow/get`、`config/push` 时不再触发 `DownlinkIgnored`，改为交给已注册的处理函数。没有注册时行为不变。

| 接口（`sdk/device-go`） | 行为 |
|---|---|
| `GetShadow(ctx)`、`ReportShadow(ctx, values, opts...)`、`DeleteShadow(ctx, keys, opts...)` | 等待应答，返回文档或版本。`WithShadowVersion(n)` 启用乐观锁，6300 返回 `*ShadowConflictError` 并带当前版本 |
| `HandleShadow(fn)` | `control`、`delta` 仅在版本大于已应用版本时回调。每次连接订阅完成后自动 `get`，`desired` 非空时回调，不受已应用版本限制，因为期望仍在说明上次的上报没有生效。回调返回成功后更新已应用版本，不自动上报 |
| `GetConfig(ctx)`、`HandleConfig(fn)`、`DownloadConfig(ctx, info, w)` | 下载后校验 `sign`，不符时返回错误，应用不得使用已写出的内容。没有 `HTTPClient` 时用分片下载 |
| `UploadFile(ctx, File)` | 依次执行 `init`、PUT、`complete`，原样使用返回的 `method`、`url`、`headers`。失败时 `abort` |
| `DownloadChunks(ctx, fileID, length, w)` | 在途至多 2 片，校验 `crc32`，429 与超时按退避重取当前片 |
| `UpdateTags(ctx, tags)`、`DeleteTags(ctx, keys...)` | 等待应答 |
| `SyncTime(ctx)`，由选项 `WithTimeSync()` 启用 | 启用后随连接订阅 `/ext/ntp/{pk}/{dn}/response`。按协议 §7.2 的公式返回平台时间与本机时钟的差值，不修改系统时钟 |
| `ReportLogs(ctx, entries...)` | 每次 1～40 条，等待应答。收到 412 后直接返回错误，下次上线前不再发送 |

模拟器新增动作 `shadow_report`、`shadow_sync`、`config_get`、`file_upload`、`file_download`、`tag_report`、`time_sync`、`log_report`，以及场景 `p4-device-ops`。结束时用北向接口逐台核对影子版本与内容、标签、文件大小与摘要。

## 6. 状态机

### 6.1 期望键

```mermaid
stateDiagram-v2
  state "没有期望" as None
  state "待设备执行" as Pending
  [*] --> None
  None --> Pending: 平台写入且与 reported 不等
  Pending --> Pending: 平台改为其他值
  Pending --> None: 设备上报相等的值
  Pending --> None: 平台改为与 reported 相等的值，或删除该键
  Pending --> None: 设备删除该键
```

| 迁移 | 触发者 | 条件 | 副作用 |
|---|---|---|---|
| 没有 → 待执行 | 北向、规则、任务 | 规范化后与 `reported` 不等 | `version` 加 1，`control` 意图 |
| 待执行 → 待执行 | 同上 | 内容不同 | 同上，未发送的意图合并 |
| 待执行 → 没有（达成） | 设备 `report` | 规范化后相等 | 与本次上报合计加 1。其余期望非空则写 `delta` 意图 |
| 待执行 → 没有（撤回） | 北向 | 顶层 `null`，或新值等于 `reported` | `version` 加 1，`control` 意图 |
| 待执行 → 没有（设备删除） | 设备 `delete` | 版本相符，或键时间不晚于 `receive_time` | `version` 加 1，只应答 |

### 6.2 产品配置

```mermaid
stateDiagram-v2
  state "上传中 UPLOADING" as Uploading
  state "草稿 DRAFT" as Draft
  state "生效 ACTIVE" as Active
  state "已替换 RETIRED" as Retired
  state "删除中 DELETING" as Deleting
  [*] --> Uploading: 创建
  Uploading --> Draft: 对象写入成功
  Uploading --> Deleting: 超过 1 小时未完成，或产品清理
  Draft --> Active: 发布
  Active --> Retired: 发布同产品的其他版本
  Retired --> Active: 再次发布（回退）
  Draft --> Deleting: 删除，或产品清理
  Retired --> Deleting: 删除，或产品清理
  Active --> Deleting: 仅产品清理
  Deleting --> [*]: 对象删除后删除行、退还容量
```

| 迁移 | 触发者 | 条件 | 副作用 |
|---|---|---|---|
| 新建 → 上传中 | 用户 | 产品存在且没有墓碑，版本数未满，容量足够 | 分配 `version`，预留 `size` |
| 上传中 → 草稿 | 创建请求 | 行仍为 `UPLOADING` | 审计 `created` |
| 草稿、已替换 → 生效 | 用户 | 全部数据范围，产品没有墓碑 | 原生效版本转已替换，审计 `published` |
| 草稿、已替换 → 删除中 | 用户 | 不是生效版本 | `delete_after = now + config.url_ttl + 1h`（默认 2 小时），已签发的地址到期后才删对象。审计 `deleted` |
| 上传中 → 删除中 | 清理任务 | 创建超过 1 小时 | `delete_after = now` |
| 上传中、草稿、生效、已替换 → 删除中 | 产品清理 | 产品已删除，经[清理流程](p4-purge.md)核实 | `delete_after` 同用户删除，不再签发地址 |

### 6.3 设备文件

```mermaid
stateDiagram-v2
  state "等待上传 PENDING" as Pending
  state "可用 READY" as Ready
  state "删除中 DELETING" as Deleting
  [*] --> Pending: init
  Pending --> Ready: complete 且大小、摘要相符
  Pending --> Deleting: abort、摘要不符、到清理时刻、设备清理
  Ready --> Deleting: 用户删除、超过保留期、设备清理
  Deleting --> [*]: 对象删除后删除行、退还容量
```

| 迁移 | 触发者 | 条件 | 副作用 |
|---|---|---|---|
| 新建 → 等待上传 | 设备 | 会话数、单设备容量、租户容量未超 | 预留 `size`，`expire_time = now + 1h` |
| 等待上传 → 可用 | 设备 `complete` | 报文的 `receive_time ≤ expire_time`，HEAD 相符 | `ready_time`，`delete_after = now + 保留期` |
| 等待上传 → 删除中 | 设备、清理任务、设备清理 | 主动放弃、内容不符、已到 `delete_after`，或设备已删除 | 保持 `delete_after = expire_time + 1h` |
| 可用 → 删除中 | 用户、清理任务、设备清理 | 数据范围内可见、到期，或设备已删除 | `delete_after = max(now, expire_time + 1h)`，用户删除写审计 |

## 7. 数据模型

### 7.1 实体关系

关系均为逻辑关联，没有物理外键。`device_notice` 由[网关设计](p4-gateway.md)定义，此处只画出影子使用的部分。

```mermaid
erDiagram
  device ||--o| device_shadow : "device_id"
  device ||--o{ device_shadow_write : "device_id"
  device ||--o{ device_file : "device_id"
  device ||--o| device_notice : "device_id"
  device_product_state ||--o{ product_config : "product_id"
  device_tenant_usage ||--o{ device_file : "tenant_id 计量"
  device_tenant_usage ||--o{ product_config : "tenant_id 计量"
  device {
    uuid id PK
    jsonb reported_tags "新增列"
    timestamptz reported_tags_time "新增列"
  }
  device_shadow {
    uuid id PK
    uuid device_id UK
    bigint version
    text desired
    text reported
    integer desired_count
  }
  device_shadow_write {
    uuid id PK
    text source
    uuid request_id UK
    bytea request_digest
    bigint version
  }
  device_notice {
    uuid id PK
    text kind "shadow"
    uuid device_id UK "仅影子行唯一"
    text shadow_method "control 或 delta"
    bigint generation
  }
  product_config {
    uuid id PK
    uuid product_id
    integer version
    text state
    text object_key
  }
  device_file {
    uuid id PK
    uuid device_id
    text state
    bytea request_key UK
    text object_key
  }
  device_product_state {
    uuid product_id UK
    integer config_version_seq "新增列"
  }
  device_tenant_usage {
    uuid tenant_id UK
    bigint file_bytes "新增列"
  }
```

### 7.2 表结构

所有新表都有 `id uuid`（UUIDv7，主键）、`tenant_id uuid NOT NULL`、`created_at`、`updated_at timestamptz NOT NULL`、`created_by`、`updated_by text NOT NULL`，启用并强制 RLS（策略与现有表相同），每列写 COMMENT，不分区。下表只列其余列。

**`device_shadow`**，每台设备至多一行，首次写入时创建。`fillfactor = 85`，没有索引包含会变化的列，更新可走 HOT。

| 列 | 类型与默认 | 约束与说明 |
|---|---|---|
| `device_id` | `uuid NOT NULL` | `uk_device_shadow_device`（`tenant_id, device_id`） |
| `version` | `bigint NOT NULL DEFAULT 0` | `>= 0` |
| `desired`、`reported` | `text NOT NULL DEFAULT '{}'` | 规范化 JSON。`IS JSON OBJECT`，`octet_length(desired) + octet_length(reported) <= 16384` |
| `desired_count` | `integer NOT NULL DEFAULT 0` | 0～128，上线补发据此筛选 |
| `desired_times`、`reported_times` | `jsonb NOT NULL DEFAULT '{}'` | 键 → 毫秒时间戳，键集合与文档一致。`jsonb_typeof = 'object'`，文本各 `<= 20480` 字节 |
| `reported_delete_time` | `timestamptz` | 最近一次删除 `reported` 键的 `receive_time`，用于第 5.1 节第 6 步 |
| `last_request_id` | `text` | ≤ 64 字节，最近一次成功的设备写入 |
| `last_request_digest` | `bytea` | 32 字节，与 `last_request_id`、`last_request_version` 同时为空或同时有值 |
| `last_request_version` | `bigint` | 当时返回的版本 |

**`device_shadow_write`**，规则与任务写入的幂等记录，创建后只读，保留 7 天。

| 列 | 类型 | 约束与说明 |
|---|---|---|
| `source` | `text NOT NULL` | `RULE`、`JOB` |
| `request_id` | `uuid NOT NULL` | `action_id` 或 `execution_id`。`uk_device_shadow_write_request`（`tenant_id, source, request_id`） |
| `request_digest` | `bytea NOT NULL` | 32 字节，`SHA-256(device_id ‖ 规范化 desired)` |
| `device_id` | `uuid NOT NULL` | `idx_device_shadow_write_device`（`tenant_id, device_id`），供清理 |
| `reference_id` | `uuid NOT NULL` | 规则 ID 或任务 ID，供排查 |
| `version`、`changed` | `bigint NOT NULL`、`boolean NOT NULL` | 首次执行的结果 |

另有 `idx_device_shadow_write_expiry`（`created_at, tenant_id`）供过期清理。规则动作最迟在签发后 24 小时截止，另有 72 小时对账，7 天有余量。任务通常在 60 秒租约内以同一 `execution_id` 重做。写入成功而结果未记录的一批恰好遇到任务暂停、且暂停超过 7 天时，恢复后会再写一次同样的期望值。

**`product_config`**

| 列 | 类型与默认 | 约束与说明 |
|---|---|---|
| `product_id` | `uuid NOT NULL` | `uk_product_config_version`（`tenant_id, product_id, version`）。`uk_product_config_active`（`tenant_id, product_id`）`WHERE state = 'ACTIVE'` |
| `version` | `integer NOT NULL` | 产品内从 1 递增，不复用，只用于展示 |
| `description` | `text NOT NULL DEFAULT ''` | ≤ 256 字符 |
| `state` | `text NOT NULL` | `UPLOADING`、`DRAFT`、`ACTIVE`、`RETIRED`、`DELETING` |
| `size_bytes` | `integer NOT NULL` | 1～1048576 |
| `sha256` | `text NOT NULL` | 64 位小写十六进制 |
| `object_key` | `text NOT NULL` | `{tenantId}/device/configs/{id}` |
| `publish_time` | `timestamptz` | 最近一次发布 |
| `delete_after` | `timestamptz` | 仅 `DELETING` 有值 |
| `revision` | `bigint NOT NULL DEFAULT 1` | 生成 `etag` |

`idx_product_config_cleanup`（`state, updated_at, tenant_id`）`WHERE state IN ('UPLOADING','DELETING')`。

**`device_file`**

| 列 | 类型与默认 | 约束与说明 |
|---|---|---|
| `product_id`、`device_id` | `uuid NOT NULL` | `idx_device_file_device`（`tenant_id, device_id, created_at DESC, id DESC`），列表与单设备合计都用它 |
| `file_name` | `text NOT NULL` | 1～255 字节 |
| `purpose` | `text NOT NULL` | ≤ 32 字节 |
| `size_bytes` | `bigint NOT NULL` | 1～104857600 |
| `sha256` | `text NOT NULL` | 64 位小写十六进制 |
| `object_key` | `text NOT NULL` | `{tenantId}/device/files/{id}` |
| `state` | `text NOT NULL` | `PENDING`、`READY`、`DELETING` |
| `request_key` | `bytea NOT NULL` | 32 字节。`uk_device_file_request`（`tenant_id, device_id, request_key`） |
| `expire_time` | `timestamptz NOT NULL` | 上传会话到期 |
| `ready_time` | `timestamptz` | `READY` 之后有值 |
| `delete_after` | `timestamptz NOT NULL` | `PENDING` 时等于 `expire_time + 1h` |

`idx_device_file_cleanup`（`delete_after, tenant_id`）。

**既有表的变化**

| 表 | 变化 |
|---|---|
| `device` | 新增 `reported_tags jsonb NOT NULL DEFAULT '{}'`（`jsonb_typeof = 'object'`）与 `reported_tags_time timestamptz`。不建索引，理由同用户标签（[ADR-0038](../adr/0038-no-leakproof-on-builtin-functions-under-rls.md)） |
| `device_product_state` | 新增 `config_version_seq integer NOT NULL DEFAULT 0`。创建配置时先取产品排队锁的独占模式，没有行时按现有 `ShareProduct` 的写法补建，再读墓碑并加 1 |
| `device_tenant_usage` | 新增 `file_bytes bigint NOT NULL DEFAULT 0 CHECK (file_bytes >= 0)`，含配置与设备文件，自预留起计入，删除行时退还。device 的 `BatchGetTenantUsage` 以 `file_storage_bytes_per_tenant` 返回这一列（[配额与计量](p4-quota.md)） |
| `device_scope_change` | `image` 的上限由 32768 放宽到 65536 字节。前后两份像各含两组标签，取值全部需要转义时最坏约 35 KB（推算：4 组，每组键值 4096 字节转义后约 8.8 KB）。`ListRuleScopeChanges` 的单页上限由 256 条降为 128 条，否则 256 条最坏约 5 MiB（推算），超过 rule 侧 gRPC 默认的 4 MiB 接收上限 |

### 7.3 迁移与平台任务

| 迁移 | 内容 |
|---|---|
| `create_device_shadow`、`create_device_shadow_write`、`create_product_config`、`create_device_file` | 建表、索引、COMMENT、RLS |
| `add_device_reported_tags`、`add_product_config_version`、`add_tenant_file_bytes` | 加列，常量默认值不重写表 |
| `widen_device_scope_image` | 同一语句内删除旧约束并以 `NOT VALID` 建新约束，随后单独 `VALIDATE` |
| Go 迁移 `file_cleanup_grants` | 平台账号对 `device_file`、`product_config`、`device_shadow_write` 只有清理所需列的 `SELECT`，策略仅在 `app.bypass_rls = on` 时放行 |

平台任务 `file-cleanup.device` 选主运行，每分钟一轮，登记到 [device.md](device.md#83-平台任务pg-28) 与 PG-28 清单：

1. 平台账号按 `delete_after`、`updated_at`、`created_at` 枚举有到期记录的租户，每轮至多 100 个，记审计。
2. 用应用账号逐租户处理，文件与配置每批 200 个，按 `id` 升序加锁。在锁内重新检查状态和时间。`PENDING`、`READY` 都只在 `delete_after ≤ now` 时转 `DELETING`，不能因为同一租户有其他行到期就按 `expire_time` 提前标记。`UPLOADING` 超过 1 小时也转 `DELETING`。
3. `delete_after` 已到的 `DELETING`：先删除对象（不存在也算成功），再在一个事务内删除行并退还 `file_bytes`。两步之间崩溃时下一轮重做，删除对象可重复执行。
4. 分批删除 7 天前的 `device_shadow_write`，每批 1000 行。
5. 各租户轮流执行一批，直到没有到期记录或本轮满 50 秒。清理速度因此由对象存储与数据库决定，不受每轮批数限制。

**与删除流程的配合**（[清理与注销](p4-purge.md)）：

- 设备清理用应用账号把该批设备的 `device_file` 置为 `DELETING`，由上面的任务删除对象、删行并退还用量。`device_shadow`、`device_shadow_write`、`device_notice` 由清理角色直接删行。
- 产品清理用应用账号把该产品的 `product_config`（含 `ACTIVE`）置为 `DELETING`，之后相同。对象与行全部删除后 device 才上报完成。
- 租户注销不逐行转状态：先按前缀删除 `iot-files/{tenantId}/device/` 的对象，再直接删行。租户此时至少已停用 15 天，没有仍然有效的上传地址。同时运行的清理任务发现行或用量行已不存在时跳过。
- 恢复对象存储后重做的设备级、产品级清理（轮次大于 1）另外列举 `iot-files/{tenantId}/device/`，删除没有对应行的对象，规则见[清理与注销](p4-purge.md)第 5.5 节。

### 7.4 Valkey 与对象存储

键与身份见契约第 8 节。本专题使用的限速键为 `iot:rl:device:<kind>:<tenant32>:{<device32>}`，`<kind>` 取 `shadow`、`tag`、`file`，由 `pkg/ratelimit` 写入，空闲后自动过期。会话只经 `pkg/session` 读取。

| 对象 | 写入者 | Content-Type | 删除 |
|---|---|---|---|
| `iot-files/{tenantId}/device/configs/{configId}` | device（`Put`） | `application/octet-stream` | 第 7.3 节 |
| `iot-files/{tenantId}/device/files/{uploadId}` | 设备（预签名 PUT） | 同上 | 第 7.3 节 |

共享库 `pkg/oss` 已在 [DO-2](../0279-p4-device-file-storage.md) 增加以下能力。

- `PutURLOptions.SHA256` 接受 64 位小写十六进制，转成 Base64 后签入 `x-amz-checksum-sha256` 并随 `Headers` 返回。`Head` 请求 `ChecksumMode=ENABLED`，`ObjectInfo.SHA256` 返回同样的十六进制格式。对象缺少完整摘要时该字段为空。
- `PresignGetWithOptions` 的 `ContentDisposition` 和 `ContentType` 可覆盖两个下载响应头。无需覆盖时可继续调用 `PresignGet`。预签名有效期取 1 秒到 7 天，向下取整到秒。
- `GetRange(ctx, key, offset, size)` 从零起算的偏移读取恰好 `size` 字节，单次不超过 32 MiB。调用方按文件大小裁剪最后一段。错段和短读均返回错误，供 [OTA](ota.md) 的分片下载与升级包核对使用。

## 8. API

### 8.1 北向方法

proto 为 `api/proto/iot/device/v1/` 下的 `device_shadow_service.proto`、`product_config_service.proto`、`device_file_service.proto`。主体均为 USER、APP。

| RPC | HTTP | 权限码 | 审计 | `request_id` | 可回放 |
|---|---|---|---|---|---|
| `GetDeviceShadow` | `GET /api/v1/{name=devices/*/shadow}` | `device:deviceShadow:read` | — | — | — |
| `MergeDeviceShadowDesired` | `POST /api/v1/{name=devices/*/shadow}:mergeDesired` | `device:deviceShadow:update` | 是 | 是 | 是 |
| `ListProductConfigs` | `GET /api/v1/{parent=products/*}/configs` | `device:productConfig:read` | — | — | — |
| `GetProductConfig` | `GET /api/v1/{name=products/*/configs/*}` | `device:productConfig:read` | — | — | — |
| `CreateProductConfig` | `POST /api/v1/{parent=products/*}/configs` | `device:productConfig:create` | 是 | 是 | 是 |
| `PublishProductConfig` | `POST /api/v1/{name=products/*/configs/*}:publish` | `device:productConfig:publish` | 是 | 是 | 是 |
| `DeleteProductConfig` | `DELETE /api/v1/{name=products/*/configs/*}` | `device:productConfig:delete` | 是 | — | 是 |
| `GenerateProductConfigDownloadUrl` | `POST /api/v1/{name=products/*/configs/*}:generateDownloadUrl` | `device:productConfig:read` | 是 | 是 | 否 |
| `ListDeviceFiles` | `GET /api/v1/{parent=devices/*}/files` | `device:deviceFile:read` | — | — | — |
| `GetDeviceFile` | `GET /api/v1/{name=devices/*/files/*}` | `device:deviceFile:read` | — | — | — |
| `GenerateDeviceFileDownloadUrl` | `POST /api/v1/{name=devices/*/files/*}:generateDownloadUrl` | `device:deviceFile:download` | 是 | 是 | 否 |
| `DeleteDeviceFile` | `DELETE /api/v1/{name=devices/*/files/*}` | `device:deviceFile:delete` | 是 | — | 是 |

- `MergeDeviceShadowDesired` 是合并而不是替换，且影子的键名可以含点号，无法用 `FieldMask` 表示，因此使用自定义方法。请求为 `name`、`desired`（`google.protobuf.Struct`，1～128 个顶层键，`null` 表示删除）、可选 `etag`、`request_id`。`etag` 与当前版本不符返回 `CONFLICT`。
- `DeviceShadow` 含 `name`、`desired`、`reported`、两组键的更新时间、`version`、`update_time`、`etag`。没有行时返回版本 0 的空文档，不返回 404。
- `CreateProductConfigRequest` 为 `parent`、`product_config`（只接受 `description`）、`content`（`bytes`，1～1048576 字节）、`request_id`。内容不解析、不校验格式。返回处于 `DRAFT` 的资源。
- 配置影响产品下全部设备，创建、发布、删除要求调用者的数据范围为全部，否则返回 `PERMISSION_DENIED`。读取不受部门限制，产品本身是租户级资源。
- 影子与文件先按设备的数据范围核对可见性。范围之外的设备再查资源授权（[IAM](p4-iam.md) 第 5.7 节）：读取影子、列出与查看文件、签发文件下载地址按 `READ`，`MergeDeviceShadowDesired` 按 `CONTROL`，`DeleteDeviceFile` 不参与授权。都不满足时返回 `DEVICE_NOT_FOUND`。文件不属于路径中的设备返回 `DEVICE_FILE_NOT_FOUND`。
- 配置的资源名为 `products/{product}/configs/{config}`，Jobs 的 `config_push` 参数使用同一名称。
- `ListDeviceFiles` 只返回 `READY` 的文件，按创建时间倒序，用 `page_token` 翻页，`page_size` 默认 50、至多 200，可按 `purpose` 精确筛选。`ListProductConfigs` 不返回 `UPLOADING`、`DELETING`，每个产品至多 100 条，一页返回。
- 下载地址有效 15 分钟，强制 `attachment` 与 `application/octet-stream`，文件名按 RFC 5987 编码。响应字段标为机密，不可回放。直接下载不经过平台，只能审计地址的签发。
- 既有 `Device` 增加只读的 `reported_tags`，只在 `GetDevice` 返回。`ListDevices` 不返回：500 台设备再加一组标签最坏约 4.7 MiB（推算），超过 apigw 的 4 MiB 接收上限。字段注释写明。

### 8.2 内部方法

权限码与调用方见契约第 4.2 节，`internal.callers` 默认值按该节登记，三个写方法与 `GetRuleShadowWrite` 列入独占名单。

| RPC | 请求 | 响应 | 超时与重试 |
|---|---|---|---|
| `WriteRuleShadow` | `tenant_id, rule_id, version_id, action_id, device_id, desired, deadline_time, root_mid, causation_mid, hop(1..8), grant{authorizer_id, tenant_epoch, principal_epoch, grant_epoch, required_permissions, membership_digest}` | `device_id, version, changed, write_time` | 3 s。结果未知先查询 |
| `GetRuleShadowWrite` | `tenant_id, action_id` | 同上，没有记录返回 `NOT_FOUND` | 1 s，可重试 |
| `WriteJobShadow` | `tenant_id, job_id, scope(TargetScope), desired, items[1..200]{execution_id, device_id}` | 同序 `{execution_id, version, changed, error_reason}` | 3 s，可重试 |
| `BuildConfigPush` | `tenant_id, product_id, config_id` | `params_json(bytes), url_expire_time, refresh_time, size_bytes` | 3 s，可重试 |

- 两个写方法的 `desired` 为 `bytes`，内容是 JSON 对象文本，至多 16 KiB，与影子文档的上限一致。
- `params_json` 是 `config/push` 的 `params` 对象，由 command 原样放入报文。
- `WriteJobShadow` 按 `scope` 在数据库内判定可见性，与 `ResolveDeviceTargets` 使用同一套条件。
- 既有 `ResolveDeviceTargets` 按契约第 4.2 节为 Jobs 增加两项。`candidate_device_ids` 与 `filter` 或 `group` 在同一条查询中取交集，与其他目标种类同用时返回 `INVALID_ARGUMENT`，并计入分页令牌的目标摘要。目标为分组时，首页的 `group` 取自同一快照事务读到的分组行，`creator` 为创建者。

### 8.3 错误原因

`DeviceErrorReason` 追加以下值，编号使用 60～79 段，合并时被占用则顺延。设备码由 `protocol/alink` 的专用映射给出，未列出的按状态码换算。

| reason | gRPC | 设备码 | 场景 |
|---|---|---|---|
| `DEVICE_SHADOW_VERSION_CONFLICT = 60` | `ABORTED` | 6300 | 设备携带的版本不是当前版本，或无版本写入无法判定先后。metadata `version` |
| `DEVICE_SHADOW_INVALID = 61` | `INVALID_ARGUMENT` | 6301 | 结构、键名、数值、层数或键数不符。metadata `rule` |
| `DEVICE_SHADOW_TOO_LARGE = 62` | `FAILED_PRECONDITION` | 6302 | 合并后超过 16 KB，或 `params` 超过 64 KiB |
| `DEVICE_SHADOW_WRITE_EXPIRED = 63` | `FAILED_PRECONDITION` | — | 规则动作已过截止时间 |
| `DEVICE_PRODUCT_CONFIG_NOT_FOUND = 64` | `NOT_FOUND` | 6700 | 配置不存在，或产品没有生效版本 |
| `DEVICE_PRODUCT_CONFIG_STATE_INVALID = 65` | `FAILED_PRECONDITION` | — | 删除生效版本，推送非生效版本。metadata `state` |
| `DEVICE_FILE_NOT_FOUND = 66` | `NOT_FOUND` | 404 | 文件不存在、不可见，或分片请求的文件未授权给该设备 |
| `DEVICE_FILE_UPLOAD_NOT_FOUND = 67` | `NOT_FOUND` | 6501 | 上传会话不存在、已放弃或过期 |
| `DEVICE_FILE_TOO_LARGE = 68` | `INVALID_ARGUMENT` | 6500 | 单个文件超过上限 |
| `DEVICE_FILE_QUOTA_EXCEEDED = 69` | `FAILED_PRECONDITION` | 412 | 租户或单设备容量不足。metadata `quota`（`file_storage_bytes_per_tenant`、`file_bytes_per_device` 或 `files_per_device`）、`limit` |
| `DEVICE_FILE_CONTENT_MISMATCH = 70` | `INVALID_ARGUMENT` | 460 | 对象不存在，或大小、摘要不符 |
| `DEVICE_FILE_RANGE_INVALID = 71` | `OUT_OF_RANGE` | 6401 | 偏移越界 |

北向创建配置时容量不足返回公共的 `QUOTA_EXCEEDED`（`quota=file_storage_bytes_per_tenant`），版本数已满返回 `QUOTA_EXCEEDED`（`quota=configs_per_product`），metadata 同样带 `limit`。设备侧不复用 `QUOTA_EXCEEDED`，它在协议中映射为 6900，只表示日消息配额用尽或动态注册时设备数超限。

**兼容性**：全部为新增服务、方法、字段与枚举值，`buf breaking` 应无报告。

## 9. 事件

| 流 | durable | 过滤 | 幂等方式（MQ-32） | 参数 |
|---|---|---|---|---|
| `EVENTS_{p}` | `device-shadow` | `iot.evt.*.req.shadow.>` | 版本条件更新，最近请求标识 | 批 50，凑批 50 ms，每分区并发 1，AckWait 30 s，处理 10 s，MaxDeliver 20，MaxAckPending 500 |
| `EVENTS_{p}` | `device-request` | 契约第 7.3 节 | `config` 只读，`tag` 内容比较，`topo` 见[网关设计](p4-gateway.md) | 与网关共用：逐条处理，拉取 8，每分区并发 8，AckWait 30 s，处理 10 s，MaxDeliver 8，MaxAckPending 128 |
| `EVENTS_{p}` | `device-file` | `iot.evt.*.req.file.>` | 会话状态，下载只读 | 逐条处理，拉取 10，每分区并发 2，AckWait 30 s，处理 10 s，MaxDeliver 10，MaxAckPending 64 |

- `MaxAckPending` 按至多 4 个副本计算：500 ≥ 4 ×（50 + 50），128 ≥ 4 ×（8 + 8），64 ≥ 4 ×（10 + 2），余量供退避中的消息。`device-request` 并发高于请求连接池，超出的在池中等待，不占用北向与状态落库的连接。
- 三个 durable 都登记到首次就绪检查。EVENTS 按兴趣保留，消费者未建立时消息不会补发。
- 生产：`dom.device.device.updated` 增加 `reported_tags.<key>`，审计动作为 `audit.device.device_shadow.updated`、`audit.device.product_config.{created,published,deleted,download_url_generated}`、`audit.device.device_file.{deleted,download_url_generated}`。影子、配置与文件不发布领域事件，目前没有消费者。
- 新增三个 core 订阅，由 `GrantLeases` 使用：`dom.iam.app.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`。丢失时租约到期后重新复核。

**顺序**：不依赖投递顺序。影子按版本与 `receive_time` 判定，标签按 `receive_time` 判定，配置与文件按状态判定。DLQ 重放允许与否见契约第 7.3 节：影子与标签重放的旧报文会被第 5.1、5.7 节的时间规则跳过，文件请求的会话与应答连接早已失效，因此禁止。

## 10. 配置

| 键 | 默认 | 范围 | 说明 |
|---|---|---|---|
| `request_db.max_conns` | 16 | 12～64 | 三个消费者、`device-ota` 与通知派发器共用的连接池，账号同业务池，避免占用原有的 24 个连接 |
| `cache.*` | `pkg/cache` 默认 | — | 新增 Valkey 连接，用户 `device`，与[设备凭据](p4-credentials.md)的注册限速共用 |
| `oss_files.bucket` | `iot-files` | 固定 | 与 `oss` 共用端点和凭据 |
| `shadow.online_delay` | 5s | 1s～60s | 连接满多久后补发 |
| `shadow.write_limit` | 1 次/秒，突发 20 | 速率 1～10 | 单设备 `report`、`delete`，`get` 不限 |
| `reported_tag.write_limit` | 10 次/分，突发 20 | — | 单设备 |
| `file.init_limit` | 6 次/分，突发 10 | — | 单设备 |
| `file.max_bytes` | 104857600 | 1～104857600 | 单文件 |
| `file.pending_per_device` | 5 | 1～20 | 状态为 `PENDING` 且未到期的上传会话，超限回 429 |
| `file.count_per_device`、`file.bytes_per_device` | 1000、1 GiB | 1～10000、1 MiB～100 GiB | 含删除中的行，超限回 412 |
| `file.session_ttl` | 1h | 10m～6h | 同时是上传地址的有效期 |
| `file.retention` | 720h | 24h～8760h | 设备文件保留期（契约 Q5） |
| `file.download_url_ttl` | 15m | 1m～1h | 北向下载地址 |
| `config.url_ttl` | 1h | 30m～6h | 下发给设备的地址 |
| `config.versions_per_product` | 100 | 1～1000 | |
| `chunk.replica_limit`、`chunk.tenant_limit` | 100、50 片/秒，突发 200、100 | — | 进程内限流 |
| `chunk.cache_bytes` | 67108864 | 1 MiB～512 MiB | 配置对象缓存 |

16 KB、128 键、6 层、30 秒应答期限、分片大小由协议或契约固定，不做成配置。单设备限流存于 Valkey，故障时经 `pkg/ratelimit.Fallback` 改用进程内限流，参数相同。租户容量经 `pkg/iamclient` 的 `QuotaCache` 取 `file_storage_bytes_per_tenant` 的有效值，失败处理见[配额与计量](p4-quota.md)。

启动校验：`request_db.max_conns ≥ 分区数 + 4`，`file.bytes_per_device ≥ file.max_bytes`，`config.url_ttl ≥ 20m`。

## 11. 容量评估

以 M1（10 万在线设备、上行 1 万条/秒）为基准。写明「实测」的数据来自 2026-12-27 本机（Ryzen 7 9800X3D，另有其他负载），其余为推算或假设。

| 维度 | 估算 | 依据 |
|---|---|---|
| 影子、配置、标签请求 | 平台平均 91 KiB/s，每条计 1～2 KiB，约 45～90 条/秒，即 10 万台设备平均每 18～37 分钟一次。突发 512 MiB | [数据面](p4-dataplane.md)的 `control` 额度与计费公式。需要更频繁同步的状态应使用属性上报 |
| 文件请求 | 平台平均 41～82 条/秒，单租户 10～20 条/秒 | 数据面的 `transfer` 额度 82 与 20 KiB/s，与固件分片共用 |
| 影子写入能力 | 批 10 条时约 5200 条/秒，批 50 条时约 1.2 万条/秒 | 实测，见下表。远高于平均额度，用于消化突发 |
| 重连尖峰 | 10 万台 60 秒内上线并各发一次 `get`，约 1700 条/秒只读，事件约 80 MB（每条 817 字节，数据面专题实测） | 计入突发额度 |
| 上线补发 | 10 万台都有期望值时，登记约 1700 行/秒，随 `device-status` 的批次写入。派发器每副本限 500 条/秒，2 副本约 100 秒发完，期间在线修改的 `control` 也要排队 | 推算，速率与并行度见[网关设计](p4-gateway.md)第 5.10 节 |
| 上报标签 | 单租户内容变化约 250～500 次/秒 | 推算：范围时钟行锁持有一次提交，2～4 ms。取值不变的上报不受此限 |
| 影子存储 | 10 万行约 0.3 GB | 假设平均文档 1.5 KB、时间列 1 KB，含索引 |
| 写入记录 | 平均 20 次/秒、保留 7 天约 1200 万行，3 GB | 假设。P3 按 100 个动作/秒设计，全部是影子时为 6000 万行，届时缩短保留期到 5 天并重新评估 |
| 设备文件 | 每租户不超过 `file_storage_bytes_per_tenant`，每台设备不超过 1 GiB | 预留制，删除中的行仍计入 |
| 配置分发 | 1 MiB × 10 万台约 98 GiB，由对象存储或下载缓存承担。经任务推送 1000 台/分钟时约 17 MB/s，达到全部任务合计的默认上限 3600 台/分钟时约 63 MB/s | 推算，不经过 device |
| 分片下载 | 平均受上述 `transfer` 额度约束。突发时每副本至多 100 片/秒 × 128 KiB，约 12.5 MiB/s | 副本上限用于保护 connector 的下行缓冲，尚未压测 |
| 数据库连接 | 每副本 46 增至 62，2 副本加迁移 126 | 原有各池不变，新增请求池 16 |
| 副本与内存 | 2 副本，每副本内存预算 768 MiB。Chart 显式登记请求 768 MiB、上限 1 GiB、`GOMEMLIMIT=800MiB` | 增加分片缓存 64 MiB 与文件请求缓冲 |

**影子写入实测**（PostgreSQL 17.11 容器，4 核，应用账号与强制 RLS，10 万台设备，每次执行「设备行 `KEY SHARE`、补建行、影子行 `FOR UPDATE`、Go 内合并、批量 UPDATE、写意图」）：

| 并发 | 每批 | 文档 | 吞吐 | 每批 P50 / P99 |
|---:|---:|---|---:|---|
| 8 | 1 | 1.4 KB | 606/s | 12 / 24 ms |
| 16 | 1 | 1.4 KB | 1194/s | 平均 13 ms |
| 8 | 10 | 1.4 KB | 5225/s | 14 / 31 ms |
| 8 | 50 | 1.4 KB | 12094/s | 27 / 86 ms |
| 8 | 10 | 13.9 KB | 3558/s | — |
| 8 | 50 | 1.4 KB，集中在 500 台设备 | 3436/s，无死锁、无失败 | — |

- 每次写入约 1.7～1.9 KB WAL。测试数据可压缩，真实内容会更高，由阶段验收复核。
- 规范化一份 16 KB 文档约 63 µs（实测），即使在 1700 条/秒的尖峰也只占约 0.1 核。
- 首个瓶颈是 PostgreSQL 的提交延迟，通过增大批次缓解。单台设备的行锁不是瓶颈，设备自身的上报被限制为 1 次/秒。

## 12. 可靠性

### 12.1 失败与降级

| 故障 | 影响 | 处理 |
|---|---|---|
| PostgreSQL 不可用 | 影子、标签、文件会话不能写入，设备收不到应答 | 消费者退避重投，`device-shadow` 的 20 次约覆盖 30 分钟，之后进入 DLQ。恢复后按第 4.3 节判定是否执行和应答，设备按对应业务的规则重发 |
| NATS 不可用 | 请求不到达，应答与通知发不出 | 应答丢失由设备重发。通知意图保留，恢复后发送最新内容 |
| Valkey 不可用 | 不能读会话，限流失去跨副本合计 | 派发器保留意图并重试，不把读取失败当作离线。限流改用进程内。应答不受影响，它只用请求自带的连接信息 |
| 对象存储不可用 | `complete`、分片、创建配置失败 | 设备请求回 503 并确认消息，不重投。创建配置返回 `UNAVAILABLE`。`init`、`config/get` 只在本地签名，照常应答 |
| iam 不可用 | 规则写影子无法复核授权 | 返回 `UNAVAILABLE`，规则在截止时间内重试。设备请求与北向按既有权限缓存处理 |
| 租户限额从未取得 | 不能判断容量 | `init` 回 503，创建配置返回 `UNAVAILABLE`。已有旧值时继续使用 |
| 通知派发器或 connector 重启 | 通知延迟或丢失 | 意图持久，租约过期后其他副本接手。设备重连后重新登记 |

对象存储不进入就绪检查，避免文件故障导致状态落库与认证停止。Valkey 不可用同样不影响就绪。

### 12.2 提交点与重复执行

| 链路 | 提交点 | 提交前崩溃 | 提交后崩溃或重复投递 |
|---|---|---|---|
| 设备写影子 | 影子、意图同一事务 | 整批重投 | 最近请求标识相同则返回原版本。之后已有其他写入时，带版本的回 6300，不带版本的按时间跳过旧键 |
| 规则写影子 | 写入记录、影子、意图同一事务 | 规则查询得到不存在，重新写入 | 返回首次结果，不再加版本 |
| 任务写影子 | 同上，一次请求一个事务 | command 以同一批重试 | 逐项返回首次结果 |
| 上线补发 | 连接状态与意图同一事务 | 状态事件重投 | `epoch` 与状态都未变化时不写入，不再登记 |
| 创建配置 | 行与容量先提交，对象后写，再转草稿 | 没有副作用 | 停在 `UPLOADING`，1 小时后清理。客户端重试得到新的配置 |
| 发布配置 | 两行状态与审计同一事务 | 没有副作用 | 已生效则返回当前资源 |
| 文件 init | 行与容量同一事务 | 没有副作用 | 同一 `id` 与参数返回同一会话 |
| 文件 complete | 行锁内从 `PENDING` 提交为 `READY` | 重投再次核对，删除标记生效后不得复活 | 仍为 `READY` 时返回 200 |
| 清理对象 | 删除对象后再删行 | 下一轮再次删除，对象不存在视为成功 | 行已不存在，跳过 |
| 上报标签 | 设备行、范围日志、outbox 同一事务 | 整批重投 | 内容相同只应答 |

### 12.3 并发与乱序

- **两个副本处理同一设备**：分区消费者的多个副本可能同时持有同一设备的两条报文。行锁使它们先后执行，先后次序与到达次序不同时由第 5.1 节第 4～7 步判定。
- **设备上报与平台修改同时发生**：设备带旧版本时回 6300，重新 `get` 后再报。不带版本时两者修改不同的部分，都生效。
- **删除设备与写入同时发生**：影子写入持有设备行的 `KEY SHARE`，软删除等待它结束，或先完成使写入得到 404。软删除之后的数据由[清理流程](p4-purge.md)删除，`complete`、`config/get` 不再产生新行。
- **两个用户同时发布**：产品排队锁使两次发布先后执行，后提交的版本生效，不会因唯一索引冲突报错。
- **发布与推送同时发生**：`BuildConfigPush` 读到的状态以提交为准。旧版本最多再推送 60 秒（第 5.4 节）。
- **上传与删除同时发生**：对象删除不早于会话到期 1 小时后，期间写完的对象随行一起删除。

### 12.4 恢复到较早时间点

`iot_device` 按时间点恢复后，影子的 `version` 会小于设备已应用的版本，而设备按协议丢弃版本不大于本地值的 `control` 与 `delta`，期望值将一直送不到。放开流量之前执行 `UPDATE device_shadow SET version = version + 1000000`（分批、逐租户、写审计）。设备带旧版本上报时得到 6300，重新 `get` 后恢复正常。步骤写入 runbook `shadow-restore.md`，见[部署与运维](p4-operations.md)第 6.2 节。

## 13. 安全

| 方面 | 设计 |
|---|---|
| 设备身份 | 只使用事件中经接入层认证的 `device_id`、`product_id`，`params` 中没有设备标识。子设备由网关会话决定 |
| 多租户 | 所有表启用强制 RLS，subject 与载荷的租户必须一致。对象键以租户 ID 开头，由 `oss.CheckTenantKey` 校验 |
| 对象级权限 | 北向先按数据范围与资源授权核对设备，再核对文件归属。分片请求核对配置所属产品 |
| 规则与任务 | 独占调用方。规则另经 iam 复核授权代次与权限。任务按授权人的当前范围判定可见性，不使用资源授权 |
| 敏感内容 | 影子取值、标签值、报文、预签名地址不写日志、追踪与审计。审计只记键名、版本、大小与摘要 |
| 配置内容 | 同一产品的任何设备都能取得，不得放入单台设备的密钥。接口文档写明 |
| 下载文件 | 强制作为附件下载，平台不预览、不解包、不执行，标明未经扫描 |
| 身份权限 | `iot-device` 在 `iot-files/{tenantId}/device/` 与原有导出路径上读写，列举权限只供租户注销按前缀删除，以及恢复对象存储后核对没有对应行的对象。NATS 账号新增 `iot.down.*` 发布与三个 durable 的消费权限。Valkey 用户只读会话键 |

| 威胁 | 场景 | 对策 |
|---|---|---|
| 伪装 | 设备替其他设备写影子、取文件 | 身份取自连接，`uploadId`、`configId` 都在本设备或本产品范围内查询 |
| 篡改 | 用同一上传地址替换已完成的文件 | 大小与摘要签入地址，内容不同的上传被对象存储拒绝（实测 400，原对象不变） |
| 篡改 | 重放旧的影子报文 | 设备身份内的重放由版本与时间规则跳过 |
| 抵赖 | 否认修改期望值或下载过文件 | 平台写入有审计或规则、任务记录。下载只能证明签发过地址 |
| 信息泄露 | 转发预签名地址 | 有效期短，只授权单个对象。泄露后不能单独撤销，等待到期 |
| 拒绝服务 | 单台设备反复申请上传、改写影子、抖动标签 | 单设备限流、会话数、文件数与容量上限。租户字节限制在 processor |
| 拒绝服务 | 构造深层嵌套或极大指数的 JSON | 先检查层数与数值再规范化，存文本而不是 `jsonb` |
| 权限提升 | 设备上报标签使自己进入告警抑制或升级分组 | 上报标签与用户标签分开，接口文档写明不用于权限与告警范围。升级仍由 ota 核对产品 |

## 14. 监控告警

指标标签有界，不含租户、设备与产品。前三项由三个消费者共用，包括[网关设计](p4-gateway.md)的拓扑请求。`method` 取由 Topic 推导的固定名称，如 `thing.config.get`、`thing.topo.add`、`thing.sub.register`，影子记为 `shadow.report`、`shadow.get`、`shadow.delete`：

| 指标 | 类型 | 标签 |
|---|---|---|
| `iot_device_requests_total` | Counter | `method`，`code`（设备错误码） |
| `iot_device_request_duration_seconds` | Histogram | `method`，从 `receive_time` 到发出应答，只计有应答的请求 |
| `iot_device_request_replies_total` | Counter | `method`，`result`（`sent`、`late`、`failed`），不要求应答的不计 |
| `iot_device_shadow_writes_total` | Counter | `source`（`device`、`api`、`rule`、`job`），`result`（`changed`、`unchanged`、`replayed`、`rejected`） |
| `iot_device_shadow_document_bytes` | Histogram | 写入后的文档大小 |
| `iot_device_files_total` | Counter | `event`（`created`、`ready`、`mismatch`、`aborted`、`expired`、`deleted`） |
| `iot_device_file_cleanup_overdue_seconds` | Gauge | 最早一条到期未删记录的延迟，仅 leader |
| `iot_device_file_chunk_bytes_total` | Counter | — |

通知的数量与积压见 `iot_device_notices_total`、`iot_device_notice_oldest_due_seconds` 的 `kind="shadow"`。租户与单设备容量的拒绝计入既有 `iot_device_quota_rejections_total{quota}`。消费积压、对象存储、限流、选主沿用 `pkg` 指标。预期内的设备错误不记日志，每批一个 span，以 span link 关联消息。

| 告警 | 条件 | 级别 |
|---|---|---|
| `IotDeviceRequestLatencyBudgetBurn` | 设备请求延迟 SLO 多窗口燃烧率 | critical / warning |
| `IotDeviceShadowLagHigh` | `device-shadow` 积压 > 5000 持续 5 分钟 | warning |
| `IotDeviceRequestLagHigh` | `device-request` 积压 > 2000 持续 5 分钟 | warning |
| `IotDeviceFileLagHigh` | `device-file` 积压 > 500 持续 5 分钟 | warning |
| `IotDeviceObjectStoreFailing` | 10 分钟内 `thing.file.*` 请求中 `code="503"` > 20 且占比 > 10% | warning |
| `IotDeviceFileCleanupStalled` | `iot_device_file_cleanup_overdue_seconds` > 21600 持续 15 分钟 | warning |
| `IotDeviceFileMismatchSpike` | 1 小时内 `event="mismatch"` > 50 | info |

runbook 位于 `docs/ops/runbooks/device/`：`iot-device-request-latency-budget-burn.md`、`iot-device-shadow-lag-high.md`、`iot-device-request-lag-high.md`、`iot-device-file-lag-high.md`、`iot-device-object-store-failing.md`、`iot-device-file-cleanup-stalled.md`、`iot-device-file-mismatch-spike.md`，另写操作类 runbook `product-config-rollout.md`（发布、推送、换版后取消旧任务并创建新任务、回退）。通知积压由网关设计的告警覆盖，既有 `IotDeviceConsumerEnsureFailing`、`IotDeviceDlqMessages` 按前缀覆盖新的 durable。

| SLO（`slo/device.yaml` 追加） | 目标 | SLI |
|---|---|---|
| `request-latency` | 99%（30 天） | `iot_device_request_duration_seconds` ≤ 2 s 的比例，只计有应答的请求 |

三个北向服务并入既有 `api-availability` 的服务名正则，四个内部方法自动计入 `internal-availability`。看板 `iot-device.json` 增加「设备请求」「影子」「文件与配置」三行。

## 15. 发布与回滚

1. 迁移全部为增加列、表与放宽约束，旧版本可在新表结构上运行。
2. 部署权限与身份：Valkey 用户 `device`、SeaweedFS 的 `iot-files` 路径、NATS 发布与消费授权，五处 durable 登记（契约第 7.3 节）。
3. 先升级 rule（识别 `RuleScopeDevice.reported_tags`、含该字段的分组条件），再升级 device。顺序相反时，已保存的此类分组会被旧 rule 标为不支持。
4. device 全部副本就绪、三个 durable 建立，且契约第 10 节的其余条件满足后，才由运维打开 processor 的 `features.device_requests`。北向的影子、配置接口没有单独的开关，device 升级后即可调用：在线设备会收到 `control`，但它的上报在开关打开前仍得到 501，因此契约第 10 节的第 8 步之前不向租户公布这些接口。
5. `write_shadow` 沿用已有的对外动作租户名单（`rollout.external`）灰度。rule 先于 device 升级，这段时间以及 rule 自身滚动期间不要发布含该动作的规则：device 尚未升级时调用得到 `UNIMPLEMENTED`，动作记为失败且不重试，未升级的 rule 副本不能加载该版本。

**灰度观察**：请求开关对全部租户生效，因此先在预发布环境跑完 `p4-device-ops` 场景。生产打开后观察请求延迟、`code="6300"` 占比、消费积压、通知积压与 WAL，异常时关闭开关即可恢复原行为。

**回滚**：先关闭 command 的 `features.jobs`，再关闭 processor 的 `features.split_uplink`、`features.device_requests` 与 connector 的 `features.registration`、`features.sub_devices`，processor 恢复回 501。等三个 durable 排空后回退 device，完整前置条件见[部署与运维第 5.5 节](p4-operations.md#55-回退矩阵)。回退期间影子行、文件行保留，清理暂停，重新升级后继续。含 `write_shadow` 的规则版本须先停用，旧 rule 不认识该动作会拒绝加载。已使用 `reported_tags` 的分组在回退前改用用户标签或停用。

## 16. 测试

| 层次 | 用例 |
|---|---|
| 单元，合并规则 | 数值写法等价、2^53 边界、`1e400`、孤立代理项、重复键、`\u0000`、层数与键数边界、16,384 与 16,385 字节、`null` 三种位置、`state:null`、期望已达成与平台写入相等值、清空后版本递增 |
| 单元，次序 | 同一请求重投、不同内容同一 `id`、旧报文晚到且键已更新、已删除、不存在三种情况、带版本冲突、`desired` 晚于设备删除请求。超过 30 秒的积压报文不判定限流，最新一条生效 |
| 单元，其余 | 标签重复键与 `sys_`、文件名与用途、配置各状态的非法迁移、`refresh_time` 取值、错误码映射 |
| fuzz | 影子 `params` 解析与合并（不变量：无相等期望键、大小与时间键集合一致、再次规范化不变），`chunk.ParseRequest`、`chunk.Decode` |
| 集成，数据库 | 两个事务以相反次序写 50 台重叠设备不死锁。提交后注入崩溃再重投。软删除与写入交错。影子表 RLS 跨租户读写为空。并发发布两个配置版本。清理任务在两步之间中断。设备、产品、租户三级清理后本专题的行、对象与用量归零 |
| 集成，消息 | 三个 durable 的重投、超过 30 秒不应答、超过 10 秒的分片请求不读取、`simulated`、租户不一致进入 DLQ、单租户失败不影响同批其他租户 |
| 集成，通知 | 离线期间修改后在防抖期内重连，仍收到一次 `delta`。连接不满 5 秒时推迟。节点无响应者时保留并重试，会话条目被回收后删除，下次上线重新登记 |
| 集成，对象存储 | 摘要不符、改头、同一地址换内容、`complete` 前对象不存在、会话到期后写完、HEAD 没有摘要时报错、下载头覆盖与篡改 |
| 集成，规则与任务 | 同一 `action_id` 并发两次只加一次版本、内容不同返回冲突、过截止时间、撤权后拒绝、iam 不可用、200 台中部分不可见 |
| 契约 | 请求事件、`config/push` 与 `shadow/get` 三种方法的报文样例，分片向量 V1～V4，SDK 与服务端共用 |
| e2e（`p4-device-ops`） | 离线修改 → 上线补发 → 上报达成。配置发布、任务推送、换版后旧任务暂停、回退。日志包上传并从北向下载核对摘要。无 HTTPS 设备分片取配置。上报标签进入动态分组。规则写影子到设备执行 |
| 越权矩阵 | 他租户设备、数据范围外设备、资源授权只含 `READ` 时写影子与删文件、他设备的 `uploadId`、他产品的 `configId`、无 `publish` 权限、部门范围用户发布配置 |

### TLA+ 模型

[DeviceFile](tla/edge/DeviceFile.tla) 使用 1 个已上传的会话、1 次完成和 1 个清理者。未跨期、跨到期点但在允许清理前判定、任意积压三种配置分别探索 46、54、88 个不同状态。按时收到且没有中止的合格请求，在前两种配置下不会遭到超时清理拒绝。任意积压下只保证不提前清理、不复活。到达清理时刻后，持续成功访问该行的清理轮次使等待状态最终结束，删除中的容量最终退还。省略重复 PUT、摘要不符和用户删除。其他模型及故障场景见[验证附录](tla/edge/README.md#设备操作)。

DO-11 集成测试在 HEAD 与取锁之间推进时间。同租户另有到期文件时，扫描不能标记尚在一小时内的等待行。再推进至清理时刻，分别让完成、清理先提交，验证保留期与删除结果。随后中断删行事务并重试，容量只退还一次。

## 17. 实施任务

本专题的 proto 全部由 DO-1 在批次 1 提交，与[契约第 10 节](p4-contracts.md#10-上线顺序与开关)第 1 步一同合入，其中 `device/v1` 的内部服务、类型、事件与错误原因由[网关设计](p4-gateway.md)的 GW-1 统一合并。NATS、Valkey 与对象存储的授权随首次使用它们的任务提交，对应关系见[阶段总览第 5.1 节](p4.md#51-批次)。依赖中的「派发器」指网关设计任务 GW-3 的 `device_notice` 与派发器。

| 编号 | 任务 | 依赖 | 验收 |
|---|---|---|---|
| DO-1 | 本专题全部 proto：三个北向服务（含权限注解与校验规则，菜单与角色模板由 [IAM](p4-iam.md) 的 IA-01 汇总）、第 8.2 节的内部方法、`ResolveDeviceTargets` 的两个字段、`Device.reported_tags`、`RuleScopeDevice.reported_tags`、`RuleActionNode.write_shadow`、第 8.3 节的错误原因。`protocol/chunk` 编解码。`protocol/alink` 按[设备协议](../protocol/device-protocol-v1.md)第 4.5 节追加全部 P4 专用映射，包括凭据的 6600、6601、6603、6902 | — | `buf lint`、`buf breaking` 通过，每个北向方法都有权限码。向量 V1～V4，fuzz 30 秒无失败，覆盖率 ≥ 80%。协议第 4.5 节专用映射表与 `reasonCodes` 逐行比对，缺一行或取值不同时测试失败，表中按场景另给的取值由调用方换算，不在比对范围 |
| DO-2 | `pkg/oss` 摘要、HEAD 摘要、`GetRange`、响应头覆盖，SeaweedFS 中 `iot-device` 对 `iot-files` 的授权，同时移除 `iot-app` 对 `iot-files` 的授权。`deploy/compose/smoke.sh` 中 `iot-app` 的读写正例与 `iot-device` 的拒绝用例在同一次提交改用 `iot-edge`，并断言 `iot-app` 访问 `iot-files` 被拒绝 | — | 第 16 节对象存储用例，`iot-app` 与其他身份访问 `iot-files` 被拒 |
| DO-3 | device 基础：第 8.2 节内部方法的调用方登记、会话读取、请求连接池、消费者骨架与应答、公共请求指标、单设备限流。随本任务提交 NATS 账号 `device` 的 `iot.down.*` 发布权、三个 durable 的消费权与五处登记，以及 Valkey 用户 `device`。Valkey 客户端与 `device-request` 由凭据、网关专题共用，用户、授权与客户端由先实施的任务创建一次 | DO-1，[数据面](p4-dataplane.md)的 DP-1，网关设计的 GW-1（`pkg/downlink` 的来源核对） | 三个 durable 建立并计入就绪，登记表测试通过。Compose 中以 `device` 账号完成消费与应答，越权的 subject 与键被拒。空处理函数能按 30 秒规则应答。连接数校验生效 |
| DO-4 | 影子表、合并用例、`device-shadow` 与北向接口、审计 | DO-3 | 第 5.1 节逐条用例，两个副本并发与崩溃重投，5000 条/秒以上批量写入 |
| DO-5 | 影子意图写入、`control` / `delta` 渲染、上线登记 | DO-4，派发器 | 在线 2 秒内收到，离线满 5 秒补发一次，Valkey 故障不丢意图 |
| DO-6 | `WriteRuleShadow`、`GetRuleShadowWrite`、`WriteJobShadow`，`ResolveDeviceTargets` 的候选交集与分组信息，授权租约与三个广播订阅及其 NATS 订阅权。iam：`internal.callers` 的默认值与独占名单、`grant_review.go` 的调用方列表与可复核权限增加 device（两个权限码见第 5.2 节），rule 可复核的权限增加 `device:deviceShadow:update` | DO-4 | 幂等、冲突、过期、撤权、部分不可见用例。候选与静态、动态分组的交集正确，翻页时更换候选被拒绝 |
| DO-7 | 规则引擎、目录、工作流接入 `write_shadow` | DO-6 | 发布、试跑、派发、结果未知恢复、停用。原 `SHADOW` 拒绝用例替换 |
| DO-8 | 上报标签：列、`req.tag` 处理、范围日志与事件、DSL 字段、`GetDevice` 返回 | DO-3，DO-9 已部署 | 协议 §7.3 每条规则一个用例，用户标签不变，内容不变时不写库、不推进范围时钟。128 条最大前后像的一页小于 4 MiB |
| DO-9 | rule 识别 `reported_tags`：分组条件解析、比较、索引、影响分析、设备元数据 | DO-1 | 含该字段的动态分组在变更后 10 秒内生效，旧消息缺字段按空处理 |
| DO-10 | 远程配置：表、北向、`req.config` 处理、`BuildConfigPush` | DO-2，DO-3 | 状态机逐条用例，并发发布只有一个生效，换版后 60 秒内拒绝旧版本 |
| DO-11 | 设备文件：会话、完成核对、北向列表与下载、容量预留与用量返回、`file-cleanup.device`、三级清理的处理 | DO-2，DO-3，配额客户端 | 协议 §7.5 用例，单设备与租户超限回 412，清理中断可续做，用量归零 |
| DO-12 | 分片下载与缓存、限流 | DO-1，DO-10 | 协议 §8.5 用例，1 MiB 配置逐片取完摘要一致，超限回 429 |
| DO-13 | SDK：影子、配置、文件、分片、标签、校时、设备日志 | DO-1，契约样例 | 第 5.9 节行为，断线重连后自动 `get`，覆盖率 ≥ 80% |
| DO-14 | 模拟器动作与 `p4-device-ops` 场景，e2e | DO-4～DO-13，[Jobs](p4-jobs.md) 的 `config_push`、`shadow_update` | 逐台核对无差异 |
| DO-15 | 指标、看板、告警、SLO、runbook，规范登记 | 随各任务 | 告警规则测试通过，越权矩阵覆盖新权限码 |

DO-15 涉及的规范修改：[PostgreSQL](../standards/database-postgresql.md) 登记 PG-17 例外（影子两列存规范化文本）与 PG-28 平台任务，[NATS](../standards/messaging-nats.md) 登记 MQ-32 类别与三个 core 订阅（三个 durable 已随 DO-3 登记），[可观测性](../standards/observability.md) 登记指标，[错误码](../standards/error-codes.md) 登记新增 reason。

## 18. 移交项的去向

| 移交项 | 内容 | 去向 |
|---|---|---|
| D-N-4 | 设备上报标签 | 第 5.7 节，DO-8、DO-9 |
| D-N-8 | 设备影子 | 第 5.1～5.3 节，DO-4～DO-7 |
| D-N-9 | 远程配置、文件上传、分片下载 | 第 5.4～5.6 节，DO-10～DO-12 |
| D10、Q10 | 上报标签与用户标签分开 | 第 5.7、7.2 节 |
| Q4 | 规则写期望值 | 第 5.2、5.8 节，DO-6、DO-7 |
| 错误码 6300～6302、6401、6500、6501、6700，以及凭据的 6600、6601、6603、6902 | 登记与映射 | 第 8.3 节与[设备凭据](p4-credentials.md)，`protocol/alink` 的映射都在 DO-1 |
| PR-N-3 | 影子、配置、标签、文件的分派 | processor 部分见[数据面](p4-dataplane.md)，device 部分为第 4.3 节 |
| 数据面 §3.2 | 上行请求与 `shadow/get`、`config/push` 下行 | 第 5 节，契约第 3、5 节 |
| S-N-2（影子、远程配置、NTP、文件、标签、日志） | SDK 接口与模拟器场景 | 第 5.9 节，DO-13、DO-14 |
| device-sdk 的通知类下行 | `shadow/get`、`config/push` 的处理 | 第 5.9 节，`topo/change` 等见[网关](p4-gateway.md) |
| D-N-5（影子、文件、配置部分） | 删除后的数据 | [清理与注销](p4-purge.md)，本文提供状态与清理任务（第 7.3 节） |
| 总体设计的 device 职责与影子、配置、文件条目 | 职责表 | 全文，device 的依赖增加 Valkey。病毒扫描、命名影子、设备级配置、影子变更事件不做，理由在第 3 节 |
| D-N-14 | 评估 XLSX 导入导出 | 不做，仍只支持 CSV。现有导入导出的验收已由 CSV 满足，没有提出必须使用 XLSX 的需求，引入 excelize 会增加压缩包解析面（SEC-62） |

## 19. 开放问题与已知限制

| 编号 | 问题 | 处理 | 结论 |
|---|---|---|---|
| DO-Q1 | 设备文件默认保留 30 天、单设备 1 GiB、标签与影子的限流值没有业务数据支撑 | 做成配置，按 M1 验收后的实际用量调整 | 已定，契约 Q5 |
| DO-Q2 | 无版本的上报依赖接入节点的时钟判定先后 | 节点时钟由 NTP 同步，偏差远小于设备换节点重连的间隔。要求严格次序的设备使用 `version` | 接受 |
| DO-Q3 | 反向代理需要保留上传签名头与下载查询参数 | [DO-2](../0279-p4-device-file-storage.md) 已在 SeaweedFS 4.52 单节点和 Nginx 后的双网关集群验证。实际 Helm 环境仍需按[入口要求](../../deploy/helm/starling/README.md#22-上行来源写入证明和维护账号)检查 TLS 及头透传 | 存储验证通过，部署时复核 |
| DO-Q4 | 分片下载的端到端吞吐未压测 | DO-14 以 100 台设备并发取 1 MiB 配置，记录片延迟与 connector 缓冲 | 实施时确认 |
| DO-Q5 | 设备在极短时间内把同一标签依次报为甲、乙、甲，而第三条先于第二条处理时，最终停在乙：第三条内容未变，没有更新 `reported_tags_time` | 每次不变的上报都写设备行会让整批重连时多出十万次更新，不采用。设备下次上报即恢复 | 接受 |

## 20. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |
