# P4 数据面：设备请求、历史补传与报文重算

| 项目 | 内容 |
|---|---|
| 服务 | `services/processor`、`services/data`（data-writer、data-api），`services/rule` 的一处前置修改，`pkg/mq` |
| 状态 | 已交付 [DP-1 契约](../0286-p4-dataplane-contracts.md)、[DP-2 写入与进度](../0316-device-archives.md)、[DP-3 查询与追踪](../0320-archive-query.md)、[DP-4 规则消费](../0315-history-rule.md)、[DP-6 计划格式 2](../0318-processing-plan-v2.md)。新生产者尚未启用 |
| 实施阶段 | P4 |
| 基线 | `main` 的 `62fcc7b9` |
| 关联 ADR | [0056 设备请求事件](../adr/0056-device-request-events.md)、[0057 多身份计划与报文重算](../adr/0057-multi-subject-plan-and-recompute.md)、[0053 上行完整性](../adr/0053-p3-ingest-evidence.md)、[0036 长任务](../adr/0036-long-running-task-framework.md)、[0047 追踪合并](../adr/0047-batched-message-traces.md) |
| 上游设计 | [P4 跨服务契约](p4-contracts.md)、[P2 数据面](data-plane.md)、[processor](processor.md)、[data](data.md)、[P3 上行](p3-ingest.md)、[P3 数据](p3-data.md)、[设备接入协议](../protocol/device-protocol-v1.md) |
| 相邻专题 | [网关](p4-gateway.md)、[设备数据与文件](p4-device-ops.md)、[Jobs](p4-jobs.md)、[OTA](ota.md)、[配额与计量](p4-quota.md)、[清理与注销](p4-purge.md)、[部署与运维](p4-operations.md) |
| 改动记录 | [0265](../0265-p4-detailed-design.md)、[0300](../0300-tla-findings.md)（重算检查点，DP-8 待实施） |

## 1. 背景、目标与非目标

### 1.1 现状

P2 与 P3 的上行只覆盖属性、事件、批量、指令应答、透传和自定义 Topic。其余 P4 Topic 在 processor 中停在 `unsupported` 分支，回 501 或只计数。直接打开它们会遇到四个问题：

1. **冻结计划只认一台设备。** [`plan_output.go`](../../services/processor/internal/data/plan_output.go) 恢复输出时要求事件的产品、设备、网关与信封完全一致，迟到阈值和物模型版本也只有一份。网关报文拆出的子设备事件在重投时会被判为损坏，进入死信。
2. **基线中的 data-writer 把不认识的类型当成缺口。** [`ingest_decode.go`](../../services/data/internal/service/ingest_decode.go) 只认八种 ce-type。未知类型登记覆盖缺口，[`ingest_progress.go`](../../services/data/internal/service/ingest_progress.go) 的 `gapScope` 又要求 subject 恰好六段，而 `req.<name>` 有七段。解析失败会冻结整个分区的来源证明，影响全部租户的周期规则。
3. **rule-eval 拒绝重复的属性标识符。** 一条 PROPERTY 内同一标识符出现两次即按永久错误进入死信，并把该 EVENTS 分区的来源进度登记为丢失。分区内此前已生效的窗口规则全部冻结，不区分租户。历史补传正是同一属性的多个采样时间。`batch/post` 已在 [`normalize.go`](../../services/processor/internal/biz/normalize.go) 中合并时间相同的点（[0270](../0270-merge-duplicate-batch-points.md)），拆分类报文须遵守同一规则。
4. **一个采样点过期会丢掉整条上报，还会停住来源证明。** data-writer 发现任一点早于写入界限时整条不写，登记缺口且不确认序号，该分区的连续前缀停在此处，全部租户的周期规则随之停止。[协议 4.6 节](../protocol/device-protocol-v1.md)规定只丢弃该数据点。实时上报几乎不会触发，历史补传会经常触发。

### 1.2 目标

| 编号 | 目标 | 验收标准 |
|---|---|---|
| G1 | 契约第 3.3 节的每种 P4 上行都有确定的处理 | 第 3.1 节的每一行都有路由单测，全栈用例收到规定的应答码 |
| G2 | 历史补传和打包拆分在重投、崩溃、乱序后结果不变 | 在第 13.1 节每个提交点终止进程，事件数、mid、正文字节与资格都和首次一致，无重复应答以外的副作用 |
| G3 | 新类型与历史补传不破坏来源证明 | 混合发送全部新类型 30 分钟，并注入非法日志、跨过保留期边界的补传和时钟超前的打包上报，EVENTS 连续前缀持续推进，`coverage_gap` 没有新增行，`rule-eval` 的来源进度没有登记丢失 |
| G4 | 不突破 EVENTS 预算 | 单租户与多租户超量补传、日志、请求时，各类入流不超过第 7.2 节的上限，已有租户的实时处理时延满足原 SLO |
| G5 | 设备日志、Job 流水、模块变化可以按设备查询 | 三个接口在 90 天、100 万行的单设备数据上 P99 低于 500 ms |
| G6 | 修正脚本或物模型后可以重算历史，且没有副作用 | 重算期间 UPLINK、EVENTS 没有对应消息，规则、推送、最新值与应答都没有变化 |

### 1.3 非目标

- 不处理影子、配置、文件、拓扑、Job、OTA、证书的业务。processor 只核对报文形式并转发，规则写在各属主文档。
- 不保存全部上行原文。重算只覆盖产品开启调试或处理出错时留下的原文。
- 不提供历史数据的按条件删除，也不清除旧脚本写出的多余列值。
- 不做分区内按租户排队的公平调度，理由见第 7.5 节。
- 日配额的计数、分发与超发上界归[配额与计量](p4-quota.md)，本文只定义判定位置。

## 2. 架构

### 2.1 组件

图中只列出本文涉及的调用与数据流。

```mermaid
flowchart LR
  subgraph ingress["接入"]
    CN["connector"]
  end
  subgraph up["UPLINK 与 SCRIPT_RETRY"]
    U[["UPLINK_{p}"]]
  end
  subgraph pr["processor"]
    RT["路由与格式校验"]
    SP["拆分：history、pack"]
    LM["限速"]
    PL["冻结计划<br/>格式 1、2"]
    RU["RenderUplink"]
  end
  subgraph dep["processor 的依赖"]
    DV["device<br/>BatchResolveSubDevices"]
    PD["product 配置与物模型"]
    VK[("Valkey<br/>会话、去重、限速")]
    PP[["PROC_PLAN_{p}"]]
  end
  E[["EVENTS_{p}"]]
  subgraph own["属主服务"]
    OW["device、command、ota、pki"]
  end
  subgraph dt["data"]
    DW["data-writer"]
    DA["data-api"]
    TD[("TDengine")]
    PG[("iot_data")]
  end
  RE["rule-eval"]
  CN --> U --> RT
  RT --> SP --> LM --> PL
  RT --> LM
  SP --> DV
  SP --> PD
  LM --> VK
  PL --> PP
  PL -->|"prop、event、log、req.*"| E
  RT -->|"SYSTEM_REPLY"| CN
  E --> OW
  OW -->|"job、ota 归档"| E
  E --> DW --> TD
  E --> RE
  DW --> PG
  DW -->|"重算任务"| RU
  DA --> TD
  DA --> PG
```

### 2.2 改动点

| 位置 | 改动 |
|---|---|
| `pkg/mq` | 四个 ce-type 常量、`EventTypeLog`、`ParseEventSubject`、`EventGapScope` |
| processor `biz` | 路由增加 `request`、`split`、`logs`、`clock` 四种处理，并标明各类报文能否因日配额被拒绝；拆分、丢弃清单、限速；复用 `batch/post` 的重复点合并 |
| processor `data` | 计划格式 2 的编码与校验；接入子设备缓存；会话读取增加网关字段；限速器 |
| processor `service` | 新增内部 gRPC `InternalService.RenderUplink` |
| data-writer | 识别新类型、进度登记规则、过期点过滤与过期日志的时间修正、三张超级表写入、重算任务执行。与 data-api 共用的 `route.Storage.Bounds` 按来源区分写入余量 |
| data-api | 三个流水查询、重算任务接口、跨设备的全链路查询、DLQ 登记 |
| rule-eval | 接受同一标识符多个采样时间的补传 PROPERTY |

### 2.3 关键决策

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | 设备请求只转发，不查去重窗口，不代答 | 影子、配置、文件的应答必须带数据，去重窗口只存了结果码。见 [ADR-0056](../adr/0056-device-request-events.md) |
| D2 | `history/post` 每个身份产出一条带多个采样时间的 PROPERTY | 每条事件的固定开销约 745 字节。一台设备补传 500 点、100 个时间点时，按时间组拆分写 EVENTS 93.7 KB，合并后 19.9 KB（实测，第 12.1 节） |
| D3 | 计划增加 `subjects` 列表，没有输出的结论仍写格式 1 | 判定依据随身份冻结，拒绝类结论不依赖新格式，见 [ADR-0057](../adr/0057-multi-subject-plan-and-recompute.md) |
| D4 | 补传与打包按拆分后的字节折算计费，两者使用不同的额度 | 同样 500 个点，写入 EVENTS 的字节可相差近 20 倍，按点数限速不能保护缓冲。打包是实时数据，不应挤占补传额度 |
| D5 | 不属于来源证明的类型，序号在处理后即确认，与写入结果无关 | 证明只覆盖属性、事件与状态。设备日志写坏不能阻塞周期规则 |
| D6 | 依赖不可用时，拆分类报文在有限次重试后得出确定的结论，不进入死信 | 停在死信中的 UPLINK 位置无法证明，会让检查点停止推进 |
| D7 | 重算不经过 UPLINK 和 EVENTS | 规则、推送和指令都由这两处触发，不经过它们就没有副作用 |

## 3. 路由与处理顺序

### 3.1 路由

`match()`（[`route.go`](../../services/processor/internal/biz/route.go)）按下表分派。报文 `product_key`、`device_name` 与 Topic 不一致时仍按 403 拒绝。

| Topic | 处理 | 开关 | 开关关闭或条件不满足时 |
|---|---|---|---|
| `shadow/update`，`thing/config/get`，`thing/deviceinfo/*`，`thing/topo/*`，`thing/sub/register`，`thing/file/*`，`thing/ota/firmware/get`，`thing/job/update`，`thing/cert/renew` | `request` | `features.device_requests` | 501 |
| `/ota/device/inform`、`/ota/device/progress` | `request` | 同上 | 不应答，追踪记 501 |
| `thing/log/post` | `logs` | 同上 | 产品未开启设备日志 412，开启 501 |
| `thing/history/post`、`thing/pack/post` | `split` | `features.split_uplink` | 501 |
| `/ext/ntp/{pk}/{dn}/request` | `clock` | 无 | — |
| `/ext/register/…`、`/ext/session/…/combine/*` | 拒绝（403） | — | 这两类不应进入 UPLINK |

- 分派结果带「可因日配额拒绝」标记，按报文种类取值，规则见第 7.4 节。标记不能按处理方式推出：透传上行与透传指令应答共用同一种处理，前者可以拒绝，后者不可以。
- NTP 不设开关：它不依赖其他服务，计划没有输出，旧版 processor 也能读取。
- 在线调试注入（`simulated=true`）继续只放行属性、事件、批量与透传上行。注入 P4 Topic 按 403 处理，device 的注入接口先行拒绝。
- 子设备经网关代理发布时，信封的设备就是子设备。`history/post` 只允许补传子设备自己的数据，`pack/post`、`topo/*`、`sub/register`、`cert/renew` 已被 connector 的 ACL 拦截，processor 收到时按 403 处理。NTP 不供子设备使用，同样按 403 处理。

### 3.2 一条报文的处理顺序

1. 打开计划。已有决定时跳到第 9 步，不再读取产品、设备、限速或去重窗口。
2. 解析发布者的产品配置。
3. 判定日配额（第 7.4 节）。
4. 按 Topic 解析报文，核对 `id`、`method`、大小与结构。
5. `logs` 与 `split` 查询设备重发窗口，命中时沿用首次的 code，不产出事件。`request` 与 `clock` 不查询。
6. `split` 解析各子设备身份，核对挂载、启用与登录状态，再解析各子设备的产品配置。
7. 校验并生成事件，计算限速费用，判定限速。
8. 选定计划。选定后的任何重投都使用同一份字节。
9. 发布事件并等待 PubAck，发送应答，登记重发窗口，发布完成凭证，确认 UPLINK。

`split` 报文单独成组处理，与同批的其他报文并行，并受同一个批次时限约束，慢的子设备解析不拖延同批的普通属性上报。

### 3.3 去重窗口的登记范围

重发窗口保存结果码 10 分钟。以下结论取决于平台、配额或拓扑的即时状态，**不登记**，设备可以用同一 `id` 重发得到新的判定：429、503、6202、6203、6204、6900。开关关闭的 501 与产品未开启设备日志的 412 在查询窗口之前得出，同样不登记。其余结论照旧登记。去重命中时应答只有首次的 code，不带 `data.dropped`，与现有批量上报一致。

## 4. 设备请求、NTP 与设备日志

### 4.1 请求转发

processor 产出 `DeviceEvent{type=REQUEST}`，subject 为 `iot.evt.{p}.req.<name>.{tenant}.{product}`，`<name>` 与属主见[契约第 3.3 节](p4-contracts.md)。公共字段：`mid` 沿用信封，`event_time` 与 `receive_time` 均取信封接收时间，`backfill=false`，`gateway_id` 沿用信封。

| 检查 | 不通过时 |
|---|---|
| 报文不是合法 JSON，或顶层不是对象 | 400，应答 `id` 为空字符串 |
| `id` 缺失。`inform` 与 `progress` 例外，缺少时留空转发 | 400 |
| `id` 超过 64 字节、`method` 超过 128 字节 | 413 |
| 报文 `method` 与 Topic 推导结果不同。影子例外：取报文内的动作名，不是 `report`、`get`、`delete` 之一时拒绝 | 400 |
| `params` 缺失 | 视为 `{}` 转发，由属主判定 |

- `params` 保存原始 JSON 片段，不重新编码，数字精度和字段次序不变。
- `want_ack` 在 `sys.ack` 不为 0 且该 Topic 有应答时为真。`inform` 与 `progress` 恒为假。
- `file/download` 只读取 `params.fileId` 的前缀：以 `fw-` 开头时名称取 `firmware`，其他情况（含缺失、类型不对）取 `file`，由 device 返回具体错误。它的应答是二进制帧，processor 自己拒绝该 Topic 时（400、413、429、501、503）用 `protocol/chunk.EncodeError` 编码，不使用 JSON 应答，否则设备会把 JSON 的前两个字节当作头长，只能等到超时。
- `cert/renew` 把信封属性 `auth.certificate` 写入 `certificate_fingerprint`。[`envelope.go`](../../services/processor/internal/service/envelope.go) 现在只保留 `mqtt.will`，解码时须一并保留该属性。值不是 64 位小写十六进制时按空值转发，由 pki 拒绝。
- 计划为格式 1，一个输出。`restorePayload` 增加 REQUEST 与 LOG，恢复时核对 topic、method、`id` 与信封一致。
- 选定计划并取得 PubAck 后 processor 的工作结束。转发成功默认不产生追踪，产品开启调试时记录 `code=200`、`event_count=1`（[数据面契约](data-plane.md) D13）。业务结果由属主记录。`topo/add`、`sub/register`、`cert/renew` 的正文含签名或证书请求，任何情况下都不写入 `MessageTrace.payload`，只保留 `payload_size`。

### 4.2 NTP

报文为 `{"deviceSendTime": 1731045600000}`，没有 `id`、`version` 和 `params`，用独立的解析函数读取，接受整数或十进制数字字符串。解析失败时不应答，追踪记 400。

应答写入 `/ext/ntp/{pk}/{dn}/response`，`deviceSendTime` 原样返回，`serverRecvTime` 取信封接收时间，`serverSendTime` 取编码应答的时刻。

- **`serverSendTime` 不写入计划。** 计划只记录「NTP，不产出事件」，每次发送时重新取时刻。冻结它会让重投发出过时的时间，设备按公式计算后得到错误的结果。
- 发送时刻晚于 `receive_time` 10 秒以上时不应答，计入 `iot_processor_ntp_total{result="late"}`。设备 10 秒未收到应答会重新发起请求。它可能已经用新的应答校正了时钟，再收到前一次的应答时，公式会混用校正前后的本地时刻，算出错误的结果。

### 4.3 设备日志

产品的 `device_log_enabled` 为假时回 412。开启后按下表校验，任一条不合法时整条报文拒绝，不写入部分日志。

| 项 | 规则 | 错误码 |
|---|---|---|
| `params` | 1～40 条的数组，每条为对象 | 空数组或类型错误 460，超过 40 条 413 |
| `level` | `ERROR`、`WARN`、`INFO`、`DEBUG`，区分大小写 | 460 |
| `content` | 必填字符串，1～4096 字节 | 缺失、为空或类型错误 460，超长 413 |
| `module`、`code`、`traceId` | 可省略的字符串，各 ≤ 64 字节 | 460 |
| `ts` | 可省略。类型不是整数或数字字符串时拒绝 | 6109 |

`ts` 省略、早于 2000-01-01 或超前接收时间 5 分钟以上时改用接收时间，后两种情况标记 `time_corrected`。早于租户保留期的日志由 data-writer 作同样的修正，见第 8.3 节，因为保留期随租户档位变化，processor 不读取它。改用接收时间的条目写作「接收时间 + 该条在报文中的下标」，下标为 0～39，单位毫秒：同一毫秒的多行按 `mid` 排序，而 `mid` 由散列派生，不错开时查询次序与上报不一致。`receive_time` 列仍保存原接收时间。设备时钟异常时日志正是排查依据，因此不丢弃。

事件类型为 LOG，一条报文产出一条事件，`event_time` 取接收时间，`backfill=false`。载荷新增两个消息：

```proto
// DeviceLogReport 是一条设备日志报文，ce-type 为 iot.device.log.reported.v1。
message DeviceLogReport {
  repeated DeviceLogEntry entries = 1; // 1～40 条，保持报文次序
}
message DeviceLogEntry {
  google.protobuf.Timestamp time = 1; // 修正后的记录时间
  bool time_corrected = 2;
  DeviceLogLevel level = 3;           // ERROR=1、WARN=2、INFO=3、DEBUG=4
  string module = 4;                  // ≤ 64 字节
  string code = 5;                    // ≤ 64 字节
  string trace_id = 6;                // ≤ 64 字节
  string content = 7;                 // 1～4096 字节
}
```

PubAck 返回后应答 200。日志从 EVENTS 写入 TDengine 可能稍晚，设备收到 200 只表示平台已经持久接收。

## 5. 历史补传与网关打包

### 5.1 流程

首次处理与重投共用一条路径，区别只在于是否已有选定的计划。

```mermaid
sequenceDiagram
  autonumber
  participant G as 网关
  participant P as processor
  participant D as device
  participant V as Valkey
  participant K as PROC_PLAN
  participant E as EVENTS
  G->>P: history/post 或 pack/post（经 connector、UPLINK）
  P->>K: 按源位置查找已选计划
  alt 已有计划
    K-->>P: 原字节与 subjects
  else 首次处理
    P->>P: 解析结构，核对点数与身份数
    P->>V: 查设备重发窗口，pack 另查子设备会话
    P->>D: BatchResolveSubDevices（缓存未命中的身份）
    D-->>P: 挂载、启用状态与产品
    P->>P: 按各自物模型校验，生成事件与 dropped
    P->>V: 按折算点判定租户、平台额度
    P->>K: 条件写计划，读回并校验赢家
  end
  P->>E: 按编号发布 prop、event
  E-->>P: 全部 PubAck
  P-->>G: post_reply（code、data.dropped）
  P->>V: 登记重发窗口
  P->>P: 发布完成凭证，确认 UPLINK
```

任何一步得出拒绝结论时，选定一份没有输出的格式 1 计划，再应答。整条报文要么全部写入，要么全部不写。

### 5.2 身份核对

发布者自身的身份直接取信封，不调用 device。其他身份经 `device.BatchResolveSubDevices` 解析，`tenant_id` 与 `gateway_id` 取信封，不取报文中的任何值。

| 返回 | 结果 |
|---|---|
| `found=false` 或 `attached=false` | 6202。两种情况返回相同的码和文字，网关不能借此探测其他设备是否存在 |
| `enabled=false` | 6204 |
| 三项都为真 | 继续 |

**缓存。** 使用[网关专题](p4-gateway.md)第 5.13 节在 `pkg/deviceclient` 中提供的子设备缓存：肯定结果的有效期为 `sub_device_cache.ttl`，默认 5 分钟，按 `dom.device.device.changed` 的修订失效，否定结果不缓存。广播丢失时，解除挂载后最长一个有效期内仍可能接受旧网关的补传。

**打包的登录核对。** `pack/post` 要求子设备已通过本连接登录，用一次批量会话读取判断，规则同样见该节：子设备条目属于信封中的连接时通过；网关条目仍是该连接而子设备条目不是，回 6203；网关条目已变化或不存在，说明报文在断线前发出，以挂载关系为准接受。

**依赖不可用。** 规则与该节相同：先重投，再给出确定的结论。`processor-uplink` 最多投递 8 次，之后进入死信，而死信中的 UPLINK 位置无法被证明，会使检查点停止推进。因此前 3 次投递返回可重试错误，从第 4 次投递起不再重试，给出确定的结论。第 4 次投递时进程退出的，由第 5 次投递给出：

| 不可用的依赖 | 第 4 次及以后投递的结论 |
|---|---|
| device，且缓存未命中 | 503，没有输出，不登记重发窗口。设备以同一 `id` 重发 |
| Valkey 会话 | 以挂载与启用状态为准接受，计入 `iot_processor_split_degraded_total{cause="session"}`。未登录只是协议次序问题，已禁用、已删除、已解除挂载的子设备仍会被拒绝 |

退避期间只影响当前报文，不暂停整个消费者。

`pack/post` 的 `subDevices` 中写网关自己按 6202 拒绝，网关自身的数据放在 `params` 顶层。`history/post` 可以写发布者自己。

### 5.3 校验次序

多个错误同时存在时返回最先命中的一个：

1. JSON、`id`、`method` 不合法：400。
2. `params` 结构不对，缺少 `identity`、`productKey` 或 `deviceName`，数据点缺少 `value` 或 `time`，同一身份出现两次：460。
3. 超过 50 个身份或 500 个数据点：413。`pack/post` 的 50 只计子设备，500 含网关自身的数据点。
4. 身份：6202、6204，再到 6203。
5. 子设备产品不存在 404，物模型未发布 6100。
6. 报文顶层 `ts` 无法解析：6109。
7. 逐点校验。规则与 `batch/post` 相同，按数据点所属产品的校验模式处理：严格模式的产品有一点不合法则整条失败，返回该点的错误码；宽松模式丢弃该点并列入 `dropped`。物模型中找不到标识符时，沿用现有做法在 500 ms 内重读该子设备的产品，版本更新时整条报文重新校验一次。
8. 限速：429。

错误的 `msg` 带出错位置，写法同第 5.5 节，例如 `2/pressure@1731000000000: value out of range`。

### 5.4 拆分与编号

| 项 | `history/post` | `pack/post` |
|---|---|---|
| 块的次序 | `params` 数组次序 | 网关自身在前，再按 `subDevices` 数组次序 |
| 属性 | 每个身份一条 PROPERTY，含全部采样时间 | 每个身份按 `time` 分组，每组一条，次序同 `batch/post` |
| 事件 | 每个数据点一条，排在该身份的属性之后 | 同左 |
| `backfill` | 恒为 true | 按子设备产品的迟到阈值判定 |
| `rule_eligible` | 每个点显式写 false | 沿用现有 `Eligible()` 规则 |
| `event_time` | PROPERTY 取最早的采样时间，EVENT 取自身时间 | 同 `batch/post` |
| 超前 5 分钟以上 | 该点改用接收时间，事件标记 `event_time_corrected` | 同 `batch/post` |
| `rt.` 实时推送 | 不发送 | 发送 |

- 整条报文的事件统一编号，第 i 条的 mid 为 `idgen.Derive(信封 mid, i)`。分区按事件自己的设备 ID 计算。
- `gateway_id` 填发布报文的设备。发布者自身的事件沿用信封的 `gateway_id`，直连设备为空。
- 来源坐标 `source_epoch`、`source_partition`、`source_seq` 取原 UPLINK 位置，不随子设备改变。
- 没有任何有效数据点的身份不产出事件。
- **合并重复点。** 时间修正之后，同一身份的同一标识符有多个点的采样时间相同时合并为一个：标量与数组取报文中靠后的值，struct 按字段合并，同一字段取靠后的值。时序库按列覆盖同一时刻的行，这样合并后写入的结果不变。多个超前的点都会改为接收时间，设备也可能直接写出两个相同的 `time`，不合并会让 rule-eval 收到无法判断先后的重复值。合并只在通过校验的点之间进行，先于费用计算，被合并的点不列入 `dropped`。`history/post`、`pack/post` 与共用同一段实现的 `batch/post`（含透传脚本输出的批量元素）都遵守这条规则。事件不合并。
- history 的最新值由 `data-writer-latest` 按采样时间比较，`pkg/latest` 已支持同一事件内同一标识符的多个采样时间，只有更新的点才会写入。

### 5.5 丢弃清单的写法

`MessageTrace.dropped` 每条不超过 97 字节，这个上限不变。拆分类报文增加块序号：

| 报文 | 应答 `data.dropped` 与追踪 | 长度 |
|---|---|---|
| `batch/post`（不变） | `{identifier}@{time}` | 64 + 1 + 32 = 97 |
| `pack/post` 网关自身 | `{identifier}@{time}` | 97 |
| `pack/post` 子设备 | `{subDevices 下标}/{identifier}@{time}` | 2 + 1 + 64 + 1 + 29 = 97 |
| `history/post` | `{params 下标}/{identifier}@{time}` | 97 |

- 下标为从 0 开始的十进制数，最大 49。下标在设备报文中唯一确定一个身份，比重复 `productKey` 与 `deviceName` 短得多。
- 带下标时 `time` 截断到 29 字节。合法的毫秒时间戳只有 13 位，截断只影响非法输入，在 UTF-8 字符边界截断。
- 标识符不允许包含 `/` 与 `@`，因此格式没有歧义。设备发来的非法标识符中的这两个字符保留，只作显示用途。
- `PropertyReport.dropped` 只列本身份的丢弃项，不带下标，放在该身份的第一条 PROPERTY。这样 rule 与 data 读到的格式与现有批量上报相同。身份没有产出 PROPERTY 时只在应答与追踪中出现。
- 清单合计最多 500 条，计划的 `dropped` 保存带下标的写法，供重发应答使用。

### 5.6 透传产品

**透传产品的子设备可以出现在 `history/post` 与 `pack/post` 中。** 报文由网关以标准 JSON 编写，子设备的原始二进制已经由网关解析过，平台直接按该产品的物模型校验，不调用脚本。透传产品的网关本身也可以发布这两个 Topic。

`thing/model/up_raw` 的脚本若输出 `thing.history.post` 或 `thing.pack.post` 元素，继续返回 501。脚本只能看到单台设备的二进制，允许它声明其他设备的身份会让一个产品的脚本作者写入同租户其他产品的数据。

## 6. 计划格式 2

### 6.1 字段

[`processing_plan.proto`](../../api/proto/iot/event/v1/processing_plan.proto) 的增量：

```proto
message ProcessingPlan {
  message Output {
    // 1～4 不变。
    // 该输出所属身份在 subjects 中的下标。格式 1 必须为 0。
    int32 subject_index = 5 [(buf.validate.field).int32 = {gte: 0, lte: 50}];
  }
  // Subject 是一个身份及其判定依据，随计划冻结。
  message Subject {
    string device_id = 1 [(buf.validate.field).string.uuid = true];
    string product_id = 2 [(buf.validate.field).string.uuid = true];
    int64 product_revision = 3 [(buf.validate.field).int64.gte = 0];
    int64 model_version = 4 [(buf.validate.field).int64.gt = 0];
    google.protobuf.Duration late_threshold = 5 [(buf.validate.field).required = true];
  }
  int32 format_version = 1 [(buf.validate.field).int32 = {in: [1, 2]}];
  // 仅格式 2 填写。
  repeated Subject subjects = 34 [(buf.validate.field).repeated.max_items = 51];
}
```

51 个身份来自 `pack/post` 的 50 台子设备加网关自身。`gateway_id` 和「是否一律补传」可由信封推出，不重复保存。计划级的 `product_id`、`product_revision`、`model_version`、`late_threshold` 仍表示发布者。

[`plan_wire.go`](../../services/processor/internal/data/plan_wire.go) 按字段编号写出，`subjects` 位于输出列表之后，流式读取不需要回看。单份计划按 12288 字节预算固定元数据，容纳 51 个约 130 字节的身份。[`plan_subjects.go`](../../services/processor/internal/data/plan_subjects.go) 在选定前和恢复时核对身份、首次引用顺序与各输出。

### 6.2 校验与恢复

写入前和每次读回后执行同一组检查，任一不符即 `ErrCorrupt`：

| 编号 | 规则 |
|---|---|
| V1 | 格式 1 的 `subjects` 为空且全部 `subject_index` 为 0 |
| V2 | 格式 2 只允许 `phase=ingress`、`disposition=DECIDED`，来源有效的非模拟 PUBLISH 信封，至少一个输出。Topic 为 `history/post` 或 `pack/post`，产品码与设备名匹配信封。代理子设备不能打包。处理成功，已设置的应答码及实际应答均须表示成功 |
| V3 | `subjects` 为 1～50 个。仅含发布者自身输出的 `pack/post` 可以有第 51 个身份。`device_id` 互不相同，每个都被至少一个输出引用，首次引用的次序与列表次序一致 |
| V4 | `device_id` 等于信封设备的身份，其产品、修订、物模型版本与迟到阈值等于计划级字段 |
| V5 | 子设备经代理发布的 `history/post` 只能有一个身份，即信封设备 |
| V6 | 第 i 个输出的 mid 为 `Derive(信封 mid, i)`，租户等于信封租户，`simulated=false`，接收时间等于信封接收时间 |
| V7 | 输出的设备与产品等于所引用的身份。身份是信封设备时 `gateway_id` 等于信封的值，否则等于信封设备 ID |
| V8 | subject 由身份的设备 ID、租户、产品重新计算，类型只能是 `prop` 或 `event` |
| V9 | PROPERTY 的 `thing_model_version` 等于身份的物模型版本，来源坐标等于计划坐标 |
| V10 | `history/post`：`backfill=true`，每个点显式 `rule_eligible=false`，`event_time` 为最早采样时间，同一身份至多一条 PROPERTY，其中同一标识符的采样时间互不相同 |
| V11 | `pack/post`：一条 PROPERTY 只有一个采样时间，其中标识符互不相同，`backfill` 与 `rule_eligible` 按该身份的迟到阈值重新计算后相等 |
| V12 | 全部输出的数据点合计 ≤ 500 |

恢复使用计划保存的身份与版本，不再访问 device、product 或会话。子设备在两次投递之间被解除挂载，不改变已经选定的结果。

### 6.3 单个源位置的状态

下图是一条有输出的拆分类报文从首次投递到确认的过程。

```mermaid
stateDiagram-v2
  [*] --> 未选定: 首次投递
  未选定 --> 未选定: 依赖不可用，投递次数小于 4
  未选定 --> 已选定: 条件写成功并通过边界校验
  已选定 --> 已选定: 发布未全部确认，重投沿用原字节
  已选定 --> 已发布: 全部 PubAck
  已发布 --> 已完成: 凭证确认并 ack UPLINK
  已完成 --> [*]
```

| 迁移 | 触发者 | 条件 |
|---|---|---|
| 未选定 → 未选定 | processor | device 或 product 返回不可用。返回可重试错误，消费者按退避重投 |
| 未选定 → 已选定 | processor | 首个条件写成功者胜出，其他副本读回赢家。第 4 次及以后的投递仍缺少依赖时，按第 5.2 节的结论选定 |
| 已选定 → 已发布 | processor | 每个输出都取得 PubAck。EVENTS 的 `Nats-Msg-Id` 去重重复发布 |
| 已发布 → 已完成 | processor | 应答与重发窗口登记之后发布凭证。应答是尽力发送，失败不阻止完成 |

### 6.4 兼容与回退

旧版 processor 读取格式 2 时，`format_version` 的常量校验失败，按损坏处理并进入死信。死信中的 UPLINK 位置不能被证明，检查点会停止推进。因此：

- 全部副本升级并确认版本后，才能打开 `features.split_uplink`。`features.device_requests` 有相同的要求：请求与日志的计划虽是格式 1，旧版的 `restorePayload` 不认识 REQUEST 与 LOG，重投到旧副本时同样判为损坏。
- 回退二进制之前先关闭两个开关，等 UPLINK 与 SCRIPT_RETRY 中关闭前的消息全部确认，再回退。操作步骤见第 16.2 节。
- 开关关闭不影响已选定的格式 2 计划，它们照常恢复并完成。

## 7. 限速与日配额

### 7.1 为什么按字节折算

契约第 11 节分给历史补传 0.45 MiB/s，并规定按拆分后的字节折算。实测同样 500 个点，写入 EVENTS 的字节从 19.9 KB（一个身份、短标识符）到 392.5 KB（500 个不同时间的打包）。若直接按数据点计费，每秒 8000 点的打包会写出约 6 MiB，超过整个 P4 预算。

额度的单位因此是**折算点**，1 折算点等于 56 字节，平台 8000 折算点/秒约为 0.43 MiB/s。普通补传的一个点约 40～95 字节，折算后约为 1～2 点，配置数值的含义基本不变。费用用公式估算，不依赖实际编码结果：

```text
PROPERTY 字节 = 760 + Σ(20 + 标识符长度 + 取值长度)，数值与布尔的取值长度按 11 计
EVENT 字节    = 720 + 事件标识符长度 + 参数 JSON 长度
费用          = ⌈ 全部事件字节合计 ÷ 56 ⌉
```

### 7.2 键与默认值

使用 `pkg/ratelimit` 的 Valkey GCRA，周期 1 秒。先扣租户键，再扣平台键，单个租户超量时不会消耗平台额度。

| 限速 | 键 | 单位 | 租户速率 / 突发 | 平台速率 / 突发 | 拒绝时 |
|---|---|---|---|---|---|
| `history` | `iot:proc:hist:t:<tenant32>`、`iot:proc:hist:all` | 折算点 | 2000 / 20000 | 8000 / 80000 | 429 |
| `pack` | `iot:proc:pack:t:<tenant32>`、`iot:proc:pack:all` | 折算点 | 10000 / 20000 | 40000 / 80000 | 429 |
| `log` | `iot:proc:log:t:<tenant32>`、`iot:proc:log:all` | KiB | 64 / 8192 | 307 / 65536 | 429 |
| `control`，下两行以外的请求 | `iot:proc:req:ctl:t:<tenant32>`、`iot:proc:req:ctl:all` | KiB | 32 / 262144 | 91 / 524288 | 有应答回 429，`progress` 丢弃并计数 |
| `version`，`/ota/device/inform` | `iot:proc:req:ver:t:<tenant32>`、`iot:proc:req:ver:all` | KiB | 16 / 131072 | 32 / 262144 | 丢弃并计数 |
| `transfer`，`req.file` 与 `req.firmware` | `iot:proc:req:xfer:t:<tenant32>`、`iot:proc:req:xfer:all` | KiB | 20 / 16384 | 82 / 65536 | 429 |

- **打包单独计额。** `pack/post` 拆出的是实时事件，与子设备各自上报等价，占用 M1「每秒 1 万条设备事件」的基础流量，不占 P4 增量。平台 40000 折算点/秒约为 2.1 MiB/s，按每身份一点计约 2700 条事件/秒。它限制的是放大倍数：一条报文最多展开为 500 条事件，单靠 connector 每网关 500 条/秒的限制不足以约束。
- **请求分三类计额。** 三类合计 205 KiB/s，等于契约的 0.20 MiB/s。版本上报没有应答，被丢弃后要到下次上线才会重报。[OTA](ota.md) 以它判定升级成功，丢失会把已成功的设备判为超时并可能触发失败率暂停。分片下载和升级进度的流量都远大于版本上报，共用额度时会先把它挤掉，因此单独计额：`control` 用尽时只丢弃 `progress`，`inform` 不受影响，只在 `version` 自己的额度用尽时丢弃。版本上报每次上线每个模块一条，正常情况下不会用完该额度。
- **请求突发。** 一台设备上线后发送版本上报与影子读取，实测分别为 872 与 817 字节，各按 1 KiB 计。单租户 10 万台设备集中重连，两类各需约 98 MiB，合计 195 MiB。`version` 只承载版本上报，租户突发取 128 MiB。`control` 还要承载影子、配置、标签与 Job 请求，取 256 MiB。三类的平台突发合计 832 MiB，占 M1 EVENTS 的 2.9%。
- **分片下载的速度。** `transfer` 的平台额度约合 82 次请求/秒，按默认 64 KiB 分片为 5.1 MiB/s，租户为 1.3 MiB/s。大批量升级应使用 HTTP 下载，MQTT 分片用于无法使用 HTTP 的设备。
- 请求与日志每条按 `⌈(850 + 载荷字节) ÷ 1024⌉` KiB 计费。
- 突发值必须不小于单条报文的最大费用，否则该报文永远无法通过。启动时校验下限：`history`、`pack` 为 12000 折算点（500 条事件加 256 KiB 载荷），`log` 与三类请求为 512 KiB（256 KiB 载荷的费用为 257 KiB）。

### 7.3 判定方式与依赖故障

- 限速只在首次生成计划时执行。选定计划后的重投不再扣减。选定之前崩溃会重复扣减一次，方向偏严，不影响正确性。
- 同一批中相同键的费用先合并为一次判定。被拒绝时按到达次序逐条重新判定，放行仍有额度的报文。合并后的费用超过突发值时跳过合并，直接逐条判定：`pkg/ratelimit` 对这种请求返回参数错误，不能当作 Valkey 故障处理。
- 拒绝结论写入计划，重投得到同样的 429。设备以同一 `id` 重发时是新的报文，重新判定。

| 限速 | Valkey 不可用时 | 理由 |
|---|---|---|
| `history`、`log` | 回 503，不产出事件 | 设备保留着缓存，稍后重发没有损失。放行则失去对 EVENTS 的唯一保护 |
| `pack`、`control`、`version`、`transfer` | 放行，计入 `iot_processor_limit_degraded_total{limit}` | 实时数据与运维请求不能因缓存故障中断，此时仍受 connector 的单设备与网关限速约束 |

### 7.4 日配额的判定位置

判定放在第 3.2 节第 3 步：产品配置已解析，脚本、拆分与去重尚未开始。这一步只读取已有的当日累计，不修改它。计数在报文首次处理完成时进行，口径与超发上界归配额专题。

| 报文 | 计数 | 超限时拒绝 |
|---|---|---|
| 属性、事件、批量、历史补传、打包、透传上行、自定义 Topic、设备日志 | 是 | 是，6900 |
| 指令应答、`request` 类、NTP | 是 | 否。拒绝会使指令、升级与证书更换停滞 |
| 命中设备重发窗口的报文 | 否 | 是。判定早于去重，超限后重发同样得到 6900 |
| 模拟注入、已有选定计划的平台重投、DLQ 重放、`RenderUplink` | 否 | 否 |

- `route.go` 的分派结果按报文种类带「可因日配额拒绝」标记，上表第 1 行的种类为真，第 2 行的为假，配额判定只读这个标记。`thing/model/up_raw` 可以拒绝，与它共用 `raw` 处理的 `thing/model/down_raw_reply` 属于指令应答，不可以。`up_raw` 中夹带的指令应答要执行脚本后才能识别，随透传上行一起拒绝。
- 结果尚未选定的平台重投按首次处理判定，选定时计数一次。报文第一次投递时因依赖不可用或进程退出而没有选定结果的，第二次投递照此处理，不能按投递次数跳过。没有来源代的环境只在首次投递时判定，转入脚本重试池的报文不再重复判定，规则见[配额与计量](p4-quota.md)第 8.2 节。
- 一条报文计 1 条消息，与拆出多少事件无关，点数与字节另行计量。
- 拒绝写成没有输出的格式 1 计划，`code=6900`，不登记重发窗口。`up_raw` 无法取得 `id`，回 `{"id":"","code":6900}`。
- 计数键、刷新间隔与限额来源见[配额与计量](p4-quota.md)。

### 7.5 公平调度

P4 不在 processor 内增加按租户排队。单租户过载已有四层约束：connector 的单设备限速与连接配额、日配额的短路径、拆分与日志的租户额度、脚本并发隔离。在分区内重排消息会改变完成次序，使连续前缀推进变慢。剩余风险是一个租户在日配额耗尽前集中发送普通属性，由 P5 的多租户压测复核。

## 8. data 写入与来源证明

### 8.1 识别新类型

`pkg/mq` 新增 `ParseEventSubject(subject) (EventAddress, bool)`。它从尾部取租户与产品，中间剩余部分作为类型并用 `ValidEventType` 校验，返回分区、类型、租户与产品。DLQ 重放的 `device()` 仅接受完整解析成功的地址。`gapScope` 通过同一解析器的 `EventGapScope` 定界覆盖缺口。仅产品段损坏时，若租户段有效且与消息头一致，则覆盖该租户的全部产品。无法确认租户时覆盖整个分区。部分解析结果只用于缺口定界。

| 类型 | 允许的来源 | 写入 | 行主键 |
|---|---|---|---|
| `req.*` | processor | 不写 | — |
| `log` | processor | `device_log`，每条日志一行 | `ts` 为记录时间，`mid = Derive(事件 mid, 序号)` |
| `job` | command | `job_log` | `ts` 为本次尝试的结束时间，`mid` 为事件 mid，必须等于 `Derive(execution_id, attempt)` |
| `ota` | ota | `ota_log` | `ts` 为 `event_time`，`mid` 为事件 mid |

- `Decoder` 在传输边界核对 ce-type、subject 类型、来源、租户、分区与载荷，不符时为永久错误。`simulated=true` 的 `job`、`ota` 为非法。
- `ingest.Message` 增加 `Lines []Line{Mid, At, Values}`，`plan()` 对它逐行展开。一次投递仍对应一个 `Message` 和一个结果，多行全部写入后才确认。
- 三张表都由 `data-writer-tdengine` 普通覆盖写。每行内容不变，重复写入得到相同结果，不需要 `cmd_log` 那样先读修订再写。
- 三张表按事件的 `receive_time` 选择档位库，重投落在同一个库。

### 8.2 进度登记规则

来源证明只保证属性、事件与状态的完整性。规则按类型分为两组：

| 组 | 类型 | 写入成功 | 永久失败、过期 | 可重试失败 |
|---|---|---|---|---|
| 参与证明 | `prop`、`event`、`status` | 确认序号。第 8.3 节第一种情形丢弃的点不影响确认 | 登记缺口，不确认（现状） | 登记缺口，等待补写（现状） |
| 不参与证明 | `log`、`job`、`ota`、`req.*` | 确认序号 | 确认序号，进入死信或丢弃，不登记缺口 | 确认序号，消息按原策略重投 |

- 属于后一组要求 subject 解析成功，且 ce-type 与 subject 类型匹配。任何一项不符都按前一组处理，避免把写坏的属性事件伪装成日志而跳过证明。
- **可重试失败也立即确认序号。** 序号确认表示「该位置不影响证明」，与日志是否写成无关。等到最后一次投递再确认会留下漏洞：进程在最后一次投递中途退出时，消息由投递次数告警转入死信，序号永远不会确认，连续前缀停在该处。
- `Held`（TDengine 熔断或进度库不可用）时整个消费者暂停，不确认任何序号，与现状相同。
- 永久失败计入 `iot_data_writer_unproven_failures_total{type}`，并触发告警。

### 8.3 过期的数据点

[TD-36](../standards/database-tdengine.md) 要求写入前过滤早于保留期的数据。接收时已过期和积压后过期的处理不同。

| 情形 | 处理 |
|---|---|
| 数据点在平台接收时已早于或接近保留期：`sample_time < receive_time − (KEEP − 2 天)` | 丢弃该点，计入 `iot_data_writer_points_expired_total`，其余点照常写入，确认序号，不登记缺口。全部点都如此时该消息按已完成处理 |
| 接收时没有越过上述界限，从接收到写入超过 1 天才过期 | 保持现状，登记 `retention` 缺口 |

- **丢弃界限比写入界限早一天。** 现有的写入界限是「当前时间 − (KEEP − 1 天)」，随写入时刻移动。两个界限相同时，处理时延会使边界上的点通过第一种判断、却在写入时过期，整条消息不能确认。相差一天之后，只有平台积压超过 1 天才会出现第二种情形，那时数据确实是平台没有及时写入。
- 先按第一种情形剔除，再用现有写入界限检查剩下的点。第一种判断只用报文内的时间与接收时间，重投结论不变。
- 选定的产品阈值由 processor 核对。data 在过滤之前按毫秒拒绝不可能的资格，补传、超前或年龄超过全局最长 7 天的点不能带 `rule_eligible=true`。归档、最新值和死信重放共用该检查。
- 滚动升级期间旧 API 仍按一天余量计算。writer 在登记缺口或确认 EVENTS 前，按租户把本批放弃的原始属性和事件的最晚毫秒加一，以当前来源代次单调推进主库的 `raw.complete_from`。只有镜像写入失败或缺少资格时，镜像缺口不影响原始查询，也须先保存原始下界。更新失败则整批暂停。回退后该下界继续有效，不影响状态和镜像。
- **属性与事件的原始完整性下界同步后移一天。** [P3 数据设计](p3-data.md)第 3.4 节的 `cut_i(t)` 对这两类原始来源改为 `t − KEEP_i + 2 天`，与丢弃界限相同，使被丢弃的点总在 `complete_from` 之前。不改时，原始导出与插值会把缺少这些点的区间当作完整数据返回。规则镜像不变，合格点的年龄不超过迟到阈值，最长 7 天。连接状态不在丢弃范围内，保持 1 天，后移会使已有的 `status_prefix` 失效。
- 第一种情形是设备补传了平台承诺不保存的数据，不是平台丢失数据。代价是保留期最后 2 天内的补传不写入。
- `event`、`job_log`、`ota_log` 使用同一判断。`device_log` 例外：记录时间越过丢弃界限时不丢弃，`ts` 改用接收时间加条目下标的毫秒数，与第 4.3 节相同，`time_corrected` 置为 true，照常写入。结果只由报文决定，重投不变。设备掉电后从 2000-01-01 或固件编译日期重新走时，正是需要查日志的情况。
- KEEP 取该消息路由到的档位库。重算任务（第 10 节）没有序号需要确认，早于写入界限的行直接丢弃，计入任务的 `expired_row_count`。

### 8.4 死信

- `data-writer-tdengine` 的可重放白名单增加 `log`、`job`、`ota`，不含 `req.*`。`req.*` 在该消费者没有可补写的内容，业务处理由属主自己的 durable 重放。
- 不参与证明的类型没有缺口记录，重放时只核对原流身份、原始头与载荷，不要求 UPLINK 坐标。重放消息写入新的 EVENTS 序号，按第 8.2 节确认。
- `req.*` 的死信正文可能含签名与证书请求。来源登记为 `device-shadow`、`device-request`、`device-file`、`pki-request`、`command-job`、`ota-report`、`ota-firmware` 的死信，以及任何来源中 subject 类型以 `req.` 开头的死信，都只返回脱敏摘要，不返回正文。
- 新 durable 与重放许可见[契约第 7.3 节](p4-contracts.md)。

### 8.5 rule-eval 的前置修改

[`properties()`](../../services/rule/internal/service/workflow/device.go) 校验整条 PROPERTY，保留各属性的采样时间。多采样补传由 [rule-eval](../../services/rule/internal/biz/workflow/history.go) 按以下规则处理。

- `backfill=true` 且同一标识符有多个采样时间时，按采样时间升序拆成多个输入。每个输入的 `MID = Derive(原 mid, 500 + 组序号)`，`RootMID` 为原 mid，`EventTime` 为该组时间。加 500 是因为第一条事件的 mid 就是信封 mid，直接用组序号会与同一信封其他事件的编号（0～499）相同，被去重误判。
- 拆分之前先用标识符并集匹配绑定。没有绑定声明接收历史数据时，整条消息直接确认，不展开。补传默认不触发实时规则，绝大多数消息在这里结束。
- 按设备协议的 UTC 毫秒分组。同一标识符在同一毫秒出现两次，或非补传事件出现重复标识符，均为永久错误。生产者须按第 5.4 节合并重复点。
- 多采样补传必须有来源位置和模型版本，各点的 `rule_eligible` 显式为 false。8,192 个展开字段的上限按采样组核算。索引只对字段并集匹配一次。
- 同根的历史转发用各组派生 MID 作为固定路径分支。该标记只在引擎内拆分时产生，不能由设备指定。反馈链继续沿已提交动作核对祖先，原有冷却、速率与授权检查仍然有效。
- 单一采样时间的事件不改变 MID 与处理路径，已有的去重记录继续有效。
- 各输入依次提交，全部完成后才确认消息。消费者本地续期不会增加 JetStream 投递次数。每次展开都按租户批查 `(consumer, input_mid)` 和来源摘要，跳过已提交的输入。选版失败时，只有全部组均有一致的提交证据才能确认。

这项修改必须先于 `features.split_uplink` 上线。

## 9. 存储与查询

### 9.1 超级表

三张新表建在全部设备档位库，标签为 `tenant_id`、`product_id`、`device_id`，主键 `(ts, mid)`，每台设备一张子表。

```mermaid
erDiagram
  device_log {
    timestamp ts PK "记录时间"
    varchar mid PK "Derive(事件 mid, 序号)"
    varchar level "VARCHAR(8)，小写"
    varchar module "VARCHAR(64)"
    varchar code "VARCHAR(64)"
    varchar trace_id "VARCHAR(64)"
    varchar content "VARCHAR(4096)"
    timestamp receive_time "平台接收时间"
    bool time_corrected "记录时间是否被修正"
  }
  job_log {
    timestamp ts PK "本次尝试的结束时间"
    varchar mid PK "Derive(execution_id, attempt)"
    varchar job_id "VARCHAR(32)"
    varchar execution_id "VARCHAR(32)"
    int attempt "从 1 开始"
    varchar type "VARCHAR(16)，操作类型"
    varchar state "VARCHAR(16)，本次尝试的结束状态"
    int progress "0～100，没有时为 NULL"
    varchar error_reason "VARCHAR(64)"
    varchar command_mid "VARCHAR(32)，指令类任务"
    timestamp create_time "执行创建时间"
    timestamp start_time "开始发送时间"
  }
  ota_log {
    timestamp ts PK "变化时间"
    varchar mid PK "事件 mid"
    bigint revision "模块行修订"
    varchar kind "VARCHAR(16)，version_changed 或 upgrade_finished"
    varchar module "VARCHAR(64)"
    varchar from_version "VARCHAR(64)，变化前版本"
    varchar to_version "VARCHAR(64)，变化后版本"
    varchar target_version "VARCHAR(64)，占用结束时填写"
    varchar job_id "VARCHAR(32)"
    varchar execution_id "VARCHAR(32)"
    int attempt "占用结束时填写"
    varchar state "VARCHAR(16)，升级结果，小写"
    varchar error_reason "VARCHAR(64)"
  }
  msg_log {
    timestamp ts PK "接收时间"
    varchar mid PK "信封 mid"
    varchar gateway_id "VARCHAR(32)，P4 新增"
    varbinary payload "重算的原文来源"
    int payload_size "截断前字节数"
  }
  coverage_gap {
    uuid incident_id "重算任务 ID"
    text cause "新增 replay"
    bigint repair_seq "降采样修复号"
  }
  data_task {
    uuid id PK
    text kind "message_replay"
    jsonb params "产品、设备与时间范围"
    jsonb checkpoint "游标与采样区间"
  }
  data_task ||..o{ msg_log : "按设备与接收时间读取"
  data_task ||..o| coverage_gap : "结束时登记修复区间"
```

- `msg_log` 与 `conn_log` 各加一列 `gateway_id VARCHAR(32)`，直连设备为 NULL。`MessageLog.gateway`（字段 19）与 `ConnectionLog.gateway`（字段 15）返回 `devices/{id}`。`MessageTrace.gateway_id` 已经存在并由 processor 填写，data-writer 读取它写入新列。`ConnectionTrace` 追加 `gateway_id`，由[网关专题](p4-gateway.md)的 connector 填写。
- 行长按 TD-50 口径，`device_log`、`job_log`、`ota_log` 分别约为 4.4 KB、0.3 KB、0.5 KB，低于 40 KB 上限。

归档记录与列的对应如下，字段定义以 [Jobs](p4-jobs.md)第 8.1 节与 [OTA](ota.md)第 10.1 节为准。枚举写入小写名称，空字符串与未设置的字段写 NULL。当前状态以 command、ota 的 PG 为准。

| `job_log` 列 | `JobExecutionRecord` 字段 |
|---|---|
| `ts` | `end_time` |
| `mid` | `Derive(execution_id, attempt)`，与事件 mid 核对 |
| `job_id`、`execution_id`、`attempt`、`type`、`state`、`error_reason`、`create_time` | 同名字段 |
| `progress` | `progress`，仅 `message` 与 `ota_upgrade` 有值。该字段为 `optional`，设备报告的 0 照常写入，未设置才写 NULL |
| `start_time` | `start_time`，本次尝试没有写出时为 NULL |
| `command_mid` | `command_mid`，仅指令类任务有值 |

| `ota_log` 列 | `OtaModuleRecord` 字段 |
|---|---|
| `ts`、`mid` | `DeviceEvent.event_time`、事件 mid |
| `revision`、`module`、`job_id`、`execution_id`、`attempt`、`target_version`、`error_reason` | 同名字段。只有版本变化时任务相关各列为 NULL |
| `from_version`、`to_version` | `previous_version`、`version` |
| `kind` | `result` 未指定时为 `version_changed`，否则为 `upgrade_finished` |
| `state` | `result`：`succeeded`、`failed`、`expired`、`released`，未指定时为 NULL |

`job_log` 的 `ts` 是本次尝试的结束时间，由 command 在结算事务中写入 outbox，重投不变。设备长期离线、上线后才执行的结果因此按发生时间查到，不受执行创建时间早于档位保留期的影响。

### 9.2 登记点

新增一张固定设备表需要同时修改以下位置，缺少任何一处都会导致建表、写入或清理失败：

| 位置 | 内容 |
|---|---|
| `services/data/internal/biz/schema/definition.go` | 表名常量、`Fixed()` 列定义、`Target.Validate` 的设备固定表列表 |
| 同包 `manager.go` 的启动建表与结构核对 | 对全部档位库逐一建表，漂移核对包含新表 |
| `services/data/internal/data/tdengine/write.go` | `tableNames` 的前缀：`dlog`、`job`、`ota` |
| `services/data/internal/data/tdengine/query_log.go` | `logTable`、`logDestinations`、`filterLogs` |
| `services/data/internal/biz/query/log_model.go`、`internal/service/query_log.go` | 查询类别、领域结构、响应转换 |
| `docs/standards/database-tdengine.md` | TD-13 清单加 `device_log`，P4 写入来源，TD-25 改写。TD-36、TD-39 登记第 8.3 节的丢弃界限与设备日志的时间修正 |
| [清理与注销](p4-purge.md) 的子表前缀清单 | `dlog_`、`job_`、`ota_` |

[TD-25](../standards/database-tdengine.md) 要求 `job_log`、`ota_log` 每次尝试或每次变化写入一行。重投使用相同的键与内容。

### 9.3 查询接口

三个方法加入 [`DeviceLogService`](../../api/proto/iot/data/v1/device_log_service.proto)，主体为 USER 与 APP。

| RPC | HTTP | 权限码 | 过滤 |
|---|---|---|---|
| `ListDeviceLogs` | `GET /api/v1/{parent=devices/*}/deviceLogs` | `data:deviceLog:read` | `level`、`module`、`code` 等值 |
| `ListJobLogs` | `GET /api/v1/{parent=devices/*}/jobLogs` | `data:jobLog:read` | `job`（`jobs/{id}`） |
| `ListOtaLogs` | `GET /api/v1/{parent=devices/*}/otaLogs` | `data:otaLog:read` | `module` |

- 分页、时间范围、排序方向、每页 2 MiB 提前结束和可见性检查与 `ListEventLogs` 完全相同：`start_time`、`end_time` 必填，`page_size` 默认 20、上限 200，游标为 `(ts, mid)`。
- 错误沿用 `DATA_DEVICE_NOT_FOUND`、`DATA_QUERY_RANGE_EXCEEDED` 与公共参数错误，不新增 reason。
- `DeviceLog` 返回 `mid`、`time`、`time_corrected`、`receive_time`、`level`、`module`、`code`、`trace_id`、`content`。`mid` 是单条日志的标识，不是报文 mid，不能用于 `GetMessageTrace`。排查上报报文时按 `receive_time` 查询报文日志，处理成功的报文只在产品开启调试时有记录。
- 设备日志由设备编写，平台不解析其中的内容，也不识别其中的敏感信息。权限码与事件查询分开，角色模板中只有 `tenant_admin` 默认授予 `data:deviceLog:read`，`tenant_viewer` 不授予。`data:jobLog:read` 与 `data:otaLog:read` 两个模板都授予。

### 9.4 按 mid 查全链路

`GetMessageTrace` 分别核对发布者与事件所属设备的可见性。报文日志默认只记录异常与模拟报文（[数据面契约](data-plane.md) D13）。拆分类报文按网关产品的调试开关决定是否记录成功报文。

1. **从报文找事件。** `thing.pack.post` 的派生 mid 先在 `[receive_time − 120 s, receive_time + 5 min]` 内按租户与 mid 只读键列，得到子设备 ID，再批量核对各设备的可见性，只读取调用者有权查看的事件正文。`thing.history.post` 的事件时间可以早很多天，跨子表按时间全范围查找代价过高，只列出发布者自己的事件。两种情况都返回 `event_count`，调用者可以看出是否有未列出的事件。
2. **从事件找报文。** 子设备事件在本设备的 `msg_log` 中找不到原报文时，按同一毫秒前缀在租户内再查一次。找到的报文属于网关。没有报文记录，或调用者看不到该网关时，只返回事件本身。补传事件的时间可能比 mid 早很多天，超出定位窗口时只能由网关的报文验算出来：没有报文记录或调用者看不到网关时返回 `MESSAGE_TRACE_NOT_FOUND`，改用 `ListEventLogs` 按时间查询。看得到时只返回网关的报文。

## 10. 原始报文重算

### 10.1 范围

产品修正解析脚本或物模型后，用保存的原文重新计算历史属性与事件。

| 项 | 规则 |
|---|---|
| 原文来源 | `iot_trace.msg_log.payload`。只在产品开启调试或处理出错时保存，最长 16 KiB，保留 15 天 |
| 可重算的报文 | `property/post`、`event/{eid}/post`、`batch/post`、`up_raw`，且 `payload_size` 等于已保存的长度，`simulated=false`，`duplicate=false`。子设备经网关代理发布的报文按子设备自己计 |
| 写入 | `prop_{pid}`、`prop_ext`、`event`，使用原 mid 派生的 ID 覆盖写 |
| 不写入 | 最新值、`rprop_{pid}`、`msg_log`、`status_log`。不发布 UPLINK、EVENTS、`rt.`，不应答设备 |

`history/post` 与 `pack/post` 不参与重算。它们会写入任务范围之外的设备和产品，而创建任务时只核对了所选设备的可见性。其他只应答、不写时序数据的报文没有可重算的内容。

周期规则读取 `rprop_{pid}`，它保存的是当时已经用于判断的值，重算不改变它。业务需要更正规则结果时使用既有的规则更正流程。

已知的两个限制写在接口说明中：新脚本不再产出的属性，旧列值仍然保留；事件的时间或编号因脚本变化而改变时，旧行不会删除。

### 10.2 接口

`MessageReplayTaskService`，主体只允许 USER，不接受平台管理员代租户操作的短期授权。

| RPC | HTTP | 权限码 | 说明 |
|---|---|---|---|
| `CreateMessageReplayTask` | `POST /api/v1/messageReplayTasks` | `data:messageReplayTask:create` | `request_id` 幂等，写审计 |
| `GetMessageReplayTask` | `GET /api/v1/{name=messageReplayTasks/*}` | `data:messageReplayTask:read` | 可见性同导出任务 |
| `ListMessageReplayTasks` | `GET /api/v1/messageReplayTasks` | 同上 | 按 `state`、`create_time`、`creator` 过滤 |
| `CancelMessageReplayTask` | `POST /api/v1/{name=messageReplayTasks/*}:cancel` | `data:messageReplayTask:cancel` | 写审计 |

| 字段 | 约束 |
|---|---|
| `product` | 必填，不可变 |
| `devices` | 必填，1～100 台，须属于该产品且对调用者可见，已删除的设备拒绝 |
| `receive_start_time`、`receive_end_time` | 必填，接收时间区间，不早于 15 天前，不晚于创建时刻 |
| `state`、`progress_percent`、`create_time`、`start_time`、`end_time`、`error`、`cancel_requested`、`creator` | 只读，含义同 `DataExportTask` |
| `result` | 只读：`message_count`、`replayed_count`、`truncated_count`、`rejected_count`、`written_row_count`、`expired_row_count` |

| reason | gRPC code | 场景 |
|---|---|---|
| `DATA_MESSAGE_REPLAY_TASK_NOT_FOUND = 52` | `NOT_FOUND` | 不存在或不可见 |
| `DATA_MESSAGE_REPLAY_TASK_FINISHED = 53` | `FAILED_PRECONDITION` | 取消已成功或失败的任务 |
| `DATA_MESSAGE_REPLAY_SOURCE_EMPTY = 54` | `FAILED_PRECONDITION` | 范围内没有保存原文的报文，提示先开启产品调试 |
| `DATA_MESSAGE_REPLAY_LIMIT_EXCEEDED = 55` | `RESOURCE_EXHAUSTED` | 候选报文超过 20 万条，metadata 带 `limit` 与 `count` |

每个租户同时只能有一个未结束的任务，超出返回 `QUOTA_EXCEEDED`。这避免两个运行中任务交叉覆盖同一范围。每页独立选取当前发布的脚本与物模型，任务跨页不保证同一版本。需要全程同版时，等待相关发布完成后再创建任务，执行期间暂停换版。

### 10.3 任务状态

状态由 `pkg/lro` 维护，与导出任务相同。

```mermaid
stateDiagram-v2
  [*] --> queued: 创建并写审计
  queued --> running: data-writer 领取第一步
  queued --> canceled: 取消
  running --> running: 写入一页并推进游标
  running --> succeeded: 没有下一页
  running --> failed: 计划不符、同一步 5 次失败，或 1 小时没有推进
  running --> canceled: 取消请求在步骤边界生效
  succeeded --> [*]
  failed --> [*]
  canceled --> [*]
```

任务使用 `pkg/lro`，表为已有的 `data_task`，`kind=message_replay`。步骤经 `task.data.message_replay` 投递给 data-writer 的 durable `data-task-message-replay`。消费参数：AckWait 120 秒，处理时限 60 秒，最多投递 5 次，每批 1 条，并发 1。终态任务保留 30 天。

任务进度经 `rt.{tenant}.task` 推送，新的种类须在两处登记：

- data 的 `taskStore`（[`register_export.go`](../../services/data/server/register_export.go)）把 `message_replay` 对应到集合 `messageReplayTasks`，并在 `OnTerminal` 中归还任务名额。data-writer 装配的 Store 使用同一份登记，包括导出任务的 `OnTerminal` 与 `AfterTerminal`，因为数据清理在 data-writer 中取消这两种任务。缺少登记时 `pkg/lro` 拒绝创建任务。
- push 的任务登记表（[`access.go`](../../services/push/internal/biz/access.go)）增加 `data`、`message_replay`、`messageReplayTasks`、`data:messageReplayTask:read` 一行。缺少时进度提示被丢弃。

### 10.4 每步做什么

每一步先写入上一步计划好的一页，再为下一页计算范围。

```mermaid
sequenceDiagram
  autonumber
  participant W as data-writer
  participant T as TDengine
  participant P as processor
  participant G as iot_data
  Note over W,P: Prepare（事务外，可以重做）
  W->>T: 读取 planned 指定的一页原文
  W->>P: RenderUplink
  P-->>W: 规范化事件
  W->>W: 核对整页身份、结果摘要和采样区间，不符则停止
  W->>T: 用已核对的结果覆盖写 prop、prop_ext、event
  W->>T: 按游标读取下一页原文
  W->>P: RenderUplink，按返回前缀生成下一页计划
  Note over W,G: Apply（一个事务）
  W->>G: 累计本页结果，planned 改为下一页，写下一步消息
```

- 一页最多 100 条报文且原文合计不超过 1 MiB，按 `(ts, mid)` 升序，使同一设备较晚的报文最后写入。
- 首步只做计划。以后每步的下一页以 `RenderUplink` 实际返回的非空前缀为界，余项留给后续步骤。对该前缀的原文和规范化结果计算摘要，取覆盖全部潜在写入行的采样区间，连同条数、起止键存入检查点。先纳入可能因保留期而丢弃的行，写入时按第 8 节过滤。
- 每次重做按相同键范围和条数上限取回原文，重新渲染。**在首行写入前**比对起止键、条数、摘要与区间。原文过期、返回前缀缩短或任一项不符，本次不写入，向 `Apply` 传递失败原因。锁内仍是同一步且未取消时调用 `StepContext.Fail`，不得改用新计划覆盖旧检查点。任务终结后用户可用稳定的脚本重新创建。依赖故障按下述重试处理。
- 只写本次核对过的内存结果。重算允许脚本使用时间与随机数，锁定版本也不能保证输出相同。进程在 TDengine 部分落盘或写完后、提交前退出，重做仍受同一计划约束，`pkg/lro` 在行锁内复核步骤号，计数只提交一次。
- `RenderUplink` 返回 `UNAVAILABLE` 或 `RESOURCE_EXHAUSTED` 时该步失败并按退避重试。单条报文被判为错误时计入 `rejected_count` 并继续。
- 结束时（成功、失败、取消）在终态事务内执行两件事：把 `data_tenant_usage.active_replay_count` 减 1；登记降采样修复。

**降采样修复。** 终态事务以已处理与 `planned` 页的采样区间取外包。只要区间非空就在 `coverage_gap` 插入一行，即使已提交的写入计数仍为零，计划中的页也可能部分落盘。`incident_id` 为任务 ID，`sources=1`，`product_id` 为任务的产品，`cause='replay'`，`state='repair'`，`repair_seq` 在锁定租户级 `data_coverage` 行后取 `next_repair_seq + 1`。已有的修复展开（`expandRepair`）据此把相交的小时窗、日窗标记为待重算。直接以 `repair` 状态写入，因此不影响原始数据的可读判断，只会让相交的汇总窗口暂时显示为 `STALE`。区间与超出保留期的窗口仍按 [P3 数据设计](p3-data.md)第 7.2 节处理。

**DP-8 实施阻断。** 终态先登记范围，所有已发出的 TDengine 写入都已落盘或确定不会生效前，不能认定汇总修复完成。[现有展开逻辑](../../services/data/internal/data/pg/rollup_arrange.go)在展开完成后把事故置为 `resolved`。若最后一笔写入晚于该轮汇总计算，同一修复号不会再次触发计算。任务超时、取消或处理进程退出均无法证明写入已终结。DP-8 实施前须给出可恢复的在途写核对依据，确保旧尝试不能再发起写入，待所有在途写有确定结果后再执行最终修复。尚无此依据时保留未修复状态，不开放重算。

### 10.5 `RenderUplink`

`iot.processor.v1.InternalService.RenderUplink`，仅 data 的 SERVICE 主体，权限码 `processor:uplink:render`，时限 10 秒。

| 请求 | 约束 |
|---|---|
| `tenant_id` | UUID |
| `items` | 1～100，每项 `mid`、`product_id`、`device_id`、`topic`、`receive_time`、`payload`（≤ 16 KiB） |

| 响应 | 含义 |
|---|---|
| `results` | 与请求同序的前缀，至少一项。编码超过 3 MiB 时提前结束，调用方从下一项继续 |
| `results[].code`、`reason` | 处理结论，非 200 时没有事件 |
| `results[].events` | `DeviceEvent`，只含 PROPERTY 与 EVENT，不带来源坐标，`rule_eligible` 一律不设置 |

- 复用解码、批量拆分、重复点合并、校验与编号代码，使用**当前**发布的脚本与物模型。不读写去重窗口、计划、限速、配额与追踪。
- 第 10.1 节以外的 Topic 返回 501，不产出事件。data-writer 在写入前核对每个事件的租户、产品、设备与请求项一致，不一致时该步失败。
- 每个副本同时最多处理 2 个请求，超出返回 `RESOURCE_EXHAUSTED`。脚本调用占用同一个租户并发额度，重算与该租户的实时透传最多各占一半。

### 10.6 PG 变更

迁移 `expand` 一次完成，全部列与约束带注释：

| 表 | 变更 |
|---|---|
| `data_task` | 无结构变更，`kind` 增加取值 `message_replay` |
| `data_tenant_usage` | 新增 `active_replay_count bigint NOT NULL DEFAULT 0 CHECK (active_replay_count >= 0)`，条件更新保证 ≤ 1。元数据巡检的 `checkUsage` 同时核对它与未结束的 `message_replay` 任务数 |
| `data_request` | `ck_data_request_method` 增加 `create_replay`、`cancel_replay` |
| `coverage_gap` | `cause` 的检查约束增加 `replay` |
| 账号授权 | `data_writer_app` 增加 `data_task` 的 `SELECT` 与 `pkg/lro` 更新任务所写各列的 `UPDATE`，推进、取消与终结共用这一组列；`data_tenant_usage` 的 `SELECT` 与 `active_replay_count`、`updated_at`、`updated_by` 的 `UPDATE`；`coverage_gap` 中 `repair_seq`、`verified_at` 两列的 `INSERT`。data-api 账号已有这些权限，`pkg/lro` 的清理者在 data-api 中把超时任务置为失败时用它登记修复。数据清理由 data-writer 取消导出任务并停用汇总计划，另需的授权见[清理与注销](p4-purge.md)第 9.5 节 |

`params` 保存产品 ID、设备 ID 列表、时间范围与候选总数，100 台设备约 4 KB，低于 `pkg/lro` 的 8 KiB 上限。`checkpoint` 保存游标、`planned`（起止键、条数、采样区间、结果摘要）、累计采样区间与计数。结果摘要为按顺序对本页每对请求项和响应项的确定性 protobuf 编码计算的 SHA-256，每项前置 4 字节大端长度。只保存摘要，不保存原文、事件或脚本。摘要缺失或不同版本编码不一致时按计划不符处理。

data-writer 增加访问 processor 的 gRPC 客户端，网络策略与证书增加这条边。

## 11. 配置

| 配置项（processor） | 默认 | 范围 | 说明 |
|---|---|---|---|
| `features.device_requests` | false | — | 请求转发与设备日志 |
| `features.split_uplink` | false | — | 历史补传与打包。要求 `ingest.source_epoch` 非空，否则拒绝启动：没有来源代就没有计划，拆分结果不能随首次处理冻结，重投时可能改变 |
| `device.target`、`device.timeout` | `dns:///device:9000`、500ms | 100ms～2s | 子设备解析 |
| `sub_device_cache.max_entries`、`ttl` | 100000、5m | 1000～1000000、1m～30m | 约 300 字节/条，默认约 30 MB |
| `limits.<name>.tenant_rate`、`tenant_burst`、`platform_rate`、`platform_burst` | 第 7.2 节 | 速率 ≥ 1，突发 ≥ 该节下限，租户值 ≤ 平台值 | 六个限速各一组 |
| `render.max_in_flight` | 2 | 1～16 | 第 10.5 节 |

| 配置项（data） | 默认 | 范围 | 说明 |
|---|---|---|---|
| `message_replay.max_messages` | 200000 | 1000～1000000 | 单任务候选报文上限 |
| `processor.target`、`processor.timeout` | `dns:///processor:9000`、10s | 1s～30s | 仅 data-writer |

授权与调用方向随首次使用它们的任务提交，对应关系见[阶段总览第 5.1 节](p4.md#51-批次)：

| 账号或方向 | 增加的权限 | 任务 |
|---|---|---|
| NATS `processor` | 发布 `iot.evt.*.req.>`、`iot.evt.*.log.>` | DP-5 |
| NATS `processor`，processor → device | core 订阅 `dom.device.device.changed`，调用 `BatchResolveSubDevices` 的目标地址、网络策略与验签公钥 | [网关](p4-gateway.md)的 GW-8 |
| processor → iam | 读取限额 | [配额与计量](p4-quota.md)的 QT-12 |
| NATS `data-writer`，data-writer → processor | `data-task-message-replay` 的五处登记与消费权，发布 `rt.*.task`，调用 `RenderUplink` 的目标地址、网络策略与验签公钥 | DP-8 |
| NATS `data-api` | 已有 `iot.evt.>` 的重放发布权，不变。`dom.>` 重放权按[契约第 7.2 节](p4-contracts.md#72-领域事件)增加拒绝规则：`dom.pki.tenant_ca.changed`、`dom.device.device.purge_requested`、`dom.product.product.purge_requested`、`dom.iam.tenant.purge_requested`、`dom.iam.user.credential_changed`、`dom.data.security.sampled`。既有拒绝项保留 | DP-2，先于这些事件的生产者 |

## 12. 容量评估

### 12.1 事件与计划大小（实测编码）

用现有 proto 与 `pkg/mq` 构造实际消息，统计 subject、头与正文的字节，不含 FileStore 每条约 30 字节的开销。P4 新载荷按契约字段编码。

| 场景 | 事件数 | EVENTS 字节 | 每点字节 | 计划字节 |
|---|---:|---:|---:|---:|
| 实时单点上报（对照） | 1 | 783 | 783 | 1380 |
| 补传，1 个身份 × 500 点，标识符平均 8 字节 | 1 | 19946 | 39.9 | 20545 |
| 补传，1 个身份 × 500 点，标识符 64 字节 | 1 | 47746 | 95.5 | 48345 |
| 补传，50 个身份 × 10 点 | 50 | 56450 | 112.9 | 67435 |
| 同一设备 500 点按时间组拆成 100 条（对照） | 100 | 93700 | 187.4 | 99346 |
| 打包，50 个身份 × 1 点 | 50 | 39250 | 785 | 50235 |
| 打包，1 个身份 × 500 个不同时间 | 500 | 392500 | 785 | 418546 |
| 补传，500 个事件点 | 500 | 370000 | 740 | 403935 |
| 影子读取 / 版本上报 / Job 上报 | 1 | 817 / 872 / 956 | — | 1186 / 1241 / 1325 |
| 设备日志 10 条，每条 80 字节 | 1 | 1817 | — | 2186 |

[P3 上行设计](p3-ingest.md)第 6.1 节的「每源位置 1.5 KiB」对请求与日志成立，对拆分类报文不成立，后者为 13～273 倍。计划空间应按「1.5 KiB × 普通报文数 + 1.3 × 拆分后 EVENTS 字节」估算。

### 12.2 M1 推算

M1 为 10 万设备、每秒 1 万条设备事件。以下为推算，未压测：

| 资源 | 推导 | 结果 |
|---|---|---|
| EVENTS | 现有 10.84 MiB/s，P4 各类按上限 1.09 MiB/s，28 GiB | 从空到满约 40.0 分钟，达到契约下限，没有余量。请求与日志的突发额度（共 896 MiB）恰好同时用完时约 38.8 分钟 |
| PROC_PLAN | 14.65 MiB/s，加补传 0.6、请求 0.28、日志 0.36 | 约 15.9 MiB/s，32 GiB 约 34 分钟写满，80% 时停止准入 |
| UPLINK | 10 MiB/s（[P2 数据面](data-plane.md)第 13.2 节），加补传、日志、请求正文约 0.7 | 约 10.7 MiB/s，12 GiB 约 19.1 分钟 |
| 子设备解析 | 5 万台子设备、有效期 5 分钟、每次 50 台 | 约 3.3 次/秒 |
| `device_log` | 假设 833 行/秒，每行约 200 字节，压缩比 5 | 约 2.9 GB/天，90 天档位约 260 GB。用满平台 `log` 额度时约 1500～3200 行/秒，90 天约 480 GB～1 TB。日志开启比例是假设，由产品开关控制，磁盘按上线后的实际增量每周复核 |

- 打包拆出的事件计入每秒 1 万条的基础流量。M1 的网关场景验收须把子设备事件计入总数，不能在 1 万条直连上报之外再叠加打包流量。
- 首个瓶颈是 EVENTS 缓冲。各类上限可以调低，不能在现有来源代内调高总和。

## 13. 可靠性

### 13.1 提交点与重投

| 退出时刻 | 重投后的行为 |
|---|---|
| 选定计划之前 | 重新解析，可能得到不同的拓扑或产品版本，没有任何输出已发布，因此安全。限速多扣一次 |
| 选定之后、发布之前或发布一部分 | 恢复原字节，补发全部输出。已写入的由 `Nats-Msg-Id` 去重，超过 2 分钟去重窗口的由下游按 mid 幂等处理 |
| 全部 PubAck 之后、应答之前 | 重新发布被去重，发送应答 |
| 应答之后、凭证之前 | 设备可能收到两次相同应答，`id` 相同，SDK 按 `id` 忽略第二次 |
| data-writer 写入后、确认序号前 | 重新写入相同主键，再确认序号 |
| 重算任务写入后、提交前 | 重做同一页 |

乱序：两条补传报文可能以相反次序写入。属性按 `ts` 覆盖，不同时间互不影响，相同时间取后写入者，与现有批量上报一致。最新值按采样时间比较。

### 13.2 依赖故障

| 故障 | 影响 | 处理 |
|---|---|---|
| device 不可用 | 缓存未命中的补传与打包 | 重试 3 次后回 503，见第 5.2 节。普通上报不受影响 |
| product 不可用 | 全部需要解析配置的报文 | 沿用现有熔断并暂停拉取 |
| Valkey 不可用 | 限速、会话核对、去重 | 见第 7.3 节与第 5.2 节。去重失败按未命中处理，与现状一致 |
| EVENTS 写满或不可用 | 全部产出 | 沿用现有熔断。请求未转发时设备收不到应答，按协议超时重发 |
| 属主服务停止 | 该类请求 | 消息保留在 EVENTS，最长 24 小时。恢复后处理，超过 30 秒的不再应答，其中 `sub/register` 只确认、不执行，分片下载超过 10 秒即如此。Interest 流因此多保留这些消息，由积压告警提示 |
| TDengine 不可用 | 日志与流水写入 | data-writer 熔断并暂停，EVENTS 缓冲，与属性写入相同 |
| processor 在重算期间不可用 | 重算任务 | 步骤重试 5 次后任务失败，已写入部分登记修复，用户重新创建 |

### 13.3 与删除的关系

重算任务可能在设备数据清理之后重新写入子表。处理 `purge_requested` 的 data 参与方先取消范围相交的重算任务，等待其进入终态。按[清理与注销第 6 节](p4-purge.md)核实所有写入副本都已装入屏障代、已发出的写入已在存储侧结束后，才可删除子表。创建任务时拒绝已软删除的设备。迟到的 EVENTS 消息和重做的旧计划都须经过墓碑拦截。

## 14. 安全

| 方面 | 设计 |
|---|---|
| 身份 | 报文中的 `identity` 只作为查询条件。租户与网关取自 connector 认证后的信封，跨租户的身份得到与不存在相同的 6202 |
| 放大攻击 | 一条报文最多 500 个输出，按输出字节计费，租户额度先于平台额度扣减 |
| 单网关写坏全租户 | 挂载关系由 device 判定，网关只能写自己名下的子设备。`gateway_id` 写入事件，可追查来源 |
| 敏感正文 | `topo/add`、`sub/register`、`cert/renew` 不写追踪与日志，`req.*` 死信不返回正文。EVENTS 中的正文最长保留 24 小时，只有登记的消费者账号可读 |
| 固件归属 | `fw-` 前缀只决定由谁处理，能否下载由 ota 校验绑定租户、设备与升级包的令牌决定，processor 不判断 |
| 设备日志 | 内容按参数绑定写入，不拼接 SQL。返回 JSON 时转义。展示端须按纯文本处理 |
| 重算越权 | 创建时核对产品与全部设备的可见性，任务不返回任何采样值。内部方法仅接受 data 的服务身份 |
| 审计 | 重算任务的创建、取消与结束各一条，含产品、设备数、时间范围与行数 |

| 威胁 | 场景 | 对策 |
|---|---|---|
| 伪装 | 网关冒充其他网关的子设备上报 | 按信封网关核对挂载关系 |
| 篡改 | 修改计划使子设备事件改投其他租户 | V6～V8 重新计算 subject 与身份，不符即停止 |
| 抵赖 | 否认重算覆盖了历史 | 创建审计与任务记录保留操作者和范围 |
| 信息泄露 | 用错误码探测设备是否存在 | 不存在与未挂载返回相同结果 |
| 拒绝服务 | 大量日志、补传或分片请求挤占缓冲 | 第 7.2 节各类独立额度 |
| 权限提升 | 其他服务调用 `RenderUplink` 执行脚本 | 调用方与权限码双重白名单 |

## 15. 监控告警

### 15.1 指标

| 指标 | 类型 | 标签 |
|---|---|---|
| `iot_processor_requests_total` | counter | `name`（九个请求名）、`result`（`forwarded`、`rejected`、`limited`、`dropped`） |
| `iot_processor_split_messages_total` | counter | `topic`（`history`、`pack`）、`result`（`ok`、`device_error`、`identity`、`limited`、`unavailable`） |
| `iot_processor_split_units_total` | counter | `topic`、`result`（`accepted`、`limited`），折算点 |
| `iot_processor_split_degraded_total` | counter | `cause`（`session`） |
| `iot_processor_limit_degraded_total` | counter | `limit` |
| `iot_processor_subdevice_cache_requests_total` | counter | `result`（`hit`、`miss`） |
| `iot_processor_device_logs_total` | counter | `result`（`accepted`、`rejected`、`limited`），按日志条数 |
| `iot_processor_ntp_total` | counter | `result`（`replied`、`late`、`invalid`） |
| `iot_processor_render_items_total` | counter | `result`（`rendered`、`rejected`） |
| `iot_data_writer_unproven_failures_total` | counter | `type`（`log`、`job`、`ota`、`req`） |
| `iot_data_writer_points_expired_total` | counter | `consumer` |
| `iot_data_message_replay_messages_total` | counter | `result`（`replayed`、`truncated`、`rejected`） |

限速判定另有 `pkg/ratelimit` 的 `iot_ratelimit_requests_total{limiter,result}`，`limiter` 为第 7.2 节的六个名称。`iot_data_queries_total` 与 `iot_data_query_duration_seconds` 的 `query` 增加 `device_log`、`job_log`、`ota_log`。标签不含租户、产品与设备。

子 span 增加 `processor.ResolveSubDevices`、`processor.Limit`、`data.MessageReplayStep`。限速拒绝按租户每分钟至多一条 WARN，带 `tenant_id` 与限速名称。

### 15.2 告警

| 告警 | 条件 | 级别 | runbook |
|---|---|---|---|
| `IotProcessorDeviceReportsDropped` | `iot_processor_requests_total{result="dropped"}` 在 10 分钟内增长 | warning | `docs/ops/runbooks/processor/iot-processor-device-reports-dropped.md` |
| `IotProcessorSubDeviceResolveFailing` | `iot_processor_split_messages_total{result="unavailable"}` 或 `iot_processor_split_degraded_total` 在 5 分钟内增长 | warning | `docs/ops/runbooks/processor/iot-processor-sub-device-resolve-failing.md` |
| `IotProcessorLimitDegraded` | `iot_processor_limit_degraded_total` 增长持续 5 分钟 | warning | `docs/ops/runbooks/processor/iot-processor-limit-degraded.md` |
| `IotProcessorSplitLimited` | 某一 `topic` 的 `limited` 折算点占比 > 20% 持续 15 分钟 | warning | `docs/ops/runbooks/processor/iot-processor-split-limited.md` |
| `IotDataLogWriteFailed` | `iot_data_writer_unproven_failures_total` 在 10 分钟内增长 | warning | `docs/ops/runbooks/data/iot-data-log-write-failed.md` |
| `IotDataMessageReplayFailed` | `message_replay` 任务失败数在 1 小时内增长 | warning | `docs/ops/runbooks/data/iot-data-message-replay-failed.md` |

- `IotProcessorDeviceReportsDropped` 的处置：确认是否有设备群集中重连或大批量升级，核对 `control` 与 `version` 额度，恢复后按升级任务的执行明细找出仍在 `IN_PROGRESS` 的设备，用 `DisconnectDeviceSession` 断开连接，设备重连后会重新上报版本。
- `IotProcessorSplitLimited` 的处置：从日志取得租户，判断是断网恢复还是设备反复重发，必要时在 EVENTS 余量允许时调整该租户速率。
- EVENTS 与计划空间沿用 `IotDataEventsBufferLow` 与 `iot_processor_ingest_plan_usage_ratio` 的现有告警。

### 15.3 SLO 与看板

| SLI | 目标 | 窗口 |
|---|---|---|
| processor 处理时延 < 1 s（沿用，含请求、日志与拆分） | 99% | 30 天 |
| 三个流水查询时延 < 500 ms，并入原始数据查询的 SLO 规格 | 99% | 30 天 |

`iot-processor.json` 增加「设备请求」「拆分与限速」两组面板，`iot-data.json` 增加「日志与流水」「重算任务」两组。

## 16. 上线与回退

### 16.1 上线顺序

契约第 10 节给出跨服务顺序，数据面部分为：

1. 发布 `pkg/mq` 与 proto。执行 data 迁移，建立三张超级表。
2. 升级 data-writer 全部副本，再升级 data-api。用注入的四种新类型消息核对：序号被确认，`coverage_gap` 没有新增行。
3. 升级 rule-eval，核对未知类型跳过和多采样补传输入。
4. device、command、ota、pki 建立各自的 durable，用 `iotctl nats` 核对名称与过滤器。
5. 升级 processor 全部副本，确认每个 Pod 的版本。
6. 打开 `features.device_requests`，观察一个分区的积压和应答时延。
7. 打开 `features.split_uplink`。先用一个网关验证，再放开。

第 2 步必须早于任何生产者。Interest 流不会为晚建立的消费者补发消息，因此第 4 步必须早于第 6 步。

### 16.2 回退

| 回退对象 | 步骤 |
|---|---|
| 关闭功能 | 关闭对应开关并重启。已选定的计划继续完成，新报文恢复 501 |
| processor 二进制 | 先关闭两个开关。记录关闭时各分区 UPLINK 与 SCRIPT_RETRY 的末尾序号，等 `processor-uplink`、`processor-script-*` 的确认位置越过它们，再回退 |
| data-writer 二进制 | 先完成 processor 一行，再按[部署与运维第 5.5 节](p4-operations.md#55-回退矩阵)的 data-writer 一行，使 command 与 ota 不再产生归档记录，最后等 EVENTS 中的新类型消息全部确认。只关闭开关不够：未结束的执行超时、取消时仍会产生归档，旧版不认识它们，会登记缺口并停住来源证明 |
| rule-eval 二进制 | 先关闭 `features.split_uplink`，按 processor 一行等 UPLINK 与 SCRIPT_RETRY 排空，因为已选定的拆分计划在排空前仍会发布事件。再记录各分区 EVENTS 的末尾序号，等 `rule-eval` 的确认位置越过它们，然后回退。否则多采样补传进入死信 |
| 超级表与 PG 列 | 不回退，旧版本不读取它们 |

## 17. 测试

**单元测试**

| 范围 | 用例 |
|---|---|
| 路由 | 每个 P4 Topic 在开关开、关、模拟、子设备代理四种条件下的处理与应答码；第 7.4 节每类报文的「可因日配额拒绝」标记，`up_raw` 与 `down_raw_reply` 的取值不同（随 QT-12） |
| 重发窗口 | 第 3.3 节各结果码是否登记，同一 `id` 重发后的应答 |
| 请求 | 非法 JSON、缺 `id`、超长 `id`、影子动作名、`inform` 无 `id`、`fw-` 前缀、`fileId` 类型错误、参数中的大整数保持原文 |
| NTP | 整数与字符串时间、晚 10 秒不应答、重投后重新取发送时间 |
| 日志 | 第 4.3 节每条规则的边界值、多字节字符按字节计长、同一毫秒多条日志的 mid 互不相同 |
| 拆分 | 编号次序、重复身份、自身写入 `subDevices`、严格与宽松产品混合、全部丢弃、事件时间与修正标记、`dropped` 恰为 97 字节 |
| 合并重复点 | `history/post`、`pack/post`、`batch/post` 各测两种来源：两个超前 5 分钟以上的点、两个写法相同的 `time`。结果只有一个点，取值为靠后的一个。struct 的两个点各带不同字段时，合并后两个字段都在。靠后的点被宽松模式丢弃时保留靠前的一个。拆出的 PROPERTY 交给 rule-eval 的解码器正常接受 |
| 身份与登录核对 | 身份的三种结论，登录的三种分支，两种依赖不可用时第 3、4、5 次投递的结论 |
| 计划 | V1～V12 各一个违反用例，格式 1 与 2 的往返，fuzz 覆盖解码 |
| 限速 | 费用公式与实测编码的偏差不超过 15%，合并后拒绝再逐条判定，合并费用超过突发时逐条判定，`control` 用尽时 `inform` 仍通过，依赖不可用时六个限速的处理 |
| data | 四种类型的来源与 subject 错配、非法日志的序号被确认、最后一次投递中途退出、过期点取丢弃界限前后各 1 毫秒、恰在界限上的点积压 23 小时后写入仍成功、积压超过 1 天登记 `retention` 缺口、补传点被丢弃后覆盖该时刻的原始导出返回 `DATA_COVERAGE_INCOMPLETE`、`device_log` 越过界限时改用接收时间且重投结果相同、40 条日志的时间都被修正时查询次序与报文一致、两种归档记录逐字段对应第 9.1 节的列 |
| 配额判定 | 首次投递因依赖不可用没有选定结果、第二次投递才选定的报文计数一次，超限时得到 6900；已有选定计划的重投不计数（随 QT-12） |
| `ParseEventSubject` | 六段、七段、非法类型、非规范 UUID，fuzz |
| rule | 重复标识符的补传展开、展开后的 MID 与同一信封其他事件不重复、无绑定时不展开、同一时间重复仍拒绝、单采样时间的 MID 不变 |

**集成测试**（testcontainers）

1. 在第 13.1 节每个时刻终止 processor，由另一副本接管，比较事件字节与数量。
2. 两次投递之间解除挂载、修改产品阈值，输出不变。
3. 旧版读取格式 2 得到损坏错误，证明第 6.4 节的顺序是必要的。
4. 停止 device：缓存命中的报文继续，未命中的第 4 次投递回 503，UPLINK 前缀继续推进。
5. 注入 1000 条非法日志与合法属性混合消息，前缀推进、无缺口、死信可查看且可重放。
6. 停止 Valkey，核对第 7.3 节两类处理。
7. 重算任务：写入后终止、取消、超时失败，核对修复区间覆盖全部已写入的采样时间，汇总窗口重新计算。
8. 重算期间订阅 UPLINK、EVENTS、`rt.`、`iot.down.*`，没有对应消息。
9. 向 EVENTS 写入一条补传 PROPERTY，500 个点以 10 毫秒间隔跨过丢弃界限：界限以前的点不写入，其余写入，序号确认，前缀推进，没有新增缺口。
10. 让计划页只返回前缀，在两次渲染间分别换版改采样小时、同版改值、使原文过期。核对不一致的页未写入。再在复核后换版，写入部分行后退出，重做遇到不同结果时，任务失败且终态修复仍覆盖前一次写入，含累计写入数为零的情况。
11. 在保留期内预置已经发布过小时和日汇总的活动策略，选一个会改变两种汇总值的样本。保持一笔写入结果未知，让任务先终结、清理者接管并尝试推进修复。旧写未决时汇总不能标为已修复。分别让该写入迟到落盘、确认未生效。记录原始行读回结果、修复号、计算取数与发布代次的先后顺序，按最终原始行独立计算两个窗口并核对查询值。若取数早于迟到落盘，发布指针再晚切换也不能判通过。另测停用策略或更换修订的旧窗口，不能重算时原发布仍标 `STALE`。

**全栈测试**（`test/e2e`）：断网 1 小时后网关补传 50 台子设备并逐条核对；打包上报触发子设备规则一次；设备日志上报后查询；透传子设备经 JSON 打包写入；修正脚本后重算并核对查询结果。

**压测**：M1 基础负载上叠加补传、日志、请求各自上限 30 分钟，核对第 12.2 节的推算、来源证明推进与普通上报的 P99。

### TLA+ 模型

[PlanRecovery](tla/plan-recovery/PlanRecovery.tla) 对应第 6 节。两代读者接管同一份含两个输出的计划，覆盖格式 1、格式 2 与损坏后缀。36 个状态检查只能发布已理解且完整的计划，以及兼容读者持续可用时能独立完成。忽略版本、只检查前缀、等待全部读者分别给出反例。模型省略字节布局和外部依赖，计划竞选与每个输出的确认由 [FrozenSubjects](tla/edge/FrozenSubjects.tla) 检查。

[HistoryInput](tla/history-input/HistoryInput.tla) 对应第 8.5 节。两个副本处理同一条有两组采样的补传，同信封已有两个事件。两组均有权触发同一绑定，分别检查输入与动作路径的唯一性。46 个状态检查每组最多生效一次、整条确认前两组均已生效，以及有一个持续工作的副本时最终确认。重复提交、提前确认、编号重叠、共用动作路径、遇到已提交项停住分别产生反例。模型允许提交前后退出或丢失应答，假定每组提交遵循 [RuleDecision](tla/rule/RuleDecision.tla)，不覆盖字段解析、授权、事务耗时或网络必达。

[ArchiveProgress](tla/archive-progress/ArchiveProgress.tla) 对应第 8.2～8.3 节。一个属性位置和一个归档位置，共 108 个状态。核对错误类型与资格冲突不能越过属性缺口、确认或登记镜像缺口前下界对旧读者可见、归档重试不阻塞连续前缀、暂停时不确认，以及恢复后仍可投递的归档最终写入。只信类型头、放行矛盾资格、确认早于持久化下界、仅有镜像缺口时跳过下界、等待重试成功、暂停时推进和停止重试各有一个反例。模型省略物理分片、时间计算和 SQL，位图合并沿用 [WindowCoverage](tla/ingest/WindowCoverage.tla)。第 9 节的流水查询与追踪是受权限约束的只读查询，不增加状态机。

[ReplayPage](tla/edge/ReplayPage.tla) 检查 1 页 1 条原文、2 个采样小时、3 种渲染结果。结果固定时有 14 个不同状态，允许变化时有 74 个。每次写入都与计划一致，进度最多累计一次，终态登记覆盖全部写入小时。模型允许写入结果晚于终态，不覆盖跨页、真实编码或修复执行。若在途写晚于汇总重算完成，单凭区间登记不能证明汇总已更新。DP-8 须另测此顺序，核对在途写结束后对应窗口重新计算。其余模型及反例见[验证附录](tla/edge/README.md#数据面)。

## 18. 实施任务

| 编号 | 任务 | 依赖 | 验收 |
|---|---|---|---|
| DP-1 | proto 与共享库：四种事件类型与载荷、计划格式 2 字段、`RenderUplink`、三个日志查询方法与 `MessageReplayTaskService` 的声明（供 IAM 的 IA-01 汇总权限目录）、`pkg/mq` 常量与 `ParseEventSubject`；同步 messaging-nats.md 的类型清单、ce-type 与 `ota-progress` 登记 | 契约任务 | `buf breaking` 通过；契约样例测试覆盖四种消息；解析函数 fuzz 通过 |
| DP-2 | data-writer：识别新类型、第 8.2 节进度规则、第 8.3 节过期点过滤、完整性下界与过期日志的时间修正、DLQ 白名单与脱敏；data-api 账号的六条重放拒绝规则（第 11 节）；修改 database-tdengine.md 的 TD-36、TD-39 | DP-1 | 集成测试 5、9 通过；现有来源证明测试全部通过；data-api 发布六个 subject 均被拒绝 |
| DP-3 | data：三张超级表、`gateway_id` 列、三个查询接口、跨设备全链路；修改 database-tdengine.md 的 TD-13、TD-25 与写入来源表 | DP-2 | 第 9.2 节全部登记点就绪；G5 查询测试通过；不可见子设备的事件不返回 |
| DP-4 | rule-eval 接受多采样补传 | DP-1 | 第 8.5 节单测；单采样事件的 MID 与 P3 样例一致 |
| DP-5 | processor：请求转发、NTP、设备日志、`control`、`version`、`transfer`、`log` 限速与 `features.device_requests`；NATS 账号 `processor` 发布 `iot.evt.*.req.>`、`iot.evt.*.log.>` 的授权 | DP-2、DP-3，各属主 durable 就绪后打开 | 路由与限速单测；全栈中除 Job、OTA 外的设备请求得到属主应答，`req.job`、`req.ota` 与固件分片由 Jobs、OTA 的任务验收；关闭开关后恢复 501 |
| DP-6 | processor：计划格式 2 的编码、校验与恢复 | DP-1 | V1～V12；崩溃与版本混合集成测试；P3 计划测试无回归 |
| DP-7 | processor：第 5.4 节的重复点合并、身份解析、登录核对、拆分、`history`、`pack` 限速与 `features.split_uplink`；修改 layering.md 的 LAY-43。重复点合并复用 `batch/post` 已有的实现（[0270](../0270-merge-duplicate-batch-points.md)） | DP-4、DP-6，[网关](p4-gateway.md)的 GW-8 | 合并重复点的单测；集成测试 1、2、4、6；G2 |
| DP-8 | 重算：`RenderUplink`、任务接口、步骤执行、降采样修复、权限与审计；`data-task-message-replay` 的五处登记与消费授权，data-writer 调用 processor 的方向与验签公钥，`data_writer_app` 的列授权（第 10.6 节） | DP-3，解决第 10.4 节在途写阻断项 | 集成测试 7、8、10、11；G6；登记表测试通过 |
| DP-9 | 部署与观测：本专题授权、调用方向与 durable 登记的 Helm 渲染、授权反例与汇总核对，指标、六条告警、runbook、看板 | DP-5、DP-7、DP-8 | `make lint-helm` 与告警规则测试通过；第 11 节各账号越权发布、订阅与调用均被拒绝；每条告警有 runbook |
| DP-10 | 全栈与 M1 压测，回填第 12 节实测值 | DP-9 | G3、G4 达到，报告记录三类流的写满时间 |

日配额的判定与 `route.go` 的「可因日配额拒绝」标记随[配额与计量](p4-quota.md)的 QT-12 一起加入，DP-5 只固定处理次序，不提前写入空实现。

## 19. 移交事项的归宿

| 来源 | 事项 | 位置 |
|---|---|---|
| 总体设计 §6 processor 职责 | 网关打包拆分、直接应答 NTP、日配额检查 | 第 5、4.2、7.4 节。日配额的计数归[配额与计量](p4-quota.md) |
| 总体设计 §6 data 职责与 P2 范围边界表 | 设备日志、历史补传、NTP、报文重放 | 第 4、5、8～10 节。统计计量与仪表盘归[配额与计量](p4-quota.md)，删除清理归[清理与注销](p4-purge.md) |
| 总体设计 §10 P4 范围 | 数据面部分的目标与验收 | 第 1.2、17 节 |
| processor PR-N-1 | 日配额接入点 | 第 7.4 节，计数归配额专题 |
| processor PR-N-2 | `history/post`、`pack/post` 拆分 | 第 5、6 节 |
| processor PR-N-3 | NTP 与各类请求的分派 | 第 3、4 节 |
| processor Q3 | 分区内公平调度 | 不做，第 7.5 节 |
| processor §3 `SUB_LOGIN`、`SUB_LOGOUT` | 子设备上下线事件的启用 | [网关](p4-gateway.md)，processor 的处理规则已在 P2 实现 |
| 数据面契约 §3.2 | NTP、设备日志、历史补传、请求类报文 | 第 4、5 节。网关会话、Jobs、配额分别归各专题 |
| 数据面契约 §5.11 | NTP 应答路径 | 第 4.2 节 |
| 数据面契约 §7.1 | P4 Topic 的事件类型与应答 | 第 3.1 节与[契约](p4-contracts.md)第 3.3 节 |
| data §3.1 | 设备日志、Job 与 OTA 流水、报文重放与重算 | 第 8～10 节 |
| data §8.1 | 追踪表的网关字段 | 第 9.1 节 |
| TD-13、TD-25，数据面契约 §10.2 | `job_log`、`ota_log` 的定义与写法 | 第 8.1、9 节 |
| [消息规范](../standards/messaging-nats.md)登记表 | `ota-progress` 消费者改为 `ota-report` | 契约第 7.3 节，随 DP-1 修改 |
| 协议 §3.2 | 能力未启用时的应答 | 第 3.1 节 |
| 协议 §5.7、§9.6 | 历史补传与网关打包 | 第 5 节 |
| 协议 §7.2、§7.4 | NTP 与设备日志 | 第 4.2、4.3 节 |
| 协议 §11.6 | 数据面限速与日配额的拒绝方式 | 第 7 节 |
| 协议 §14.6 | 尚未覆盖的事件类型 | 第 4 节与契约第 3 节，协议随 0265 修订 |
| 设备 SDK S-N-1、S-N-2 | 补传重试与 NTP 的平台行为 | 第 3.3、4.2、7 节给出应答语义，SDK 实现随各能力任务 |

## 20. 开放问题

| 编号 | 问题 | 建议 | 决定方 |
|---|---|---|---|
| Q1 | 设备日志的实际开启比例与行宽 | 先按 0.30 MiB/s 限额上线，DP-10 与试点数据回填 | P4 验收 |
| Q2 | EVENTS 的 40 分钟缓冲没有余量 | 接受推算值，DP-10 不达标时先下调日志与补传额度 | P4 验收 |

## 21. 评审记录

| 日期 | 评审人 | 结论 | 备注 |
|---|---|---|---|
| 2026-12-28 | 仓库所有者授权设计者确定 | 通过 | 见 [0269](../0269-p4-design-decisions.md) |
