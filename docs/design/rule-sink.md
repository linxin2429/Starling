# P3 数据转发与托管订阅设计

| 项目 | 内容 |
|---|---|
| 归属 | `services/rule`，`eval` 负责控制面、待办发布和托管订阅，`sink` 负责外部投递 |
| 状态 | 2026-12-27，待评审。下文的阈值为初始配置与验收条件，尚无业务压测结果 |
| 依据 | [总体设计](../architecture/platform-design.md) §5.4、§5.9、§5.11、§6、§10，[ADR-0016](../adr/0016-unified-rule-engine-runtime.md)，[RuleGo 调研](rulego-research.md) R5、R6、R7 |
| 关联 | [0239](../0239-p3-detailed-design.md)，[P3 契约](p3-contracts.md)，[规则服务](rule.md)，[配套改动](p3-integration.md)，[验收](p3-acceptance.md) |
| 决策 | [ADR-0049](../adr/0049-p3-rule-execution.md)、[ADR-0050](../adr/0050-p3-signals-and-delivery.md)、[ADR-0052](../adr/0052-p3-access-and-isolation.md) |

## 1. 背景、目标与非目标

一条测量经过字段筛选后可以同时写 S3、发给合作方 HTTP、进入客户消费组。S3 已接收、合作方响应丢失、消费组离线三天是三件独立的事。排障时要按原始 `mid` 找回三个动作，分别回答谁有权发送、发出的内容版本、对端确认到了哪一步、还能否补救。

| 目标 | 判定依据 |
|---|---|
| 同租户不同目标、不同租户隔离 | 一处持续超时、配额耗尽或单 subject 拒收时，其他目标仍可提交和外发。量化条件见第 12 节 |
| 可恢复、可核对 | 接管事实、尝试、重试时间和未知结果可跨副本恢复。重复消息不能触发第二个独立动作，重试沿用原业务键 |
| 受控出站 | 保存、连接测试、运行、重试和轮换执行同一策略，重绑定、协议发现、跳转与撤权演练见第 14 节 |
| 可靠消费 | 同组竞争、异组独立，客户逐条确认。保留边界、数据缺口、最后连续确认位置和最老未确认时间可查 |

条件与字段映射由 [统一运行时](rule-runtime.md) 求值，需要脚本时仅由 script-runner 执行。目标只拿已授权的冻结结果。试跑、历史比较、模拟上行禁止生成真实外发或订阅待办。订阅也可接收获准的 RAW，须同时检查产品、Topic 类、来源读取权限和字段范围。入站 Webhook 走 apigw，通知渠道走 notify，设备 Topic 回写走 command，`rt` 实时推送仍由 push 负责。P3 不提供任意代理、插件上传、租户 SQL、跨租户订阅、全局有序或跨系统恰好一次承诺。影子、Jobs、网关拓扑、资产、围栏和边缘目标在本阶段发布校验时拒绝。

## 2. 架构与现有实现

### 2.1 进程边界

同一个 `cmd/rule` 按部署单元装配。图中 PG 是规则库 `iot_rule`，两个进程使用不同身份。

```mermaid
flowchart LR
  subgraph north["北向入口"]
    GW["apigw"]
    WS["Ingress 独立 WSS 路径"]
  end
  subgraph eval["rule-eval"]
    API["service<br/>资源 RPC 与订阅帧"]
    EXEC["biz<br/>动作与消费组"]
    REL["data<br/>发布、索引、授权"]
    API --> EXEC
    REL --> EXEC
  end
  subgraph bus["JetStream"]
    SINK[["SINK 分组"]]
    SUB[["SUB"]]
  end
  subgraph worker["rule-sink 每组独立部署"]
    IN["service<br/>接管与后台认领"]
    DEL["biz<br/>结果分类与重试"]
    AD["data<br/>协议适配与 egress"]
    IN --> DEL
    AD --> DEL
  end
  GW -->|"一元 gRPC"| API
  WS -->|"票据和拉取帧"| API
  REL --> PG[("PG 动作、租约、组进度")]
  REL --> IAM["iam、device 与 KMS"]
  REL -.-> SINK
  REL -.-> SUB
  SUB -.->|"索引和按序号读取"| REL
  SINK -.-> IN
  AD --> PG
  AD -->|"一次性外发授权"| API
  AD -->|"TLS"| OUT["租户外部目标"]
```

- `eval` 在本地 PG 提交动作及待办后才结束该步评估。专用发布器有独立限额，按租户和目标轮转。领域变更、审计仍由规则服务唯一的 `mq_outbox` relay 发布。普通 relay 无法在目标拒绝时原子更新动作结果，SINK 与 SUB 不混入它的重试队列。
- `sink` 的消息处理器只做有界 PG 接管，实际连接由另一组后台 worker 发起。没有等待外部 HTTP 的 NATS handler，没有持有数据库锁的外部请求。测试与正式外发共用策略和密钥边界，测试另设小池。按 [分层规范](../standards/layering.md)，biz 定义仓储、授权、协议发送及结果接口，service 做身份与协议绑定，data 实现接口，server 手动装配。
- 租户连接、凭据和协议 SDK 只在 sink 外发进程使用。eval 只做静态检查、授权、加解密，不能向租户地址发起 DNS 探测或试连。sink 无公开业务端口、无通用解密权限。正式部署和 allinone 本地演练均把 sink 单独运行。

### 2.2 P3 开始前的差距

| 核对对象 | 已有行为 | P3 要补的内容 |
|---|---|---|
| [流配置](../../pkg/mq/stream.go)、[subject](../../pkg/mq/subject.go) | 主线与本地 P2 `72160c3` 均有 `SinkStream`、`SubStream`、`SinkSubject`、`SubSubject`。空租户列表会让 SINK 覆盖 `sink.>`，默认每 subject 十万条。SUB 构造器只给整流一个保留期 | 显式清单、容量与单 subject 上限。补齐 `iotctl nats init/status`，`VerifyStreams` 增验副本、字节数、单条大小、每 subject 数和 `DiscardNewPerSubject`。不能以 `StandardStreams` 出现过就认定部署已初始化 |
| [发布器](../../pkg/mq/publisher.go)、[消费者](../../pkg/mq/consumer.go) | P2 增加逐条异步 future、`IsStreamFull`、`IsNoPubAck`、`Pause/Hold/Resume`、`PublishedAt`。P2 的 `pkg/mq/inspect.go` 有 DLQ 读取，尚无订阅读取 | 增加 `IsSubjectFull`、限定 SUB 的按序号读取、按流代次核对及配置检查。不能让业务包自行拼 JetStream 请求 |
| [出站库](../../pkg/egress/client.go)、[拨号器](../../pkg/egress/dialer.go) | P2 的新增 `WithLocalAddr` 仅控制本地源地址。主线已有 `Client.Send`、`Client.Do`、`Dialer.DialContext`、`ValidateURL` 和签名 | 收紧代理、重定向、目标名单、响应头与协议帧大小、空闲连接释放，逐个适配发现和重连路径。现有库不会自动约束第三方 SDK |
| 服务与授权 | 两个版本尚无 rule 实现。P2 部署仍给 rule 共用账号，数据服务 DLQ 名册未含这些消费者 | 增加 proto、PG、独立账号、部署、密钥和受控运维入口。本文所有新增接口都是实施契约 |

## 3. 资源、授权与管理 API

### 3.1 对象和权限

`iot.rule.v1.SinkService` 和 `SubscriptionService` 在 eval 注册。下表以 `/api/v1` 为根，`S=ruleSinks/{id}`、`Q=ruleSubscriptions/{id}`、`G=Q/groups/{group_id}`。资源名只含服务端生成的 UUIDv7，引用均用资源名。每行按 [API 规范](../standards/api-design.md) 落到 proto 的 `auth`、HTTP 映射、protovalidate 与注释。权限栏的动作与所在行资源前缀组合成完整权限码。对比、测试、启用和重试都必须分别鉴权。

| 方法与路径 | 操作和返回 | 权限 |
|---|---|---|
| `Create/Get/Update/DeleteRuleSink`、`ListRuleSinks`，集合及 S | 标准 POST、GET、PATCH、DELETE、集合 GET。新建和 PATCH 产生可测试草稿，活动版本保持不变。资源返回类型、当前修订、草稿修订、凭据末次轮换时间、健康摘要和 etag | `rule:sink:` 配 `create/read/update/delete/read` |
| `TestRuleSinkConnection`，POST `S:testConnection` | 指定草稿或已发布的修订、凭据代次，返回 `S/tests/{id}`。GET 详情和列表为 `GetRuleSinkTest` 和 `ListRuleSinkTests`，仅展示分阶段结论 | `rule:sink:testConnection`、`rule:sink:read` |
| `StageRuleSinkCredential`、`ActivateRuleSinkCredential`、`RevokeRuleSinkCredential`，POST `S:stageCredential`、`S:activateCredential`、`S:revokeCredential` | 候选凭据只写入，激活需要同目标、同配置、同凭据最近的有效试连结果。撤销可立即阻断旧代次 | `rule:sink:` 配 `stageCredential/activateCredential/revokeCredential` |
| `PreviewRuleSink`，GET `S:preview`，`PublishRuleSink`，POST `S:publish` | 预览指定修订与活动版本的字段、协议、地址、绑定数、在途影响及差异摘要。发布提交 `draft_revision`、`diff_digest`、`etag` 和理由 | `rule:sink:read`、`rule:sink:publish` |
| `Enable/DisableRuleSink`、`ResetRuleSinkCircuit`，POST `S:enable`、`S:disable`、`S:resetCircuit` | 返回最新状态。手工复位只容许一次半开探测 | `rule:sink:` 配 `enable/disable/resetCircuit` |
| `GetRuleSinkStats`、`ListRuleSinkDeliveries`，GET `S:stats`、`S/deliveries` | 积压条数与字节、最老任务、断路、按结果计数、动作和尝试摘要。查看执行另需 `rule:execution:read` | `rule:sink:read` |
| `Create/Get/Update/DeleteRuleSubscription`、`ListRuleSubscriptions`，集合及 Q。`Enable/DisableRuleSubscription` 走 POST `Q:enable`、`Q:disable` | 名称、字段契约、来源集合、保留时长与条数、状态。启用绑定创建授权的主体和三项代次 | `rule:subscription:` 配 `create/read/update/delete/read/enable/disable` |
| `PreviewRuleSubscriptionRetention`，GET `Q:previewRetention` | 输入拟议期限、条数和 etag，返回最大受影响位置、按组未确认数、`as_of_time` 和 `diff_digest`，不返回任何载荷 | `rule:subscription:read` |
| `Create/Get/Update/DeleteSubscriptionGroup`、`ListSubscriptionGroups`，`Q/groups` 及 G | 组名、允许的应用资源名、起始位置、租期、最大在途、状态、水位、缺口。创建时必须明确 `EARLIEST` 或 `LATEST` | `rule:subscriptionGroup:` 配 `create/read/update/delete/read` |
| `PreviewSubscriptionGroupSeek`，GET `G:previewSeek` | 指定目标位置，返回原水位、消费代次、需跳过范围、可能重见的稀疏位置和 `diff_digest` | `rule:subscriptionGroup:read` |
| `Pause/Resume/SeekSubscriptionGroup`，POST `G:pause`、`G:resume`、`G:seek` | 暂停、恢复、显式重定位。`GetSubscriptionGroupStats`、`ListSubscriptionGroupGaps` 分别走 GET `G:stats`、`G/gaps` | `rule:subscriptionGroup:` 配 `pause/resume/seek/read` |

- 管理写操作限直接租户 USER、`DATA_SCOPE_ALL`、资源可见且有对应权限。绑定时另需 `rule:sink:use` 或 `rule:subscription:use`、来源读权和规则发布权。USER 管理读取遵循对象授权，列表先按范围过滤再分页。APP 只能按第 10 节消费及读其获准组的进度。平台代管不可签发票据、读取载荷、取凭据或替租户发布。对象越权与不存在统一 `NOT_FOUND`。
- Create 和有副作用的自定义方法带可选 UUIDv4 `request_id`，按租户、方法和请求 ID 去重 24 小时，校验调用主体和请求摘要。重复请求内容不同按 API-81 返回 `INVALID_ARGUMENT`，同号仍在处理返回 `CONFLICT`。REST 头 `Idempotency-Key` 由 apigw 独立处理，不转发给后端。WS 帧按同一服务的 `request_id` 检查。票据、回执令牌、原文或密钥输出标 `SENSITIVITY_SECRET`，网关只记完成标志，重放返回 `CONFLICT` 与 `completed_not_replayable`。服务端对相同 request_id 的机密响应也只存完成标记与摘要，重复时返回同一不可回放冲突。写操作设置 `audit: true`，与业务事务一并写脱敏审计 outbox。测试结果、授权拒绝、轮换、强制复位、人工重试、缺口跳过与组 ACL 变更要能定位到操作者、对象、理由及前后代次。
- PATCH 使用 `update_mask` 白名单。目标只允许改显示名、候选端点、映射、超时与速率，凭据通过专门方法写入。订阅来源或字段集合改变须创建新订阅并重新绑定，旧组不能看到扩展后的载荷。缩短保留期先预览受影响组、数量与截止位置，PATCH 另交 `diff_digest,accept_loss=true,reason`，按当前实际影响在事务内重算，损失范围扩大时拒绝并重新预览。延长只影响新消息，已经淘汰的内容不恢复。管理更新、删除及状态变化用 etag 对应 `revision` 比较，冲突返回 `ABORTED/CONFLICT`。
- 标准分页默认 20 项、最多 500 项。管理列表支持 `skip≤10000`、`total_size`，按 `create_time desc,name desc` 排序。过滤仅开放有索引的状态、目标类型、父资源和时间范围。流水默认 50 项、最多 100 项，以时间、ID 游标向前翻页，一次最多 24 小时，游标绑定租户、条件和调用范围。

### 3.2 修订、连接测试与轮换

目标生命周期和网络健康分开。一次网络失败不会改写发布修订。

```mermaid
stateDiagram-v2
  [*] --> DRAFT: 创建
  DRAFT --> DISABLED: 试连通过后首次发布
  DISABLED --> ACTIVE: 授权完整且启用
  ACTIVE --> DISABLED: 禁用或凭据吊销
  DISABLED --> DISABLED: 发布新修订
  DRAFT --> DELETED: 放弃
  DISABLED --> DELETED: 无引用且已排空
  DELETED --> [*]
```

`RuleSink` 以 `oneof` 表达协议配置。固定端点、资源名、不可变字段清单、类型与空值策略、签名方式、幂等能力、接收方去重时长组成 `target_revision`。存在活动引用时可改草稿和做预览。切换目标地址、资源或扩大出站字段前必须停用、处理在途、核对差异、重新发布和重绑。旧动作不得自动改用新目标。禁止删除存在有效绑定、待办、未核对未知结果或有效试连任务的目标。停用立即拒绝新动作和新授权，确定未发的待办取消，已发按对端证据收尾。

连接测试有单独的结果资源。仅保存草稿、查看差异和试跑都不会触发连接测试。

```mermaid
stateDiagram-v2
  [*] --> QUEUED: 登记待测组合
  QUEUED --> RUNNING: 测试池领取
  QUEUED --> EXPIRED: 等待超限
  RUNNING --> PASSED: 所需阶段通过
  RUNNING --> FAILED: 策略或协议拒绝
  RUNNING --> EXPIRED: 截止时间到
  PASSED --> [*]
  FAILED --> [*]
  EXPIRED --> [*]
```

1. 只接受已保存的 `sink_id + target_revision + credential_version`，无任意 URL、请求头或 payload 参数。操作者须有向该已登记端点披露相应凭据的权限。新主机必须提交单独凭据，禁止把旧凭据带到新地址。按租户每分钟最多 10 次，同目标最多一个在途，同副本测试独立并发 2，计入总连接上限。
2. eval 持久化 `rule_sink_test`，由对应组按租户轮询。单次测试从提交起总计不超过 30 秒，含等候与执行，连接与认证总计不超过 5 秒。接口提交后立即返回测试记录，过期不补测。记录 `POLICY/DNS/TCP/TLS/AUTH/RESOURCE` 每一步耗时与标准原因，未执行的阶段为 `NOT_RUN`，不输出 IP、证书内容、远端文本或数据样例。策略检查失败不得降级成网络探测。所有协议使用第 6 节只读探测。无法用无副作用探测证明写权限时标记 `write_verified=false`，实际写确认由实施验收的测试目标验证。
3. 仅当配置摘要、凭据版本、出站策略代次与授权仍一致，且成功时间不超过 10 分钟时可发布或激活。测试通过不缓存解析地址。策略变更、吊销或地址变更立即使测试结果失效。

凭据独立演进，密钥内容只接受 `INPUT_ONLY`，禁止以星号回写覆盖。

```mermaid
stateDiagram-v2
  [*] --> STAGED: 绑定目标修订并加密
  STAGED --> ACTIVE: 试连后原子切换
  ACTIVE --> DRAINING: 新代次生效
  DRAINING --> REVOKED: 在途完成或超时
  STAGED --> REVOKED: 取消
  ACTIVE --> REVOKED: 紧急撤销
  REVOKED --> [*]
```

同修订原子切换 `active_credential_version`，不改已冻结的内容和目标。新尝试只取当前代次，旧池停止借出，最长一个请求时限后强制关闭。紧急撤销立即阻止新借用并取消在途，已发字节按未知结果处理。恢复凭据必须新建代次并试连，禁止复活已撤销密钥。若外部身份、权限边界或资源归属发生变化，按目标变更处理。

### 3.3 目标配置与字段投影

保存草稿时校验结构，发布时连同来源、模型、脚本和目标绑定一起校验。类型不明、信任范围缺失或协议不受支持都拒绝发布，返回字段路径和稳定原因。所有选择都固化到动作及版本，运行时代码只允许读取这一份类型化配置。

| 资源面 | 字段及约束 |
|---|---|
| `rule.iot/RuleSink` | `name, display_name, state, revision, active_revision, draft_revision, etag` 加标准时间。写入候选 `destination` 的 `oneof`，只能是第 6 节各外部协议之一。禁止动态协议名、自由 DSN 和透传客户端配置 |
| 端点与名字空间 | `host, port, tls_profile`，按协议增加固定资源。在 HTTPS 上只允许预登记方法、路径与筛选后可用的参数名。Kafka 可列最多 8 个批准的 bootstrap 主机，扩展 broker 清单仍由出站策略决定。其他端点不使用运行时发现的备用节点 |
| 交付参数 | `schema_revision, delivery_order, batch_size, batch_wait, request_timeout, rate_limit, max_inflight, dedup_mode, dedup_retention`。默认允许并发，要求顺序时必须选择单通道。配置只允许进一步降低协议、平台和接收方限额。条件写或接收方去重需指向运维核验记录，新修订重新确认 |
| `credentials` 写入 | 一种协议对应一个类型化的秘密组合，包含独立签名键以及必要的账号、口令、访问令牌、客户 TLS 私钥或 S3 密钥。Kafka 只开放审批过的 mTLS 或 SASL/SCRAM，外部 NATS 用专用受限账号。HTTP 授权、数据库账号和对象存储凭据禁止跨类型或跨主机借用。凭据字段都标 `INPUT_ONLY` 与 `SENSITIVITY_SECRET` |
| `projection[]` | 每项限定 `source_path, output_name, scalar_type, precision, unit, missing_policy`，有版本的默认值与显式转换才可补值。保留的身份、时间、签名和摘要字段不允许映射。缺失可选跳过该可空字段、填类型匹配的常量或拒绝本动作。禁止截断整数、静默舍入或吞掉类型变化 |
| `rule.iot/RuleSubscription` | 固定投影契约、来源及其授权、保留时长和条数。获准消息类型与来源范围取交集，组不能扩大该集合。RAW 来源限定明确的 Topic 类和方向，内容以 bytes 交付。引用的脚本只能返回受约束的结果，不能读取投递凭据 |

例如，把一个已授权产品的上报温度按已发布物模型从摄氏度换算成十分之一摄氏度的整数。先校验原值、单位及转换规则，过滤未达到条件的记录，再冻结 `temperature_deci_c`、事件时间和对象标识。值越界时只给该映射动作写明失败证据。同一输入的另一条按原始值存档的动作仍按其独立权限和映射裁决。更改以后使用的映射、脚本、单位或签名策略不能改变重试时的业务值。

## 4. 从动作提交到消息接管

### 4.1 事实与消息

一个目标对应一个 `rule_action`，同时提交一行 `rule_dispatch`。动作是独立业务决定的源头，`action_id` 为已持久化的 UUIDv7，兼作这一条派发消息的 `mid`。对同一输入重算时先以执行、节点路径和分支序号读取原决定。不同目标、同一目标的不同动作都不得共用源消息 ID。所有重投和重试复用原动作 ID、目标、业务内容及其摘要。单次网络尝试另有 `attempt_id`。

| 流与消息 | 主题、类型、字段 |
|---|---|
| `SINK_{group}`，`iot.event.v1.SinkDelivery` | `sink.{tenant}.{target}`，`iot.rule.sink.requested.v1`。公共字段加 `target_id, target_revision, group, route_revision, payload_digest`。只发指针，含头上限 4 KiB |
| `SUB`，`iot.event.v1.SubscriptionMessage` | `sub.{tenant}.{subscriptionId}`，`iot.rule.subscription.published.v1`。公共字段加 `subscription_id, subscription_revision, schema_revision, content_type, payload_cipher, payload_digest, expire_time`。单条投影明文最多 32 KiB，含头与密文最多 48 KiB |
| 公共字段 | `tenant_id, tenant_epoch, dispatch_id, action_id, execution_id, binding_id, binding_revision, version_id, input_mid, root_mid, causation_mid, hop, event_time, deadline`。源有设备时带产品和设备 ID。无设备时以明确的对象类型和对象 ID 表示 |

- 由 `pkg/mq` 构造 subject，标识段为 32 位小写十六进制。体内是标准 UUID 字符串，时间用 `Timestamp`。标准头见 [MQ-26](../standards/messaging-nats.md)，`ce-id=Nats-Msg-Id=action_id`、`ce-source=/iot/rule`、`ce-tenant` 来自当前已验证租户，`ce-time` 为动作事件时间，传播 `traceparent`。级联动作递增 `hop`，超过 8 阻断，同一动作重试不递增。
- 首次发布前冻结确定的业务字节、密文及显式版本的摘要，重试不重新渲染、求值或随机加密。SINK 的 `payload_digest` 绑定原冻结内容，SUB 的摘要绑定已加密投影。校验信封时比对 PG 的 `wire_digest` 与**收到的原始消息体**，避免按不同 protobuf 序列化结果重算。不能把可伪造的头、消息携带的哈希或 subject 当作授权证据。
- `Delivery.Context` 提供系统主体。先交叉检查租户、流、实际 subject、类型、消息 ID，再在该租户事务中核对原意图、修订、代次及摘要。无意图、同 ID 异载荷、越组、重放头越权等永久错误先隔离再由 `mq.Permanent` 转 DLQ。不认识的 ce-type 按 MQ-51 跳过并告警。未知枚举按未指定拒绝执行。过期、已取消、已确认的合法副本只收尾。任何无效消息都不能提前占用原动作 inbox。

### 4.2 三个提交点

图中示例展示 HTTP 路径。外部接收后响应丢失的分支必须单独收敛。

```mermaid
sequenceDiagram
  autonumber
  participant E as rule-eval
  participant P as 规则库
  participant J as SINK 分组
  participant W as rule-sink
  participant X as 外部系统
  E->>P: 冻结动作和发布待办并扣队列预算
  P-->>E: 提交后可确认该输入
  E->>J: 发布目标指针
  J-->>E: PubAck 与序号
  E->>P: 记录传输确认
  J-->>W: 拉取指针
  W->>P: 验原意图并提交接管 inbox 和投递行
  W-->>J: 提交后 Ack
  W->>P: 领取到期投递和尝试代次
  W->>E: 申请本次许可
  E-->>W: 复核后返回限时材料
  W->>P: 按租约置为发送中
  W->>X: 固定目标与业务键
  alt 对端明确接收
    X-->>W: 协议确认
    W->>P: 成功 inbox 与结果同事务
  else 对端可能已执行
    W->>P: 标明不确定性并进入对账
  end
  E->>P: 按回执修订推进原动作
```

1. **上游确认。** eval 将该输入的决定、分支与有界发布意图放进同一事务。事务失败不 ack。PG 提交后由发布器承接可靠责任，EVENTS 处理不等远端。先按租户和目标的固定顺序锁窄计数行，条件增加未结条数及冻结字节数。有序目标在同一事务锁定目标序号并只给实际占用额度的动作分配下一个号。若目标本身超限，同事务只把该动作置 `FAILED`，记录 `TARGET_QUOTA`，不创建无预算任务，不回滚健康分支。
2. **入队与接管。** 每个分组单独领发布租约，PG 提交后再发消息。逐项等待 PubAck，核对流名与序号。SINK 发布成功只记 `WAITING`。sink 用 [inbox.MarkTx](../../pkg/mq/inbox/inbox.go) 登记 `(rule-sink-<group>,action_id)`、创建唯一 `rule_delivery` 并在该行记接管证据后提交，再由框架 ack。仅当发布与接管两份证据齐全才可外发，动作变 `ACCEPTED`。这两个回写按动作串行合并，允许先收到消息后收到 PubAck。SUB 的发布完成与组消费分开，见第 9 节。
3. **外发确认。** 协议成功后在独立事务登记 `(rule-sink-confirmed,action_id)`、尝试证据、终态和单调递增的 `result_revision`。首次登记失败则整个事务回滚。此前的接管 inbox 只证明本地待办落库。eval 用 `result_revision > applied_revision` 条件推进 `rule_action`、释放未结预算和触发一次后继，预算释放也带 `released_at IS NULL` 条件。等待受理的后继可在 `ACCEPTED` 放行，不能再因终态重入。清理时两类 inbox 至少保留 30 天。遵循 [ADR-0041](../adr/0041-state-conditional-update-idempotency.md) 与 MQ-34。

发布状态由租约保护，图中的完成只表示已移交下一个处理阶段。

```mermaid
stateDiagram-v2
  [*] --> PENDING: 事务提交
  PENDING --> PUBLISHING: 领取发布租约
  PUBLISHING --> PENDING: 无确认或依赖故障
  PUBLISHING --> PUBLISHED: 持久化 PubAck
  PUBLISHING --> REJECTED: 明确目标拒绝且无前次不明
  PUBLISHED --> HANDED_OFF: 已接管或已建索引
  PUBLISHED --> PENDING: 缺接管且证实可安全补发
  PENDING --> EXPIRED: 超过截止时间
  PUBLISHED --> EXPIRED: 未能按期交接
  REJECTED --> PENDING: 授权重试重新占额
  HANDED_OFF --> [*]
  EXPIRED --> [*]
```

### 4.3 MQ-09 和全流背压

初始部署也使用显式租户清单。一个租户只属于一个 SINK 组，组内 `Subjects` 为每个租户的 `sink.<tenant32>.>`。禁止空清单调用 `SinkStream`，禁止在拆组时保留覆盖全部租户的 `SINK_default`。每流仅一个 durable `rule-sink-<group>`，`DeliverAll`、`AckExplicit`、`FilterSubjects=["sink.>"]`。同组副本共用它，不为每个目标另建重叠消费者。服务端对 WorkQueue 消费者启动位置和过滤重叠有[明确校验](https://github.com/nats-io/nats-server/blob/v2.15.2/server/consumer.go#L1178-L1214)。

| 观察 | 发布器行为 |
|---|---|
| 仅该 subject 在当前尝试被拒 | 在 `pkg/mq` 增加 `IsSubjectFull`，解包 `*jetstream.APIError`，只匹配锁定版本的 `Code=503`、`ErrorCode=10077` 和完整描述 `maximum messages per subject exceeded`。无先前未决发布、无接管迹象时 CAS 置 `FAILED/TARGET_QUEUE_FULL`，释放本次预算、计数、告警，继续其他目标 |
| `IsStreamFull`、账号或节点资源不足、无 leader | 保留已提交意图并暂停该组新发布，指数退避探测。流满立即熔断，不将流级错误归给目标。其他分组、SUB 和非外发动作使用独立通道 |
| 超时、断线、未知 10077 描述、异步队列满 | 记录发布阶段。已知本地未提交的等空位，其余视为未确认。保持原 ID 与内容，连续 10 秒无确认暂停该组，恢复后限速重发。任何前次可能写入的记录先核对接管行与原序号，不能因后来一次 subject 满就断言之前从未送达 |
| 依赖整体不可用且积压增加 | 对该组停止领取新待办，现有意图留 PG。共享基础设施积压单独计费。发布缓冲达到高水位时暂停源消费者，未完成事务返回 `Pause` 后的 `mq.Hold` 并续期，低水位恢复。目标自身拒绝不触发整个 EVENTS 暂停。具体预算见第 12 节 |
| 已被接管却丢失 PubAck | 保留接管证据，不立即外发。以同一 mid 重获确认，重复指针由 inbox 吸收。若截止仍无法确认则标出传输缺口，禁止自动改签新动作 |
| 已记录 PubAck，长期没有接管 | 每分钟扫描最老项，超过 60 秒告警。原指针仍在时查 durable、DLQ 和 PG 健康，不循环扩大发布。明确丢失且仍在有效期时，经授权修复任务锁定原意图，按共享补偿契约重新入队。超期只保留失败证据。SUB 只修索引，不补发已淘汰内容 |

[流级校验](https://github.com/nats-io/nats-server/blob/v2.15.2/server/stream.go#L2056-L2066) 要求 `DiscardNewPerSubject=true` 同时设置 `DiscardNew` 和正的 `MaxMsgsPerSubject`。[集群容量检查](https://github.com/nats-io/nats-server/blob/v2.15.2/server/jetstream_batching.go#L997-L1043) 与 [存储错误定义](https://github.com/nats-io/nats-server/blob/v2.15.2/server/store.go#L49-L54) 说明接近总量边界时组内其他目标仍可能失败。升级 NATS 必须重跑第 14 节的错误分类契约，未知变体保守退避。

## 5. 出站授权、凭据与网络

### 5.1 一次尝试的边界

派发、补偿和读取都须防止授权短暂撤销后旧任务复活。冻结时保存每个来源和目标的授权引用、原 `tenant_epoch,principal_epoch,grant_epoch`，以及按设备成员关系求出的 `membership_segment_id`。沿用 [设备范围和授权规则](p3-integration.md)，派发前由 eval 批量调用 `device.BatchGetRuleScope`，从同一主库快照取 `scope_seq`、设备、组及关系，检查状态，等到本地目录连续追齐。要求源与目标的原成员段仍为当前有效段，且没有仍待生效的撤销变更。水位缺口、待撤销、依赖失败或追赶超时均不发材料。成员移除再加入会形成新段。权威确认变更后取消尚未写出的旧动作，保留已写不明的证据。非设备对象不伪造成员段，按其实际范围和版本检查。这个检查在后台执行，不能串进 EVENTS 热路径。

仅 sink 后台能调用 `iot.rule.v1.InternalService.AuthorizeSinkAttempt`，`auth.internal=true, audit=true`，主体为 SERVICE，权限 `rule:sink:authorizeAttempt`，不对外转码。请求含 `tenant_id, group, oneof(delivery_id,test_id), lease_generation, attempt_id, request_id`。使用经 kid 绑定的 `IssuedBy=rule-sink-<group>` 确定组，TLS 身份也须匹配。服务端忽略调用方自报的权限，拒绝任何组不一致、无在途租约或非当前持有者的调用。不能提交地址、凭据 ID 或临时 SQL 换取解密。

签发方从 PG 尝试记录确定目的 `SEND/PROBE/QUERY`，由服务端回传，不听从客户端指定。PROBE 只给试连所需材料，截止取测试总时限。QUERY 必须能关联原写出尝试、原资源和许可的只读核对方法，只返回定位键、摘要与所需的受限凭据，不返回可重发的原正文。此类许可只能访问指定资源，写入权限与读取权限可分离时用独立只读账号。无受控查询能力的协议保持 UNKNOWN。SEND 才可按下列步骤取得业务载荷。

1. 以对应租户读主库，检查目标、绑定、业务版本、关联原动作、过期时间、禁用标志、密钥代次和冻结摘要。测试检查原试连操作人的授权与指定候选组合。受控探测与正式发送都需当前有效身份。先在事务外取密文并通过 `pkg/crypto.Envelope` 解密。AAD 固定为 `TenantID, Table, Column, RowID`，字段名去掉 `_cipher`，每份凭据独立行。DEK 由 eval 的 `pkg/dekstore` 管理。
2. eval 合并同租户、**已领取**且主体、密钥引用、应用修订、原三项代次和授权清单完全相同的短批，调用 `iam.BatchCheckGrants` 主库复核所有 `rule_grant`、租户启用状态和 `expected_epochs{tenant_epoch,principal_epoch,grant_epoch}`，一次最多 100 项。用原三项代次做条件，严禁把响应中的新值拷回旧授权。租户、主体或授权任何一项出现断代，即使权限集合已恢复也不能沿用旧意图。未收到确定结果时不发材料，短退避后重新检查。身份失权、目标被替换或租户换代则取消未发任务，解除停用也不能直接复活。遵守[授权契约](p3-integration.md)。
3. 短事务再验所有修订和租约，按 `attempt_id + lease_generation` 只允许一次签发。响应含本次可用固定端点、TLS 策略、凭据代次、必要凭据、内容、`permit_expire_time` 与授权摘要，均按机密处理。RPC deadline 2 秒，实际许可从强复核开始最长 **1 秒**，取凭据、租约与本次 SEND、PROBE 或 QUERY 剩余期限的最小值。使用本地单调时钟保守扣除往返与时钟误差。响应丢失不重放秘密，未进入写出状态时废弃本次许可，另起尝试再查。
4. sink 在授权有效期内做最终租约 CAS。只有成功转入 `SENDING` 才能开始有业务副作用的写出。在协议编码后的实际写出入口加许可检查，包括借出暖连接、凭据认证和 HTTP 传输层发出正文。建连或认证期间若许可到期，不发送下一段秘密或业务内容，先废弃本次许可，重新核对代次再领取。超时发生在可能写出业务字节之后时不能沿用这条分支。长连接每次借出也要有新许可。已写出不等待新授权来清除原事实，按原尝试收尾。授权与远端接收之间存在不可撤回窗口，记录强复核、开始写出和结果三个时刻。
5. 仅在内存持有本次明文。连接池可保留已建立的认证会话，禁止持久化授权、将秘密放进池键、重放缓存、日志、追踪或 SDK 错误。限制 SDK 持有密码的对象寿命，禁止后台自行重连，轮换时立即停止借用，已借出的按第 3.2 节限时销毁。sink 遭入侵仍可能泄露所获准的在途内容，告警后撤销该组服务身份和第三方凭据，隔离该组并对账。

### 5.2 固定端点与实际连接

- 仅允许平台批准的精确 FQDN、协议和端口组合。租户配置只能收窄。HTTPS 固定 443，Kafka TLS 9093、AMQPS 5671、MQTTS 8883、NATS TLS 4222、Redis TLS 6380、PostgreSQL TLS 5432、MySQL TLS 3306。拒绝凭据嵌入 URL、片段、未登记 query、控制字符、歧义 IP、路径穿越、模板主机、Unix socket 和任意 DSN。归一小写 ASCII 主机并检查标签边界，禁止地址字面量与通配符。SDK 的自定义参数、认证回调、环境代理、自动云凭据链与自动发现全部默认关闭。
- `Policy.CheckURL` / `CheckHost` / `CheckPort` 做静态检查。sink 在保存后的测试及每次新连接时通过受控 DNS 解析器检查全部 A、AAAA 结果。HTTPS 用 `Client.ValidateURL`，TCP 复用同一解析及 `CheckAddr`。现有 [Dialer](../../pkg/egress/dialer.go) 会筛出可用地址，混合结果仍可能成功。为 sink 向 `WithResolver` 注入严格解析器，任一地址不合规即拒绝本次解析。最终一律 `Dialer.DialContext`，底层 `ControlContext` 对实际 IP 与端口复核。IPv4 映射地址先还原，拒绝回环、内网、链路本地、转换地址、云元数据、Pod、Service、节点及平台自身公网段。不得用 `AllowCIDRs` 放宽。
- HTTP 通过 `*egress.Client` 的 `Send/Do`，SDK 必须注入 `HTTPClient()` 返回值。设置 `ProxyURL=""`、`MaxRedirects=0`，任何 3xx 停止。禁用二次请求和跨主机凭据转送，补充响应头上限及底层 `CloseIdleConnections` 透传。后续若开放重定向，必须在每一跳重新检查地址与凭据作用域。[OWASP 出站防护](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html)与 [SEC-70～72](../standards/security.md) 共同用于评审。
- 所有 TLS 连接最低 1.2，用原审批主机做 SNI 与证书链、主机名验证。禁跳过校验、TLS 降级及回退到备用明文节点。连接池按 `tenant_id,target_id,target_revision,credential_version,policy_revision,endpoint` 分开，池有界且空闲 30 秒回收。策略修订立即停止借出并关闭旧池。初始建连超时 2 秒、握手 2 秒、单次总时限 5 秒且受业务截止时间约束，读写 deadline 覆盖连接全过程，单响应头 16 KiB、响应体和解压后上限 256 KiB，二进制控制帧按协议另设不高于 1 MiB 的硬界。超限关闭连接，不截断后当成功。
- 独立 NetworkPolicy 仅放行平台 DNS、指定组 NATS、规则库连接池、eval 授权端点、采集端和核准的外部 TLS 出口。区分固定内网依赖和租户地址，禁止透明代理在校验后重新解析改址。对所有适配器实测 DNS、发现、故障转移、空闲重建、认证刷新和连接测试路径。任一隐式拨号无法接管时启动能力检查失败，该适配器禁止发布。

### 5.3 防回放与最小披露

冻结的业务体含 `messageId=action_id`、目标及修订、事件时间、schema 修订和获批字段，RAW 以有界 bytes 或明确的 Base64 表示。身份和来源只输出字段契约明列的部分。禁止传递平台认证头、内部 trace、baggage、连接字符串、令牌或完整请求上下文。原始 wire bytes 必须可在重试时重现。

- HTTPS Webhook 用 [egress.Sign](../../pkg/egress/sign.go) 对 `unix_seconds + "." + body` 做 HMAC-SHA256，`X-Iot-Signature` 值为 `t=<秒>,v1=<小写十六进制>`，同时写 `X-Iot-Message-Id`。强制每目标独立签名密钥。接收方按原字节、5 分钟容差和常量时间比较验签，验证签名体中的 ID、目的地与头一致，再按业务键事务去重。时间窗内重播也必须被去重。新的网络尝试更新签名时间，业务字节与 ID 不变。
- HTTP 型数据库 API 对实际请求体加上述头，另按各产品要求认证。消息协议使用等价 header / property，数据库、Redis 和归档使用固定 `message_id, payload_digest, signature` 列、信封或对象元数据。存储型签名覆盖冻结的规范化业务体。eval 在首次形成出站记录时固定签名、签名时间和密钥版本，与冻结内容一起加密保存，另有每次传输的认证。外部接收方按签名版本保留验证能力，紧急撤销时取消受影响的未发项，不用新签名替换旧记录。存档验签与在线时间窗分开。不能携带 HTTP 头的协议要以协议内的签名信封定义接收方校验步骤。
- 接收方去重键为目标命名空间和 `message_id`，内容摘要不符视作冲突。允许未知结果自动重投的前提是接收端提供原子去重或可验证的条件写，且去重记录至少覆盖最大投递期与人工补偿期，本设计要求不少于 30 天。只有短时传输去重的目标按第 7 节保守处理。

## 6. 协议适配器与确认语义

### 6.1 共用约束

输入是 `FrozenDelivery`，包含目标及修订、稳定 ID、固定内容与类型、签名所需信息、截止时间和本次授权。输出是按 `attempt_id` 对齐的 `Outcome`，含 `phase, disposition, remote_ref, reason, retry_after, evidence_digest`。只保存白名单证据。禁止把不可信错误文本、服务端建议地址或返回的脚本传给别的适配器。P3 每条转换后正文不超过 32 KiB，目标更小的限制优先，格式化后仍须满足协议限制。超限返回定位到映射字段的确定失败，不截断。

批次只含相同租户、目标、业务修订、凭据代次和策略代次。收集最多 10 ms、编码后总计最多 512 KiB，以下逐协议条数再取最小值。多个许可必须同时有效，缺许可的项不入批。需要串行的目标设置在途 1、批量 1，按意图提交时分配的目标内序号处理。只有所有前序动作已得确定终态，且本项同时有 PubAck 与接管证据才能发送。重试、未接管与结果不明阻塞该目标后续项。不能用 `SKIP LOCKED` 越过前序，不能对已越过的旧序号单独发起人工重试。默认并发允许跨批乱序。接收方按业务时间与版本判断新旧，不依赖到达顺序。

数据库凭据只允许固定命名空间最小写入及按幂等键核对。目标表和索引由接收方预建，适配器不改 schema。映射最多 64 列，规定源路径、目标列、显式类型、精度和缺值策略。标识符按平台预登记字典和协议编码器生成，值走参数绑定或对应格式编码器。禁止开放 SQL 片段、任意请求体模板、语句分隔符和连接初始化命令。每个适配器在发布前核对目标对时区、空值、数值范围和字符集的约束。

### 6.2 HTTP 与消息系统

| 目标与发送上限 | 请求、确认和重试依据 | 测试与专属防护 |
|---|---|---|
| HTTP / Webhook，每请求 1 条 | HTTPS POST，固定 JSON 信封，使用第 5 节签名。按约定完整 2xx 视为端点接收，202 仅表明异步受理。3xx 不跟随，401/403 停授权，普通 4xx 修配置或载荷。408、429、5xx 仅在能判定未执行或接收方保证去重时重试，遵守有界 [Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3)。未知响应、读超时和超限按可能已执行分类 | 对同一审批主机发约定的签名 HEAD 探测，不发业务 POST，未实现探测时只核 TLS，显式展示未验证项。禁止覆写 Host、代理头、Cookie、转发头和签名头。接收方须承诺持久接管后才返回 2xx |
| Kafka，每批 ≤64 条 | 固定已存在 topic，按冻结对象键分区，记录头带 mid 和签名。要求 [acks=all](https://kafka.apache.org/41/configuration/producer-configs/)、幂等生产者、接收方约定最小同步副本数。按记录回调和分区 offset 写证据，部分成功只结束成功项。生产者会话内幂等不能覆盖进程重建，跨会话要求下游按 mid 去重 | 读指定 topic 元数据，不自动建 topic。bootstrap 和每个 advertised broker 都要匹配预登记主机端口、证书和受控 Dialer。认证限定批准的 TLS/SASL 机制，不跟随外部凭据地址。禁止后台无界缓冲 |
| RabbitMQ，单 channel 在途 ≤32 条 | AMQP 0-9-1，固定 vhost、exchange、routing key，持久消息、`mandatory=true`、publisher confirms。以 channel 代次和 publish sequence 跟踪，`basic.return` 用 MessageId 定位。先处理同连接返回，再结算单条或 `multiple` 确认。退回后即便有 ack 仍算不可路由。nack 或断线未决不得当作确定未入队，见 [RabbitMQ confirms](https://www.rabbitmq.com/docs/confirms) | TLS 登录、打开 vhost 和 confirm channel，可用只读权限做被动声明。禁止主动建拓扑，固定协议虚拟主机。客户端如把 return 与 confirm 分到不同队列，必须提供有序汇合证据，否则不开通 |
| MQTT，每连接在途 ≤16 条 | MQTT 5 QoS 1，固定发布 Topic，`retain=false`，User Property 携带 mid 和签名。会话代次加 packet ID 对应业务 ID，按 PUBACK 原因码逐项结算。0x00 接收，0x10 接收但无匹配订阅者并告警，负码按原因分类。设备或订阅端处理须另证。[MQTT 5 §3.4.2](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) | CONNECT、CONNACK、正常断开，专用随机测试 ClientID。禁遗嘱、保留发布、系统与通配 Topic、Server Reference 跳转。生产会话使用独立 ClientID、Clean Start、Session Expiry 0，关闭 SDK 离线队列与自动重连 |
| 外部 NATS，每批 ≤32 条 | 仅 JetStream 发布到已登记流的固定 subject，每条 `Nats-Msg-Id=mid`，带期望流名，等待[每条 PubAck](https://docs.nats.io/learn/jetstream/publishing)，保存流、序号、重复标志。Core publish、flush 不能提供持久确认。超过对方去重窗仍以业务键核对 | 外部账号仅允许目标发布及约定的流信息查询。拒绝内部总线地址、系统 subject、通配、reply 注入。独立客户端设置 [SetCustomDialer、SkipHostLookup、IgnoreDiscoveredServers、NoReconnect](https://github.com/nats-io/nats.go/blob/v1.55.0/nats.go)，禁用 SDK 自动发现和重发。不得复用平台 NATS 身份或连接 |

### 6.3 数据库与搜索系统

| 目标与发送上限 | 写入与验收证据 | 测试与专属防护 |
|---|---|---|
| Redis，每条一个命令，管线 ≤32 条 | 固定键前缀、目标隔离和 mid，值含业务体与摘要。[SET NX](https://redis.io/docs/latest/commands/set/) 加有效期至少 30 天。返回 OK 为写入接受，空值需 GET 比摘要，同键异值冲突。管线按响应序号结算，断线只把未决标未知。写成功不等于永不丢失，目标须声明持久化与驱逐策略 | 专用 ACL 只允许指定前缀、GET、SET、PING。认证后 PING。单端点 TLS，不执行 Lua、集群发现、Sentinel 回跳、MOVED 或 ASK |
| PostgreSQL，每事务 ≤32 条 | 固定唯一键 `(target_id,message_id)`，参数化 [INSERT ON CONFLICT DO NOTHING RETURNING](https://www.postgresql.org/docs/17/sql-insert.html) 后同事务查询冲突行核对摘要。COMMIT 收到成功才算整批接收。确认回滚后才能拆批定位坏行，提交响应丢失先到主库按键核对 | 认证后读取目标列定义和索引。pgx 固定 `sslmode=verify-full`，清除环境服务文件、备用地址与非 TLS fallback，接管 LookupFunc、DialFunc 以及取消请求连接，禁多语句 |
| MySQL，每事务 ≤32 条 | InnoDB、严格模式、参数化 INSERT，同上唯一键。遇 [1062](https://dev.mysql.com/doc/connectors/en/connector-j-reference-error-sqlstates.html) 核对预期键及摘要，其他唯一键冲突不得吞掉。整批只在确认 COMMIT 后成功，提交未知走主库核对，禁止 REPLACE、INSERT IGNORE 或盲更新 | 校验表引擎、预期唯一索引与列。禁 LOCAL INFILE、多语句、明文回退和驱动自行选节点。每条物理连接使用受控 dial hook 与目标独立 TLS 配置 |
| 外部 TDengine，每请求 1 行 | 仅写接收方预建的固定子表，主键为事件时间与稳定 mid 的 [COMPOSITE KEY](https://docs.tdengine.com/taos-sql/stable/)，明确数据库时间精度。通过经审批的 HTTPS taosAdapter [REST 接口](https://docs.tdengine.com/developer-guide/connectors-reference/rest-api/)，以 HTTP 成功、业务 `code=0` 且插入结果 `affected_rows=1` 为准，不能只看 HTTP 或返回行数。重复时按键查摘要 | 测试读取固定表元数据。仅允许固定写入形状，时间为范围检查后的整数，ID 为规范十六进制，文本内容按无引号字符的 Base64 存入预留列，拒绝任意字符串插入 SQL。禁建库建表和平台 TDengine。目标未启用复合键则拒绝发布 |
| ClickHouse，每批 ≤64 行 | HTTPS 固定 INSERT，JSONEachRow 逐行编码，`async_insert=0`、`wait_end_of_query=1`，校验完整响应、异常头和体，见 [HTTP 响应缓冲](https://clickhouse.com/docs/interfaces/http)。有界批次固定行序、内容和批次 ID，可用已验证的块去重。块去重窗口之外无唯一性承诺，部分提交或结果不明按 mid 集合核对或转人工 | 固定表和列，检查 schema 及写入设置。禁 URL 外表、表函数、文件读写、重定向和异步仅入内存的确认。批响应不明时禁止变更批边界重放 |
| Elasticsearch，每批 ≤64 项 | HTTPS [Bulk](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-bulk) 用 NDJSON 的 `create` 动作，固定具体索引，`_id=message_id`。校验条数与原序、逐项 `_index/_id/status/error`。201 成功，409 用同一物理索引 GET 核对摘要，429 只重试该项。整体 200 不代表每项成功 | 用受限账号检查 mapping。禁止动态选择索引、任意 pipeline 与节点嗅探。别名滚动会改变去重边界，发布时固定可写物理索引，失效转配置失败 |
| InfluxDB OSS v2，每请求 1 点 | 固定 `org/bucket/measurement`，HTTPS `/api/v2/write`，precision=ns。按[写入状态](https://docs.influxdata.com/influxdb/v2/write-data/troubleshoot/)仅 204 成功。其[同点合并](https://docs.influxdata.com/influxdb/v2/write-data/best-practices/duplicate-points/)依赖 measurement、tag 集及时间戳。使用受限稳定对象 tag，目标独占 series，冻结首次分配的写入纳秒时间和完整字段，保留原始事件时间、mid 和摘要为 field。重发沿用相同点 | 测试健康与固定 bucket 可见性，禁止任意查询和把 mid 作高基数 tag。按目标窄行分配 `write_ns=max(now_ns,last_ns+1)`，严禁其他写入者复用该 series。不能证明独占时未知结果转人工 |

仅数据库或协议明确证明**整批未写**时才可缩小批次重试。成功和失败分项可定位时逐项推进，响应少项、乱序且不能匹配或连接中断时把无法归属的项逐条记为未知。批量签名必须同时保留每项独立业务 ID 与原摘要。

### 6.4 S3 归档、M2M 与托管订阅

- S3 采用每个动作一个对象、单次 PutObject。按事件 UTC 日期小时及 `action_id` 摘要首字节分成 256 个前缀，固定键 `<prefix>/<tenant32>/<target32>/YYYY/MM/DD/HH/<shard>/<action32>.json`。空路径、相对段、二次编码、动态 bucket 和跨前缀写一律拒绝。键、编码后原文、摘要、长度、签名元数据和内容类型由首次决定冻结。该选择避免小批失败需要重组对象，须显式评估小对象的操作数与存储费用。
- 按固定 region 和已登记 endpoint 使用 SigV4，静态目标身份只获准该前缀的 PutObject 和核对读取，禁云元数据取证、自动 region 发现、跨区重定向、自动 multipart 和隐式重试。连接测试 HEAD 约定的只读探测对象。写入使用 [If-None-Match 条件](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) 与 SHA-256 校验。200 且校验通过记对象版本。412 或响应丢失先按同键核对实际校验和、长度、业务 ID，必要时受限 GET 重算。409 竞争后先读再按原条件重试。同键异值停止，不覆盖，不把 ETag 当内容摘要。兼容存储必须证明条件写生效且保留期内不删除原键，缺失能力拒绝激活。
- M2M 由 eval 后台使用稳定 UUIDv4 请求和 `command.IssueRuleCommand` 的 `message` 分支，要求 `command:message:send`、目标设备可见、产品允许订阅该自定义 Topic。按 `rule_command_targets` 核准风险、模型与接收端去重能力，命令授权冻结清单修订和摘要，command 独立复核。危险动作必须证明接收端用稳定业务键持久去重。普通动作未证明时也不可盲重发未知结果。固定设备和 `/user/` 下的具体路径，禁止广播、系统 Topic、通配及输入拼接设备身份。传递 `root_mid,causation_mid,hop`，禁止静态自环。命令受理、写出、设备结果按 [command 衔接](p3-integration.md) 分类，拒绝拿原始上行回执冒充执行成功。外部设备重新生成全新上行时因果头可能丢失，仍受目标限频与循环告警约束。
- 托管订阅是独立动作，eval 写入 SUB，不经过外发 worker。发布授权和读取授权分别验证，客户不持有内部 NATS 凭据。具体见第 9～10 节。

## 7. 持久化重试、熔断与补偿

### 7.1 外发状态

每个 `rule_delivery` 只对应一个动作，重试只追加尝试。图中的 `VERIFYING` 仍保留“可能已执行”标记。

```mermaid
stateDiagram-v2
  [*] --> READY: 接管并等传输确认
  READY --> CLAIMED: 到期且有预算
  CLAIMED --> READY: 租约到期且未进入写出
  CLAIMED --> SENDING: 许可有效且代次匹配
  CLAIMED --> CANCELED: 授权撤销
  SENDING --> SUCCEEDED: 协议确认
  SENDING --> RETRY_WAIT: 明确未执行且可重试
  SENDING --> VERIFYING: 可能已写或旧租约失效
  SENDING --> FAILED: 明确拒绝且无早先未决
  VERIFYING --> SUCCEEDED: 确认相同内容
  VERIFYING --> RETRY_WAIT: 确认未写或具备有效业务去重
  VERIFYING --> UNKNOWN: 无法证明结果
  RETRY_WAIT --> READY: 到达重试时间
  READY --> EXPIRED: 未写出且截止
  RETRY_WAIT --> EXPIRED: 截止且无未决尝试
  RETRY_WAIT --> UNKNOWN: 截止仍有未决尝试
  FAILED --> READY: 同一动作授权重试
  UNKNOWN --> SUCCEEDED: 取得成功证据
  UNKNOWN --> FAILED: 取得无副作用证据
  SUCCEEDED --> [*]
  CANCELED --> [*]
  EXPIRED --> [*]
```

- 按组配置中的租户轮转，消息接管后可立即唤醒。空闲扫描从 100 ms 退避到 1 秒，重启后按持久的 `next_attempt_at` 恢复。按目标轮转，先取到期最早的记录，`FOR UPDATE SKIP LOCKED` 每轮每目标最多 8 条。租约 15 秒，领取时递增 `lease_generation`、生成尝试 ID，记录调用幂等键，提交后再做网络操作。发送总时限小于租约剩余时间，剩余不足时先释放重领。
- 结果写入同时校验目标、动作、尝试 ID、代次和当前状态。过期副本只能提交迟到证据，不可覆盖新状态。回收者遇 `SENDING` 先查结果，不能直接重发。业务确认已到而本地提交失败时仅重试记账。进程丢失证据按未知处理，接收方去重覆盖“已执行、未记账”的窗口。所有历史未决尝试未被排除时，后续 4xx、撤权、超时或过期都不能将其改成确定未执行。
- 可重试的确定失败从 1 秒起指数增长，第 n 次延迟在 `[0.5 × d,d]` 内取抖动，`d=min(300 秒, 2^(n-1) 秒)`。合法的 Retry-After 是额外下界，超过剩余时限则不再发起。最多 16 次实际写出，默认从动作释放起 1 小时，受原执行截止时间限制，累计不超过 24 小时。未入网的授权故障与断路等待只增加调度计数。截止或次数耗尽，已证实从未被接受才可记明确失败或过期。
- 未知结果先做目标允许的只读对账，对账同样重新授权并限次。自动查询按最后一次实际写出后 5 秒、1 分钟、10 分钟、1 小时触发，首次查实即结束。每次只读领取的有效期为 30 秒，最迟到写出后 30 天，不延长 SEND 截止。授权不连续、目标变更或不支持按原键查证时不发查证请求。查无记录只有在目标证明强一致、此前写入不可能再提交时才可判未执行。允许确定性条件写的原键重试，须保留未决标记。纯推送、缺业务去重或危险动作不自动重试。查询接口返回待核对原因、证据类别和首次写出时间。人工核对调用 `ReconcileRuleSinkDelivery`，POST `S/deliveries/{delivery_id}:reconcile`，权限 `rule:sink:reconcile` 加原权限。提交 etag、理由与 UUIDv4 请求键，只能触发读取原目标并验证业务键的一次核对，返回更新后的核对进度。此次只读尝试从提交起总计不超过 30 秒，不重置实际写入时限。另可从 `GetRuleSinkDelivery`（同路径 GET 去掉动作，`rule:sink:read`）读取。禁止客户端指定结果，无法证明时维持 `UNKNOWN`。不能通过改目标、切规则或换 ID 绕开。

### 7.2 单目标熔断和人工操作

健康状态按租户、目标与目标修订共享，避免多个副本同时放大重试。

```mermaid
stateDiagram-v2
  [*] --> CLOSED
  CLOSED --> OPEN: 连续五次可归因的网络或服务故障
  OPEN --> HALF_OPEN: 冷却到期并抢得唯一探测权
  HALF_OPEN --> OPEN: 探测失败或租约过期
  HALF_OPEN --> CLOSED: 已确认健康
  OPEN --> HALF_OPEN: 授权复位
```

- 首轮冷却 30 秒，探测失败逐次翻倍，最多 5 分钟。只让一个已授权待办或只读探测进入，成功后按额定速率的 25%、50%、100% 每 10 秒恢复一档。断路只阻止该目标外发，PG 仍按第 12 节的上限接管。IAM、PG、KMS 或整个 NATS 组异常计入依赖故障，不逐目标叠加失败。认证错误、证书失效和策略阻断停用受影响凭据并提示人工修复，不能靠自动半开重新放行。
- 明确失败按 `POST /api/v1/ruleExecutions/{execution_id}/actions/{action_id}:retry`，需 `rule:action:retry`、原有授权、`etag`（内部 CAS 的 `expected_revision`）、理由和 UUIDv4 请求键。核对仍在原期限、相同业务目标、摘要与幂等能力，失败时不改变记录。已接管只唤醒原 delivery，尚未入队才唤醒 dispatch。凡已释放预算的原动作都须重新占额，被 PG 配额拒绝且没有冻结内容的动作不可重试。重试事务的预算、代次、审计和原动作一起提交，原来成功的兄弟动作不参与。
- 不确定性不会因时间流逝变为失败。实际写入截止后禁止再写并清除不再需要的冻结原文。只读核对使用原键、摘要与受控证据。最后实际写出后 30 天仍不能核实时，将证据摘要、动作、目的地、授权与缺失原因转入受审计的关闭记录，标记 `closed_at`，仍保持 UNKNOWN，不重新驱动后继。移交记录和一次性释放预算同事务提交，移交失败保留占用并告警。关闭记录与关闭审计至少保留 30 天。串行目标因顺序已无法证明而保持暂停，改用新修订并明确处理旧队列后方能启用。无论原记录是否已清理，缺少真实意图均不得重放。
- `dlq.rule.rule-sink-<group>` 与 `dlq.rule.rule-sub-index` 属于传输框架，保留 14 天并按 MQ-58 转存。data-api 只提供授权后的脱敏查询和审计丢弃，禁裸重放。外部协议重试耗尽在 PG 的投递失败列表处理，不再次投递一个已确认的 WorkQueue 消息。修复任务只操作本服务的原意图，重新检查截止、租户代次与当前权限。
- 已有 PubAck、未接管且确认必须补发 SINK 时，按 [规则补偿](rule.md) 同事务创建唯一 `rule_replay` 并分配 n，保留原 `ce-id`、消息体和语义时间，使用 `Iot-Replay: n`、`Nats-Msg-Id=<mid>-r<n>`。同一补偿内通信重试复用 n。接管时必须额外匹配服务端补偿记录、原组与路由修订。传输仍未得到 PubAck 的普通网络重试绝不换键，SUB 已淘汰不得重放。

## 8. 数据模型与事务

### 8.1 目标与投递

以下是规则库内的逻辑关联。图省略共用列和部分索引。

```mermaid
erDiagram
  rule_sink ||--o{ rule_sink_version : "形成不可变修订"
  rule_sink_version ||--o{ rule_sink_credential : "限定用途"
  rule_sink_credential ||--o{ rule_sink_test : "试连"
  rule_sink ||--|| rule_sink_runtime : "限额与熔断"
  rule_action ||--o| rule_dispatch : "冻结发布"
  rule_dispatch ||--o| rule_delivery : "仅外部目标"
  rule_delivery ||--o{ rule_delivery_attempt : "尝试"
  rule_sink_version ||--o{ rule_delivery : "确定终端"
  rule_sink {
    uuid id PK "目标"
    text kind "协议"
    int8 revision "编辑锁"
    int8 active_revision "当前业务修订"
  }
  rule_sink_version {
    uuid id PK "修订 ID"
    uuid sink_id "逻辑关联 rule_sink.id"
    int8 target_revision "业务修订"
    bytea config_cipher "固定配置"
  }
  rule_sink_credential {
    uuid id PK "凭据 ID"
    uuid version_id "逻辑关联 rule_sink_version.id"
    int8 credential_version "凭据代次"
    bytea secret_cipher "信封加密"
  }
  rule_dispatch {
    uuid id PK "待办 ID"
    uuid action_id "逻辑关联 rule_action.id"
    bytea wire_digest "传输摘要"
    int8 publish_seq "已确认流序号"
    timestamptz next_attempt_at "下一次发布"
  }
  rule_delivery {
    uuid id PK "接管记录"
    uuid action_id "逻辑关联 rule_action.id"
    uuid version_id "逻辑关联 rule_sink_version.id"
    int8 lease_generation "租约代次"
    int8 result_revision "结果修订"
  }
  rule_delivery_attempt {
    uuid id PK "尝试 ID"
    timestamptz created_at PK "分区键"
    uuid delivery_id "逻辑关联 rule_delivery.id"
    text outcome "结果"
  }
```

| 表 | 关键约束、索引和清理 |
|---|---|
| `rule_sink`、`rule_sink_version` | 活动名称租户内唯一，软删用部分唯一。修订唯一 `(sink_id,target_revision)`。草稿与活动指针分开，发布后配置摘要和映射只读。状态、类型与创建时间支持列表。紧急停用更新 `send_epoch`，旧租约失效 |
| `rule_sink_credential`、`rule_sink_test` | 唯一 `(version_id,credential_version)`，同修订仅一行 ACTIVE。密文带 `key_version`。测试按目标及创建时间查，按状态和到期时间认领。结果保留 7 天，引用中的修订不可清理 |
| `rule_sink_runtime`、`rule_sink_budget` | 前者按目标唯一，含分组、修订、断路代次、半开租约、目标序号、Influx 写入时间水位。后者按租户或目标的 `(scope_kind,scope_id)` 唯一，含条数、字节、速率令牌、在途及回补时刻。只用窄行条件操作，高频变化不更新配置主表 |
| `rule_dispatch` | 唯一 `(action_id)`，保存 `kind, destination_id, target_revision, route_revision, group_name, grant_id, deadline, payload_cipher, key_version, payload_digest, wire_digest, publish_seq, lease_generation, released_at`。未完按 `(kind,group_name,next_attempt_at,id)` 和目标序号做部分索引。按已确认未移交的时间查异常。通过 `grant_id` 与动作引用取回原授权代次和源、目标成员段。SUB 在入索引后清除本地载荷，SINK 在终结且不可再试后清除，仅保留摘要 |
| `rule_delivery` | 唯一 `(action_id)`，含目标、组、路由修订、接管时间、目标内序号、发送代次、当前尝试、次数、未决标志、租约持有者、`lease_until, next_attempt_at, result_revision, applied_revision`。使用待办部分索引 `(group_name,target_id,next_attempt_at,id)`、失租部分索引和待回执部分索引。与 dispatch 同为工作表，已完成且不再被引用的紧凑记录保留 7 天，未决结果在按第 7 节对账或受控关闭前不删除 |
| `rule_delivery_attempt` | 每次领取写一条，记录投递 ID、序号、尝试代次、请求键、授权时间、实际凭据修订、写出与结束时间、结果和证据摘要。UTC 月分区，主键 `(id,created_at)`。按 `(delivery_id,created_at,id)` 查，回写携带首次创建时间。跨月唯一性由未分区的 delivery 当前尝试与 CAS 保证。最少 30 天且待核对证据已归档后才退役 |
| `rule_delivery_closure` | 每个关闭投递一条，带 `delivery_id, action_id, target_id, attempt_id, reason, evidence_digest, closed_at, audit_id`。按 UTC 月分区，主键 `(id,closed_at)`，按动作和关闭时间查。未分区的 delivery 通过 `closed_at IS NULL` 同事务 CAS 防止重复关闭。禁止写入凭据和原始响应 |
| `rule_replay`、`mq_inbox`、`mq_outbox` | 与规则服务共用。补偿锁定动作与原始派发，避免与第一次接管竞态。完成时投递行仍是幂等和对账依据，inbox 不保存可再次使用的业务载荷 |

### 8.2 订阅和组

流中每个有效动作只有一个对客户可见的位置。组数只增加游标和窗口，不复制整段载荷。

```mermaid
erDiagram
  rule_subscription ||--|| rule_sub_head : "已分配位置"
  rule_subscription ||--o{ rule_sub_entry : "索引有效位置"
  rule_dispatch ||--o| rule_sub_entry : "仅订阅"
  rule_subscription ||--o{ rule_subscription_group : "隔离消费"
  rule_subscription_group ||--|| rule_group_cursor : "连续确认"
  rule_subscription_group ||--o{ rule_group_member : "应用白名单"
  rule_subscription_group ||--o{ rule_sub_lease : "有限窗口"
  rule_subscription_group ||--o{ rule_sub_gap : "缺口与处置"
  rule_subscription_group ||--o{ rule_sub_ticket : "换取会话"
  rule_sub_entry {
    uuid id PK "位置行"
    uuid subscription_id "逻辑关联 rule_subscription.id"
    int8 position "订阅内序号"
    int8 stream_seq "SUB 原序号"
    uuid action_id "逻辑关联 rule_action.id"
    timestamptz expire_at "最迟可读时刻"
  }
  rule_group_cursor {
    uuid id PK "组进度"
    uuid group_id "逻辑关联 rule_subscription_group.id"
    int8 generation "消费代次"
    int8 committed "连续处置位置"
    int8 issued "已分配窗口终点"
  }
  rule_sub_lease {
    uuid id PK "租约"
    uuid group_id "逻辑关联 rule_subscription_group.id"
    int8 generation "组代次"
    int8 position "订阅内序号"
    bytea token_hash "当前回执摘要"
    timestamptz lease_until "确认期限"
  }
```

| 表 | 范围和不变量 |
|---|---|
| `rule_subscription`、`rule_sub_head` | 每订阅一行窄头表，保存 `tail, retention_floor, stream_epoch, revision`。从 `tail=0` 开始，首个位置为 1。活动名称租户内唯一。消息位置与组进度均不改变配置 etag |
| `rule_sub_entry` | 热索引，唯一 `(subscription_id,position)` 和 `(action_id)`，索引 `(stream_epoch,stream_seq)`、`(subscription_id,expire_at,position)`，保留原订阅修订、授权及三个代次、来源成员段、dispatch ID、摘要、写入时间、状态及字节数。有效条数按配额截断，标记缺口并持久化水位后分批删 |
| `rule_subscription_group`、`rule_group_member` | 订阅内活动组名唯一。组内 `app_id` 唯一，ACL 修改同事务只增加组的授权修订 `group_revision`，撤销旧票据、回执与活动租约，不增加消费代次。另建按应用查组的索引。删除保留墓碑，重建分配新 ID |
| `rule_group_cursor`、`rule_sub_lease` | 每组唯一进度行。租约按 `(group_id,generation,position)` 唯一，按令牌摘要、到期时间和 `visible_at` 查。保存 APP、密钥记录 ID、授权及组修订、投递计数、租约代次和确认状态。连续确认越过的行只保留 5 分钟去重凭据，未完成窗口严格有界 |
| `rule_sub_gap` | 组、代次、起止位置、原因、可用上界、发现时间和处置审计引用。按组与时间查，合并相邻同原因区间。未处理不得清除。已处置的流水保留 30 天，按 UTC 月分区 |
| `rule_sub_ticket` | 唯一票据摘要、APP、密钥记录引用、授权与组代次、来源 IP 摘要、过期和消费时刻。按过期清理，过期 5 分钟后可删，实际授权上限 30 秒。Valkey 只存短期定位，PG 负责唯一消费 |

### 8.3 隔离与迁移约束

除 [PG-21 基础表](../standards/database-postgresql.md) 外，每张表含 `id uuid`、`tenant_id` 和创建、更新时间及主体四列。ID 用 `pkg/idgen`，时间用 `pkg/clock`。后台主体由已验证上下文构造，按 `system:<svc>` 记录，另存工作负载和授权操作者。上表的租户内唯一键与检索索引均补 `tenant_id` 前缀，所有逻辑关联列建索引，不设物理外键。PG 用 `bigint` 表示正整数位置，来自 JetStream 的 uint64 转换需检查溢出，超界先停写迁移，不能回绕。

1. 迁移由 `services/rule/internal/data/migrations` 的 goose 文件提供。角色授权与共享 schema 用受控 Go 迁移。每表、每列中文 COMMENT，显式列查询，参数化访问。全部业务表启用并强制 RLS，经 `pkg/db` 在租户事务内设置 `app.tenant_id`，SQL 仍显式约束租户。按目标 ID 排序后锁预算、派发、投递与尝试。订阅按头行、组、游标、位置顺序加锁。禁止在事务内调用 IAM、KMS、NATS、Valkey 或外部协议。
2. 按 [部署设计](p3-operations.md) 使用 `rule_sink_app` NOLOGIN 组角色，登录名 `rule_sink_<组名连字符替换为下划线>`。PgBouncer 后端保留登录名。对可访问工作表加 `AS RESTRICTIVE` 组策略，`USING` 和 `WITH CHECK` 同验 `session_user` 对应的 `group_name`，并用组清单核对租户。只有投递所需的定位、接管、测试、运行预算、认领、尝试与结果列可读写。不能改端点、原摘要、授权，不能读 dispatch 密文和密钥。eval 负责投递结果驱动的业务变更。
3. `mq_inbox` 不新增业务列。在规则库单独应用策略，`rule_app` 保留既有写入与清理权限。sink 仅获 `INSERT(consumer,mid)` 和 `SELECT(consumer,mid)`。后者为 [ON CONFLICT 指定仲裁列](https://www.postgresql.org/docs/17/sql-insert.html) 所需，插入还须满足 [SELECT 策略](https://www.postgresql.org/docs/17/sql-createpolicy.html)。对 sink 的 SELECT 和 INSERT 两项策略都要求本组 `rule-sink-<group>` 或 `rule-sink-confirmed`、当前租户和同组真实 dispatch 的 `mid` 存在，确认名还须存在相应投递。无通用可见策略，禁止给 sink 清理权限。通过同一个真实池交错测试两组、两租户和 relay 清理。
4. 工作表按租户批删，每批不超过 1000 行。流水分区按 PG-58～61 预建至少未来 3 个月，少于 2 个即告警。跨月查询显式给范围，旧分区上界早于保留界限且对账完成才可摘除。组内投递按清单轮询，不给出站组平台连接。跨租户积压巡检、孤儿修复与退役由 eval 登记的平台任务按 [规则服务](rule.md) 的平台权限及审计执行，业务状态修改回到租户事务。

## 9. SUB 的保留、索引和消费组

### 9.1 发布位置

选择一个内部 durable `rule-sub-index`，按 `sub.>` 拉取 SUB，`DeliverAll` 与 `AckExplicit`。每组直接使用独立 JetStream durable 会把客户的数小时离线、HTTP 断开和长时间业务处理都交给 broker 的 AckWait 与重投次数处理，还要在不同 API 副本间转移确认能力。采用单索引后，broker 只等待索引提交。客户有独立、可撤销的 PG 租约，按组创建的状态上界可计算。代价是每个位置一次索引写，实际拉取需要再读 SUB。按 [JetStream 保留语义](https://docs.nats.io/learn/jetstream/retention-policies)，Limits 下确认不会删除或延长消息。

订阅配置可在以下状态间转换，短暂停用不会延缓老消息到期。

```mermaid
stateDiagram-v2
  [*] --> DISABLED: 保存来源和保留策略
  DISABLED --> ENABLED: 授权并绑定
  ENABLED --> DISABLED: 停用或授权失效
  DISABLED --> DELETED: 已解绑且消费组已删除
  DELETED --> [*]
```

1. 提交动作时写不可变 `expire_time=首次持久化时刻+订阅期限`，另有独立的派发 deadline。未发布已过期的动作直接终止，重试不能刷新期限。写入前复核发布人、源、字段契约、订阅状态，按第 5 节重验全部授权代次、成员段和 device 水位。每次只发布该单一订阅的加密投影。
2. 发布器取得 PubAck 后锁定订阅头和原待办，首次成功才取 `position=tail+1`，递增 tail，同时写 `rule_sub_entry`、流代次与正式 `stream_seq`，初态 `INDEXING`。按 PG 提交序排位置，允许并发发布的先后与采样时间不同。不得用 PG 非事务性序列制造回滚空洞，不得用整流序号相减计算该订阅的积压。
3. 索引消费者校验第 4 节全部身份，在同一租户事务写 `inbox.MarkTx("rule-sub-index",action_id)` 和 `observed_seq, published_at, wire_digest`。先收到内容时只写 dispatch 的接收列。若已有相符 PubAck 记录，置 `AVAILABLE`。若消息先到，先存接收证据再 ack，发布器落账时完成同一合并。只有两份证据核齐且仍在保留期内才将原动作置 `SUCCEEDED`。同一 ID 的重复物理记录不增加位置、不刷新过期时间。
4. 去重窗外的重发可能令两份证据的序号不同。只承认首次持久化的 PubAck 对应序号，由对账器验证该位置本身，不能因曾见另一序号直接放行。未取得 PubAck 的孤立观察只证明流曾收过消息，后台按原 ID 恢复发布。最终过期前仍未形成正式位置则记录未发布动作失败，不能交付孤立副本。
5. 首次发现 `INDEXING` 立即安排核对，超过 60 秒仍未对齐则告警。对账器经 `pkg/mq` 固定 SUB 的 `GetMsg(ctx, seq)` 读取原序号，核实当前流代次、原 subject、`ce-tenant`、订阅、mid、摘要、有效期、权限和真实 PG 意图后同事务补接收证据及缺失的 inbox。按原序号修复索引，禁止从其他备份自动回灌载荷。未形成可信结论前 `pull` 报 `INDEX_PENDING` 并停在该位置，不跳过。达到动作期限仍无法恢复时登记 `INDEX_GAP`，区分“无法验证”与“已确认被淘汰”。

内部读取仅按 PG 索引给出的位置，使用流管理 API 的 leader 读取，`AllowDirect=false`，没有任意流名或客户提供的 JetStream 序号参数。读取与计费按批限并发，首次查不到先复验 leader、流代次和索引映射，只有权威 `ErrMsgNotFound` 或确定过期才认缺口。超时、切主、权限及解密错误返回暂不可用并告警，禁止折算为空批、成功或消息已删除。参见 [JetStream 定位读取](https://docs.nats.io/learn/jetstream/get-direct)。

### 9.2 逻辑保留和物理淘汰

| 限制 | 行为 |
|---|---|
| 单订阅 1～72 小时，默认 72 小时 | 由 PG 逻辑准入和解密前检查强制。实际到期取消息 `expire_time`、写入时间加当前期限、物理保留终点中的最早值。缩短后记录不可逆失效边界，重新延长不复活历史。到期按半开区间判断 |
| 每订阅 1～1,000,000 条，默认 300,000 条 | 最新 tail 为 T，条数上限 N，最早允许位置至少为 `max(1,T-N+1)`。用单调 `retention_floor` 固化，减小上限后即便扩容也不倒退。SUB 配置的 `MaxMsgsPerSubject` 对全流统一为 1,000,000，不能逐订阅设置不同值 |
| 单个 SUB 流物理保留 | File、Limits、DiscardOld，固定 MaxAge 72 小时并受总 MaxBytes 限制。物理淘汰以 broker 实际存留为准，未确认、暂停、延租都不能保留内容。逻辑过期后的密文仍可能存在至物理淘汰，DLQ 副本也只能受控查看元数据。需要更短物理擦除 SLA 的目标不得宣称靠逻辑过期已满足 |
| 异常清理、改配及恢复 | 记录流创建时刻和部署维护的 `stream_epoch`。发现重建、恢复倒退或序号映射更换，封锁相应读取，逐项验证原始身份和摘要。不同代次的同一序号不准重用。确认丢失后标记 `RESTORE_GAP`，无法确认则持续隔离 |

清理器按租户逐订阅批处理到期索引。先对所有受影响的组登记尚未确认的区间，再删过期索引。连续淘汰可提升 floor，局部空洞保留最小区间标记。位置尚未过期且已被业务确认的组不产生缺口。读取时使用完全相同的判定，不依赖清扫实时完成。订阅停用阻断新发布和新读取，旧租户代次、已撤销发布授权的内容不得因重新启用而复活。已确认原来源成员段终止或原发布授权断代后，原内容停止解密和交付，登记 `SOURCE_REVOKED`。若仅某 APP 失权，拒绝它本人的操作，释放它的在租项供其他合法成员重领，不能据此给整个组登记原文缺口。

### 9.3 确认进度与缺口

同组成员竞争，组间独立。每订阅最多 8 组，每组最多 16 个获准应用。创建时 `EARLIEST` 以当前最早可读位置为起点，`LATEST` 从创建事务所见的 `tail+1` 开始。空订阅从 1 开始。响应给出实际起点、保留边界和是否已有历史淘汰。新组不得暗示从订阅创建时起完整可读。

```mermaid
stateDiagram-v2
  [*] --> ACTIVE: 选择起点
  ACTIVE --> PAUSED: 管理暂停或持续毒消息
  PAUSED --> ACTIVE: 复核并恢复
  ACTIVE --> GAP: 首个未确认位置缺失
  PAUSED --> GAP: 保留越界
  GAP --> PAUSED: 授权定位并记录处置
  PAUSED --> PAUSED: 主动重新定位
  PAUSED --> DELETED: 无有效租约且确认删除
  DELETED --> [*]
```

- `generation` 表示当前消费代次。代内起点 `anchor` 初值为选中位置减 1，`committed` 是从 anchor 后连续完成的最大位置，`issued` 是已纳入窗口的最高位置。满足 `anchor ≤ committed ≤ issued ≤ tail`、`issued-committed ≤ W`。W 默认 32，可配 1～128。已确认的高位形成稀疏集合 A，窗口外只存连续进度。要求串行的组取 W=1。
- 可用时先取窗口内到期未确认项和已到 `visible_at` 的 nack 项，再从 `issued+1` 顺取，遇首个缺口或未完成索引即停止。单项 ack 只标该位置，随后消去连续前缀。例如先确认 42、再确认 40，若先前 committed=39，此时 committed=40、A={42}，只补 41。确认 41 后一次推进到 42。故障转移不能把高位 ack 推导成累积 ack。
- `G:stats` 同一快照返回位置、窗口大小、在途、可重投、缺口、索引待核实、最老未确认时间、最早可读位置与保留边界。尚未处置数为 `tail-committed-|A|`，单列其中的缺口数，不能把缺口算进可拉取数。最老未确认从连续前缀后按位置查，证据缺失时显式标未知。给出 `as_of_time` 和索引新鲜度，实际可读性在拉取时复查。
- 检出未来缺口先登记，允许先交付此前完整前缀。首个未确认位置到达缺口即转 GAP，返回 `gap_id, generation, from_position, through_position, cause, earliest_available, last_committed, tail`。必须区分 `AGE`、`COUNT`、`STREAM_EVICTED`、`INDEX_GAP`、`RESTORE_GAP`、`SOURCE_REVOKED`，无法判定物理原因时只报告证实缺失。未确认范围不连续时按区间返回，绝不把其他订阅占用的流序号当丢失。
- 授权修订与消费代次分开。在锁组和游标的事务中先核对 etag，替换 ACL，只更新 `group_revision`，使全部旧票据、回执和活动租约失效，旧连接停止投递。原在租且未确认的位置重新可见，尚未到期的 nack 仍按原 `visible_at` 等待。保留 `generation,anchor,committed,issued`、稀疏确认集合、投递计数、重试历史、原暂停状态和缺口。旧确认存根不能继续作为新授权。顺序由组锁决定，先提交的合法 ack 仍算成功，落后于 ACL 提交的旧授权 ack 不能改变状态。更新组的窗口上限若低于 `issued-committed`，直接拒绝。只有 seek 新建消费代次。
- `G:seek` 仅从 PAUSED 或 GAP 执行，需当前 etag、代次、对应预览的 `diff_digest`、可选缺口 ID、原因、明确目标位置和 `accept_loss` 或 `accept_duplicates`。锁组重算预览涉及的代次、范围和稀疏确认，发生实质变化则要求重新预览。向前跳过必须列出待跳过范围并确认损失，向后必须在原有授权及可读边界内。目标为新一轮首条，允许定位到 `tail+1`。同事务作废旧租约与票据、记录旧水位及跳过区间、增加代次、重置三个游标到目标减 1，保持 PAUSED，显式恢复后再投递。新代可能重见旧代乱序确认项，预览明确列出，接收方继续按 mid 去重。被跳过的记录永远不能记为已成功消费。
- 手动暂停后不签票、不新领、不续租。已入租约且授权仍有效的旧项容许在当前租期内 ack 或 nack。仅暂停不改变消费代次。恢复前有待处置的当前缺口时仍报 GAP。删除须在暂停、无在途、无未处置缺口且 `committed=tail` 时按当前修订执行，有损放弃先明确 seek。新消息可在删除前到达，用同一订阅头锁再验尾部。删除后回执与票据全部失效。
- 一条消息连续 10 次未确认或 nack，暂停该组并列出位置，允许恢复重试或有审计地跳过。超限不代替客户确认，不转成可裸重放的业务 DLQ。暂停和 ACL 修改不延长保留，未确认数据在恢复后按最新租约重投。

## 10. 客户端拉取与确认

### 10.1 HTTP 契约

数据面只接受 APP，须有 `DATA_SCOPE_ALL`、有效的 open_api 套餐、组成员资格、每个源的读权限及对应动作权限。不能用 USER、SERVICE、平台代租户或任意指定的 `tenant_id` 读取。HTTP 经 apigw 以 AK/SK 签名，每次重试重新签名并使用新 nonce。票据、连接、租约和回执全部绑定租户代次 `tenant_epoch`、应用主体代次 `principal_epoch`、租户授权代次 `grant_epoch`，每次操作都要强校验。验权同时检查应用修订和密钥记录引用，不接收客户自报的应用 ID。组进度查询仍需 `rule:subscriptionGroup:read`。

下表全部为 `POST /api/v1/ruleSubscriptions/{subscription_id}/groups/{group_id}:<verb>`，权限前缀均为 `rule:subscriptionGroup:`，后缀与 verb 相同。每个请求带资源名、已知组修订 etag 与可选 `request_id`。成功只代表该次调用的事务已提交。消息位置和代次用 int64，protojson 编为十进制字符串，时间为 UTC Timestamp。输出令牌均为机密，日志、追踪、审计和错误 details 禁止包含原文。

| RPC 与 verb | 输入 | 输出 |
|---|---|---|
| `IssueSubscriptionGroupTicket`，`issueTicket` | 已授权组，当前应用主体 | `ticket,expire_time,group_revision`。只用于第 10.3 节 WS |
| `PullSubscriptionMessages`，`pull` | `max_messages=1..64`，默认 16，`wait_duration=0..2s`，默认 0。等待不占用 PG 连接 | `messages[],generation,committed,tail,earliest_available,state,retry_after`，消息正文合计 ≤512 KiB，序列化响应 ≤1 MiB。健康但无可见项返回空批。无在途额度返回 `WINDOW_FULL` 与最近到期时间 |
| `AckSubscriptionMessages`，`ack` | 1～64 个不同的 `position,receipt_token` 和当前 `generation` | 按输入顺序返回每项的 `position,result` 与本次提交后的连续位置，禁止只凭最高位置批量确认 |
| `NackSubscriptionMessages`，`nack` | 同 ack，另带每项 `retry_delay=0..300s` 和有限原因枚举 | 逐项返回重新可见时间。旧令牌作废，不能被再用于确认新投递 |
| `ExtendSubscriptionLeases`，`extend` | 同 ack，另带每项 `extension=1..60s`，受首次领取总时限约束 | 逐项返回新 `lease_expire_time` 或失败原因，不能借续期延长内容有效期 |

`messages[]` 每项含 `message_id,position,event_time,publish_time,schema_revision,content_type,payload,delivery_count,lease_expire_time,receipt_token`。载荷是经授权的投影 bytes，外部不可见内部 subject、stream sequence、consumer、NATS Reply、源码、凭据与未获授权的元数据。一次 HTTP 等待最多 2 秒，给默认 5 秒网关截止时间留出强复核、读取及序列化余量。

### 10.2 租约并发与故障

选择位置、读取消息和最终分配分成三步，避免占用长事务。下图展示两个应用竞争同一组时的结果。

```mermaid
sequenceDiagram
  autonumber
  participant A as 应用甲
  participant R as rule-eval 任一副本
  participant P as 组游标与位置
  participant J as SUB
  participant B as 应用乙
  A->>R: pull
  R->>P: 读候选和游标代次
  R->>J: 按原序号取密文
  J-->>R: 原始消息
  R->>R: 交叉校验与当前授权复核
  R->>P: 锁组并核代次与位置，提交令牌摘要
  R-->>A: 返回位置及回执令牌
  B->>R: 同组 pull
  R-->>B: 跳过有效租约
  Note over A,B: 甲断线且租约过期
  B->>R: 再次 pull
  R->>P: 重新验证后递增投递代次
  R-->>B: 相同 message_id 与新令牌
  A->>R: 使用旧令牌 ack
  R-->>A: STALE_RECEIPT
  B->>R: 提交业务后 ack
  R->>P: 标记该位置并推进连续前缀
  P-->>R: 提交成功
  R-->>B: ACKED 与新进度
```

1. 授权后读有限个候选及组快照，事务外取原记录、验证、解密，按序筛出可交付前缀。按第 5 节重验发布人、消息原来源段、device 水位及 APP 资格，锁组进度核对组修订、全部授权代次、当前位置、配额及内容仍然有效。以短事务分配 lease、递增投递代次与次数并写审计。竞争失败丢弃过时结果，最多重选两轮，不能把刚被其他副本领走的内容发出。提交后再次检查授权代次、有效期和连接背压才可写首字节，从本次强复核开始最多 1 秒。中途取消或结果丢失，已形成的租约自行过期。
2. 服务端用安全随机源生成 32 字节 receipt，Base64URL 编码。PG 只存摘要，绑定租户、订阅、组、授权修订、消费代次、位置、APP、密钥引用、主体与授权代次、租约代次和有效期。组默认租约 30 秒，可配 10～120 秒，累计不超过首次领取后 300 秒和内容到期时刻。单项到期不自动 ack。网络断开后客户可在同一应用和密钥仍有效时经任意 HTTP/WS 副本继续提交。凭据换代、ACL 变化、组重定位或重新领取后旧令牌一律失效。
3. 客户应把 `message_id` 与本地业务写入同一事务，提交后再 ack。需要不同消费者各自执行时以 `(group_id,message_id)` 为本地去重键。超时重投沿用 message ID，单纯写入 TCP、HTTP 返回 200、发送 WS 帧、心跳和内部 durable 确认均不会推进客户游标。
4. 批量 ack、nack、extend 显式允许部分成功。整包越权、格式错和重复位置直接拒绝。单项按位置排序加锁，常量时间比较令牌摘要后再做有效期和代次 CAS，同一事务提交所有成功项，逐项回 `ACKED/ALREADY_ACKED/REQUEUED/EXTENDED/STALE_RECEIPT`。错组、错 APP、过期、旧代、未知令牌均不得推进位置或暴露原所有者。同主体同令牌已成功确认的重复请求，在回执存根有效时返回 ALREADY_ACKED。超出存根有效期仍不改变状态。事务回滚整批不可见。结果未知可用原请求键复查或查组进度，禁止换一个位置试确认。
5. 续期和否定确认不能挽救已到期或已被淘汰的内容。已交付的客户在原租约且未过逻辑期限内提交有效 ack，若已登记对应缺口则拒绝旧令牌，若 ack 先提交则清理器按该组已完成处理。两者以组锁串行。重投前再查实际存留，禁止仅凭内存副本延长保留。

每个位置对每组独立推进。暂停、重置和过期都不会产生伪造的客户成功确认。

```mermaid
stateDiagram-v2
  [*] --> VISIBLE: 索引已核实
  VISIBLE --> LEASED: 原子领取
  LEASED --> LEASED: 有界续租
  LEASED --> DEFERRED: nack
  DEFERRED --> VISIBLE: 可见时间到
  LEASED --> VISIBLE: 未确认到期且内容仍在
  LEASED --> ACKED: 有效令牌提交
  ACKED --> [*]: 连续前缀推进
  VISIBLE --> MISSING: 淘汰
  LEASED --> MISSING: 内容到期
  DEFERRED --> MISSING: 淘汰
  MISSING --> [*]: 明确记录缺口处置
```

### 10.3 WebSocket 握手与帧

`GET /ws/v1/ruleSubscriptions/{subscription_id}/groups/{group_id}` 仅由 Ingress 路由到 eval 的 WS 监听器。TLS 必须开启。按 [SEC-67](../standards/security.md) 从可信代理链还原客户端 IP。该入口只供服务端 APP 使用，拒绝 Cookie、浏览器 Origin、URL 查询凭据和明文降级。认证不依赖缺少 Origin。[RFC 6455](https://www.rfc-editor.org/rfc/rfc6455) 的升级和控制帧之外，使用 `iot.rule.subscription.v1` 子协议。

- HTTP 签发 32 字节随机单次票据，TTL 30 秒。PG 保存摘要和 `tenant_id,app_id,access_key_ref,app_revision,tenant_epoch,principal_epoch,grant_epoch,subscription_id,group_id,group_revision,source_ip_digest`。先向 Valkey 的 `iot:rs:ticket:<票据摘要>` 写入租户和票据行定位，过期点与票据一致。定位失败时不建票据。再在短事务中核对代次、登记 PG 行、幂等标记和审计，提交后才回传票据。回滚只会留下无法匹配有效 PG 行的短暂缓存，响应丢失的未消费票据自然到期。定位信息只引导租户内只读校验，精确匹配 PG 摘要、路径、来源、有效期和 IAM 强复核后才能建立身份。并发握手以 `consumed_at IS NULL` 条件更新，只有一次能成功，缓存回滚也不能重复使用。
- 连接升级后 3 秒内首帧只能为 `open{ticket}`。成功回 `ready{sessionId,groupRevision,generation,expireTime,limits}`。会话到期取 5 分钟和 AK 剩余有效期的较小者。更换 WS 票据不续期，也不能复活已失效的回执。复核失败停写，权限、应用、租户变化、广播重连或 slow consumer 使缓存失效，最长 5 秒租约，每 2 秒主动续租，实际写出仍须新鲜授权。失权关闭并丢弃尚未发出的帧。
- `api/proto/iot/rule/v1/subscription_frames.proto` 定义 `ClientFrame/ServerFrame`，以单条 protojson 文本帧和 `oneof` 区分 `open/pull/ack/nack/extend` 与 `ready/messages/result/error`。认证后每次操作带关联 UUIDv4 `requestId`，响应原样返回。沿用 HTTP 语义、权限、幂等与租户事务，WS 一次拉取最长等待 20 秒。一次仅一个未完成 pull，重复的 pull 返回 `CONFLICT`。服务端在写出响应前归还名额，客户端读到响应即可再次拉取。仍允许并行确认已收消息，服务端不会自行连续推送。
- 每会话入帧 ≤32 KiB，出帧 ≤1 MiB，待写总量 ≤2 MiB 且最多 4 帧。禁压缩、二进制帧和多条拼接。每 20 秒 ping、10 秒无 pong 断开，Ingress 空闲超时 90 秒，关闭缓冲与上游重试。写超时 5 秒，超限停止拉取并关连接。错误帧沿用统一字段，协议违规用 1002、鉴权失败 1008、过大 1009、服务排空 1001。断线重连须换新票，组进度以 PG 为准，不提供恢复已失效令牌的接口。

WS 会话仅存在于当前进程。所有读写、计时和复核协程由同一会话上下文取消。

```mermaid
stateDiagram-v2
  [*] --> OPENING: 升级并等待票据
  OPENING --> READY: 单次消费成功
  OPENING --> CLOSED: 无效票据或首帧超时
  READY --> RECHECK: 发起复核或收到失效信号
  RECHECK --> READY: 同代授权
  RECHECK --> CLOSED: 失权或复核期限到
  READY --> CLOSED: 断线或超时或排空
  CLOSED --> [*]
```

## 11. 错误、身份与部署

### 11.1 调用方可见的错误

复用 [errorx 与领域错误规范](../standards/error-codes.md)。对外保持 `{code,reason,message,requestId,details}`，`ErrorInfo.domain=rule.iot`，使用规则服务统一错误枚举。错误详情只含脱敏字段、当前修订、可重试时刻或已授权的资源名。单项协议结论、断路状态和客户回执结果有独立的业务枚举。

| gRPC、HTTP | 代表性 reason | 调用方处理 |
|---|---|---|
| INVALID_ARGUMENT，400 | `RULE_SINK_ENDPOINT_INVALID`、`RULE_SUBSCRIPTION_RANGE_INVALID` | 检查地址类型、修订组合、期限、令牌格式或位置。不能借校验读取内部 DNS 与 IP 详情 |
| UNAUTHENTICATED，401 / PERMISSION_DENIED，403 | `UNAUTHENTICATED`、`PERMISSION_DENIED` | 检查签名、时效、主体类型、范围和当前角色。票据只允许重新签发 |
| NOT_FOUND，404 | `NOT_FOUND` | 无此对象或当前主体看不到，不能定位其他租户或组 |
| ABORTED，409 | `CONFLICT` | 检查 etag、代次及 API 幂等状态。机密响应重复不再返回原文 |
| FAILED_PRECONDITION，400 | `RULE_SINK_TEST_REQUIRED`、`RULE_REFERENCE_IN_USE`、`RULE_RETRY_UNSAFE`、`RULE_GROUP_PAUSED` | 先完成试连、解除引用、对账或恢复组 |
| RESOURCE_EXHAUSTED，429 | `RULE_SINK_QUOTA`、`RULE_SUBSCRIPTION_QUOTA` | 在配置或操作入口超额时拒绝，按提示减速。规则运行时某个目标拒绝见第 4 节 |
| UNAVAILABLE，503 | `RULE_DISPATCH_UNAVAILABLE` | 依赖不可用且未发生可见提交，退避后用原请求键重试 |

`ABORTED`、`RESOURCE_EXHAUSTED`、`UNAVAILABLE` 只用于本次调用没有产生新提交的情况。已经写入缺口、领取或测试任务时，返回成功响应里的状态与处置依据。提交结果不明时用 `INTERNAL` 与幂等的 `outcome_unknown`，先查现状。超时断线也按结果未知处理。原始 DNS、TLS、驱动错误不跨 API 边界。空拉取、`WINDOW_FULL`、`INDEX_PENDING` 和 `GAP` 都是成功响应中的不同状态。

### 11.2 运行身份与授权面

启动参数与 [P3 部署](p3-operations.md) 共用一份清单。组名必须匹配 `^[a-z]([a-z0-9-]{0,29}[a-z0-9])?$`，拒绝保留名 `app` 和 `confirmed`。前者会占用 PG 组角色名 `rule_sink_app`，后者会把接管消费者命名为 `rule-sink-confirmed`，与外发确认 inbox 冲突。配置加载、Helm、iotctl、PG 初始化和服务身份签发都要执行同一校验。Helm 对组合后的工作负载、Service 和配置对象名做长度及冲突检查，取 63 字符上限，不截断。PG 登录、NATS 用户、签发者 kid 和工作负载使用同一组别。缺少租户、清单重复、服务与流映射不一致时关闭该分组的就绪状态，拒绝发布相关绑定。

| 进程 | 对外入口与网络 | 消息及存储授权 |
|---|---|---|
| rule-eval | 本地映射 gRPC 19030、管理 19130、WS 18090，容器 9000、9090、8080。由 apigw 转码管理与消费 API，Ingress 只放行指定 WS 路径。可调用 IAM 和受控密钥接口 | 发布经核准租户的 `sink.<tenant32>.*`、`sub.<tenant32>.*`，运行 `rule-sub-index`，按序号读 SUB。具有评估侧 PG 角色、平台巡检通道和 WS 票据定位缓存。无公网出站 |
| `rule-sink-<group>` | `IOT_RULE_UNITS=sink`、`IOT_RULE_SINK__GROUP=default` 为默认组示例。仅管理 19131 映到 9090，多组本地映射逐一分配。只有到 eval 授权 RPC、平台依赖和本组清单出口的权限 | 本组 WorkQueue 拉取、确认、必要的流与消费者信息、公告、框架 DLQ 及本组有限 PG 权限。无平台池、Valkey、IAM、KMS、平台 S3 或其他组授权，不得发布 SINK 与 SUB |
| 客户 APP | 仅 HTTPS、WSS，经授权按组消费。托管订阅不分发平台 NATS、PG 或内部服务凭据 | 只获得第 10 节对应动作的权限，消息只能由服务核准后返回 |
| 部署与恢复运维 | 受审计的集群管理面 | 预建、检查、扩容和迁移流。只有受权巡检可以核对 SINK 原序号及必要头字段，业务接口不接受任意流名 |

- 两个 durable 的框架授权均限定流、消费名、队列和私有回复前缀。包括相应 `STREAM.INFO`、`CONSUMER.INFO`、按实际预建或自建模式所需的消费者创建、`CONSUMER.MSG.NEXT`、确认回路、相应 MAX_DELIVERIES 公告、为补转该流死信所需的 `STREAM.MSG.GET` 和自身 DLQ 发布。遵守[统一消息授权](p3-contracts.md)，以锁定版客户端实际 API subject 做正反测试。送往外部 NATS 的连接必须另用客户身份与独立连接池。缺少过滤能力时禁止扩大为跨流管理权。
- `AuthorizeSinkAttempt` 的一次签发会推进状态，必须 `audit:true`，每次领取和确认订阅消息也写一次脱敏业务审计，空等待不反复生成内部轮询审计。没有入库的机密输出仍需安全计数。授权、签发、首次写出、协议返回和 PG 收尾分开计时。规则变更和客户管理操作由 API 层按第 3 节审计。

## 12. 容量、隔离和目标

### 12.1 硬限制和过载顺序

下表的并发和吞吐是起始配置。以运行时观测、协议和目标批准额度中较小者为准。单条扇出按生成的动作数和内容字节计费。

| 维度 | 上限与计算 |
|---|---|
| 每个 SINK 组 | File，WorkQueue，MaxAge 72 小时，DiscardNew，去重 2 分钟，单 subject 2048 条且独立拒收。开发 R1、MaxBytes 256 MiB、16 个目标槽。压测与生产 R3、每副本 4 GiB、256 个目标槽。256 × 2048 × 4 KiB = 2 GiB，余量吸收存储开销与偏差，开发对应 128 MiB。已删除但未排空的目标仍占槽 |
| SUB | File，Limits，MaxAge 72 小时，DiscardOld，去重 2 分钟，每 subject 100 万条。开发 R1、1 GiB，压测 R3、每副本 8 GiB，生产 R3、每副本 128 GiB。每订阅独立逻辑上限见第 9 节 |
| 两个内部 durable | `BatchSize=64, Concurrency=16`，逐条 handler，AckWait 30 秒、处理超时 10 秒、MaxDeliver 5、MaxAckPending 4096，显式 ack，无消费者 BackOff。sink 最多 8 副本，eval 最多 16 副本 |
| 消费余量 | [MQ-53](../standards/messaging-nats.md) 的基数分别为 8 × (64 + 16) = 640、16 × (64 + 16) = 1280。单条故障假设每 durable 每秒 2 个 NAK，按 300 秒计 600，总计 1240 与 1880。即使以 10 和 20 副本复算仍为 1400 和 2200，均低于 4096。滚动时只准 8 和 16 个副本同时拉取。连续超过假设即报警并收紧领取，整体故障立即暂停 |
| 发布并发 | 每条专用 NATS 连接异步待确认最多 4096 项，另限每副本每组 256、每租户 32、每目标或订阅 8 项。单项上限 2 秒且受剩余期限约束。PG 逐行租约保证副本间不会常态并发发布同一意图 |
| SINK 未结 PG 预算 | 每目标 4096 条或 64 MiB，每租户 16384 条或 256 MiB，先到者生效。按未终结、仍占责任的动作及其冻结密文实际字节计。授权重试须重新占用已释放的额度。相同动作不会因两次传输占两次，未决尝试不能提前释放 |
| 对外工作池 | 每副本最大 64 个在写批次、128 条活动或空闲连接，试连池上限 2，计入总量。组内同租户并行批次 16、单目标 8，默认速率按单目标 25 条/s、单租户 100 条/s 起步，突发容量为 1 秒。以交付条数计费，串行目标额外收紧 |
| 资源 | 每组 2～8 个 sink 副本，单副本申请 1 核、1 GiB，上限 2 核、2 GiB，PG 最多 8 连接。按最老可执行项和健康目标的排队时长扩缩。不能用持续熔断的目标无条件拉满副本 |
| 订阅入口 | eval 单副本最多 256 个 WS 会话、64 个同时取载荷的批次，聚合待发缓冲另限 64 MiB，单租户默认最多 32 个会话、8 个并发拉取。超限拒绝新请求，排队不持有 PG 连接。Ingress 限制未认证升级与单 IP 并发，WS 认证后与 HTTP 共用按 APP、组和租户的限额 |

分三层处理过载。

1. **目标异常。** 领取前先选有令牌、未断路、有容量的租户，再轮转目标。限速和在途计数在 PG 预算行做条件扣减，记录批次及租约，僵死占用经租约代次核对后回收。同目标每轮认领最多 8 条，可在 10 ms 内多轮收集成一批。每个动作单独签发，不能共用一次许可放大批量。试连与协议重试均占本组资源。只有目标或租户自身满时才按该级拒绝，客户慢消费不会阻塞 SINK。
2. **共享依赖异常。** 已检测到分组流满、无确认或整个出站依赖故障时，单独统计受该故障阻塞的存量。每组按租户拆分共享预算，在部署清单中给出各租户份额且总和不超组限。事务只扣本租户额度，独立巡检汇总全组水位并发布暂停信号。分配和调整期间旧清单未结份额不得重复分配。按组未移交 5 万条或 512 MiB 为高水位，恢复到 2.5 万条且 256 MiB 以下为低水位。若某个受影响目标、租户自主上限或共享份额先到其预算的 80%，提前触发，下降到 50% 以下且依赖健康后才恢复。准入时同事务核对故障标志和计数，撞到共享故障保护线则回滚本次决定并暂停相应来源，不能永久拒绝该目标。各租户的独立外部故障不计入该项。暂停来源分区可能延迟同分区的其他动作，需同步告警并测出影响。
3. **订阅保留。** 启用时分配静态条数和带宽份额，按部署清单总额拒绝超配。开发、压测、生产分别允许最多 40 万、400 万、4000 万条活跃索引，持续存储写入总额取 2.5、24、320 KiB/s 起步，包括头、存储开销和重复写。按租户分配份额，每租户突发 1 MiB，投影按保守字节先占、实测修正。单订阅或租户超过购买额度给该分支明确失败。已承诺的积压在份额内排队。SUB 传输故障使用独立的待发布计数和同等高低水位。单租户每组的限额由 eval 的事务与短租约控制，不能把每副本上限误认为全局上限。

物理保留受写入速率影响。24 KiB/s 持续 72 小时约 5.93 GiB，320 KiB/s 约 79.10 GiB，分别低于 8、128 GiB。上线前另计所有突发份额、重复投递、元数据、异常重建和当前流实际占用。真实流写量持续加总超过可用空间时，先收紧新订阅准入，再扩容并复核。任何已发生的提前淘汰仍按缺口报告。

### 12.2 估算与门禁

M1 为 10 租户、10 万台、每秒 1 万条上行。每租户一个 8 条/s HTTPS 目标和一条 1 条/s 订阅。M10 为 P5 规划，租户数增到 100，其他比率保持。M1 的 HTTPS 受控端 50 ms 响应，单次成功时平均并发约 80 × 0.05 = 4。M10 同条件约 40。实际池还要承担连接建立、长尾、重试、对账与测试。吞吐不能从平均并发直接推断。

| M1 计算对象 | 假设及单副本逻辑量 | 容量含义 |
|---|---|---|
| SUB 内容 | 每条含开销 2 KiB，10 条/s × 72 h = 259.2 万条，约 4.94 GiB。每订阅 259200 条，低于默认 30 万条 | M10 约 49.44 GiB。每组重复读取增加读吞吐，无需按组复制流内容 |
| SUB 索引与回执 | 热位置 512 B × 259.2 万，约 1.24 GiB。若每条供 8 组消费，每秒最多约 80 次正常读取。5 分钟确认存根按每项 384 B 约 8.79 MiB | 另加每组最多 128 条窗口状态、缺口、票据和异常重投。批量拉取 64 条仍可能要做 64 次逐序号读，单副本全局同时读上限 64，逐批最多 8 路 |
| 工作表 | 结束后的 dispatch 每秒 90 行 × 512 B，delivery 每秒 80 行 × 384 B，保留 7 天约 25.96 + 17.30 GiB | 另加冻结密文实占、未结和对账延期。未结行按目标与租户预算估算，不能按平均时延推断停顿空间 |
| 外发尝试 | 每次 384 B，假设每秒 80 次，最少保留 30 天。月分区整体退役先按 61 天计算约 150.79 GiB | 实际字节、次数与延期据实乘入。M10 仅这一项约 1.47 TiB，需先做分区与写放大试验 |
| 已并入规则库总账的 inbox 与审计 | 每秒 SINK 2 × 80、SUB 10 个 inbox，192 B、30 天约 78.79 GiB。每秒 80 次签发、10 次正常拉取、10 次确认，审计 outbox 按 1.5 KiB、7 天约 86.52 GiB | 与 [rule 容量](rule.md) 同一份，不重复相加。M10 各乘 10。组数、重试或 API 频率增加时另计，审计下游容量见 [部署](p3-operations.md) |

- 以上按十进制条数、二进制字节单位，未计索引、WAL、膨胀、维护空间、备份和副本。按真实库测 `pg_total_relation_size`、每次申请与结算写入量、清理速率和最老快照。核对 7 天、30 天、跨月以及超期证据延期的峰值。热点预算与领取行要验证锁等待和 autovacuum。清理必须能在持续注入时追赶到期记录，未决明细单独告警并转受控证据保留，禁止静默删除。
- [阶段验收](p3-acceptance.md) M1 预热 3 分钟、稳态 30 分钟、排空 5 分钟。稳态核对 144000 次 HTTPS 和 18000 个订阅位置。健康 HTTPS 的 P99 ≤2 秒。每组确认本组全部预期位置。生产适配器逐个验证真实后端，受控 HTTP 结果不外推到其他协议。
- 隔离专项保持同组同租户 X、Y，同组其他租户 Z，另一组 W。每个目标 8 条/s、每份 1 KiB，只有 X 连续 15 分钟不响应，另测已接收后丢响应。每个健康目标的 7200 件从首次可处理到接收端确认在 5 秒内的比例 ≥99.9%，最多 7 件超期。各自 P99 ≤2 秒，相对无故障 P99 为 B 的增量 ≤`max(0.2×B,100 ms)`。恢复后 5 分钟内健康侧与 EVENTS 新增积压清空，最终漏件、串发、重复业务效果均为零，订阅 900 个预期位置连续。
- X 在无终结释放的假设下，PG 条数预算可支撑 4096 ÷ 8 = 512 秒。对应的 WorkQueue 未消费指针可支撑 2048 ÷ 8 = 256 秒。这是两个不同的故障注入点。分别检查 X 的拒绝、未知、成功和剩余待办逐键守恒。超时并不证明从未执行。恢复 5 分钟时记录 X 的未结数，按原截止时间和对账规则继续收敛。

## 13. 可观测性与值班处置

### 13.1 指标与告警

使用 [OBS 规范](../standards/observability.md)、`pkg/metrics`、`pkg/otelx` 和 `pkg/log`。以下增量纳入规则服务的主看板、`deploy/observability/prometheus/rules/rule.rules.yaml` 和 `deploy/observability/slo/rule.yaml`。只用受控的协议、操作、阶段、原因和结果枚举做标签。分组取自部署标签，不将业务 ID、域名、主题、目标、地址和异常文本放入指标。

| 指标 | 读法和触发条件 |
|---|---|
| `iot_rule_sink_dispatch_total{stage,result}`、`iot_rule_sink_dispatch_oldest_seconds{stage}` | 分开统计已提交、发布、接管、回写。单目标拒绝新增即提示，流满或连续 10 秒无确认立即告警。有 PubAck 无接管超过 60 秒触发核对 |
| `iot_rule_sink_attempts_total{protocol,result}`、`iot_rule_sink_duration_seconds{protocol,stage}` | 尝试和逻辑动作另计。分授权、连接、实际发送、协议确认和记账，桶含 1、2、5、10、30 秒。5 分钟内出现新 UNKNOWN 即通知值班 |
| `iot_rule_sink_budget_ratio{scope,unit}`、`iot_rule_sink_circuits{state}` | 展示分组内最大预算占比、按状态统计的目标数。连续 5 分钟达到 80% 提醒，确实拒绝或共享依赖高水位立即告警。通过授权资源查询定位具体目标 |
| `iot_egress_blocked_total{reason}`、`iot_rule_sink_authorization_total{result}` | 拒绝增量关联清单、撤权与凭据变更，核对网络层流量。越权写出、绕过拨号或泄密任意一项立即升级为安全事件 |
| `iot_rule_sub_index_seconds`、`iot_rule_sub_index_pending`、`iot_rule_sub_gaps_total{reason}` | PubAck 至索引可见时延、未完成位置和实际缺口。超过 60 秒未对齐、非预期淘汰或恢复缺口立即告警。主动保留变更产生的缺口也记流水 |
| `iot_rule_sub_requests_total{operation,result}`、`iot_rule_sub_receipts_total{result}`、`iot_rule_sub_sessions` | 识别空批、慢客户、过期回执与竞争冲突。失效令牌不得推进位置。票据重复使用及跨主体冲突进入安全计数，断线和重新领取分开观察 |

- 承接 [规则服务的 30 天 SLO](rule.md)，就绪合法意图至少 99% 在 2 秒内开始首次派发。另按 30 天窗口考查已取得 PubAck 且授权保持有效的订阅位置，至少 99% 在 2 秒内通过索引校验。每个分母按动作 ID 首次进入，达时仍未完成计坏一次。将结果写回派发摘要并汇总，进程重启后续算。故障压测中另按第 12 节的端到端接收标准验收，不能用发起成功替代实际接收。
- 跨队列以 span link 连接原动作、发布、接管、尝试和结果。日志使用固定字段、租户、内部 ID 与脱敏分类，边界只记一次。记录授权修订、摘要、操作者和受控恢复操作，审计可查但不能下载原载荷。探针检查本地循环、配置、角色、必要内部依赖和订阅监听，不拨客户目标。单目标断路不会让整组失去就绪。

### 13.2 处置顺序

| 现象 | 首查和处置 | 恢复判据 |
|---|---|---|
| 接收端超时、认证失败 | 按目标查最后一次协议证据、实际凭据代次、断路、最老待办、是否写出。认证异常先撤销并轮换，按同一修订试连。已写结果不明先对账 | 只读探测或获准的半开动作成功，按恢复阶梯放量，核对未知、成功和拒绝逐项守恒 |
| 多目标同时不再发布 | 只读查看流空间、leader、副本、账号、确认和各 subject 实占。区分新错误描述与已知拒绝，核对发布租约。扩容前按全账号重算，禁止清空流救急 | 受控探测有确认，只有积压低于低水位才恢复来源，核对未决发布与接管 |
| 已接管无后续 | 查 PG 结果代次、当前持有者、租期、IAM、KMS、审计 outbox 和目标授权。未写的可回收，写过的转对账 | 状态可推进且无过期租约重复写，每个动作只有一份有效结果 |
| SUB 拉取卡住 | 比较流代次、精确序号、头部保留、PG 索引、水位、窗口、未确认、撤权和缺口。按第 9 节复核。保存客户确认的处置范围 | 可恢复则同位置重试。确实缺口需有权人员经 seek 和 resume 处理，其他组进度不变 |
| 疑似越权、重放或外泄 | 立即禁用目标或订阅，封锁异常组出口与授权，吊销服务身份、连接及受影响外部凭据。保全审计、网络和远端接收凭证。核实影响范围和代次 | 完成可信轮换、负例测试和受控发布。旧任务依据原证据单独处置，不批量解禁 |
| DLQ 或工作流异常占用 | 核对原意图、投递次数、补转公告、PG 状态和传输序号。若已达 MaxDeliver，检查原指针是否仍占空间。先验证隔离及转存，按受审计的流维护流程回收，禁止对运行中的流普遍删消息 | 死信、旧指针、PG 和终端按 ID 核对完成，保留修复或放弃证据，新业务能正确接管 |

只读前检可用下列命令。凭据由受权运维上下文提供，组名来自审核后的部署清单。禁止用业务进程临时获取管理权。

```bash
iotctl --config "$config" nats status
nats stream info "SINK_$group"
nats consumer info "SINK_$group" "rule-sink-$group"
nats stream info SUB
nats consumer info SUB rule-sub-index
```

### 13.3 发布、迁组和回退

1. 按 [部署流程](p3-operations.md) 先扩展 PG、角色、受信身份、出口清单、事件和 ACL，再由 `iotctl` 建流与校验。旧 P2 环境没有完整的 SINK/SUB 预建保证。先让 eval 和 sink 在关闭外发及客户入口的状态下就绪，检查 durable 实际过滤、确认、单 subject 上限、路由摘要和禁止项。用隔离租户逐协议试连、发受控动作、验证重启与失权，最后开放新绑定。
2. 迁组先在源端冻结该租户新的转发动作用途，递增路由维护栅栏，保留旧组对已受理内容的有限处理权。核对所有未发布、已发布、接管、未确认、测试、派发租约、DLQ 与未知结果。旧组责任排空或转为不可再发送的受控隔离后，撤旧授权、连接、网络和登录映射。先从旧流删该租户过滤再给新流添加，防止[流 subject 重叠](https://docs.nats.io/learn/jetstream/your-first-stream#subjects-bind-to-exactly-one-stream)。最后一个租户移走时停用旧组并按已排空流退役，严禁生成无 Subjects 或回退到 `sink.>`。
3. 加入新组后校验路由、签发者、PG、NATS、ACL 和负向跨组用例，递增 `route_revision`，新请求才可走新组。中途失败保持冻结。旧的签发响应、旧指针及已隔离的投递不得由新组继承。保留人工核对所需的只读凭据和审计引用，禁止两个组同时发。
4. SIGTERM 按 MQ-62 撤就绪、停拉取，关闭新授权和新领取，通知 WS 客户重连。已领取的消费在 20 秒内逐条完成或交还，未提交的不得确认。Drain 消息连接再让出租约。整个进程上限 45 秒，容器宽限 60 秒。迟到协议响应保留证据，失租但可能已写出的动作先对账。
5. 回退时先冻结新增、关闭危险出口或客户入口，再选能识别全部现存状态和事件版本的兼容实现。数据库只前滚。已生成任务先隔离，保留旧的确认与对账能力。不得删除组游标、重置流、还原旧凭据、倒退租户代次或把已确认动作当作未发送。PG 与 JetStream 恢复点不一致时先校验流代次、原始摘要和终端业务证据，逐行处理再放量。

## 14. 故障验收和证据

### 14.1 设计阶段已核对的 JetStream 行为

在本地隔离目录用临时 Go 探针嵌入 `nats-server v2.15.2`，经 `nats.go v1.55.0` 分别连单节点 R1 和三节点 R3，文件存储、2 分钟去重。下表为此版本两种副本数下的小规模结果，用来约束实现和升级测试。探针没有启动 Starling 服务，也没有验证业务吞吐、进程崩溃恢复或真实客户协议。

| 探针 | 设置与操作 | 观察结果 |
|---|---|---|
| WorkQueue 过滤 | 明列 `sink.a.>` 和 `sink.b.>`，建立 `FilterSubjects=["sink.>"]` 的显式确认 durable，再建过滤重叠的 durable | 第一个成功，重叠者被拒绝。不同业务组仍必须在流层拆成互不相交的 subjects |
| 单目标拒收 | 1 MiB，DiscardNew，开启 DiscardNewPerSubject，单 subject 上限 2，连发三条不同 ID 至 X | 前两条成功，第三条失败，503、10077、`maximum messages per subject exceeded`。同流其他目标 Y、Z 均能写入 |
| 全流拒收 | 另一个小流限制 256 B，两条 150 B 消息使用不同 subject | 首条成功，次条失败，503、10077、`maximum bytes exceeded`。不能按数字码推断单目标故障 |
| WorkQueue 去重 | 对首条调用 DoubleAck，在去重窗内原 ID 重发 | 仍返回 `Duplicate=true` 和原序号 1。不能用此方式要求生成新的补偿指针 |
| SUB 淘汰 | Limits、DiscardOld、每 subject 2 条。确认旧消息后按原序号读，再给同 subject 写至第三条，另一个 subject 同时留一条 | ack 后旧记录可读。触及条数淘汰后读旧序号返回 `ErrMsgNotFound`，另一 subject 仍可读。去重窗内重发旧 ID 仍返回重复和旧序号 1，不能据此推断内容仍在 |

实施时在 `pkg/mq` 与 `test/integration` 保留同版本真实依赖的回归。用正式上限再现第 2049 条拒收，保留组内可写对照。另缩小整流容量、切换 leader、中断 PubAck 10 秒、在 2 分钟去重窗内外重发，检查原意图、实际可读性及预算回收。集群错误描述升级发生变化时必须先按未知处理。把 `app`、`confirmed`、末尾连字符、长度超界、多个组相同租户和空成员组分别作为部署失败用例。

### 14.2 业务实施时必须通过的用例

| 故障注入 | 核对依据 |
|---|---|
| 在规则事务提交前后、收到 PubAck 尚未写 PG、接管已提交但 ack 丢失、许可已发尚未写出、对端已执行尚未入库分别杀进程 | 一份冻结内容、一个有效动作。检查 inbox、lease、修订、尝试、终端业务键与后继次数。过期副本无法覆写，结果不明不得直接当作失败重发 |
| 重放、伪造和越组 | 同 mid 换字节、改 subject 或消费组、伪造 ce-source、补偿序号、跨 tenant token、过期签名、重复有效签名、旧代消息逐项被拒或去重。无效信封不得抢占合法 inbox。受控补偿保留原身份与业务摘要 |
| 真实数据库隔离 | 两组两租户复用连接，交错插入、回滚、重投、旧版本升级、旧分区清理。禁止伪造 `app.tenant_id` 跨组、占用确认名、读密文或假冒 relay。审计和同事务预算必须同时成功或回滚 |
| 授权短暂撤销 | 先停用后启用租户、USER 或 APP，先撤销后恢复相同权限，设备离组又回组，且有意丢失广播。检查每种代次和成员段都能阻止旧动作、旧租约、票据及回执继续使用。水位落后或存在待撤销时不得签发，其他租户正常 |
| 受控出站 | 覆盖混合 A/AAAA、重绑定、IPv4 映射、转换地址、代理、重定向、恶意证书、降级、旧连接复用、发现新节点、SDK 默认重试与重新建连。记录隔离网络层连接清单，越权拨号和凭据转发均为零 |
| 所有第 6 节协议 | 对每个真实后端分别完成只读连接测试、认证拒绝、一次成功持久接收、确定拒绝、已执行后回包丢失、到期与轮换。另测 RabbitMQ return 后 confirm、Kafka 部分记录失败、MQTT 拒绝码、NATS 重复、数据库同键异载荷、HTTP 2xx 内嵌错误、ES 分项失败、S3 条件写竞争。保留远端业务证据 |
| 客户组竞争与断线 | 100 个位置、两组，一组 HTTP 全部确认，另一组 WS 确认至 39 后先确认 42、40 并断线。水位应为 40。重连补 41 推进至 42，最终两组均为 100。另验写出丢失、事务已提交但 ACK 丢失、部分成功、错误主体、续期边界、过期重领、10 次毒消息和最大窗口 |
| ACL 与乱序确认 | 初值 `committed=39,issued=42`，40、41 在租，42 已确认。修改 ACL，拒绝旧票据、连接与回执，新成员只重领 40、41，42 保持稀疏确认。消费代次和位置不变。确认 40 后到 40，再确认 41 后到 42。并发变体核对先提交 ack 的效果、重试计数、延期可见时间与历史缺口不丢 |
| 过期、淘汰和恢复 | 分别验证 1 小时、72 小时、100 万条、整流字节压力、流重建、水位倒退和索引落后。真实栈至少一轮过期。先校验缺口原因、位置与未确认区间，再授权 seek 和 resume。未受影响组和相邻订阅的游标不变 |
| WS 入口和资源回收 | 并发消费同一张票、缓存复原、使用过期票、伪造来源、恶意首帧、撤权、断线、慢写、累计超限。仅一条合法连接成功，失权后无新数据。退出时释放所有等待、会话与 PG 连接，未确认内容靠租约恢复 |
| 容量与值班 | 跑第 12 节的 M1、目标隔离、单 subject 满、全流满、PG 各级预算和恢复，另测单一订阅的所有组同时追赶。核对告警实际触达、审计积压、清理周期和恢复时长。保留原始计数、样本数、配置、版本和判定口径 |

测试使用可注入时钟，单测按表驱动，竞态测试覆盖并行 ack、领取、失租、撤权、删组与迁组。对端点、字段映射、回执和 WS 帧做 fuzz。集成用 testcontainers，按 [P3 验收](p3-acceptance.md) 留源码、镜像版本、脱敏断言与原始计量。所有安全负例都在封闭环境使用受控目标。

## 15. 实施依赖与评审

本专题由 rule 服务承担，沿用 [规则实施顺序](rule.md) 与 [P3 总验收](p3-acceptance.md)。下表按依赖拆分，文件位置指实施阶段的交付物。

| 工作 | 先决条件 | 主要位置与完成依据 |
|---|---|---|
| T1 契约 | P3 共享身份、数据范围及补偿协议 | `api/proto/iot/{rule,event}/v1`、IAM 权限目录、OpenAPI。全部资源、字段、错误、帧、动作权限、审计和敏感标注通过 buf、生成物检查及跨版本样例 |
| T2 基础设施 | T1，NATS 与 PG 版本锁定 | `pkg/{mq,egress}`、`apps/iotctl`、`services/rule/internal/data/migrations`。错误分类、SUB 精确读取、严格拨号、清单和 RLS 的正反例，旧环境无损升级 |
| T3 接管与授权 | T1～T2、rule 动作库、IAM、device、DEK 和审计 | `services/rule/internal/{service,biz,data}` 与 `server`。完成测试、版本、待办、接管、授权、尝试、结果、恢复和客户组通用状态，逐提交点故障注入通过 |
| T4 外部协议 | T3、出站网络策略与专用身份 | `services/rule/internal/data` 的目标适配器、`conf` 和注册装配。每个拟引入的驱动先核对维护状态、许可证、受控拨号、SDK 重试和取消语义，锁版本并登记理由。第 6 节逐项实测 |
| T5 托管订阅 | T2～T3、apigw APP 主体、Ingress 及 WS 撤权路径 | `services/rule/internal/{service,biz,data}`、`deploy/helm`。索引、限额、协议、撤权、缺口和进度跨副本演练通过 |
| T6 上线验收 | T4～T5 和规则主流程、配套依赖 | `test/{integration,e2e,load,chaos}`、`deploy/{compose,helm,observability}` 和值班手册。容量、网络、SLO、授权隔离和迁移回退留证，交叉核对客户接收、规则结果和审计 |

评审重点为当前授权与冻结范围的交集、未知写出是否会被错误重发、真实驱动能否强制单次写出、索引与消息生命周期错位时的缺口、分组授权以及峰值清理成本。当前状态为设计待评审。第 14.1 节仅证明所列消息服务行为。业务实现、驱动能力、部署联调和容量验收不在这份设计改动内。
