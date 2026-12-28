# notify 服务设计

| 项目 | 内容 |
|---|---|
| 服务 | `services/notify`，`notify-api` 承担控制面和后台处理，`notify-egress` 独立处理公网协议 |
| 负责人 | P3 通知服务维护组 |
| 评审人 | 仓库所有者与架构组，需 rule、alarm、iam、push、安全和运维共同核对 |
| 状态 | 待评审，文中的门限是实施和验收目标 |
| 日期 | 2026-12-27 |
| 实施阶段 | P3 规则、告警、通知 |
| 关联 ADR | [ADR-0008 提交点与幂等](../adr/0008-storage-commit-points-and-idempotency.md)、[ADR-0027 内部主体](../adr/0027-internal-principal-token-keys.md)、[ADR-0041 状态条件更新](../adr/0041-state-conditional-update-idempotency.md)、[ADR-0050 告警、通知与转发](../adr/0050-p3-signals-and-delivery.md)、[ADR-0052 授权与隔离](../adr/0052-p3-access-and-isolation.md) |
| 关联改动记录 | [0239 P3 详细设计](../0239-p3-detailed-design.md)、[0254 通知路由与实际交付](../0254-p3-notify.md) |
| 上游设计 | [总体设计](../architecture/platform-design.md) §5、§6、§10、§11，[P3 入口](p3.md)、[共享契约](p3-contracts.md)、[规则](rule.md)、[告警](alarm.md)、[配套服务](p3-integration.md)、[P3 验收](p3-acceptance.md) |

## 1. 背景

冷柜温度持续异常后，alarm 向值班组发站内信和短信。值班员收到站内信，短信服务商返回发送流水，随后进程重启。此时控制台必须分别回答三件事。哪一次触发、哪条路由和哪个班次决定了接收范围？短信是否确实到达？只补偿短信会不会重复发站内信、再次升级告警或启动设备？

[RuleGo 调研](rulego-research.md) R3、R5、R6 要求试跑零外发、分支独立恢复和按 `mid` 排障。[push](push.md) 的 PS-N-2 要求只向接收人推送站内信。[NATS 规范](../standards/messaging-nats.md) MQ-32 要求发通知使用事务 inbox。三条约束共同决定了提交点。总线消费只交接持久任务，外发按唯一收件目标记账，受理、送达、本人阅读各有独立证据。

主线和 P2 实现基线 `72160c3` 均已有 [NotifyStream](../../pkg/mq/stream.go)、[NotifySubject](../../pkg/mq/subject.go)、[分库初始化](../../deploy/postgres/initdb/10-iot-databases.sh)和预留 NATS 用户。预留定义还缺 `iotctl nats init` 中的正式注册、专用 ACL 和消费端。两条基线都没有 notify 业务模块和消息。P2 增加了 `egress.WithLocalAddr`，只控制本地源地址，本服务不依赖它。[出站客户端](../../pkg/egress/client.go) 默认允许跟随重定向，使用代理时实际目标由代理解析，部署时需按第 14 节收紧。现有 push 订阅校验还会把任务以外的类型当成设备类型，需兼容修改。

## 2. 目标

| 编号 | 目标 | 可核对的验收条件 |
|---|---|---|
| G1 | 全部九个适配器可配置、测试和实发 | 第 17 节逐渠道使用授权测试账户，3 次独立标记全部出现在指定收件端，重复、误送为 0。接口成功及模拟测试单列 |
| G2 | 正确解释投递 | 队列 PubAck、消费 ack、厂商流水、接收回证、阅读时间分别可查。无回证能力的路由拒绝以送达为等待条件 |
| G3 | 范围与隐私 | 用户、角色、部门、当班人及外部联系人混合解析。跨租户、权限撤销、地址变更、伪造意图、未授权 push 用例均无发送 |
| G4 | 可靠恢复 | 月界重投、确认丢失、发送中断、重复回执、并发补偿后，成功分支外发次数不变。无法证明未受理时停止重发 |
| G5 | 降噪和隔离 | 同键窗口输出一份摘要，原请求均可反查。静默、退订、超配额各有原因。一路慢渠道不能占满其他渠道槽位 |
| G6 | 用户体验 | 混合基线 M1 下，单目标站内信从 notify 持久接管到入箱 99% ≤ 2 秒，源动作提交到本人在线提示 99% ≤ 5 秒。断线后可补查、标读、删除 |
| G7 | 可运营 | 渠道真实送达、未知结果、合并节省次数和积压分开统计。可按单渠道停发、轮密、查证和恢复，具备告警、SLO 和演练记录 |

## 3. 范围与非目标

### 3.1 P3 职责

| 能力 | notify 交付 | 其他服务边界 |
|---|---|---|
| 配置与订阅 | 渠道、凭据、外部联系人、模板、多语言预览、路由、发布审批、本人偏好与免打扰 | iam 管账号、角色、部门、联系方式和授权。alarm 管值班组、临时换班与兜底 |
| 投递 | 邮件、阿里云短信、腾讯云短信、阿里云语音、钉钉、飞书、企业微信、HTTPS Webhook、站内信，按目标合并、限额、重试与回证 | rule、alarm 在各自事务内创建动作意图，只有发起方决定等待条件、升级及是否补偿 |
| 阅读 | 站内信、未读数、公告发布和本人阅读记录 | push 只转发提示，原业务服务负责详情授权 |
| 诊断 | 路由修订、解析人数、目标摘要、逐次状态与回证证据 | rule 负责整链解释，alarm 负责告警实例和处理流水，data 不读 notify 库 |

### 3.2 不承担的职责

- 不判定温度阈值、恢复、静默、拓扑抑制和风暴等级。托管告警策略的通知由 alarm 发起，同一模板禁止再接一条等效的 rule 直发动作。
- 通知 Webhook 只有固定的提醒格式。自定义报文转发、目标协议转换与托管订阅归 [rule-sink](rule-sink.md)。北向不提供任意发信、传原始 URL、附任意请求头或查询任意号码的入口。
- P3 支持租户内公告。平台面向所有租户广播、营销群发、短链追踪、读信回传像素、未经验证的供应商回调均不开放。告警详情由读者带自己的令牌访问，通知不会携带令牌。
- P4 的 Jobs、设备拓扑、租户注销联动，P7 的资产子树，P8 的离线边缘运行都不能在 P3 当作接收人选择器。P5 用真实集群校准容量与恢复目标。

## 4. 架构

### 4.1 信任边界

流量从上到下进入业务服务。两条指向 biz 的箭头表示代码依赖方向。唯一持有外部拨号能力的工作负载从内网主动取任务。

```mermaid
flowchart TB
  subgraph north["北向管理与消息来源"]
    GW["apigw"]
    NA[["NOTIFY"]]
    PEER["rule 或 alarm"]
  end
  subgraph api["notify-api · 仅内网"]
    SV["service<br/>gRPC 与 notify-send"]
    BZ["biz<br/>路由、投递、证据与授权"]
    DT["data<br/>仓储、客户端与 relay"]
    WK["service<br/>到期扫描与处理"]
    SV --> BZ
    WK --> BZ
    DT --> BZ
  end
  subgraph infra["租户数据与授权"]
    DB[("PostgreSQL · notify")]
    KMS["KMS Transit"]
    IAM["iam"]
    BUS[["DOMAIN 与 AUDIT"]]
    RT["NATS core 到 push"]
  end
  subgraph edge["notify-egress · 独立身份与网络策略"]
    LOOP["service<br/>领取与上报"]
    PLAN["biz<br/>单次协议操作"]
    AD["data<br/>固定适配器与 pkg/egress"]
    LOOP --> PLAN
    AD --> PLAN
  end
  OUT["受控公网目标"]
  GW -->|"gRPC"| SV
  PEER -.->|"请求 outbox"| NA
  NA -.->|"持久消费"| SV
  DT --> DB
  DT --> KMS
  DT -->|"范围与授权"| IAM
  DT -->|"原意图与值班复核"| PEER
  DT -.->|"结果与审计"| BUS
  DT -.->|"入箱后提示"| RT
  LOOP -->|"mTLS gRPC"| SV
  AD -->|"HTTPS 或 SMTP over TLS"| OUT
```

| 部署单元 | 进程所有权 | 授权与隔离 |
|---|---|---|
| `notify-api` | 管理和自助 RPC、意图接管、解析、到期扫描、合并、审计、outbox、站内信和回证归并 | 只访问本服务数据库、密钥服务、NATS 和固定内网 RPC。`notify` 服务身份核对授权。没有公网出口 |
| `notify-egress` | 领取一项协议操作，受控拨号，校验响应，报告有限结果 | 独立 `notify-egress` 身份仅能调第 9.4 节四个内部方法。无 PG、KMS、NATS、iam 凭据，无业务入站端口 |
| `notify migrate` | 直连迁移、预建月分区和独立维护 | 一次性 Job 或独立每日作业。`serve` 不挂载 owner 凭据 |

### 4.2 关键决定

| 编号 | 决定 | 直接后果 |
|---|---|---|
| D1 | 持久化接管、验证原意图、实际发送分三步 | 总线消费热路径不等待 IAM、厂商或 DNS。来源服务宕机只积压待验证请求 |
| D2 | 保留来源动作、逻辑收件结果和物理发送三层关联 | 多人多渠道可部分成功。多条请求合并一次发出时，所有请求都能找到同一份回证 |
| D3 | 版本固定，授权和偏好再检查 | 规则重试不能漂移到新收件人。停用渠道、撤权、换手机号或退订能阻断尚未发出的任务 |
| D4 | 只信已认证查询、协议签收或本库提交 | 不提供公网匿名回调。普通邮件和机器人在运行期只能证明受理。真实终端验收记录另外留存 |
| D5 | 到期与配额事实保存在 PostgreSQL | 合并、免打扰、重试和对账使用同一个到期索引。丢失进程内定时器不会丢失待办。没有新 Valkey 写入方 |
| D6 | 每次发送许可只对应一个执行槽 | 跨数据库与外部系统无法原子提交。授予机会后失联会出现未知结果，由可验证证据收敛 |

## 5. 领域模型

### 5.1 配置、接收人与路由

| 对象 | 必须固定的内容 | 生效条件 |
|---|---|---|
| 渠道 `Channel` | 类型、提供商账号与区域、端点身份、发件标识、速率上限、可信回证模式、密钥槽 | 站内信内置。外发先验证归属与连通性，再由不同的直接租户用户审批。独立保留启停状态 |
| 联系人 `Contact` | 外部邮箱或手机号、语言、时区、同意范围和截止时间，每个版本一个地址 | 需地址所有者验证并有独立审批。换址产生新版本。操作员不能通过测试方法把正文发往未验证地址 |
| 模板 `Template` | 分类、变量定义、语言变体、各渠道内容或厂商模板映射、可选摘要变体 | 预览与发布采用同一解析器、同一限制。每个目标语言至少有一个可用的回退项 |
| 通知路由 `Route` | 允许来源、业务分类、模板修订、渠道修订、收件选择器、路由时区和发送时段、合并窗口、发送期限上限 | 发布形成只读依赖清单及摘要。使用方必须指定确切修订。影响目标的修改须重新审批 |
| 订阅偏好 `Preference` | 本人的分类订阅、渠道开关、语言、时区、免打扰周表 | 由本人维护。拒绝优先，一条路由不能开启本人已拒绝的渠道 |
| 通知 `Notification` | 唯一 `notification_id`、来源与 `action_id`、业务键、因果链、过期时间、变量和固定路由 | 来源持有发起授权和不可变意图。消费端校验摘要后才可生成有效回执 |
| 目标 `Delivery` | 一个通知内一个目的地址或站内用户在一个渠道上的结果，保留角色等匹配依据 | 同一用户重复命中先归并。外部同一号码禁止由两个投递分支分别发送同一类消息 |
| 发送 `Dispatch` 与尝试 `Attempt` | 一个或多个目标共用一次冻结内容与稳定 `dispatch_id`，每次物理执行另有 `attempt_id` | 消费、解析、等待限额都不增加物理尝试次数。只有取得真实发送许可才增加 |
| 回证 `Receipt` | 物理尝试、提供商与账户、回证类型、来源流水、观察时间、规范化状态与证据摘要 | 主动查询或协议核对通过后可更新结果。核验不通过只记安全事件 |

每个租户的一个路由修订最多 8 条发送分支、合计 64 个选择器、4 个值班组。分支选择一个渠道修订、一个模板修订及一种接收方式。站内信只接受 IAM 用户。短信、语音、邮件接受 IAM 用户或已验证联系人。机器人和 Webhook 自带唯一端点，只能选 `ENDPOINT`，不把组成员扩成多条群消息。单请求最多生成 500 个唯一目标，按第 6.3 节处理越界，避免选中一个大部门便无界扣费。

### 5.2 可见范围与发布授权

1. 管理面使用直接租户 USER、`DATA_SCOPE_ALL` 和具体权限。拒绝代租户、APP 及跨租户引用。用户绑定或发布规则、告警策略时还须具有 `notify:route:use`、来源读权限和操作权限。平台安全告警额外要求 `alarm:security:read`。
2. 渠道、联系人、模板和路由分别有可编辑草稿、只读修订及停用开关。外部目标、外发模板、含外发分支的路由及公告需两人操作。提交者、最后内容编辑者都不能审批同一修订。绑定凭据换主体、端点变更、测试不通过或审批后内容摘要不同，审批失效。内置站内信允许单人发布。
3. 每份长期业务授权冻结 `tenant_id,authorizer_id,principal_type,purpose,required_permissions,scope_snapshot,tenant_epoch,principal_epoch,grant_epoch`，关联所属修订，同时记录 `uv,pv,org_tree_version` 供追溯。普通检查 `BatchCheckGrants` 取 `purpose=PERMISSIONS`，逐项核对启用租户、主体、ALL、1～64 个必需权限码及三个代次。§6.1 的本人验证使用独立用途，不能授予业务权限。租户停用改变 `tenant_epoch`，主体停用、部门或范围变化及授权收缩改变 `principal_epoch`，共享角色或套餐收缩、部门树调整及无法排除收缩的变更改变 `grant_epoch`。任一代次不符、缺失或不可信即阻断。即使失权后重新获权，也须重新审批发布并生成新的通知意图，禁止更新旧记录的代次使它复活。原页面的 JWT、密钥或手机号不得进入授权快照。
4. 路由的 `GetRoute` 仅向 rule、alarm 提供用途、是否有效、变量契约、最长有效期和 `delivery_capable`。该标志要求所有发送分支具备可验证回证，任一仅能受理的分支都会使之为假。已绑定的旧版可继续处理，明确停用旧版立即阻断尚未获许可的发送。停用后恢复须发布新修订，旧任务不可复活。
5. 外部渠道只发送经审批的最小提醒。输入变量限业务事件类型、等级、发生时间、件数、非敏感业务编号。详情地址由固定控制台基址和资源类型白名单生成，登录后回原服务授权。禁止设备原始值、设备名、位置、联系人、原始报文、自由文本与签名下载地址进入消息。内部用户同样只收到最小提示。

### 5.3 变量、多语言与预览

- 只识别 `{{name}}`，名称匹配 `[a-z][a-z0-9_]{0,31}`。按 UTF-8 单遍扫描，`{{{{` 和 `}}}}` 分别产生字面量双左、双右花括号。孤立定界符、字段路径、函数、表达式、循环、条件、模板引用和无效 UTF-8 直接拒绝。替换结果永不二次求值，符合 [SEC-64](../standards/security.md)。
- 每个模板最多 8 种语言、16 个变量、64 个占位符，标题最多 256 字节、正文最多 8 KiB、所有语言及渠道定义序列化后共 64 KiB。声明中固定必填性、类型、长度、枚举、可选默认值和允许来源。缺必填值、未声明变量、重复键、类型错或越界均失败，错误精确到语言、槽位和字符位置，隐藏变量原文。
- 语言标签用规范化 BCP 47，依次取本人或联系人的首选完整标签、主语言、路由默认、模板默认。端点以路由默认起算。某一级缺该渠道的完整变体就整体回退。标题、正文、摘要、服务商模板 ID 和参数顺序一起选择。时间用接收人时区。文本和厂商参数按最终选定的变体语言翻译已批准的事件枚举。内置中英文词表覆盖触发、处置、恢复、开关与上下线，缺少对应译文时显示经审批的枚举代码。Webhook 的结构化事件类型仍为机器可读的原始代码。数值按确定的十进制格式输出，不读取进程 locale。
- 发布时校验变量最大展开尺寸和各语言必需参数。发送时再次按实际协议编码后的字节数检查。只支持纯文本，邮件主题禁止换行，JSON 使用结构化编码，不拼接原始 JSON，不接受群提醒标签、`@all` 或链接标记。短信、语音只允许已审核模板与显式参数位置。超过限制拒发，不静默截断。附录 B 给出示例。
- `PreviewTemplate` 只接受明确提供的样例，用注入时钟展示回退、缺值、渠道限制和摘要。没有真实身份展开、数据库业务写入、DNS、NATS、定时器、计费和发信。rule 试跑使用固定快照和虚拟回执，连连接测试也不得调用。

## 6. 关键流程

### 6.1 配置验证与连接测试

管理员输入的地址和密钥只写入加密的候选版本。API 层做静态语法与端点类别检查，动态网络检查全部交给隔离进程。

| 操作 | 触发实际外发的条件 | 结果 |
|---|---|---|
| `TestChannel` | 已有候选配置和 `notify:channel:test`。只访问平台批准的域名及端口，HTTPS 校验 DNS、实际连接和 TLS，SMTP 校验 TLS、问候和 EHLO，站内信检查本租户读写能力并回滚探测事务 | 同步最多 10 秒，返回各阶段通过与否、失败类别和测试时刻。只证明连接可用，不验证厂商模板、群成员或邮箱收件 |
| `SendChannelTest` | 已审批渠道、已验证的指定测试接收人或固定群端点、`notify:channel:sendTest` 和显式确认计费。只发平台固定的测试标记，一次一目标 | 立即返回可查询的 `Notification`，与正式投递使用相同限额、授权、审计与证据规则。没有领域回流 |
| `RequestContactVerification` | 独立审批人确认已提交的联系人候选、用途及已启用渠道。在批准事务中登记固定验证模板的挑战，禁止自填文本 | 地址持有人收到短期验证码。管理员经受控渠道取得并用 `VerifyContact` 核验，留同意依据编号。不能把连接成功当作同意 |

**本人邮箱与手机。** 普通值班员可通过 §9.3 的 `RequestMyAddressVerification` 主动申请一次固定挑战。服务端从直接登录的租户 USER 取得本人 ID，拒绝代租户、APP、指定他人及自填地址、渠道或正文。验证与发送各有一份独立依据。

- 仅 notify 内侧可用 `BatchCheckGrants(purpose=SELF_ADDRESS_VERIFY)`。`authorizer_id` 固定为本人，`required_permissions` 为空。只核实租户、本人身份与启用状态，初次取得三项代次，后续逐项比对原值。只接受 `scope=SELF`、无部门、无资源权限的结果。检查用途参与去重与结果匹配，禁止与 `PERMISSIONS` 互换。
- `ResolveNotificationRecipients` 仅传这个 `user_id` 的单个直接选择器、同一人的 `only_user_ids` 和 `EMAIL` 或 `PHONE` 之一。登记挑战时保存原主体、三项代次、IAM 用户修订 `user_revision=revision`、地址类别和指纹。发送前、`VerifyMyAddress` 核码前重新完成本人检查与解析。主体、修订、指纹或代次不符即作废，换址再换回也无效。
- 另绑定本租户已批准的验证渠道修订，按 `PERMISSIONS` 复核渠道授权、审批、额度及费用预算。任一依据缺失均不发。本人主动验证只允许固定邮件或短信挑战，无需先开启业务订阅。验证成功只登记持有证明，本人还须通过 `UpdateMyPreference` 明确订阅，不能自动解除拒收。

**外部联系人。** `SubmitContact` 额外指定 `verification_channel,channel_revision`，校验该渠道适用于候选地址及固定验证用途。冻结地址指纹、同意范围与期限、验证渠道修订和用途，返回候选摘要、脱敏概览及 `etag`。`RequestContactVerification` 本身就是审批入口。独立于提交者和最后编辑者的用户提交 `name,candidate_digest,etag,request_id`。先在事务外核对权限及三项代次，在同一租户事务锁定候选，核对状态、摘要、`etag`、身份分离、额度和渠道修订，写入批准人、批准时间、授权、挑战、固定验证任务及审计。任一失败全部回滚。返回挑战 ID、截止时间和新 `etag`，同一幂等键只返回原挑战。其他并发批准因版本冲突失败。

`VerifyContact` 按 `name,challenge_id,code,consent_ref,etag,request_id` 核对候选、目的指纹、未撤销的批准、挑战期限和同意依据。成功后同事务销毁验证码并启用该修订。修改地址时，在生成新草稿的事务中撤销原批准和证明、作废旧挑战及未发工作项。执行前再次核对候选版本，已在途的旧码即使到达也无法核验新地址。挑战过期或耗尽错误次数后回到待批状态，原批准失效。重试须由独立审批人使用最新 `etag` 再批准。

以上操作由 API 在本地创建。连接和样例标记 `PROBE`、`SEND_TEST`，本人和联系人挑战均为 `VERIFY`，按持有证明类型分别核验，不开放从 NOTIFY 输入这些用途。操作人、用途、审批修订和三项授权代次由本地记录绑定。执行前在本库和 IAM 核对授权，不请求 rule 或 alarm 签发许可，不生成 `DeliveryChanged`。

发起连接测试时，先提交 `probe` 工作项和审计，再短轮询结果，绝不持有数据库事务等待网络。10 秒未取得结果也返回已创建的测试记录及 `INCONCLUSIVE`，后台不得再次试发。`GetChannelTest` 可查实际结论。测试通过标记绑定配置摘要、凭据版本和出站策略版本，发布前有效 24 小时。测试不泄露 IP、TLS 证书内容、响应原文、SMTP banner 或耗时细分。验证邮件或短信使用 8 位随机数字，有效 10 分钟，同一地址每 10 分钟最多 1 次、每天最多 3 次、连续 5 次错误作废。仅存加密域隔离的 HMAC 校验值，明文只在短时加密发送材料中存在，用后销毁。修改地址或撤销同意立即失效。

### 6.2 从意图到结果

图中一次消费的数据库提交与一次渠道发送分隔开。`QUEUED` 表示已保存待核对请求，前台不得将它展示成渠道受理。

```mermaid
sequenceDiagram
  autonumber
  participant S as rule 或 alarm
  participant Q as NOTIFY
  participant N as notify-api
  participant P as 通知库
  participant I as iam 与值班组
  participant X as 独立出站进程
  participant D as DOMAIN
  S->>S: 事务保存 action、授权、摘要和请求 outbox
  S-)Q: 固定 mid 发布请求
  Q-->>S: PubAck
  Q->>N: notify-send 收到请求
  N->>P: 同事务登记 inbox、待核对请求与到期项
  alt 未提交
    N-->>Q: 暂时错误延迟重投
  else 已提交或同内容重复
    N-->>Q: ack
  end
  N->>S: 按来源、意图和 request_digest 验证
  alt 不匹配
    N->>P: 隔离并记录拒绝，不形成业务结果
  else 验证通过
    N->>I: 读授权、当班组、成员及必需联系方式
    N->>P: 冻结收件快照、配置修订与目标清单
    loop 每个到期目标
      N->>S: 复核来源许可
      N->>I: 复核当前授权与联系方式
      alt 站内信
        N->>P: 入箱、目标结果和聚合更新同事务
      else 外发
        X->>N: 领取已复核的发送机会
        N->>P: 扣额度并记录发送中
        N-->>X: 短时许可与限定材料
        X->>N: 上报受理结果或查询回证
        N->>P: 条件结算目标、聚合并写结果 outbox
      end
    end
  end
  N-)D: relay 发布结果快照
  D-)S: 按本地意图和更高修订推进
```

1. `notify-send` 在 `pkg/mq` 校验后核对租户、主题、生产者声明、消息大小、字段和因果边界。一个租户事务内 `inbox.MarkTx(ctx,tx,"notify-send",mid)`、写 `notification_intake` 和 `notify_work`，三者同成同败。重复 mid 核对已有摘要，无匹配或内容冲突记安全事件。网络 I/O 不进入这段事务。
2. `notify.*.request` 被两个生产者共用，`ce-source` 只能帮助路由。首次解析及每批实际发送前均用 `CheckNotificationAuthorization` 回源。来源按原意图核实授权三项代次及每个相关对象从意图形成至今的原成员段未间断，离开再加入不能恢复旧资格。按[接入设计](p3-integration.md)核对设备主库水位与连续目录，落后、断页、超前均需重查。alarm 对设备告警还须调用 `rule.CheckManagedObjects` 核对原对象，不以当前在组替代原段连续。汇总通知中任一项失效即拒绝整份请求，无法核实则暂停。来源与摘要匹配后才在 `notification_identity` 上占用业务唯一键。候选按 mid 暂存，不让伪造的另一 mid 抢占真正的 `notification_id`。伪造同一 mid 导致冲突时冻结该候选，隔离发布凭据后由受审计的修复命令用原服务持久意图核对并替换未验证候选，保留原 inbox 和安全流水。已发出的记录禁止覆盖。恢复材料、双签工单、权限、幂等和审计见[通知候选修复手册](../ops/notify-repair.md)。
3. 来源身份或意图不匹配只隔离和告警。已匹配但撤销授权、已过期、路由停用等形成确定的拒绝结论。RPC 暂不可用保留待办。首次验证成功前不得用外来请求的 `notification_id` 对外报告失败。若超过有效期仍不能验证，只保留隔离记录供原服务反查及处置。
4. 解析和重验均在事务外执行。带着最早到期的授权证明进入锁内，检查修订、代次和发送条件未变才提交。处理超过有效期则丢弃临时材料，重新验证。每个未发送的请求在 `expires_at` 到达时收尾，已获许可的请求仍可接收结果。
5. 结果事务更新目标、聚合修订和需要发布的完整快照。回执与消费重投不触发新的发送。发送方保留同一 `notification_id` 和 `action_id` 查询并核实缺口，不能仅因未看到 DOMAIN 回流就新建动作。

### 6.3 解析、去重与冻结

执行时先确定值班人，再合并其他接收人。首次快照的时间是解析开始时，值班组查询时间固定为来源意图的 `occurred_at`。角色、部门取首次实际解析时的当前成员。来源服务负责把升级、恢复、风暴成组等作为不同意图，它们可以落在不同班次。

| 来源 | 展开与归并 | 失败及后续复核 |
|---|---|---|
| 用户 | 直接用租户内 `user_id`。用户、角色、部门重复命中时保留全部匹配选择器，收件人只计一次 | 不可用、缺地址、无有效订阅单独计原因。只有仍满足原选择器之一的快照成员可继续 |
| 角色、部门 | 角色用稳定 ID，部门显式 `include_descendants`。只取启用 USER，去除 APP、已删除和停用用户。部门按 IAM 当前树展开 | 角色成员新增不补发，成员离开全部原选择器则抑制。扩容超过上限时暂停该组，不能从前 500 人任取 |
| 值班组 | 先调用 `alarm.ResolveOnCall`，保存每组的 `at,user_ids,schedule_revision`。临时换班优先于常规、兜底。组内多名值班员全部展开 | 无覆盖记 `NO_ON_CALL` 并反馈 alarm。再次核对同一时刻与原人员取交集，不能转发给下一班 |
| 外部地址 | 只接受本租户已确认、未过期且同意当前分类和渠道的 `contact_id + revision`，不接受请求中的任意地址 | 发送前再核验同意、状态、版本和目的地址摘要。地址变更、撤销或与已退订 IAM 地址重合均不得发送 |
| 固定端点 | 单个已审批机器人或 Webhook 作为单一收件目标，路由说明群成员由外部管理 | 不称群内每人送达，不按群人数计费。不允许通过 @ 提醒绕过订阅 |

单次 `iam.ResolveNotificationRecipients` 在同一读快照内合并最多 64 个选择器。值班组返回的用户 ID 以去重后的小批直接用户选择器补查，每批最多 64 人。角色或部门查询整体超过 500 名匹配用户时直接失败。跨批结果中同一用户版本不一致则重新解析。解析完整后再检查总目标上限，超限时整份请求 `FAILED/RECIPIENT_LIMIT`，不发送已展开部分。对账时用 `only_user_ids` 取交集，仍先核对原组规模。按分支申请最少字段，站内信不取电话邮箱。

本地一次读取候选对应的偏好、地址证明和拒收状态。普通权限检查每批至多 100 项，本人证明按 IAM 独立用途逐人核对。每个待办最多并发 8 次独立核对。若待冻结目标的回源许可剩余不足 500 毫秒，提交前重新核对原意图和归并依据。合并派发逐项核对来源，相同收件和审批依据只在本轮复核中复用。涉及值班组时逐条按原发生时刻复核，空班次也保留排班修订。锁定租户代次和预算行后重新检查时钟与许可，写入后提交前再次复核。超期或撤销使入箱、预算、目标和结果一起回滚。

每个分支记录 `selector_index` 到收件人的匹配依据及每个空选择器的原因。用户电话和邮箱首次接收业务通知前须完成 §6.1 的本人验证并明确订阅。初始只开站内信。开启订阅和每次业务外发前按当前用户修订与地址指纹核对证明，任一变化均须重新验证。手机号以 E.164 存在加密材料中，P3 短信和语音开通范围限定大陆 `+86` 移动号码。邮箱只允许单个无显示名的地址，域名规范化为小写 ASCII，本地部分保留原样。无效地址不猜测修正。

在同一请求内按 `渠道类别 + 目的指纹` 去重，手机、邮件、群端点用租户域分离 HMAC，站内信用 `user_id`。同一号码的两家短信供应商属于同一类别。重复命中同一配置合并依据，互相冲突的模板、账号或地址归属标为 `AMBIGUOUS_TARGET`，禁止自动择一。另设租户内目的地址拒收表，用户退订与外部联系人撤回同意均可阻断相同目的地址的发送。解除须重新验证地址所有权和同意。空组、空班次按每个未命中的必选分支记一个失败占位，`reason` 区分 `NO_RECIPIENT` 与 `NO_ON_CALL`。已有成员全部退订则为 `SUPPRESSED`。不会产生空集送达。

冻结时写入收件 ID、匹配依据、数据版本、语种、时区、内容版本、目的指纹、合并键和必要加密快照，外发重试不按当前角色重新扩群。收件人变化只能缩小范围。对地址、语言、同意或授权的改变不在原尝试中改写正文或目的地址。需改内容时新建经授权的业务意图。

### 6.4 偏好、免打扰与合并窗口

个人偏好以 `用户 × 分类 × 渠道类别` 记录，内置分类为 `ALARM`、`SECURITY`、`RULE`。分类由已批准来源确定，不能用变量覆盖。严格按以下顺序运算，每次实际发送之前再执行一次。

1. 先检查租户代次、来源授权、模板和渠道、地址证明与同意。任一失效终止该目标。安全告警不自动绕过撤权或用户拒收。
2. 个人总开关、分类、渠道和地址拒收只要有一项拒绝就抑制。值班人员同样适用。路由限制发送时段，用户的免打扰表可以再缩短该时段。机器人和 Webhook 用路由时段，外部联系人另有本人的接收时段。
3. 时区使用 IANA 名称，仅支持自然周按分钟配置。每人最多 14 段，区间左闭右开，跨午夜拆到次日，起止相等拒绝。直接将 UTC 候选时刻投影到本地周分钟判定。若当前分钟可发，使用当前瞬间。否则从下一个 UTC 整分钟开始逐分钟找所有约束都允许的首个时刻。最多前看至 `expires_at`，即不超过 1,440 个候选分钟。春季跳时不补不存在的分钟，秋季两次同名分钟都服从同一禁发规则。持有同一目标只可能放行一次。
4. 无可用时刻记 `SUPPRESSED/QUIET_UNTIL_EXPIRED`。有可用时刻则将 `due_at` 更新为该时刻，不消耗尝试和配额。免打扰变化由到期复核兜底。新一轮放行仍为同一人，不能重新轮值。
5. 合并默认关闭，可配 5～300 秒。先满足免打扰，再从首个可发送时刻对齐 UTC 固定区间 `[floor(t/W)×W, start+W)`。不同租户、来源、路由修订、分支、渠道与凭据主体、收件及授权依据、模板修订、语言、时区、业务类别、等级和事件类型分桶。归并范围由已审批路由修订与来源核实的规则或策略 ID 共同限定。单次动作的唯一业务键不参与分桶。普通触发、升级和恢复分桶，风暴汇总直接执行单次投递。摘要只允许件数、首末时间和固定详情列表入口。不把所有原值拼成长文本。
6. 锁定桶并追加唯一成员，达到 50 个或到末端时封口。封口后的同窗数据用递增桶序号。若等待至封口将到期，走即时单发。封口后先逐成员重验，剔除失效者并结算原因，再冻结成员集合、内容摘要和 `dispatch_id`。空桶没有物理发送。并发迟到者发现桶已封必须重算，禁止修改已授出的材料。
7. 冻结后每次重试仍核对全部成员。任一成员撤权或到期使原摘要不再合法，原摘要不再外发，其余成员记录 `GROUP_INVALIDATED`。显式补偿只允许单成员发送，已合并的失败项必须由来源按新意图重新审批，避免一方补偿带动其他业务。A1 风暴汇总关闭二次合并。

### 6.5 隔离发送与确认点

`notify-api` 通过本地工作表为每个到期项目申请短租。`notify-egress` 有空闲执行槽时才领取提示，一个执行槽同时仅处理一个任务。外部拨号与授权检查均不占用数据库连接。

```mermaid
sequenceDiagram
  autonumber
  participant X as notify-egress
  participant N as notify-api
  participant P as 通知库
  participant C as 指定收件系统
  X->>N: GetDispatchOffer
  N-->>X: 租户、工作 ID、代次和有效期
  X->>N: ArmDispatch，带随机证明摘要和 request_id
  N->>N: 按操作核对授权、期限、额度与策略
  N->>P: CAS 当前代次，冻结材料并标记 SENDING
  alt 未获许可
    N-->>X: 不外发
  else 同一执行者持有许可
    N-->>X: attempt_id 和 start_before
    X->>N: GetDispatchMaterial，出示一次性证明
    N-->>X: 单目标、单次用途和最少凭据
    X->>C: 一次受控拨号和协议操作
    alt 有确定响应
      C-->>X: 协议结果
      X->>N: ReportDispatch，同一结果可重报
      N->>P: 以 attempt_id 结算并生成后续回证待办
    else 发出后中断或进程失联
      N->>P: 若为发送且到期仍无证据则标 UNKNOWN
    end
  end
```

- `GetDispatchOffer` 是只读提示，同一项可被多个进程看到。`ArmDispatch` 用随执行槽生成的 256 位随机证明的摘要、`request_id`、工作代次绑定。通过 `UPDATE ... WHERE state='leased' AND generation=$g AND lease_until>$now` 只允许一个获胜者。事务按操作复核许可有效期、授权代次及配置状态，发送还核对偏好版本，锁内扣减限额、追加尝试、标记 `SENDING`。响应只含 `attempt_id` 及截止时间。重复相同请求只返回原标识。
- `GetDispatchMaterial` 要求持有证明、正确调用身份及未过期尝试。只交付当前操作允许的字段，校验状态与凭据代次后返回。同一进程的证明只交给一个执行槽，禁止持久化和跨进程复用。取材料与发送各执行一次，进程退出即丢弃证明。`start_before` 为操作截止、所需各项许可截止、工作租约和本批最早一次强复核开始后 1 秒的最早值。拨号及业务请求开始写出前均要检查。来源返回的 5 秒上限只约束授权租约，所有操作的实际派发许可均不得超过 1 秒。取材料失败时不复用旧连接或先前缓存的密钥。
- 发送结果和 `ReportDispatch` 的 UUIDv4 请求 ID 在执行槽内固定。报告失败只重试报告，至多 3 次。终结前丢失报告时，扫描器在 30 秒发送租约到期后将该尝试标未知，已持有同一次尝试证明的迟到报告仅在原观察期内补证。QUERY 失联只使本次核验无结论，保留原 SEND 状态与原观察截止。失去 `leased` 但从未 `SENDING` 的工作可以换代重新领取。
- 本模型信任隔离的适配器按一次许可执行一次。已泄露的服务商长期凭据无法靠 CAS 撤回。使用按渠道最小权限、固定源地址、独立密钥、计费上限和异常报告告警，尽量使用供应商支持的临时凭据。测试和状态查询使用不同的操作枚举、参数白名单和额度，不可变成任意外发。
- 必须持久化 `SENDING` 才能得到出站材料。崩溃窗口包含已标记但还未真正写出数据的情况。没有可信的未发送证据就按结果未知处理，承认这会牺牲少量自动恢复机会。

操作由本地工作项固定，出口不能改变。每次许可均强复核 IAM 和出口策略，附加判据如下。

| 操作 | 授权与材料 | 操作截止 |
|---|---|---|
| SEND | 业务通知按 §6.2 回源，逐项复核配置授权、目标和偏好。`SEND_TEST`、`VERIFY` 改核 §6.1 的本地授权及用途 | 业务通知取 `expires_at`，本地样例取登记后 10 分钟，验证取挑战截止 |
| PROBE | 复核操作者、候选摘要和策略。只能握手，不能提交业务正文 | 连接测试登记后 10 秒 |
| QUERY | 按原物理 SEND 绑定的渠道只读授权、同一账号、固定查询接口及精确流水复核。只返回查询所需材料，不重取收件人、不调用来源签发发送许可，不得携带正文、改账号或转为 SEND | 取原物理 SEND 的 `observe_until`，与其 `expires_at` 无关，查询、回报和结算均须在此之前完成 |

### 6.6 每个渠道能证明什么

`ACCEPTED` 必须看协议的业务结果。HTTP 返回码、SDK 未报错、收到一个请求 ID、记录队列已清空都不够。`DELIVERED` 的边界随渠道变化，API 同时给出 `evidence_kind`。P3 不把任何外发状态解释为已读或已处理告警。

| 渠道 | 固定协议与受理依据 | 送达依据与否定条件 |
|---|---|---|
| 站内信 `INBOX` | 在 `iot_notify` 中提交本人可见行、唯一键和目标结果 | 直接为 `DELIVERED/INBOX_COMMIT`，`read_at` 单独记录。push 未订阅、断线均不改变结果 |
| 邮件 `SMTP` | 固定中继，465 隐式 TLS。一次一名 RCPT，`Message-ID` 固定为本次物理发送标识，DATA 结束后明确收到 250 才记受理。[SMTP RFC 5321 §4.2.5](https://datatracker.ietf.org/doc/html/rfc5321#section-4.2.5) | P3 无独立邮箱回证，保持 `ACCEPTED/RELAY_ACCEPTED`。最终确认前连接中断为未知。投产验收独立读取目标邮箱，包括检查垃圾箱和重复邮件 |
| 阿里云短信 `ALI_SMS` | 固定 `dysmsapi.aliyuncs.com`，已审核签名和模板，单号码 [SendSms](https://help.aliyun.com/zh/sms/developer-reference/api-dysmsapi-2017-05-25-sendsms)，`Code=OK` 且 `BizId` 非空。`OutId` 为本尝试的短关联码 | 同账号携 `BizId`、发送日和号码调用 [QuerySendDetails](https://help.aliyun.com/zh/sms/developer-reference/api-dysmsapi-2017-05-25-querysenddetails)。`PhoneNum`、`OutId`、`TemplateCode` 一致且 `SendStatus=3`、`ErrCode=DELIVERED` 为 `SMS_REPORT`。1 等待，2 失败。禁止仅按号码和最近一条判断 |
| 腾讯云短信 `TENCENT_SMS` | 固定 `sms.tencentcloudapi.com`，API 2021-01-11。单号码 [SendSms](https://cloud.tencent.com/document/api/382/55981) 的 `SendStatusSet` 恰一条，号码一致、`Code=Ok` 且 `SerialNo` 非空 | [PullSmsSendStatusByPhoneNumber](https://cloud.tencent.com/document/api/382/55976) 用原应用、同号码和有界时间窗，`Offset=0`、`Limit=100`。按 [SerialNo 与 ReportStatus](https://cloud.tencent.com/document/api/382/52068) 精确匹配，`SUCCESS` 为 `SMS_REPORT`，`FAIL` 为失败。无数据继续等待。满页二分时间窗，单秒仍截断则未知 |
| 阿里云语音 `ALI_VOICE` | 固定 `dyvmsapi.aliyuncs.com`。用 [SingleCallByTts](https://help.aliyun.com/zh/vms/developer-reference/api-dyvmsapi-2017-05-25-singlecallbytts) 和已审核通知模板，播放 1 次。`Code=OK` 且 `CallId` 非空 | 同账号按 `CallId`、语音通知 `ProdId`、发起日期的 `QueryDate` 查[通话明细](https://help.aliyun.com/zh/vms/developer-reference/api-dyvmsapi-2017-05-25-querycalldetailbycallid)。核对被叫与时间，`duration>0` 且 `state=200000` 为 `VOICE_PLAYED`。按[运营商状态](https://help.aliyun.com/zh/vms/developer-reference/operators-receipt-error-code)，200001 提前挂机、200003 未接听均记失败。播放完成不证明由本人接听 |
| 钉钉机器人 `DINGTALK` | 固定 `oapi.dingtalk.com/robot/send`，`msgtype=text`。按[加签设置](https://open.dingtalk.com/document/dingstart/customize-robot-security-settings.md)用毫秒时间戳和密钥签名。[群消息接口](https://open.dingtalk.com/document/development/custom-robots-send-group-messages.md)的 `errcode` 显式为数字 0 或字符串 `"0"` 才受理 | `BOT_ACCEPTED`，验收由测试群独立观察账号核对。关键词、签名失败、限流有独立分类，缺少 `errcode` 不按默认零处理 |
| 飞书机器人 `FEISHU` | 固定 `open.feishu.cn/open-apis/bot/v2/hook/` 加绑定令牌。按[自定义机器人指南](https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot)配置秒级时间戳、签名及 `msg_type=text`，业务字段 `code=0` | `BOT_ACCEPTED`。不依赖旧字段 `StatusCode`，不推断已读。验收采集独立群记录 |
| 企业微信机器人 `WECOM` | 固定 `qyapi.weixin.qq.com/cgi-bin/webhook/send`，仅绑定的 key，`msgtype=text`。依[消息推送配置](https://developer.work.weixin.qq.com/document/path/91770)限制文本 2,048 字节，要求显式数字 `errcode=0` | `BOT_ACCEPTED`。禁止在文本中透传群提醒或额外成员数组。验收由受控群成员核对 |
| HTTPS Webhook `WEBHOOK` | 只发固定 POST。普通模式 2xx 记 `HTTP_ACCEPTED`，202 也只表示接收排队。签收模式要求第 6.7 节协议 | 仅核验通过的 `WEBHOOK_COMMITTED` 可报送达。成功码但签收不匹配保持受理且标证据异常。连接断开、超时或不能确认已写入时为未知 |

邮件 MIME 由固定代码生成，纯文本、单个发件地址、单个收件地址，禁止附件、Bcc、任意头、SMTP 明文降级和自动发现 MX。认证前强制校验 TLS 链、域名与服务端能力。若采用总体设计列出的 [go-mail](https://pkg.go.dev/github.com/wneessen/go-mail)，只复用消息编码或显式注入受控连接。SMTP 连接必须从 `pkg/egress.Dialer` 取得，再由受控 TLS 封装握手。云 API 使用官方签名与固定版本的编码，禁止 SDK 自动重试、探测本机凭据、跳转端点和代理回退。能验证 SDK 全部请求均通过 `egress.Client` 才可启用其网络层。

### 6.7 Webhook 投递与回证

请求头包含 `Content-Type: application/json`、`X-Iot-Message-Id: <dispatch_id>` 和 `X-Iot-Signature`。签名沿用 [egress.Sign](../../pkg/egress/sign.go) 的 `t=<Unix 秒>,v1=<hex>`，计算对象为十进制时间戳、点号和**实际请求体字节**。签名不单独绑定头中的 ID，因此正文必须也有 `messageId`，接收方验签后须比较二者。每次网络重试都重签，同一次逻辑发送使用已冻结的正文和 ID。

签收模式请求及应答的必需字段如下，示例字段值用占位文本表示。

```json
{
  "version": 1,
  "messageId": "<dispatch UUIDv7>",
  "category": "ALARM",
  "event": "RAISE",
  "severity": 2,
  "count": 3,
  "occurredAt": "2026-12-27T02:05:00Z",
  "text": "有 3 条冷柜告警，请登录查看",
  "expiresAt": "2026-12-27T03:05:00Z"
}
```

```json
{
  "version": 1,
  "messageId": "<same dispatch UUIDv7>",
  "requestSha256": "<hex of original body>",
  "state": "COMMITTED",
  "receiptId": "<receiver identifier>",
  "committedAt": "2026-12-27T02:05:03Z"
}
```

1. 接收端核对 `egress.VerifySignature`、时间偏差 ≤ 5 分钟、消息到期时间和内容。以签约端点和 `messageId` 建唯一键，接收记录与业务入队同事务提交。相同 ID 和摘要重放返回已有 `receiptId` 并重新签名，ID 相同而摘要不同返回冲突。去重记录至少保留 30 天。
2. 必须在持久提交之后才以 HTTP 200 返回签收正文，并用**独立响应密钥**对响应原始字节按相同算法生成 `X-Iot-Receipt-Signature`。发送方校验时间、签名、消息 ID、请求摘要、`COMMITTED`、非空回证编号和合理提交时间。拒绝重复 JSON 键、重复签名头、非规范字段及跨端点回证。TLS 和消息签名能证明签约接收方做出了声明，无法证明该方数据库之外的业务效果。
3. 签收型端点须同步提供固定的只读查证路径，和投递路径同主机、同端口、相同 TLS 策略。签名 POST 查询体只含版本、`messageId` 与原请求摘要，查到则返回上述签收。明确未查到只用于继续等待，不能反推第一次投递没有执行。缺少查证能力时只能发布普通模式。严禁跟随响应中的下一跳 URL。
4. Webhook 的明文响应最多 16 KiB，厂商只读查询最多 64 KiB。只处理已声明媒体类型且受限的响应。缺少必填字段、超限、解析失败或内容冲突不按成功处理，协议不符的 2xx 不触发盲重试。

### 6.8 查证、重试和限额

**查证与重试使用不同工作项。** 每次按待核验的原物理发送尝试、账号身份和稳定流水查证。`OutId`、邮件 `Message-ID`、`SessionContext` 仅供关联，不能据此假设服务商提供幂等。短信的查证时间按发送后 30 秒、2 分钟、10 分钟、1 小时、6 小时、24 小时，语音从 5 分钟开始，再用 10 分钟以后的档位。Webhook 签收可先在 5 秒查一次，再沿用短信档位。24 小时内的相邻查询加 0～10% 随机延迟，裁剪至 24 小时边界。日期查询按服务商约定的时区编码，跨午夜同时探测相邻候选发送日，仍须精确匹配唯一流水。无流水且无法安全查询的未知结果禁止按近似时间和号码认领。

回证身份来自受控 HTTPS 连接与固定厂商 API，不能由北向用户填入。出站进程严格解析原始响应，回传匹配字段、响应状态与去敏摘要。API 再核对原租户、渠道修订、账号主体、提供商流水、目的指纹、操作和尝试。Webhook 签收由 API 以独立密钥二次核验。接收端自签声明与厂商查询响应分开标注证据类型。相同证据重复忽略，较低阶段或旧尝试不能反向覆盖成功，终局证据冲突转争议并告警，保留所有证据，人工只能标注核查结论。已送达项保留成功结论和原时刻，尝试的证据类型与业务投递原因显示 `DISPUTED`，聚合修订同步提升，禁止自动或人工补发。无供应商回调 HTTP 路由。

| 情况 | 目标处理 | 是否重新发送 |
|---|---|---|
| 权限、路由停用、退订、时段内无法完成 | `SUPPRESSED`，置具体原因 | 否 |
| 无收件人、无当班人、无地址、模板参数错误 | `FAILED`，告知来源修复选择器或模板 | 否 |
| SEND 未能获得许可、IAM 超时、服务商限额待释放 | 本地工作延后，依赖错误退避 1～60 秒，到发送期限后失败 | 不占用发送次数 |
| 明确未连上、服务商明确拒绝受理且可重试、SMTP 明确 4xx | 自动退避 5、30、120 秒，带 0～20% 抖动，同时满足受信 `Retry-After`。到期前不足一次执行预算则放弃 | 含首次最多 4 次 |
| 已发送却失联、5xx 无未受理证明、内容无法识别、发送许可后进程退出 | `UNKNOWN`，可查则转核对队列 | 否 |
| 厂商明确受理，后续未回证或报送达失败 | 保留 `accepted_at`。有能力却缺证据达 24 小时置 `UNKNOWN/RECEIPT_TIMEOUT`。明确否定置 `FAILED`。无回证能力保持 `ACCEPTED` | 否 |
| 来源显式补偿 | 仅原许可范围内、已完成自动重试、`retryable=true`、有确定未受理依据的单成员失败目标 | 每次仅增加一次，至多 2 次。总次数最多 6 次，仍受原过期时间限制 |

`expires_at` 默认 `occurred_at + 1 小时`，可设 1 分钟至 24 小时，取来源与路由上限中较早者。超过这个时刻不能新增物理发送。已发尝试按独立的观察期处理。

1. 以物理 SEND 的实际写出开始时间 `started_at` 为起点，`observe_until = started_at + 72 小时`。进程失联且不能排除已发时，先按 `armed_at` 保守裁剪，期限内可信报告补齐真实起点后按真实时间核对。确认从未写出的尝试没有观察期。QUERY、重投回执、迟到报告的到达时间都不重置起点。
2. 为可查证的 SEND 持久绑定渠道修订、授权记录、提供商主体、精确查询键与观察截止。每批 QUERY 以这份只读授权强核 §5.2 三项代次、渠道许可和原账号的查询资格。租户或原授权已失效、凭据撤销则停止外部查证，仅对账本地证据。IAM 或解密暂不可用时暂停，授权未过期方可恢复。任何情况均不得重发原通知。
3. 原发送满 24 小时仍缺应有回证时先转未知。可核验但仍未结项的流水在原发送后第 48 小时和第 71 小时再查，最后一档不加抖动，预留 1 小时给调度、许可复核、RPC 及结果提交。到期前剩余时间不足一次完整操作则放弃该档。第 72 小时关闭查证、清除该次最小查询材料和未销毁的敏感暂存，保留核验摘要。超期只接收无敏感信息的审计线索，不得再次拨号或改写已封账证据。

限额以 PostgreSQL 的租户、渠道、账号、目标和日期分层计量，按固定顺序锁行。发送令牌、预算和并发槽与 `SENDING` 在同一事务提交，终结或回收过期租约后释放并发槽。未知结果不返还预算。按尝试次数和最坏计费单位预扣，不能用受理次数估算账单。收件限额跨同类供应商共用，拒收检查先于预算。默认申请租户专用账号。共用提供商主账号时，平台在开通时按租户预分配独立凭据和配额，额度总和不得超过合同上限。默认值见第 11 节。

### 6.9 站内信、未读与公告

站内信入箱以 `tenant_id,user_id,dispatch_id` 为业务唯一键。插入 `inbox_message`、标记目标送达、更新聚合、写领域 outbox 在同一租户事务完成。提交后才向 `rt.{tenant}.inbox` 发提示。`revision` 只增，读后仍可删，重复操作幂等。删除后正文不可见并清空密文，墓碑保留至去重期结束，不能让旧投递恢复到未读状态。未读数只计当前用户未删除的保留期内未读行，用月分区部分索引查询，不维护每个用户一条高频计数行。

公告是租户内共享内容，支持全租户和指定用户、角色、部门。全租户只存一份，即使发布后新加入的活跃用户也能看见仍在展示期的公告。定向公告发布时固定最多 500 名用户，阅读时与当前可见成员取交集。全租户展示和个人阅读记录无需遍历 IAM。执行 `PublishAnnouncement` 时批准正文、语言和 UTC 展示区间，默认即时展示，最长展示 90 天。定时发布在指定时刻重新核验审批与人群，失败不公开。撤回或到期立即从可读集合排除，阅读时直接检查时间条件，不依赖后台扫表及时性。个人读标记只追加一次，已读人数按唯一用户计。

站内信按本人视图读取。公告的管理查询和本人视图分开，读者不可见收件名单或其他用户的阅读情况。公告通过本人公告列表和登录刷新展示，P3 不将全租户内容广播成个人站内信，公告阅读也不改变任一告警的确认状态。

## 7. 状态机

### 7.1 配置修订

渠道、模板和路由共用修订状态机。编辑已发布内容时另建草稿，不改变已引用版本。有效性还要求所有依赖版本均未停用。

```mermaid
stateDiagram-v2
  [*] --> Draft
  Draft --> Review: 校验并冻结摘要
  Review --> Draft: 驳回或摘要变化
  Review --> Published: 审批通过且依赖有效
  Published --> Disabled: 停发或失权
  Disabled --> Retired: 无未结任务并过留存期
  Draft --> Retired: 放弃草稿
  Retired --> [*]
```

外部联系人额外具备地址持有证明和同意有效期。入口只能向待验证的本人地址发送固定挑战。

```mermaid
stateDiagram-v2
  [*] --> Draft
  Draft --> Proposed: SubmitContact 冻结候选
  Proposed --> Draft: 驳回
  Proposed --> Verifying: RequestContactVerification 批准并登记挑战
  Verifying --> Revoked: 地址变化或撤销
  Verifying --> Verified: VerifyContact 成功且同意有效
  Verifying --> Proposed: 过期或失败次数耗尽
  Verified --> Revoked: 到期、退订、地址变更
  Revoked --> [*]
```

### 7.2 请求核验与后台工作

未经回源认证的消息只停留在接管阶段。无法确认原始意图时不写合法业务键。

```mermaid
stateDiagram-v2
  [*] --> Staged
  Staged --> Checking: 后台领取
  Checking --> Staged: 暂不可验且未过期
  Checking --> Bound: 原始摘要一致
  Checking --> Isolated: 不匹配或无法验证到期
  Isolated --> Staged: 经审计恢复原始候选
  Bound --> [*]: 关联唯一通知
```

同一个工作项可以等待多次。发送、连接探测和查询都需要取得对应操作的执行许可，其他工作只用本地租户事务提交状态。

```mermaid
stateDiagram-v2
  [*] --> Due
  Due --> Leased: 条件领取并增加代次
  Leased --> Due: 未获许可、失去租约或延后
  Leased --> Done: 本地结算
  Leased --> Armed: 已创建物理尝试
  Armed --> Done: 报告或记录结果未知
  Due --> Done: 超期或被取消
  Done --> [*]
```

### 7.3 合并、发送与目标

单发等价于已封口的单成员桶。物理发送冻结后不能追加成员或更换内容。

```mermaid
stateDiagram-v2
  [*] --> Open
  Open --> Sealed: 到期、达到上限或单发
  Sealed --> Cancelled: 复验后为空
  Sealed --> Frozen: 生成不可变材料
  Frozen --> Sending: 发送许可提交
  Sending --> Frozen: 确定未受理且可重试
  Sending --> Settled: 有结论或证据不足
  Frozen --> Cancelled: 不再满足发送条件
  Settled --> Frozen: 单成员明确未受理且补偿获准
  Cancelled --> [*]
```

尝试在每次获许可时新建，状态变更只适用于同一尝试。只读查证不能产生发送尝试。

```mermaid
stateDiagram-v2
  [*] --> Sending
  Sending --> Rejected: 明确未受理
  Sending --> Accepted: 渠道明确受理
  Sending --> Unknown: 故障或失联
  Accepted --> Delivered: 核验送达
  Accepted --> Failed: 核验送达失败
  Accepted --> Unknown: 应有回证而超时
  Unknown --> Accepted: 迟到受理报告
  Unknown --> Delivered: 对账得到送达证据
  Unknown --> Failed: 对账得到失败证据
  Rejected --> [*]
  Failed --> [*]
  Delivered --> [*]
```

每个目标独立收敛。等待额度、合并、免打扰和安全重试共用 `PENDING`，另存 `wait_reason,due_at`。`FAILED` 由 `accepted_at`、`retryable` 和 `failure_stage` 区分失败是否发生在受理前。

```mermaid
stateDiagram-v2
  [*] --> Pending
  Pending --> Suppressed: 退订或撤销
  Pending --> Delivered: 已入箱
  Pending --> Failed: 解析失败或已过期
  Pending --> Sending: 获得发送许可
  Sending --> Pending: 确定未受理且可重试
  Sending --> Accepted: 厂商确认受理
  Sending --> Failed: 确定未受理且已停止重试
  Sending --> Unknown: 可能已写出
  Accepted --> Delivered: 签收或终端回证
  Accepted --> Failed: 否定回证
  Accepted --> Unknown: 回证超时
  Unknown --> Accepted: 迟到受理
  Unknown --> Delivered: 迟到送达
  Unknown --> Failed: 迟到失败
  Failed --> Pending: 允许显式补偿
```

### 7.4 通知聚合

每次目标状态变化在事务中更新所属请求计数及 `revision`，接口给完整向量。所有逻辑目标和空分支占位恰归入 `pending,accepted,delivered,failed,suppressed,unknown` 中的一项。发送中计入 pending，`retryable` 是 failed 的子集。`ever_accepted` 另外累计有 `accepted_at` 的唯一目标数。通过校验前的消息没有业务聚合。

结果另有两个顶层字段，在逐目标状态、查证资格或观察上界变化时与结果修订一并提交。

- `receipt_pending` 为 uint32，统计仍待核验的逻辑目标。包括等待回证的 `ACCEPTED` 和仍有查证路径的 `UNKNOWN`，同一目标只计一次。它不参与分类求和，`counts` 中不再重复定义。缺少回证能力且仅证明受理的目标不计入。取得终局证据、确定无法再核验或到观察截止时清除此项待核验标记，缺证据保持未知。
- `reconcile_until` 为 Timestamp，取所有已实际发送尝试的最晚 `observe_until`，即最后一次物理发送开始后 72 小时。没有外发时缺失，可能已发却失去报告的情况按 §6.8 暂估。另一目标的未决重试或确定未受理项的合法补偿如产生新发送，可随更高修订推进上界。每个旧尝试仍按自己的截止删除材料。

```mermaid
stateDiagram-v2
  [*] --> Queued
  Queued --> Processing: 开始解析
  Queued --> Reduced: 过期或授权拒绝
  Processing --> Reduced: 全部目标无待发送项
  Reduced --> Processing: 仅确定未受理项获得补偿
  Reduced --> Reduced: 回证到达或观察期结束
  Reduced --> [*]: 对账和补偿窗口都已关闭
```

`Reduced` 是下表的计算步骤，API 不返回该名称。

| 按表中先后顺序判定 | 返回状态 | 解释 |
|---|---|---|
| 已核实尚未解析、正在解析或仍有待发送项 | `QUEUED` / `PROCESSING` | 不触发等待受理或送达的成功分支 |
| 请求级拒绝且无目标 | `FAILED` 或 `SUPPRESSED` | 明确结构错误、无可解析收件人或超上限为失败，停用或撤权为抑制，保留原因 |
| 全部目标已送达且总数大于 0 | `DELIVERED` | 保留每一份送达凭据 |
| 仅包含受理与送达且有受理项 | `ACCEPTED` | 等受理可完成，等送达尚未满足。无回证能力的渠道不会自动升级为送达 |
| 单一失败、单一抑制或单一未知 | `FAILED` / `SUPPRESSED` / `UNKNOWN` | 只有明确未受理的可重试失败项允许补偿 |
| 其余混合结论 | `PARTIAL` | 逐项看计数。含未知的项保持未知，不能把整份请求重新发送 |

首次形成上述结论、补偿结算、聚合状态改变、待回证数变化、观察上界推进或未知项得到证据时发布完整快照。每批结果事务最多发布每个请求一条，单个处理中目标进度只供查询。成功条件已经满足的规则等待不因后来的否定回证撤销，告警、规则保留修订历史并显示当前实际结果。

### 7.5 个人阅读与公告

站内信的 `READ` 是接收人主动操作，推送成功不会改变它。

```mermaid
stateDiagram-v2
  [*] --> Unread: 入箱提交
  Unread --> Read: 本人标读
  Unread --> Deleted: 本人删除
  Read --> Deleted: 本人删除
  Read --> Expired: 超过保留期
  Unread --> Expired: 超过保留期
  Deleted --> [*]: 去重与留存期结束
  Expired --> [*]
```

公告展示资格同时受发布状态和当前时间约束。阅读时另建个人标记，不能推进整份公告的状态。

```mermaid
stateDiagram-v2
  [*] --> Draft
  Draft --> Scheduled: 双人批准并固定展示区间
  Scheduled --> Visible: 到期且复验通过
  Scheduled --> Withdrawn: 撤回或失权
  Scheduled --> Expired: 超过截止时间
  Visible --> Withdrawn: 主动撤回
  Visible --> Expired: 展示期结束
  Expired --> [*]
  Withdrawn --> [*]
```

## 8. 数据模型

### 8.1 存储与约束

本服务拥有 `iot_notify`。业务表均带 `id uuid`、`tenant_id uuid`、`created_at,updated_at timestamptz`、`created_by,updated_by text`。ID 取 `pkg/idgen` UUIDv7，时间用 `pkg/clock` 写入 UTC，操作人来自认证主体或 `system:notify`。可更新对象带从 1 递增的 `revision bigint`。枚举落库为小写文本加 CHECK，计数用 bigint，所有字段和表均有中文 COMMENT。下文列出业务增量，唯一键与查询索引默认带租户前缀，除特别说明外不允许 NULL。逻辑关联均建反向索引，没有物理外键。

配置图中的 `notify_resource` 为共用资源头，类型与修订唯一对应。角色、值班组等仅存外部 ID，不建立跨库关系。

```mermaid
erDiagram
  notify_resource ||..o{ notify_revision : "resource_id"
  notify_revision ||..o{ notify_binding : "route_revision_id"
  notify_revision ||..o{ notify_grant : "owner_id"
  notify_revision ||..o{ channel_secret : "channel_revision_id"
  notify_revision |o..o{ notify_verification : "contact_revision_id"
  notify_resource {
    uuid id PK "资源 ID"
    uuid tenant_id "租户"
    text kind "资源类别"
    bigint revision "乐观锁"
  }
  notify_revision {
    uuid id PK "修订 ID"
    uuid resource_id "逻辑关联 notify_resource.id"
    bigint version "业务版本"
    bytea digest "内容摘要"
    text state "修订状态"
  }
  notify_binding {
    uuid id PK "绑定 ID"
    uuid route_revision_id "逻辑关联 notify_revision.id"
    uuid channel_revision_id "冻结渠道修订"
    uuid template_revision_id "冻结模板修订"
    bigint ordinal "分支序号"
  }
  notify_grant {
    uuid id PK "授权记录"
    uuid owner_id "逻辑关联修订或公告"
    uuid authorizer_id "授权人"
    bigint tenant_epoch "租户代次"
    bigint principal_epoch "主体代次"
    bigint grant_epoch "租户共享授权代次"
  }
  channel_secret {
    uuid id PK "密钥版本 ID"
    uuid channel_revision_id "逻辑关联 notify_revision.id"
    bytea credential_cipher "加密凭据"
    int4 key_version "数据密钥版本"
  }
  notify_verification {
    uuid id PK "持有证明"
    uuid contact_revision_id "外部联系人修订"
    uuid user_id "本人验证的原始 USER"
    bigint user_revision "本人 IAM 用户修订"
    uuid channel_revision_id "验证渠道修订"
    bytea address_hmac "目的指纹"
    timestamptz expires_at "有效期"
  }
```

| 非分区表 | 主要字段和限制 | 唯一键、索引与设计规模 |
|---|---|---|
| `notify_resource` | `kind` 取 channel、contact、template、route。`display_name,latest_version,is_disabled,deleted_at`，未删时删除时间为空 | `kind,display_name` 未删唯一。初始租户上限按 64 渠道、1,000 联系人、500 模板、200 路由配置 |
| `notify_revision` | `resource_id,version,state,digest,definition_cipher,key_version,last_editor_id,submitted_by,approved_by,approved_at,approval_revoked_at,disabled_at`。未发生的审批、撤销、停用信息为空。定义密文含有界 schema、地址或正文，不用于搜索 | `resource_id,version` 唯一，部分唯一限制同一资源只有一份草稿。每资源最多 20 个同时可用修订，旧修订无引用后保留 90 天 |
| `notify_binding` | `route_revision_id,ordinal,channel_revision_id,template_revision_id,selector_definition,merge_seconds,category`。选择器 ID 列表受 §5 限制，反查用 `notify_selector` | `route_revision_id,ordinal` 唯一，按渠道和模板修订分别建索引 |
| `notify_selector` | `binding_id,position,kind,target_id,contact_version,include_descendants`。固定端点的目标即渠道，非联系人没有联系人版本 | `binding_id,position` 唯一，`kind,target_id` 反查有效绑定 |
| `notify_grant` | 资源修订、授权人、角色用途、§5.2 的完整许可快照（IAM 检查用途另存为 `check_purpose`）及 `tenant_epoch,principal_epoch,grant_epoch`。`owner_kind,owner_id` 支持公告及渠道修订。物理发送的 `query_grant_id` 指向原渠道修订的只读查证授权，批准渠道时单独固定用途 | `owner_kind,owner_id,authorizer_id,purpose` 唯一。按人员与代次反查受影响修订 |
| `channel_secret` | `channel_revision_id,credential_version,account_hmac,credential_cipher,key_version,valid_from,retired_at`。凭据按账号隔离，尚未轮换的退役时间为空 | `channel_revision_id,credential_version` 唯一，部分唯一限制一个当前发送版本 |
| `notify_preference` | 每用户一行，语言、时区、周表和分类渠道矩阵，地址授权仅存证明 ID 和指纹 | `user_id` 唯一，首读返回默认值，首次写入条件创建 |
| `notify_verification` | `channel_revision_id,address_hmac,check_purpose,challenge_hmac,expires_at,failed_count,verified_at,invalidated_at`。本人冻结 `user_id,user_revision,tenant_epoch,principal_epoch,grant_epoch,address_kind`，与联系人 `contact_revision_id,candidate_digest,consent_ref` 分支互斥。成功即清挑战值 | 对主体与目的类别仅允许一个待验证挑战，索引 `expires_at`。过期挑战 24 小时内清理 |
| `notify_denial` | `channel_kind,address_hmac,reason,revoked_at`，仍拒收时解除时间为空 | 活跃拒收按类别与目的指纹唯一，用户偏好改变与拒收表同事务 |
| `channel_test` | `channel_revision_id,actor_id,config_digest,credential_version,policy_version,result,completed_at`，未完成时间为空 | `channel_revision_id,created_at,id`，保留 30 天。无响应原文 |
| `announcement`、`announcement_target`、`announcement_read` | 加密语言变体、状态、展示区间、受众类型与不可修改的发布版本。目标表和阅读表分别存 `announcement_id,user_id`，阅读表另存 `read_at` | 公告按 `state,start_at,id`，每租户最多 100 个同时可见。两份关联表按 `announcement_id,user_id` 唯一，另建本人反查。结束后保留 90 天 |

### 8.2 投递、回证与月分区

一次 `delivery` 只属于一个物理发送，多个逻辑目标可以通过 `dispatch_id` 找到同一物理尝试。未开始的目标尚未绑定发送。图中省略公共列和所有复合查找键的时间列。

```mermaid
erDiagram
  notification_identity ||..|| notification : "notification_id"
  notification ||..o{ notification_delivery : "notification_id"
  notify_dispatch o|..o{ notification_delivery : "dispatch_id"
  notify_dispatch ||..o{ notify_attempt : "dispatch_id"
  notify_attempt ||..o{ notify_receipt : "attempt_id"
  notify_dispatch ||..o| inbox_message : "dispatch_id"
  announcement ||..o{ announcement_target : "announcement_id"
  announcement ||..o{ announcement_read : "announcement_id"
  notification_identity {
    uuid id PK "跨月唯一定位行"
    uuid notification_id "来源业务 ID"
    uuid action_id "原始动作"
    timestamptz notification_at "精确分区时间"
  }
  notification {
    uuid id PK "逻辑通知"
    timestamptz created_at PK "UTC 分区键"
    bigint revision "结果修订"
    text state "聚合状态"
  }
  notification_delivery {
    uuid id PK "逻辑目标"
    timestamptz created_at PK "UTC 分区键"
    uuid notification_id "逻辑关联 notification.id"
    uuid dispatch_id "逻辑关联 notify_dispatch.id"
    text state "独立投递结论"
  }
  notify_dispatch {
    uuid id PK "物理发送"
    bytea body_hmac "投递内容指纹"
    bigint attempt_count "发送尝试次数"
  }
  notify_attempt {
    uuid id PK "物理尝试"
    timestamptz created_at PK "UTC 分区键"
    uuid dispatch_id "逻辑关联 notify_dispatch.id"
    uuid credential_id "发送使用的密钥版本"
  }
  notify_receipt {
    uuid id PK "回证"
    timestamptz created_at PK "UTC 分区键"
    uuid attempt_id "逻辑关联 notify_attempt.id"
    text evidence_kind "证据种类"
  }
  inbox_message {
    uuid id PK "站内信"
    timestamptz created_at PK "UTC 分区键"
    uuid user_id "本人"
    uuid dispatch_id "逻辑关联 notify_dispatch.id"
    timestamptz read_at "未读时为空"
  }
```

| 表 | 关键列与键 | 分区、索引和生命周期 |
|---|---|---|
| `notification_intake` | `mid,source,notification_id,action_id,request_digest,payload_cipher,key_version,state,expires_at`。按 `mid` 唯一 | 待验证工作表，终结后清空正文，摘要和关联保留 30 天，不早于 inbox 清理 |
| `notification_identity` | `source,action_id,notification_id,request_digest,notification_at`。`notification_id` 与 `source,action_id` 两个独立租户唯一键 | 非分区定位表。与 `notification` 同事务写入，查到后用精确 `created_at` 读分区。对应分区移除且确认已过重放期后才能清理 |
| `notification` | `id=notification_id,source,action_id,business_key,root_mid,causation_mid,request_mid,route_id,route_revision,occurred_at,expires_at,state,reason,revision,receipt_pending,reconcile_until` 与 §7.4 计数。变量使用加密快照 | 月分区。索引 `created_at,id`、`root_mid,created_at`、`route_id,created_at,id`、`state,created_at,id`。按请求 1 行 |
| `notification_delivery` | `notification_id,notification_at,branch,recipient_hmac,channel_kind,recipient_cipher,key_version,dispatch_id,state,wait_reason,accepted_at,delivered_at,failure_stage,reason,retryable,awaiting_receipt`。未生成的关联和状态时刻可空 | 月分区。索引 `notification_id,created_at` 与 `dispatch_id,created_at`。完成首次解析的唯一 CAS 和 §8.3 的映射共同防重 |
| `notify_dispatch` | `group_hmac,bucket_start,bucket_no,state,member_count,expires_at,body_cipher,body_hmac,key_version,attempt_count,manual_count`。封口前无冻结内容 | 非分区运行表。按 `group_hmac,bucket_start,bucket_no` 唯一，`open` 桶部分唯一。结算后先清材料，索引保留至所有关联流水分区退役 |
| `notify_attempt` | `dispatch_id,sequence,operation,credential_id,state,provider_ref_cipher,key_version,provider_ref_hmac,proof_hash,start_before,armed_at,started_at,finished_at,observe_until,query_grant_id,send_attempt_id,send_attempt_at,reason`。查证绑定原 SEND 的 ID 和分区时刻，原 SEND 冻结只读授权与观察截止。无对应值的列为空 | 月分区。按 `dispatch_id,created_at,sequence` 检索。仅发放许可事务生成序号，查询操作单独计数 |
| `notify_receipt` | `attempt_id,attempt_at,evidence_kind,evidence_digest,reported_at,observed_at,provider_status,is_disputed`。没有提供商时刻时 `reported_at` 为空 | 月分区。按 `attempt_id,created_at,id` 检索。只追加有限枚举、时间与摘要，不存整份查询响应 |
| `inbox_message` | `user_id,dispatch_id,category,content_cipher,key_version,read_at,deleted_at,revision`，未读未删时间为空 | 月分区。本人按 `user_id,created_at DESC,id DESC` 和未读部分索引查询，保留 90 天 |

五张月分区表统一 `PRIMARY KEY(id,created_at)`，按 UTC 月初半开区间 RANGE，命名 `<表>_pYYYYMM`。表内唯一约束均带时间，跨月业务唯一性另由非分区运行表保证。`pkg/db.Partman` 预建后续 3 个月，少于 2 个告警，无 DEFAULT 分区。业务查询显式传出分区起止时间，详情通过定位表读取。保留 90 天从分区上界计算，最长物理驻留按 121 天估算，用户视图按精确时间隐藏过期行。删除先查无有效引用，按 PG-60 分离再清理，禁止直接删除仍被使用的分区。

### 8.3 运行表、提交条件与跨月去重

分区不承担跨月唯一性。非分区表仅保存运行状态、精确时间和最小回查键，按保留期分批清理。

| 表 | 必须唯一的键 | 状态与作用 |
|---|---|---|
| `notify_target_key` | `notification_id,branch_key,recipient_hmac`，另有 `delivery_id` 唯一 | `branch_key` 是去重后的渠道类别，空分支使用原分支序号隔离。映射 `delivery_id,delivery_at,dispatch_id`，按 `dispatch_id` 反查。防止并行解析和跨月重复生成 |
| `notify_attempt_key` | `dispatch_id,operation,sequence` 与 `attempt_id` | 保存 `attempt_at`，按账号、提供商流水指纹查证。`sequence` 在锁定 dispatch 后递增。检查次数与发信次数分开 |
| `notify_receipt_key` | `attempt_id,evidence_digest` | 只追加一次回证，摘要取账户、流水、证据类型、结论和厂商报告时间，排除本次拉取时间。指向 `receipt_id,receipt_at` |
| `inbox_identity` | `user_id,dispatch_id` 与 `inbox_id` | 映射 `inbox_id,inbox_at`，与站内信、送达事务共用。个人删除后不移除此键 |
| `notify_work` | `kind,object_id,step` | `shard,due_at,state,generation,lease_until,owner,object_at,operation_deadline`。QUERY 关联原 SEND 的尝试键与观察截止，按尝试独立登记到期清理。部分索引 `(shard,due_at,tenant_id,id)` 仅取待办，租约到期另索引。只允许按列读取的跨租户候选扫描，另建租户内到期部分索引 |
| `notify_due` | 每租户每工作类别恰一行 | `shard,kind,due_at,turn`。与工作项同事务维护最早时间，复核取走最后一项后将时间置空。按分片和轮转游标列活跃租户，巡检时按租户键分页，重建漏项须审计 |
| `notify_budget`、`notify_slot` | `dimension,subject_hmac,window_start` 和 `attempt_id,dimension` | 限额周期和保留槽，保留窗口结束后 48 小时。超时槽用原尝试绑定释放，禁止负数。投递和查证预算分开 |
| `notify_request` | `method,request_id` | 另存主体、请求 HMAC、首次可回放的去敏结果或加密结果、到期时间。保留 24 小时 |
| `notify_check` | `planned_date,shard` | 孤儿检查批次、断点、缺口、发现数及结束时间，保留 90 天 |

这些键表在对应流水仍可见或有未结工作时不得清理。`notify_dispatch`、键表及其部分索引分开统计膨胀与存活行数。已结束的 `notify_work` 在审计和结果提交后保留 24 小时。敏感暂存只保留至完成发送与必要查证，按每次物理发送的 `observe_until` 在 72 小时边界清除材料。读取与解封先判期限，禁止因清理进程故障延长有效期。恢复先清过期项，记录超期告警。客户可阅读的站内信、公告、仍在用的凭据与配置另按各自生命周期加密保留。`mq_inbox`、`mq_outbox`、`tenant_data_key` 分别复用 `pkg/mq` 和 `pkg/dekstore` 的迁移。`mq_inbox` 至少保留 30 天，已发布 outbox 保留 7 天，隔离记录未处理前保留。

并发操作按下列顺序取锁，避免持有业务锁等待网络。锁冲突仅重做短事务，外部协议绝不自动重入。

1. 按租户和资源 ID 排序锁定引用的当前开关。配置切换与投递许可在此串行。尚未取得许可的操作必须核对最新停用状态。
2. 按工作 ID、桶、尝试、预算维度固定顺序取锁。用工作代次、当前状态和 `lease_until` 校验持有者。比较授权结果与输入修订，变化则退出并重新解析。待办提交后释放锁。
3. 按通知 ID、目标 ID 升序更新结果，检查 `expected_revision`。扣减旧状态计数并增加新状态计数，校验总和不变、单项不为负。合并桶最多同时触及 50 份请求。每个目标只能从其当前 `dispatch_id` 接受结论。
4. 站内信在同事务写唯一键和正文。外部响应在同事务写证据键、回证、目标结果和后续待办，插入冲突后重读原记录核对。任何一次提交结果不确定时先按业务键重读，禁止自行跳过唯一键或再发一次。

### 8.4 租户隔离与巡检

- 所有租户表和月分区均 `ENABLE` 与 `FORCE ROW LEVEL SECURITY`，使用 PG-22、PG-23 的 `current_setting('app.tenant_id')::uuid` 读写条件。`notify_app` 非 owner，任何查询均显式带租户条件，在 `pkg/db` 租户事务中执行。业务表无平台级免 RLS 例外。禁止直接给应用账号访问子分区的额外权限。
- 仅 `notify-api` 持有 `notify_platform`。平台连接通过 `db.AsPlatform` 在只读事务中访问 `notify_due` 与 `notify_dispatch_due`，两表均只授予 `tenant_id,id,shard,due_at,turn` 五列。每个业务租户首次进入时创建一份常驻 `notify_due` 巡检键。实际领取、清理、入箱、授权和结果写入均切回 `notify_app` 的 `WithTenant` 事务。
- 根据 [PG-28](../standards/database-postgresql.md) 逐实例登记候选扫描。持续运行的本地工作领取 `due_work`、派发与回证领取 `dispatch_due`、跨副本提示接续 `dispatch_pickup` 各有独立轮次，沿用派发快照的 15 秒执行周期汇总。工作租约在确定租户后才取得，各副本独立运行。派发完整快照 `dispatch_snapshot`、每日孤儿检查 `due_orphans` 和每小时的业务统计 `due_metrics` 各自逐次审计，后两项仍由现有巡检主租约调度。
- 每轮先经 `notify_app` 在平台租户写入审计 outbox，提交后才能读取候选。按 `audit.notify.scan.<范围>` 查询审计，用 `scans/<round_id>` 关联开始和结束事件。记录系统主体、实例、范围、起止时刻、扫描页数、空页数、候选条数、失败次数及脱敏原因，空轮也有结果。候选条数按每次读取的行数累加，不等于独立租户数、领取成功数或投递量。结束审计写失败时保留原轮次，在重试成功前禁止该范围的下一轮读取。组件退场后在应用池关闭前补记未完成轮次。突然退出留下的孤立开始事件须人工核对，不将缺失结果推定为成功。
- [调度设计](p3-scheduler.md)按 UTC 02:15 触发 `timer.notify.orphan_check`。`notify-timer` 只登记平台租户的按日幂等批次。启动和每小时核对最近应完成日，漏日合并为一次全量检查并记录日期缺口。逐租户按 500 行一页续跑，核对版本引用、接收人证明、目标映射、计数和未结尝试。发现孤儿隔离、计指标、告警和人工复核，禁止自动删除。
- 全部分区维护、运行表清理、DEK 重加密和业务补救分开授予身份。`notify_migrator` 只用于迁移和分区维护。敏感列为 `*_cipher bytea` 并有 `key_version integer` 或按列独立版本。[数据库规范](../standards/database-postgresql.md) PG-63～66 适用。不引入 TDengine 表、Valkey 键、S3 对象或跨库查询。

## 9. API

### 9.1 资源约定

服务包 `iot.notify.v1`，资源域 `notify.iot`。公开方法统一经 apigw。每个请求有中文字段注释、protovalidate 与 `iot.common.v1.auth`，不注册匿名业务入口。标识使用 UUIDv7 的资源名，外部时间字段用 `*_time`，时长为 Duration。下面省略路径前缀 `/api/v1/`。`{id}` 对应匹配完整资源名的 `{name=集合/*}`。租户、主体、审批人与发送来源均由后端取得。

| 集合 | 资源与服务 | 权限资源段 | 允许编辑的草稿字段 |
|---|---|---|---|
| `notificationChannels` | `Channel`，`ChannelService` | `channel` | `display_name,endpoint,sender,provider_options,limits,receipt_mode`。类型不可变，密钥只经专用输入 |
| `notificationContacts` | `Contact`，`ContactService` | `contact` | `display_name,address,locale,time_zone,consent,availability`。地址修改同时撤销批准、证明和旧挑战 |
| `notificationTemplates` | `Template`，`TemplateService` | `template` | `display_name,category,variables,localizations,default_locale` |
| `notificationRoutes` | `NotificationRoute`，`RouteService` | `route` | `display_name,sources,category,bindings,availability,merge_window,max_age,default_locale` |
| `announcements` | `Announcement`，`AnnouncementService` | `announcement` | `display_name,localizations,audience,start_time,end_time`。发布后正文或范围变更需另发公告 |

对上表每个资源 X 生成以下标准方法，权限码为 `notify:<资源段>:<动作>`。示例 `ListChannels` 用 `notify:channel:read`。读取与写入均按 §5.2 检查管理角色及对象。本人视图单列于 §9.3。

| RPC | HTTP | 动作 | 响应与前置 |
|---|---|---|---|
| `CreateX` | POST 集合 | `create` | `body` 为资源字段，唯一名称校验，返回草稿 |
| `GetX`、`ListXs` | GET 集合/{id}、GET 集合 | `read` | 管理视图，地址与凭据只给脱敏摘要。`GetX` 可取指定已发布版本 |
| `UpdateX` | PATCH 集合/{id} | `update` | `body` 为资源字段，`update_mask` 白名单与 `etag`。编辑已发布配置写新草稿 |
| `DeleteX` | DELETE 集合/{id} | `delete` | 只允许无引用的未生效草稿或完成退役的资源。软删返回墓碑，重复删除返回原墓碑 |

已发布依赖永不原地删除。退役保留摘要、修订编号和撤销标志，旧引用明确返回失效。忙写 `revision` 递增，`etag` 取服务端编码。PATCH 的省略、`*`、未知项及输出字段按 API-31 处理，更新和有状态的自定义方法校验提供的 `etag`，审批、轮密、撤回还要求绑定内容摘要或预期版本。

### 9.2 管理动作与诊断

表中的动词作用于上表对应集合，未注明的方法为 `POST 集合/{id}:动词`，`body: "*"`。审批与期限复验由 biz 强制执行。

| RPC | 动词或路径 | 权限码 | 行为 |
|---|---|---|---|
| `SubmitChannel`、`SubmitContact`、`SubmitTemplate`、`SubmitNotificationRoute`、`SubmitAnnouncement` | `submit` | `notify:<资源段>:submit` | 返回冻结摘要和审批所需的目标概览 |
| `PublishChannel`、`PublishTemplate`、`PublishNotificationRoute`、`PublishAnnouncement` | `publish` | `notify:<资源段>:publish` | 由获准审批人校验摘要，生成不可变版本或计划公告 |
| `RejectChannel`、`RejectContact`、`RejectTemplate`、`RejectNotificationRoute`、`RejectAnnouncement` | `reject` | `notify:<资源段>:reject` | 仅适用于提交后尚未发布的审核，记录脱敏原因 |
| `DisableChannel`、`DisableContact`、`DisableTemplate`、`DisableNotificationRoute` | `disable` | `notify:<资源段>:disable` | 指定版本或完整资源停用，联系人同步撤销同意 |
| `RotateChannelSecret` | `rotateSecret` | `notify:channel:rotateSecret` | 用同账号的新密钥版本提交审批，不能变更端点身份。旧密钥从未作为输出 |
| `TestChannel`、`GetChannelTest` | `test`、GET `channelTests/{id}` | `notify:channel:test`、`notify:channelTest:read` | 返回 §6.1 的测试记录，测试结果按操作者和授权范围过滤 |
| `SendChannelTest` | `sendTest` | `notify:channel:sendTest` | 返回 `Notification`，不允许选择任意地址 |
| `RequestContactVerification`、`VerifyContact` | `requestVerification`、`verify` | `notify:contact:requestVerification`、`notify:contact:verify` | 前者由独立审批人携带候选摘要与 `etag`，同事务批准并登记挑战。后者核验挑战、地址与同意依据后启用，见 §6.1 |
| `PreviewTemplate` | `preview` | `notify:template:read` | 只输入样例、语言和渠道，输出预览、限制和缺值诊断 |
| `WithdrawAnnouncement` | `withdraw` | `notify:announcement:withdraw` | 计划中或展示中的公告立即撤回，重复操作幂等 |
| `GetNotification`、`ListNotifications` | GET `notifications/{id}`、GET `notifications` | `notify:notification:read` | 只返回当前有权使用的路由、来源业务及本人测试的结果 |
| `ListDeliveries`、`ListAttempts` | GET `notifications/{id}/deliveries`、GET `notifications/{id}/deliveries/{delivery_id}/attempts` | `notify:delivery:read` | 额外要求通知读取权限，校验两级父子关系。仅显示匿名目标编号、渠道、尝试号、状态、证据类别与时间 |

`notify:route:use` 是使用方发布与派发时点的额外业务授权，登记在 IAM 许可目录与权限清单，不自动授予路由编辑权。公开查询 `RouteService.GetNotificationRoute` 与第 9.4 节的 `InternalService.GetRoute` 分别返回管理视图与最小使用契约。管理查询禁止返回目标明文、已渲染个人正文、手机号、业务原始事件、凭据和供应商错误原文。重试入口在来源服务。一次通知的管理读需要对应来源读权限，平台安全通知还需 `alarm:security:read`，不得因能运维渠道而读取任意业务。

### 9.3 本人视图与通用请求规则

以下方法仅限 `principal_types=[USER]`，不设置权限码，proto 逐一注明 API-121 本人自助理由并经评审。排除代租户和任何由请求指定的用户。公告只读取对本人可见的发布物。管理列表使用不同方法和投影。

| RPC | HTTP | 输入与结果 |
|---|---|---|
| `GetMyPreference`、`UpdateMyPreference` | GET `notificationPreferences:mine`、PATCH `notificationPreferences/{id}` | 偏好资源名使用本人已有的 UUIDv7，首次读取返回默认值且不写库。更新用 `update_mask` 和 `etag`，资源 ID 必须属于本人 |
| `RequestMyAddressVerification`、`VerifyMyAddress` | POST `notificationPreferences/{id}:requestVerification`、`:verify` | 申请只选 `EMAIL` 或 `PHONE`，返回挑战 ID 和期限。核验提交 `challenge_id,code`，均校验本人资源和 §6.1 的原主体，验证后须另行订阅 |
| `ListInboxMessages`、`GetInboxMessage` | GET `inboxMessages`、GET `inboxMessages/{id}` | 本人正文、时间、状态与受权访问的相对资源名。`Get` 不自动标读 |
| `CountUnreadInboxMessages` | GET `inboxMessages:countUnread` | 本人未读数和取数时刻，公告未读独立计 |
| `MarkInboxMessageRead`、`DeleteInboxMessage` | POST `inboxMessages/{id}:markRead`、DELETE `inboxMessages/{id}` | 读取或软删的第一次提交推进修订，同一主体重复操作不增计数 |
| `ListMyAnnouncements`、`GetMyAnnouncement`、`MarkMyAnnouncementRead` | GET `myAnnouncements`、GET `myAnnouncements/{id}`、POST `myAnnouncements/{id}:markRead` | 本人可见公告和阅读标记，已撤回、到期或不在受众内统一不可见 |

- 控制面列表默认每页 50 项，最多 500 项，支持 `skip≤10000` 和 `total_size`。流水仅用键集游标，默认最近 24 小时、单次区间不超过 31 天，按 `create_time desc,name desc` 排序。未指定时间的本人列表用首次请求的保留边界和观察时间，后续页固定。游标签名绑定租户、调用者、权限摘要、过滤条件、顺序和末键。
- `filter` 最多 1,024 字节，经 `protocol/dsl` 白名单解析。配置仅按名称、状态、类型，通知按来源、路由、状态、`root_mid`、时间，个人站内信按是否已读和类别过滤。排序必须有索引。越权对象统一 404，不泄露收件人存在性。
- Create、所有有副作用自定义方法和批量方法携可选 UUIDv4 `request_id`。内部调用重试时必须复用同一个非空值。服务端按租户、完整方法名和请求 ID 保存 24 小时，先验权再检查主体和规范化请求摘要。相同请求返回首次结果，异参报 `INVALID_ARGUMENT`，处理中报 `CONFLICT`。REST 的 `Idempotency-Key` 由 apigw 独立处理，不能代替业务幂等。
- 提交前可确定回滚才返回 `UNAVAILABLE`、`RESOURCE_EXHAUSTED` 或 `ABORTED`。提交未知先按业务键查证。已创建的记录回其状态，不通过 503 要求调用方猜测重试。所有用户写方法开启 `audit: true`，敏感输入声明 `INPUT_ONLY` 和对应 `sensitivity`。

### 9.4 内部方法

内部方法均 `internal: true`、仅 SERVICE，无 HTTP 映射。通过按服务绑定的签名身份、受众和 `IssuedBy` 白名单限制用途，调用服务不得透传上游用户令牌。除只读工作提示外均显式校验 `tenant_id`。下表为服务端 `iot.notify.v1.InternalService`。

| RPC | 调用者与权限 | 期限 | 确定语义 |
|---|---|---|---|
| `GetRoute` | rule、alarm，`notify:routeSnapshot:read` | 1 秒 | `tenant_id,route_id,route_revision`，返回有效状态、来源、分类、受限变量类型、期限、`delivery_capable` 与摘要。无地址或密钥 |
| `GetNotificationResult` | 原来源，`notify:notificationResult:read` | 1 秒 | `tenant_id,notification_id,action_id` 核对来源。返回第 10 节聚合快照，含顶层 `receipt_pending,reconcile_until` 和重试资格。无匹配返回 404，不能据此断言从未发送 |
| `RetryNotification` | 原来源，`notify:notification:retry` | 2 秒 | 以上键加 `expected_revision,request_id`。权限再次验证后，仅为可重试失败项登记待办，返回最新快照。修订冲突 409，无合格项 400 |
| `GetDispatchOffer` | notify-egress，`notify:dispatchOffer:read` | 1 秒 | 仅从本副本已挑选的待发缓存取一个提示，不接受租户筛选，无敏感内容。响应含租户、`job_id,generation,offer_expire_time`，无候选返回空结果 |
| `ArmDispatch` | notify-egress，`notify:dispatch:arm` | 2 秒 | 提示四元组加 `proof_hash,request_id`，返回 `attempt_id,start_before`。一次许可只对应一个 SEND、PROBE 或 QUERY 操作 |
| `GetDispatchMaterial` | notify-egress，`notify:dispatchMaterial:read` | 500 毫秒 | `tenant_id,attempt_id,proof`，校验期限和尝试状态，标记敏感响应。不得落盘、进入日志或第三方观测 SDK |
| `ReportDispatch` | notify-egress，`notify:dispatch:report` | 1 秒 | `tenant_id,attempt_id,proof,request_id,operation,result,start_time,observed_time,evidence`。实际写出时回报 `start_time`，须在许可期内，且不晚于观察时间。先核对尝试和证明，重复同结论返回已记录结果，冲突隔离 |

`ArmDispatch`、`ReportDispatch` 的内部数据面状态按 SEC-120 受控例外处理。调用者固定、工作归属从数据库取、无用户直接写入能力。按固定调用者、方法、结果计数并对拒绝和突增告警。`RetryNotification` 是人工补偿入口的一部分，上游及本服务均保留审计。

| 出站 RPC | 请求与结果 | 失败处理 |
|---|---|---|
| `iam.BatchCheckGrants` | 租户内去重后每批 ≤100 份。普通检查按 §5.2，仅本人挑战允许 §6.1 的空权限码检查。仅首次授权可省略 `expected_epochs`，续租及操作前逐项提交已冻结的三个正代次。内部码 `iam:grant:batchCheck` | 1 秒，启用状态、三项授权代次、范围、任何一项许可或响应顺序不符均不得发放 |
| `iam.ResolveNotificationRecipients` | 按 §6.3 的 `selectors,requested_fields,only_user_ids`，返回租户状态及去重的 `user_id,revision,matched_selector_indexes` 和最少地址。内部码 `iam:notificationRecipient:resolve` | 1 秒，超限失败，临时错误退避。禁止共享联系人明文缓存 |
| `alarm.ResolveOnCall` | `tenant_id,on_call_group_id,at`，返回 `user_ids,schedule_revision` | 1 秒，空组与无法获取分开处理 |
| `rule.CheckNotificationAuthorization`、`alarm.CheckNotificationAuthorization` | `tenant_id,notification_id,action_id,route_id,route_revision,request_digest`。在所属服务核对来源意图、三项授权代次及原成员段连续性。返回 `authorized,valid_until,event_type,merge_scope,storm,original_mid`，不匹配按未找到处理 | 1 秒，匹配但失权抑制，身份或摘要冲突隔离。只复核原意图，禁止回调触发新动作 |

### 9.5 错误和兼容

错误定义在 `api/proto/iot/notify/v1/errors.proto`，HTTP 体遵循 [错误规范](../standards/error-codes.md)。请求处理错误与投递结果枚举分开。异步投递失败对成功读取结果的 GET 返回 200。

| reason | gRPC / HTTP | 处置 |
|---|---|---|
| `NOTIFY_RESOURCE_NOT_FOUND`、`NOTIFY_RESULT_NOT_FOUND` | NOT_FOUND / 404 | 不存在、不属于当前对象或不可见 |
| `NOTIFY_TEMPLATE_INVALID`、`NOTIFY_SELECTOR_INVALID` | INVALID_ARGUMENT / 400 | 只报告字段位置和约束 |
| `NOTIFY_NAME_DUPLICATED` | ALREADY_EXISTS / 409 | 当前租户内资源名冲突 |
| `NOTIFY_APPROVAL_REQUIRED`、`NOTIFY_VERSION_DISABLED`、`NOTIFY_RECEIPT_UNSUPPORTED` | FAILED_PRECONDITION / 400 | 待审批、版本不可用或要求了渠道无法证明的结果 |
| `NOTIFY_RETRY_FORBIDDEN`、`NOTIFY_TARGET_UNVERIFIED` | FAILED_PRECONDITION / 400 | 现有证据不准重发或地址未验证 |
| `NOTIFY_EGRESS_DENIED` | PERMISSION_DENIED / 403 | 出口目标、身份或许可不满足约束 |
| `CONFLICT`、`RATE_LIMITED`、`UNAVAILABLE` | ABORTED / 409、RESOURCE_EXHAUSTED / 429、UNAVAILABLE / 503 | 重读修订、遵从限流或重试确定未执行的幂等操作 |

`iot.notify.v1` 为新包，跨服务方法、push 枚举及帧均为兼容新增。`buf breaking` 对 main 和合并后的 P2 基线分别执行，服务端先升级，客户端仅在能力可见后启用。未识别状态保守显示为待核查，禁止映射为成功或重发。

先在 rule 与 alarm 部署支持完整授权响应的服务端，再运行通知库前滚迁移，最后发布 notify-api 和独立出口。rule 返回 `RULE`、规则 ID 及 `storm=false`。alarm 返回 `TRIGGER`、`ESCALATE` 或 `RECOVERY`，归并范围为策略 ID，风暴汇总返回 `storm=true`。授权成功时须提供策略或规则 ID 和原始消息 ID，均为规范小写 UUIDv7。旧端缺少必要字段、事件类型无效或许可过期时，未到期工作暂缓并重核。确认摘要或消息 ID 不匹配时隔离候选，不占用业务身份。已匹配而明确失权时，记录来源撤销。已绑定记录仍须按原审批修订确认分类，无法确认时不允许管理查询，安全告警查询附加 `alarm:security:read`。

早期试装环境应先停止旧版 notify-api 接管和服务个人公告读取，再部署新版本。旧预约由启动及每小时巡检恢复生效待办，到点取得新许可并冻结实际受众之前不会展示。若旧记录没有可信归并依据，保留原有结果及证据，不再给旧批次发放新的发送许可。

## 10. 事件

### 10.1 流与身份

| 方向 | 流与 subject | ce-type、消息体及标识 | 可靠性 |
|---|---|---|---|
| 消费 | NOTIFY，`notify.{tenant}.request` | `iot.notify.notification.requested.v1`，`iot.event.v1.NotificationRequested`，`mid` 为来源 outbox ID | `notify-send`，`notify.*.request`，inbox 与接管事务 |
| 消费 | TIMERS，`timer.notify.orphan_check` | `iot.scheduler.timer.fired.v1`，`iot.event.v1.TimerFired`，`fire_id=ce-id` | `notify-timer`，只过滤该精确 subject，inbox 和每日巡检登记同事务 |
| 发布 | DOMAIN，`dom.notify.delivery.changed` | `iot.notify.delivery.changed.v1`，`DomainEvent` 包装 `iot.notify.v1.DeliveryChanged`，`id` 为结果 outbox ID | `rule-notify`、`alarm-notify`，匹配来源动作，按修订提升，缺口反查 |
| 发布 | AUDIT，`audit.notify.{entity}.{action}` | `iot.audit.record.created.v1`，`iot.event.v1.AuditRecord`，业务事务生成的审计 ID | `iam-audit`，敏感字段在生产者处脱敏 |
| 提示 | core，`rt.{tenant}.inbox` | `iot.notify.inbox.updated.v1`，`iot.event.v1.InboxUpdate` | push 每个活跃租户的 core 订阅，允许错过，客户端从持久库恢复 |
| 失效 | core，`dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled` | 复用 iam 的 `DomainEvent` 与已登记载荷 | 每个 API 副本用 `pkg/mq/broadcast` 清缓存，断线、慢消费或版本冲突清空未消费许可 |

主题用 `pkg/mq` 构造，租户 token 为 32 位小写紧凑 UUID，消息体与 `ce-tenant` 为标准 UUID 字符串。JetStream 通过包内发布器和 outbox 注入 CloudEvents、`traceparent`、`Nats-Msg-Id=ce-id`，`ce-source` 取 `/iot/rule`、`/iot/alarm` 或 `/iot/notify`。各 ID 采用 UUIDv7，业务通知 ID 与动作 ID、请求 mid 分离。rule 的动作 ID 同时作为该动作的请求 mid 与业务键，alarm 为动作和请求分别生成 ID。重发复用各自原始 ID，禁止用来源 `root_mid` 给多份通知去重。`notify.{tenant}.request` 的尾段固定为 request，渠道在业务路由中确定。

### 10.2 请求与结果字段

下表为生成正式 proto 前的字段契约。跨服务消息时间以 Timestamp 表达，业务表和对接文档使用 `occurred_at` 等逻辑名，公开资源使用 `occur_time` 等 AIP 名称。

| `NotificationRequested` 字段 | 约束和来源 |
|---|---|
| `mid,tenant_id,notification_id` | `mid` 等于请求 outbox ID。`notification_id` 在来源业务事务首次生成，不得随重试变化 |
| `source,action_id,business_key` | 枚举 RULE 或 ALARM。同租户同来源一次动作只对应一个逻辑请求。业务键最多 128 字节，只含脱敏稳定编号和受控类型 |
| `route_id,route_revision` | 确切路由 UUID 和正修订，禁止用 0 代表最新版 |
| `occurred_at,expires_at` | 资格生效时刻与最晚发送时刻，前者与 `ce-time` 对齐到毫秒。禁止未来伪造时刻或超过 §6.8 的期限 |
| `variables` | 重复的有序类型项，`key` 加 oneof 枚举、整数、业务标识或时间，按名称排序且无重复，每项 ≤256 字节，总请求 ≤8 KiB |
| `root_mid,causation_mid,hop` | 保留原始链路。首层从 0 计，`hop>8` 禁止执行。模拟及默认历史事件在来源过滤，试跑绝不形成此消息 |

`request_digest` 由来源和 notify 通过同一个编码器生成。摘要只用于比对，权威依据仍是经认证的原服务查询。编码器遵守下列约定。

1. 定义 `F(x)` 为 4 字节大端无符号字节数紧接原字节，`I(n)` 为大端有符号 64 位整数。UTF-8 文本不做归一化，UUID 取 16 字节网络序。时间值为 `I(UTC Unix 秒)` 紧接 `I(纳秒余数)`，余数在 0 到 999,999,999 之间。
2. 输入是 `F("notify-request-v1")` 加上表中除传输 `mid` 外逐字段的 `F(值)`，严格按表中从上到下、从左到右的次序拼接。来源 `RULE=1`、`ALARM=2`，来源、路由修订和跳数按 `I` 编码。
3. `variables` 作为单个字段，值为 `I(项数)` 后接各项的 `F(键)`、`F(I(类型码))`、`F(值)`。按键的 UTF-8 字节升序排列，`ENUM=1` 用批准的枚举名，`INTEGER=2` 用 `I`，`ID=3` 用业务标识原文，`TIME=4` 用上述时间值。禁止重复键、未知类型、未知业务字段和损失时间精度的转换。
4. 对拼接结果计算 SHA-256，RPC 传 32 字节二进制。授权语义有变化时升级摘要版本，先部署读取侧，为两个版本保留测试向量。

**互操作样例。** 将 `019f0000-0000-7000-8000-00000000000n` 中的 `n` 依次替换为 1 至 6，按顺序给 `tenant_id,notification_id,action_id,route_id,root_mid,causation_mid` 赋值。来源 ALARM，业务键 `storm-42`，修订和跳数均为 1。发生与到期的 UTC 秒为 1798329600 和 1798333200，纳秒均为 0。变量按序为整数 `count=3`、`severity=2`。输入共 310 字节，摘要的十六进制为 `08c08270a42498edc99f1fca9807fd2e631aab1be38a25f582f816658982212f`。只更换请求 outbox 的 `mid` 仍得相同结果。

`DomainEvent.type=notify.delivery.changed`、`source=notify`、`aggregate_type=delivery`、`aggregate_id=notification_id`、`aggregate_version=revision>0`，`actor` 为提交结果的系统主体。`Any` 精确为 `iot.notify.v1.DeliveryChanged`。载荷包含 `notification_id,source,action_id,business_key,route_id,route_revision,revision,state,counts,receipt_pending,reconcile_until,reason,updated_at`。`counts` 含 §7.4 的分类计数和总数，响应带回证能力与可重试项数。`DeliveryChanged` 与 `GetNotificationResult` 共享 §7.4 的两个顶层查证字段。来源对未结发送、待查证或补偿中项按最新修订核对，更新本地截止时间。到界仍未结时反查权威结果，若返回更晚的上界则继续核对。超时、事件缺口和旧上界均不授予重发资格。来源按租户、来源、原动作、通知、路由和业务键比对，拒绝身份不符的结果。版本相等而摘要冲突告警，低版本忽略，高版本用完整快照替换。对其他来源的事件直接 ack。无个人信息进入结果总线。

`InboxUpdate{tenant_id,user_id,inbox_id,revision,change,update_time}` 只含变更提示，`change` 为 CREATED、READ、DELETED。push 用 `UPDATE_TYPE_INBOX=7`、`ServerFrame.inbox=12`。服务端同时匹配租户和 USER ID，向客户端去除内部路由身份，不要求设备列表。客户端重连、丢失提示或观察到版本缺口时，先订阅并缓冲提示，再读取本人列表及未读数，按 ID 和修订归并。

### 10.3 消费、重放和 ACL

- `NOTIFY` 沿用 WorkQueue、file、24 小时、DiscardNew、去重 10 分钟。`notify-send` 为 pull durable、AckExplicit、BatchSize 32、Concurrency 8、AckWait 30 秒、处理 5 秒、MaxDeliver 5、MaxAckPending 1,024。`TIMERS` 沿用已有流。`notify-timer` 的批量和并发均 1，AckWait 30 秒、处理 10 秒、MaxDeliver 5，MaxAckPending 32。只接受真实平台租户、`owner=notify`、`kind=key=orphan_check`、`version=YYYYMMDD` 数值、计划日 UTC 02:15 和空 payload。
- 事件类型未知按 MQ-51 计数后确认。已知类型解码错误、缺必要字段和路由身份错误经 `mq.Permanent` 转 DLQ，成功后 Term。业务拒绝写持久结果。暂时故障按 MQ-49 退避，PG 整体失效立即暂停拉取并维持已拉取项续期。禁止将外部故障转化为总线反复重投。
- Outbox 使用 `pkg/leader` 按租约选主、栅栏校验和 200 毫秒轮询。每条发布等待 PubAck 后标记已发布。无发布确认时保持原 mid。超限或永久错误隔离，通过 `outbox.Requeue` 恢复原行。源服务 60 秒未见结果先查原 outbox 和 `GetNotificationResult`，再按原始意图核查。去重窗内重投会被 JetStream 吸收，不能仅凭重复 PubAck 结案。已确认发布且满足[传输补偿条件](p3-contracts.md#91-先分类再处理)时，只允许原服务以 `Iot-Replay: n` 和 `Nats-Msg-Id=<mid>-r<n>` 补投。n 为无前导零的正整数，`ce-id`、业务时间与原载荷保持不变。通知按首发 mid 接管、去重并回源核验。含死信头、补偿编号不一致或巡检重放的消息直接拒绝。
- 只允许 rule 与 alarm 发布 `notify.*.request`。notify 的工作负载用户只拥有上述 durable、通知结果、本人提示、审计、必要的 `dlq.notify.>`、对应 KV 选主键和回包权限。禁止管理其他流、消费他服务队列或发布 `dom.rule.>` 和 `dom.alarm.>`。`notify-egress` 没有 NATS 用户。data-api 可以脱敏查看和审计处置，禁止直接重放通知与巡检任务。
- 结果事件属于 Limits 流，过保留期或容量压力可能出现缺口。来源按本地未收敛意图调用查询补齐。人工重试必须通过 §9.4，禁止将新 `mid`、新 `request_id` 或手工 NATS 发布作为补发办法。完整边界见[共享契约](p3-contracts.md)。

## 11. 配置

控制面使用 [notify.yaml](../../configs/notify.yaml)，出口使用 [notify-egress.yaml](../../configs/notify-egress.yaml)。[配置定义](../../services/notify/conf/conf.go)与环境前缀 `IOT_NOTIFY_` 共同确定运行参数。下表以反引号标出配置键。路由时限和合并策略由已审批业务修订决定。平台约束在服务内固定，调用方不能用环境变量放宽。

| 配置组 | 初值与范围 | 验证依据 |
|---|---|---|
| `units` | 只取 `api` 或 `egress`，不可同时运行 | API 装载内网资源。egress 仅装载出站策略与本机身份 |
| `app.shutdown` | `drain_delay=5s`，`timeout=30s`，容器宽限 45 秒 | 停止发放许可先于断开报告入口 |
| `db`、`db_platform`、`dek_db` | 每 API 副本连接上限分别 24、2、2，事务池 | PgBouncer 保留实际账号，独立 DEK 连接避免业务事务内借池等待 |
| `iam.target,alarm.target,rule.target,notify.target` | 内网固定 gRPC 服务和 §9.4 截止时间 | 前三项仅 api，最后一项仅 egress，禁止租户改写 |
| `internal.callers`、`principal_token`、`service_token` | §9.4 逐方法登记，固定身份、kid 和受众 | 未登记、受众错、伪服务、公私钥不符均拒绝 |
| `rollout.internal`、`rollout.external` | 默认均关闭，按逗号分隔租户 UUID | 外发须是内部名单的子集。预发及生产禁止通配。已发生尝试的只读查证和报账在回退后继续 |
| `pii_hmac_key`、`pii_hmac_previous_key` | 控制面必配当前激活密钥，轮换时同时挂载旧密钥 | 每把至少 32 字节，与分页签名分离。冷启动验证激活代次，轮换成功后移除旧密钥，见 §14.2 |
| 授权时限 | 每次操作重新强核，最长有效 5 秒，派发许可最多 1 秒 | 授权失效即停止使用，出站前强复验，订阅断线期间不得继续沿用旧许可 |
| `worker.parallel`、`worker.batch`、`worker.poll` | 默认 8 个并发、每轮 32 项、间隔 100 毫秒 | 最多 32 个并发、每轮 64 项，每租户至多 16 项。32 个稳定分片，租约 30 秒，按候选租户领取 |
| 待发容量 | 租户待发上限 10,000 个目标，单渠道 2,000 个 | 解析完成预留容量，超量确认可用分支与本分支拒绝原因。未知只读查证另计 |
| `delivery.auto_attempts`、`delivery.manual_attempts` | 含首次 4 次，显式 2 次 | 仅能收紧。N1 配为 1 次和 0 次。路由的最大发送期限默认 1 小时，上限 24 小时 |
| 目标上限与路由合并策略 | 500 个目标、50 个成员、默认关闭 | 开启时 5～300 秒，模板必须有摘要变体 |
| `egress.enabled_channels`、`egress.targets`、`egress.policy_revision` | 默认不开放任何渠道和目的 | 仅出口加载。启用协议前先核对精确域名、端口、网络范围和正数策略修订 |
| `egress.timeout`、`egress.dial_timeout`、`egress.tls_handshake_timeout`、`egress.response_header_timeout` | 8 秒、2 秒、2 秒、3 秒，受总期限约束 | 许可仅允许在强复验后 1 秒内开始写出。禁止因连接长而延长许可 |
| `egress.max_redirects`、`egress.proxy_url`、`egress.max_response_bytes` | 0、空、65,536，签收体另限 16,384 | 协议、主机、端口及策略版本必须受控，禁用通用代理 |
| `egress.send_slots`、`egress.query_slots`、`egress.probe_slots` | 每副本 32、8、2 个槽 | 八类外发各保留 4 个发送槽，查询与测试独立。租户每副本最多 8 个发送槽、同目的最多 2 个 |
| 记录、站内信与查证保留期 | 2,160 小时、2,160 小时、72 小时 | 存储记录与本人视图分别为 90 天，实际发送后第 71 小时最后查证，第 72 小时清除材料。低于幂等、重放或者审计要求时拒绝启动 |

额度由平台设置上界，租户配置只能下调。以下是每租户集群总预算的初值，提供商合同、审批额度与平台限额取更小值。每次按注入时钟取得的 UTC 日及滑动窗口计量，跨日不重置在途数。

| 维度 | 初值 | 超限动作 |
|---|---|---|
| 本人站内信 | 每租户 100 封/秒，按目标 20 封/秒 | 排队等待可用时刻，到期前无法执行则失败 |
| 全部外发 | 每租户 20 次/秒、单渠道 5 次/秒，按类再限 | 按租户轮询，不能由某一个渠道借完其他类别保留槽 |
| 机器人与 Webhook | 每个群机器人滚动 60 秒 15 次，至少间隔 4 秒。单个 Webhook 5 次/秒 | 延后到下一许可，不允许改 key 或改 URL 避开限制 |
| 邮件、短信、语音 | 单地址每小时分别最多 20、5、3 次。租户每日短信计费单位 1,000，语音 100 通 | 终端拒收或日预算耗尽直接止发并告警。发送前按模板估算最大短信分段数，超预算禁止拆单 |
| 查询、连接测试 | 同一提供商账号查证 5 次/秒。每渠道每小时测试 10 次，真实测试包含在正常成本内 | 查询有独立槽位。测试额度拒绝返回 429，禁止以探测遍历目标 |

## 12. 容量评估

### 12.1 逻辑负载与放大

以下按[统一验收基线](p3-acceptance.md)估算，全部需要由实施压测回填。M1 的 10 万台设备各 0.1 条/秒，入站 10,000 条/秒。每 1,000 条输入产生一条直接通知，10 个租户均匀分布。M10 的 100 万台设备对应峰值 100,000 条/秒，通知负载放大十倍。M1 和 M10 的直发通知都只投一名站内用户。外发专项另算。

| 指标 | M1 | M10 | 假设或推导 |
|---|---:|---:|---|
| 正常请求、站内信与终态事件 | 各 10 条/秒 | 各 100 条/秒 | 30 分钟稳态产生 18,000 或 180,000 个不同请求，关闭合并 |
| 每日逻辑量 | 864,000 条 | 8,640,000 条 | 按峰值保持 24 小时的保守估计 |
| NOTIFY 单副本 | 4 GiB | 8 GiB | 每条含头按 2 KiB，理论字节缓冲约 58.3、11.65 小时，受 MaxAge 24 小时裁剪。开发 256 MiB、R1 |
| DOMAIN 通知结果 | 20 KiB/秒 | 200 KiB/秒 | 每份结果 2 KiB，一条请求只发一个常规终态。异步受理后再回证至少两条，容量单列 |
| 来源和 IAM 复验 | 每类最多约 20 次/秒 | 每类最多约 200 次/秒 | 单目标请求按解析与入箱各 1 次同类调用估算。IAM 的授权和收件解析分别核算，角色与值班组额外放大 |
| 新增 IAM 审计 | 20 条/秒 | 200 条/秒 | 每个通知在解析和投递前各调用一次 `ResolveNotificationRecipients`。M1 已计入[部署设计](p3-operations.md)的 135 条/秒总量 |
| 北向管理与阅读 | 100 QPS | 1,000 QPS | 10 或 100 租户，每租户 100 活跃人员、每人每 10 秒读写一次，读写按 9 比 1 |

`notify-send` 按 MQ-53，8 个活跃 API 副本在途 `8×(32+8)=320`。按孤立错误 2 条/秒、最长 NAK 300 秒加 600 条，合计 920，小于 1,024。`notify-timer` 为 `8×(1+1)=16`，每日一条另留 16 个槽。整体故障暂停消费，不能靠 1,024 个槽承接数据库长时间中断。`NOTIFY` 与 `DOMAIN` 由其他组件共同占用的部分按[部署设计](p3-operations.md)计入实际余量。用实际字节速率和剩余容量告警，不能把 24 小时当作可靠处理窗口。

### 12.2 PG、内存与水平扩容

以单目标站内信的一个请求计算，含索引与普通行开销的预估为请求、目标、收件正文共 3 KiB，非分区定位键与冻结摘要合计 1 KiB，保留 121 天估算。另计每条 0.5 KiB 的接管摘要及 inbox 去重保留 30 天、2 KiB 结果 outbox 保留 7 天、0.5 KiB 完结待办保留 1 天。

| 维度 | 计算 | 初始预算 |
|---|---|---|
| M1 单份持久数据 | `864000 × (4×121 + 0.5×30 + 2×7 + 0.5) KiB` | 约 423.1 GiB，额外留 50% 用于膨胀、配置和突发写放大，每 PG 节点至少 635 GiB |
| M10 单份持久数据 | M1 负载乘 10 | 约 4.13 TiB，按含 50% 余量每节点预留 6.2 TiB。复制、WAL、备份和其他服务分别预留 |
| 外发压力 | 每秒 10 个外部目标，平均一次发送尝试和一条有效回证各 1 KiB | 额外 `10×86400×121×2 KiB`，约 199 GiB，另计查询尝试、查证次数与加密快照 |
| 外发并发 | 两个副本各 32 个槽，平均耗时假设 500 毫秒 | 理论总上限 128 次/秒，50% 余量后按 64 次/秒规划。同一类仅 8 个槽，保守 8 次/秒。还要取账号与终端限额最小值 |
| 极端批量 | 1 个请求最多 500 个目标，最多 3,000 次发送许可 | 成本按每个目标计。不允许在热路径上展开 500 倍。预留不足时在该分支拒绝，不能借用其他租户配额 |

M1 固定两个 API 和两个 egress 副本，API 每副本请求 2 核、2 GiB，上限 4 核、4 GiB，按 KEDA 统一扩至 8 个。egress 每副本请求 1 核、512 MiB，上限 2 核、1 GiB，按健康目标积压和 CPU 70% 扩至 16 个。API 两副本共 56 个 PG 客户端，最高 224 个，迁移及滚动余量另计。32 个稳定分片供各副本共同领取。每租户维护下一到期摘要，先按上轮领取时刻、到期时间和分片取活跃租户，再按租户局部索引取工作，每轮每租户最多 16 条。业务工作按代次租约和行锁互斥，巡检与 outbox 共用主租约。

## 13. 可靠性

### 13.1 失败窗口与恢复

| 故障注入点 | 恢复时的唯一事实 | 恢复动作及不可执行的动作 |
|---|---|---|
| 来源提交前或 outbox 发布前退出 | 发起服务本地意图及 outbox | 前者回滚无请求，后者按原 `mid` 补发。不能由 notify 猜测来源动作 |
| 已接管、尚未 ack 就退出 | `mq_inbox` 和候选同事务 | 重投核对摘要后确认，保留原到期项。无二次组展开 |
| PG 不可用、分区缺失或连接池耗尽 | 未确认消息、已提交工作代次 | 暂停消费和许可，恢复先维护分区，检查待办索引。提交结果不确定先查唯一键 |
| IAM、原服务或值班查询超时 | 上次授权不能延长，冻结人员保持不变 | 暂停相关任务并按期限复验，拒绝默认管理员、默认收件人及跨班替换 |
| 生成目标后、获得许可前实例退出 | `leased` 尚无有效 attempt | 租约过期后新代接收。旧代并发请求 CAS 失败，不得取得材料 |
| 授权事务提交后、出口收到材料前退出 | `SENDING`，实际写出未必发生 | 可信的本地未写出报告可安全失败。无法确认时到期标未知，无人替它重发 |
| 写出后断链、报告丢失或目标超时 | 可能已经受理 | 只尝试按原稳定键查证。对普通 SMTP、机器人和无流水的未知结果，保留未知并通知操作人 |
| 明确受理后提供商查询失败 | `accepted_at` 与历史流水 | 不再发送，按 §6.8 查证。恢复后仍用原账号，不改用当前最新路由 |
| 更新结果后发布前退出、DOMAIN 超龄或错序 | 本地状态、递增修订和 outbox | relay 继续投递。来源按版本接受完整快照并对账，不能再触发命令或整个告警 |
| 核心 NATS 重连、提示漏达 | 数据库本人未读视图 | 缓存许可作废。按 PS-N-2 重新订阅及补查，不能根据已推送数量修改未读数 |
| 出口全部下线 | 外发逾期待办 | 只暂停公网执行，站内信和查询继续。旧许可按真实状态回收，恢复后限制追赶速率 |
| 数据库 PITR 回到历史时间 | 部分目标可能已发送但本地记录回退 | 保持外发关闭，按恢复时间点与实际停机上界确定影响区间，逐项与来源、外部流水和去重账核对。不能证明未发送的旧意图隔离为未知 |

### 13.2 隔离和熔断

发送并发、查询并发、连接测试并发互不借用。按租户、账号、渠道、端点和凭据代次维护错误窗口，单个端点不会打开整类渠道的熔断。5 次连续传输故障，或 60 秒内至少 20 个样本且其中一半为传输或服务故障，打开 30 秒。配额等待不计服务失效。认证、端点身份错误与出口策略拒绝需要人工修复，直接停用相应修订。查询异常只暂停查证。

本地解析、投递与定时公告待办用 `notify_work.blocked_by` 记录受阻的 IAM、RULE、ALARM 或 KMS。在同一租户下，每个受阻依赖最多留一个按 `probe_at` 提前复核的待办。该待办仍执行完整核验。成功复核在本次事务中按相同依赖唤醒最多 500 个未领取的待办，并更新租户最早到期时间。没有新请求时，每秒可重新领取一个探测待办。

依赖恢复按首次健康检查或半开探测成功计时。1 秒内唤醒因此阻塞的工作项，重新计算许可、到期、免打扰和额度。独立的提供商退避时间仍然有效，恢复不会把暂时不可发送的工作强制提前。

下图的探测只使用无副作用的检查或本就可派发的新任务，不用结果未知的旧任务作探针。

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Open: 触发单目标故障阈值
  Open --> HalfOpen: 冷却期满，单个持有者获准探测
  HalfOpen --> Closed: 探测成功
  HalfOpen --> Open: 探测失败
  Closed --> Blocked: 凭据或策略失效
  HalfOpen --> Blocked: 凭据或策略失效
  Blocked --> [*]: 退役旧配置
```

熔断计数在目标级短窗口维护，持久 `open_until` 和探测代次与租户额度行一起条件更新。不能自动重试的终态不会进入探测队列。重新打开后的冷却时间按 2 倍退避，最长 10 分钟。确定账户被限流时以厂商规定的更长时限为准。对每次积压记录 `eligible_at`，排除主动计划的免打扰及合并等待，保留故障和配额等待原时长，防止重新排队刷新年龄。

### 13.3 进程启停

`server` 手动注入时钟、ID、租户事务和仓储。API 启动先初始化连接和密钥策略，验证迁移、分区、总线权限和 durable 配置，恢复到期索引并启动授权失效订阅，最后进就绪。无候选时 egress 通过空提示退避，最大 250 毫秒。启动时随机错开连接，避免同时探测账号。每个轮询器、RPC、出站调用、回报和清理协程均有所属组件与退出路径。

SIGTERM 先停止派发新许可、停止拉取并摘除就绪。API 保持处理在途报告，出口进程禁止新拨号，仍有确定结果时先报告。超过排空预算由 `notify_work` 已持久状态恢复。租约失效不清除已发材料的审计和结果。按逆序停止 worker、consumer、relay、连接池和日志 exporter。

## 14. 安全

### 14.1 受控拨号

1. 外部连接只从隔离单元发起。租户 Webhook 采用小写 ASCII 域名、固定 HTTPS 443、规范化绝对路径。拒绝用户信息、锚点、替代协议、IP 字面量、路径穿越、歧义编码、通配主机和开放重定向。Webhook 不接收自定义代理、Cookie、认证或透传头。令牌型群端点按适配器拼装固定模板。
2. 审批后的目标仍须命中运维出口策略的主机、协议、端口和地址范围。域名与允许的目标网段成对配置。不能利用 [PolicyConfig.AllowCIDRs](../../pkg/egress/policy.go) 将默认拒绝的私网例外放开。该字段允许额外地址，不能充当公网正向允许清单。实施时在 `pkg/egress` 增加按已批准主机、端口、IP 联合收窄的检查，既用于解析候选也用于实际连接控制，任何配置不得覆盖硬禁区。
3. 用 `Client.ValidateURL` 做发布前动态检查。每次建连仍由 [Dialer](../../pkg/egress/dialer.go) 解析并在 `ControlContext` 校验实际地址。拒绝混合公私解析、元数据、回环、链路本地、IPv4 映射绕过、平台网段和平台公网入口。SMTP 也必须使用同一策略，不使用系统默认拨号。禁止 HTTP、HTTPS、SOCKS 透明代理和按环境代理回退，禁用 SDK 备用 endpoint 及重试。
4. HTTP 只允许 `egress.Client`，按 `MaxRedirects=0` 直接终止任何 3xx。SMTP 465 在受控连接上以原主机名校验证书，最低 TLS 1.2。设置 DNS、连接、握手、读写、响应头、解压后正文和总时限。HTTP 连接池按租户、渠道修订、目标、凭据与政策版本隔离，最多缓存 128 个池，每池 2 个空闲连接，空闲 30 秒淘汰。轮换或收紧策略立即废弃旧池。
5. 网格到厂商的请求只包含本协议所需的头。Webhook 用 HMAC 和稳定消息 ID，厂商协议只用其官方认证。禁止内部认证头、来路 Authorization、baggage、traceparent、tracestate 和租户自定义 Host。`pkg/egress` 清理部分内部头，调用者仍只能从空集合构造白名单。禁止使用可能触发网络栈二次尝试的通用幂等头。
6. 网络策略只放通受控 DNS、固定内网身份服务端点、遥测以及核准的 TLS 目标和端口。普通业务服务无公网出口。按[网络验收方案](p3-acceptance.md)分别证明应用拦截和 CNI 兜底。模拟器、allinone 和开发环境也不得给普通 API 进程增加出网许可。

### 14.2 密钥、地址与审计

- `pkg/crypto.Envelope` 使用本租户 DEK，AAD 绑定租户、逻辑表名、去掉 `_cipher` 的列名和行 ID。复制快照时解密后按新 AAD 重加密。`pkg/dekstore` 保存包装过的 DEK，生产强制 Transit KMS 与 `*_FILE` 注入。无密钥、默认口令、开发 KEK、空签名密钥或回退到明文均启动失败。禁用 SDK 请求体日志、代理记录及错误的完整 URL 输出。
- 地址与内容盲索引用独立用途的租户 HMAC 密钥，记录指纹版本。轮换时双读、双写、按租户锁检查旧新指纹唯一性，再对账切换，不能使退订记录失效。电话和邮箱不使用可枚举的无密钥摘要。验证码 HMAC 另设用途密钥和短有效期。
- 管理员轮密时验证仍属同一提供商主体、同一端点和发件身份。候选通过双人审批后切换活动凭据版本，未授权的旧候选全部失效。已受理任务用同一主体且有查询权限的密钥查证。应急吊销立即停止该主体外发，不为了补查保留泄露的密钥。Webhook 接收方签名轮换需验证双端切换期，响应密钥只在接收端和 API 核验侧使用。
- 个人地址、测试验证码、令牌型端点、模板渲染结果、原厂商请求、完整响应、验证码输入和 `proof` 不得出现在 outbox、DLQ、指标、日志、trace、审计和可回放的明文响应。API 只展示授权需要的版本、分类、脱敏目的别名和状态，日志仅记录低敏业务键。删除请求按租户停止未发任务、清除相应数据和密文，保留去标识化幂等键及必须保留的审计。
- 用户变更、审批、探测、样例发送、验证、撤销、重试、失效修复和跨租户巡检由本服务写 `AuditRecord`，含操作者、资源名、时间、请求关联和脱敏前后值。业务审计按 [LOG-01](../standards/logging.md) 经 outbox 到 iam 留存至少 180 天。结果回流不能充当用户审计。内部派发的逐次状态由尝试流水和权限拒绝指标记录。

### 14.3 STRIDE

| 威胁 | 场景 | 约束和验证 |
|---|---|---|
| S 伪装 | 伪造来源、同租户另一发布者或供应商回证 | mTLS 服务身份、原服务摘要核对、独立响应密钥、固定 API 主动查证 |
| T 篡改 | 替换端点、密文移行、重放不同内容 | 冻结修订、AAD、同 ID 异内容隔离、回证摘要比对 |
| R 抵赖 | 否认群发、费用或轮密 | 两人分权、操作前后值、按物理尝试保存发送结果，结果修订可回查 |
| I 泄露 | 订阅逃逸、分享原始数据、手机号枚举 | 本人可见性、最小提示、地址验证、无公开查询回证入口 |
| D 拒绝服务 | 大部门放大、慢厂商、反复触发验证码 | 完整展开上限、分层额度、固定槽位、有界响应和核验次数 |
| E 提权 | 用测试口向内部网络探测、用低权限规则发送高敏模板 | 真实拨号校验、网络策略、端点审批、授权交集和操作枚举 |

## 15. 监控告警

### 15.1 运行信号

指标由 `app.Metrics()` 注册，类型、渠道、处理结果和原因都取有界枚举。禁止将租户、业务 ID、目标、厂商流水、URL、模板或收件地址作为标签。按增长告警的有限组合预置 0。公共指标复用 `pkg/mq`、`pkg/db`、`pkg/leader`、`pkg/egress`、gRPC 和运行时。

| 指标 | 类型与标签 | 用途 |
|---|---|---|
| `iot_notify_requests_total` | counter，`source,result` | 接管、重复、拒绝、隔离、超限 |
| `iot_notify_targets_total` | counter，`channel,state,reason` | 逻辑目标各次结论。更正另计，不用状态迁移次数直接计算送达率 |
| `iot_notify_attempts_total` | counter，`channel,operation,result` | 真实发送、验证、探测及查证分别计数 |
| `iot_notify_receipts_total` | counter，`channel,result` | 明确、重复、冲突、过时、未验证 |
| `iot_notify_ready_age_seconds` | gauge，`kind,channel` | 可调度工作的最老年龄。另计主动延后数量与计划时刻 |
| `iot_notify_unresolved` | gauge，`channel,reason` | 未知、等待回证、等待恢复的目标数，按当前快照计 |
| `iot_notify_inbox_duration_seconds` | histogram，`result` | 持久接管至本人入箱，含 2 秒桶 |
| `iot_notify_dispatch_delay_seconds` | histogram，`channel,result` | 计划可发至首次实际写出，含 5 秒桶。超时未执行计入 SLI 失败 |
| `iot_notify_merged_members_total` | counter，`channel` | 合并节省的物理发送数，一次有效发送增加成员数减一 |
| `iot_notify_internal_calls_total` | counter，`caller,method,result` | 许可、报告与内部访问授权拒绝，未知调用者归并 `unknown` |
| `iot_notify_integrity_failures_total` | counter，`stage` | 意图摘要、凭据、证据冲突、巡检孤儿和授权代次异常 |
| `iot_notify_sli_total` | counter，`objective,result` | 按指标截止点首次达标或超期一次结算。只用 `good`、`bad` |

日志由 `pkg/log` 在 RPC、消费和后台任务边界各处理一次错误。关联键允许 `tenant_id,notification_id,action_id,dispatch_id,attempt_id,root_mid,trace_id` 和低基数原因。OTel span 固定为 `notify.Accept`、`notify.Resolve`、`notify.Authorize`、`notify.Arm`、`notify.Report`、`notify.Reconcile`。从来源保留 trace 上下文，跨延迟重试以 span link 关联。发送到外部时移除传播头。故障详查通过授权后的通知记录进行。

### 15.2 看板、SLO 与探针

`deploy/observability/grafana/dashboards/iot-notify.json` 分管理面 RED、消费与 outbox、分片积压、租户额度命中总量、逐渠道受理与回证、未知账龄、合并效率、连接和密钥依赖等面板。只提供环境、实例和命名空间变量。对已完成的请求批次从数据库按首次尝试分组统计，分别显示受理率、可回证目标送达率、回证覆盖率和联系人主动阅读率。未知保留在相应分母，未提供回证能力的渠道不进入可回证分母。

| 30 天滚动 SLO | 分母与成功条件 | 目标 |
|---|---|---:|
| 公开服务可用性 | 有效调用，剔除明确客户端错误，系统错误、内部超时和服务过载记失败 | ≥99.9% |
| 单目标站内信 | 已接管且允许立即投递的单目标站内信，2 秒内持久入箱 | ≥99% |
| 合规外发调度 | 已到计划可发送时刻的合法目标，扣除显式免打扰与合并，5 秒内真正开始发送 | ≥99% |

在目标或待核对请求行保存 `sli_due_at,sli_settled_at,sli_result`，终结和超时巡检以一次条件更新结算 `iot_notify_sli_total`。指标更新丢失由持久化汇总对账，不能只统计完成者。在线 push 端到端时长另由授权探针客户端从动作提交计时。供应商送达按实际回证和 N1 证据监控，不将 SMTP 等接口成功纳入送达 SLO。Sloth 定义放 `deploy/observability/slo/notify.yaml`，按 [OBS-80](../standards/observability.md) 生成多窗口燃烧率告警。

管理端口 `:9090` 仅内网开放。`/healthz` 检查主循环存活。`/readyz` 检查初始化、必需证书、API 的 PG 与 NATS、egress 的 `notify-api` 连接及出口策略。单项检查 ≤1 秒。KMS、IAM 或单个厂商故障停用受影响的许可，不让全部用户失去站内查询。启动没有有效 KMS 配置直接拒绝。gRPC health 与就绪一致。

### 15.3 告警与处置

规则放 `deploy/observability/prometheus/rules/notify.rules.yaml`，为每条及每个 Sloth 告警在 `docs/ops/runbooks/notify/` 创建同名 kebab-case 文档。Alertmanager 使用独立通知路径，不能经故障中的本服务兜底。

| 告警 | 条件与持续 | 级别 | 首步操作 |
|---|---|---|---|
| `IotNotifyReadyBacklog` | `max(iot_notify_ready_age_seconds)>30` 持续 2 分钟 | warning | 按 kind 查分片、授权延迟、PG 和健康渠道可用槽。暂停单个慢目标，核对健康目标最早年龄 |
| `IotNotifyReceiptUnknown` | `sum(iot_notify_unresolved{reason="unknown"})>0` 持续 10 分钟 | warning | 按尝试查授权报告与查询记录，禁止批量重发 |
| `IotNotifyIntegrityFailure` | `sum(increase(iot_notify_integrity_failures_total[5m]))>0` | critical | 隔离影响端点，停止新许可，保留原始证据摘要并核对权威服务 |
| `IotNotifyInternalAccessDenied` | `sum(increase(iot_notify_internal_calls_total{result="denied"}[5m]))>0` | critical | 比对主动调用身份、kid、受众和生效白名单，确认未下发材料 |
| `IotNotifyInternalCallSurge` | 5 分钟调用速率高于过去 1 小时均值 3 倍且大于 100 次/秒，持续 5 分钟 | warning | 排查重试风暴、错误部署与超范围领取，按具体方法收紧预算 |
| `IotNotifyRequestLossRisk` | `notify-send` 新死信、outbox 隔离或剩余缓冲不足 10 分钟且仍增长 | critical | 先停止新增动作，按 `notification_id` 对账，恢复请求接管后逐批放行 |
| `IotNotifyAvailabilityBudgetBurn`、`IotNotifyInboxBudgetBurn`、`IotNotifyDispatchBudgetBurn` | Sloth 的快慢窗口分别判断 | critical / warning | 冻结变更，按依赖与发布代次核对错误率，回滚应用后再开流量 |

另接入共享的 PG 分区、选主、NATS 连接、outbox 延迟超过 60 秒和 egress 禁址告警。runbook 必须列受影响范围、实际查询、停发与恢复开关、审批人及升级路径，`promtool test rules` 覆盖无样本、短暂波动、触发和恢复。

## 16. 包结构

以下是实施路径。业务模块只依赖 api、pkg 和 protocol，本地模块按相对路径 replace，`go.work`、`archcheck`、depguard、构建清单和覆盖率目标一起登记。服务间只使用生成的客户端。

```text
services/notify/
  cmd/notify/main.go
  conf/
    conf.go  validate.go  egress.go
  server/
    server.go  wire.go  infra.go  inputs.go  worker.go
    dispatch.go  egress.go  migrate.go  repair.go  tracing.go
  internal/
    mapping/  observe/
    service/
      channel.go  contact.go  template.go  route.go  reading.go
      notification.go  announcement.go  preference.go
      internal.go  consumer.go  repair.go
      dispatch/
        server.go  worker.go  slots.go
    biz/
      core.go  model.go  policy.go  catalog.go  grant.go
      template.go  resolve.go  plan.go  recheck.go  verification.go
      work.go  delivery.go  deliver.go  hooks.go  result.go
      personal.go  announcement.go  announcement_schedule.go  repair.go
      dispatch/
        protocol.go  port.go  progress.go  limits.go  material.go
    data/
      store.go  configuration.go  recipients.go  authority.go  repair.go
      intake.go  work.go  dependency.go  batch.go  event.go  reconcile.go
      privacy.go  denial.go  metrics.go  sli.go  inbox.go  announcements.go
      dispatch/
        worker.go  arm.go  queue.go  schedule.go  report.go  evidence.go
      adapter/
        smtp.go  aliyun.go  tencent.go  robot.go  webhook.go
      migrations/
        migrations.go  *.sql
```

| 边界 | 主要接口与约束 |
|---|---|
| `service` | 将 proto、CloudEvents 转领域对象，读取可信主体与租户，调用用例并在边界记录一次错误。后台组件通过 errgroup 跟随应用退出 |
| `biz` | 持有 `Repository`、`Authority`、`GrantLease`、`dispatch.Queue`、`dispatch.Hooks`、`dispatch.Ledger` 等接口。一次材料仅供一个批准的操作，`QUERY` 仅查证。结果用确定未发送、确定拒绝、已受理、已送达、结果未知表达，禁止把普通 error 推断为未发送 |
| `data` | 实现仓储、工作租约、IAM、alarm、rule、凭据与外部适配器。HTTP、TCP、SQL、NATS、proto 映射和 SDK 依赖不进 biz |
| `server` | 按 `units` 构造依赖。开发也不允许两个模式并存。所有拨号器、时钟、队列容量、密钥提供者和策略可注入 |
| 共享边界 | `api/proto/iot/notify/v1/`、`api/proto/iot/event/v1/` 与 `pkg/notifyclient` 保存最小共用契约、规范化摘要编码和测试向量。不得把 notify 仓储、模板执行或厂商 SDK 提取到其他服务 |

## 17. 测试策略

### 17.1 自动化门禁

| 层级 | 重点 | 必须通过的反例 |
|---|---|---|
| 表驱动单测 | 注入时钟、伪授权、确定性随机源。覆盖所有分支和状态迁移 | 语言回退、缺值、非法标签、跨午夜与夏令时、零收件人、目标冲突、授权过期、临近过期、已送达后旧失败 |
| Fuzz | 模板词法、地址规范化、Webhook 签收与厂商 JSON 解码、游标及摘要输入 | 每目标至少 5 分钟，嵌套超限、重复键、非法 UTF-8、缺失的成功码、控制字符和尾随数据无 panic，不产生额外拨号 |
| 契约 | `buf`、proto 样例、权限清单、OpenAPI、事件新旧读者、跨服务摘要黄金向量 | 新加字段不改变旧状态含义。枚举 0 和未知字段不形成授权。旧 push 客户端不订阅新类型 |
| PG 集成 | testcontainers PostgreSQL 17，两副本领取、唯一键冲突、RLS、分区、分区裁剪、凭据轮换 | 每张表跨租户读写和缺少租户均失败。跨 UTC 月界投递、重试和迟到回证仅一个业务键。`notify_platform` 读不到正文和凭据 |
| 消息集成 | JetStream 真依赖与专用 ACL、未知类型、重复 mid、失序结果、崩溃及死信 | 消费事务前退出可重投，提交未 ack 时不重复解析。DOMAIN 缺口可查询。越权发布与裸重放被拒 |
| 出口集成 | 受控 DNS、TLS、中继、协议假服务、连接计数及 egress mTLS | 轮密后旧池不可用，SDK 重试关闭，重定向第二跳零连接，禁止绕过 `pkg/egress`，日志仅含允许字段 |
| 权限与隐私 | API × 主体 × 资源所有者 × 审批人 × 代次 × 租户矩阵 | 任一授权代次改变后即使权限恢复、设备离组重入后即使当前仍在组，未出站旧任务都不能继续。修改电话、拒收后不得继续外发。ALL 与代管主体均读不到他人的站内信 |
| 本人地址验证 | 无管理权限的值班员、混用检查用途、停用后恢复、换址再换回 | 本人可收一次固定挑战，核验后仍无业务外发，显式订阅才可接收。普通检查空权限码、本人检查夹带权限或替代渠道审批均失败。禁用、修订或代次改变后旧挑战既不能发送也不能核验 |
| 联系人批准 | 同一候选并发调用两次、审批事务在任务登记前中断、验证码发送中换址 | 提交者、最后编辑者、摘要不符和旧 `etag` 均不能批准。批准失败时挑战与任务为零。正常路径只发一次，旧批准和旧验证码无法验证新地址 |
| 查证许可 | 可控时钟、1 小时发送期限、跨日证据、失效的授权代次、迟到报告 | 按 §17.2 的边界查证，过期 SEND 绝不再发，查证不延长观察期。授权中断后只做本地对账。重试推进总体上界不能延长旧尝试 |
| e2e | 模拟器、REST、WS/SSE、独立受控终端 | 试跑外发为 0。正式冷柜两条告警转换、两封站内信，重新连接与重放无新增，使用本人的令牌读取告警详情 |

测试没有真实睡眠。应用层用可控时钟和 eventually 驱动状态。单测执行 `-race -shuffle`，biz ≥70%，新增 pkg ≥80%，变更行 ≥80%。集成测试文件带 `//go:build integration`，真实运营商账户只用于下述隔离演练。不得让常规 CI 从环境继承计费凭据。

### 17.2 验收场景与证据

1. **M1 混合负载**预热 3 分钟、稳态 30 分钟、排空 5 分钟。核对 18,000 个逻辑请求及对应的本人站内信，未知、丢失、重发、越权读为零。按来源提交、通知接管、入箱提交、本人接收四个时刻核算 G6。不得只测消费 ack。
2. **A1 告警风暴**仅配置一个站内信目标，关闭二次合并和免打扰。以 20 秒桶核对五份请求的件数 `[800,700,800,800,800]` 及对应的 3,900 个成员引用。每桶只入箱一次，封桶至接管 P99 ≤5 秒，单桶 ≤10 秒。独立租户的 150 封同样完整。
3. **N1 真实送达**按[独立验收矩阵](p3-acceptance.md)分别给九个渠道准备受控收件端、审批和实际计费上限。每个渠道发 3 个不同且不可预测的受控业务标记，其中至少一条真实 rule 动作和一条真实 alarm 动作。每个标记在源动作提交后 10 分钟内于预期终端恰好出现一次。短信、语音还须在首次发送 24 小时内匹配正向厂商回证。最后一次发送后观察 24 小时，重复、错收、意外费用为零。可核对的结果为 9 组各 3/3，共 27 份。缺账户、设备、批准或有效证据登记为未验，既不虚报成功，也不用实际收件人进行容错试验。
4. **状态与隔离**用协议桩把一项固定在 `UNKNOWN`，另一项明确拒绝，第三项成功。并发请求补偿同一修订，只有确定失败项多出一次物理尝试。再将一个慢租户的额度和执行槽用尽，按 M1 健康对照核对其余渠道的成功率与延迟。依赖恢复后，仍符合发送条件的任务 99% 在 5 秒内开始执行。
5. **收件人与内容**同时用用户、角色、部门、当班人命中同一账号，确认为一个目标。10 个同窗请求合成一份摘要，关闭合并后 10 份。换班、跨午夜、退订、撤权、过期、切换两种语言与一种回退、地址重复、同址拒收、公告撤回均单独留测试结果。
6. **故障演练**覆盖 §13 全部提交窗口、重复报告与争议证据、NATS 慢消费、密钥服务失败、月底迁移缺分区、租户轮转与工作租约争用和 PITR。只读记录关联 `root_mid → action_id → notification_id → delivery_id → dispatch_id → attempt_id` 以及去敏收件证据，测试报告禁止包含地址、录音、完整正文、Webhook 令牌和验证码。

**发送与查证分期演练。** 固定通知发生于 `2026-01-01T00:00:00Z`，物理发送于当天 00:30 UTC 开始并获受理，01:00 禁止继续发送。以协议桩和可控时钟运行，关闭测试抖动，逐次断言只有一次 SEND，每个 QUERY 均在本批强复核开始后 1 秒内写出。

| UTC 时间 | 预期 |
|---|---|
| 1 月 1 日 01:30、06:30 | 虽然原发送期限已过，仍可取得只读查询许可 |
| 1 月 2 日 00:30 | 24 小时无回证，状态转 `UNKNOWN`，顶层 `receipt_pending=1`，`reconcile_until=2026-01-04T00:30:00Z` |
| 1 月 3 日 00:30、23:30 | 查证第 48、71 小时档。末档收到可信送达回证时提升修订并清零待核验数。另跑一轮无回证路径 |
| 1 月 4 日 00:30 | 两轮均删除该尝试的敏感查询材料，不再发起 QUERY。无回证路径维持未知，清零待核验数并发布新修订。让协议桩丢弃回流副本模拟缺口，上游反查所得修订及字段与最终状态一致 |

另以同份请求内第二个目标在 00:50 合法重试并实际写出验证聚合。上界推进至 1 月 4 日 00:50，首个目标仍在 00:30 清理。丢失上界变更事件时，上游在原边界反查即可取得新上界。

## 18. 发布与回滚

### 18.1 首次交付

1. 合并已验证的 P2 基线。按[共享契约](p3-contracts.md)先发布描述符、授权目录、IAM 解析和强复检、来源权威查询、push 新类型与订阅校验。未完成授信和独立出站部署前，路由默认禁止公网。
2. `iotctl pg init` 校验已有 `iot_notify` 和基础身份。`notify migrate up` 直连主库执行 goose 的 expand 迁移、公共表、最少 GRANT 和 `Partman.Maintain`。独立 `notify migrate partitions` 每日维护。验证所有子分区 RLS 及角色列权限，放行服务前测试 N−1 读取。
3. `iotctl nats init` 注册 NOTIFY 与 ACL，预建或校验 `notify-send`、`notify-timer` 和来源回执 durable。先启动 notify-api 的读取端、去重、巡检和 worker，再开放 rule、alarm 产生通知。`notify-egress` 启动时仅探测控制通路，不向生产收件人自动发送。
4. 启用本人站内信和公告，完成 M1、权限与断线恢复。外部渠道按测试租户、单渠道、少量已审批租户逐步开放。每个适配器单独通过 N1、网络和费用核对才能开对应开关。观察 ≥30 分钟无意外外发、串租、凭据泄露、超出错误预算或连续积压再扩量。
5. 旧读者、旧任务、旧密钥和旧证据路径均完成迁移后，在后续版本收缩列和权限。`buf breaking` 通过前禁止删除原消息字段或复用编号。

### 18.2 回滚与应急停发

- 先按租户、渠道或全部公网关闭新许可，保留查询、审计、来源回流及已发尝试报告。授权签发与消费同时核对开关。必要时在出口策略拒绝目标并撤销供应商密钥。已提交的外部发送不能撤销，向值班员列出时间窗与未知项。
- 暂停来源新增动作，保留尚未确认的流和数据库事实。等待执行槽排空，应用回滚至兼容 N−1 的镜像，已知旧版无法识别的新状态暂挂。首次交付无旧消费端时保留最小兼容查询及结果处理副本，只关闭生产者。
- 生产只前滚修复 DDL。按 `notification_identity`、`notify_attempt_key` 和厂商流水重建对账，批准后小批恢复确定未发送且未到期的任务。禁止整流回放、删除 durable、刷新业务 ID 或把未知改成未开始。
- 恢复前重跑跨租户权限、出口拒绝、一次许可与一次受控收件，检查积压年龄下降、来源结果修订追平。发现终端重复、范围扩大或未知持续增加时再次停发并保留原始证据摘要。

## 19. 实现任务拆分

下表按开发依赖列出交付和验收范围。协议、共享库与服务实现见 [0244](../0244-p3-contracts.md)、[0245](../0245-p3-platform.md) 和 [0254](../0254-p3-notify.md)。渠道放行仍须独立核验 §17.2 的实际证据。

| 编号与主题 | 前置 | 主要路径与交付 | 验收 |
|---|---|---|---|
| NT-1 契约与身份 | P3 授权、接管和回执语义冻结 | `api/proto/iot/{notify,event,iam,alarm,rule,push}/v1`、`pkg/notifyclient`、`services/iam/internal/data/catalog`。生成代码、OpenAPI、reason、跨服务摘要样本 | `make generate`、`make lint-breaking`、权限清单及新旧事件互读，拒绝同动作变参数 |
| NT-2 模块与数据库 | NT-1 | `services/notify/{cmd,conf,server,internal/data/migrations}`、`go.work`、模块检查与 compose 建库。公共表、RLS、角色、月分区、唯一键和巡检入口 | 两租户全表隔离、缺租户、跨月并发及分区裁剪。平台账号最少授权 |
| NT-3 模板与配置 | NT-2 | `internal/biz/{template,policy,catalog,grant}.go`、管理面 handler、仓储、审计和密钥版本 | 语法 fuzz、双人审批、退役修订、凭据轮换、预览无副作用 |
| NT-4 意图接管与来源核验 | NT-1、NT-2、rule 与 alarm 权威接口 | `internal/service/{consumer,internal}.go`、`internal/data/{event,work,intake}.go`、`pkg/mq`、iotctl 与 NATS ACL | 提交前后退出、伪造和重复请求、流满背压、过期及缺口补查 |
| NT-5 解析与发送策略 | NT-3、NT-4、IAM 与值班快照 | `internal/biz/{resolve,personal,plan,result}.go`、`internal/data/{authority,recipients,batch}.go` | 重叠接收人、空组、扩群、换号、DST、合并封口与预算并发均符合 §6 |
| NT-6 站内信与公告 | NT-5、push PS-N-2 | `internal/{biz,service,data}`、`services/push`、`services/apigw` | 本人可见、首读与标读分离、撤回、断线补查。冷柜双设备链路通过 |
| NT-7 出口安全与许可 | NT-2、NT-4、出口清单 | `pkg/egress`、`internal/{service/dispatch,data/adapter}`、两个独立 server 单元与 NetworkPolicy | 权限负例、实际拨号、重绑定、代理与重定向、租约过期、报告丢失以及无明文泄漏 |
| NT-8 协议与查证 | NT-5、NT-7 | 八个外部适配器、`internal/biz/{deliver,hooks,delivery}.go`、`internal/data/dispatch`、联系人持有证明与测试入口 | §6.6 每个厂商协议正反样本、查证冲突及费用上限。SDK 依赖和许可证检查 |
| NT-9 结果闭环与恢复 | NT-4、NT-6、NT-8 | `internal/data/reconcile.go`、来源重试、定时巡检与手工修复命令 | 只补偿确定未受理项，过期、失权、跨月、PITR 和巡检漏日均有可核对结论 |
| NT-10 部署与观测 | NT-6、NT-8、NT-9 | `deploy/compose`、`deploy/helm/starling`、`deploy/observability`、`docs/ops/runbooks/notify`、`configs/notify.yaml` | 双模式配置校验、`helm template`、`promtool test rules`、SLO 与回滚演练 |
| NT-11 联调验收 | NT-10、P3 验收环境 | `test/{e2e,integration,load,chaos}`、按 [验收文档](p3-acceptance.md) 归档脱敏报告 | M1、A1、N1 及网络防护全部通过。任何未验渠道不可放行 |

## 20. 开放问题

P3 实施采用下列选择。重新评估只能基于可复核的协议或业务变化，不能由适配器自行改变送达定义。

| 原问题 | 已定选择 | 需要重新评估的条件 |
|---|---|---|
| 调用方应等待什么 | 受理与送达分开，发布时验证所有渠道是否能支持目标条件 | 引入能可靠追踪的邮件回证或独立群消息查询 |
| 运营商结果如何进入平台 | 只读主动查证，使用原账号、稳定流水和指定号码 | 需要厂商主动回调且能验证调用者、原始报文、时效和重放边界时，另行评审入口 |
| 外发失败能否自动换渠道 | 不自动换供应商。只有已审批的独立发送分支和来源显式升级 | 有跨供应商的端到端幂等和成本上限依据 |
| 公告是否逐人入箱 | 共享公告加个人已读行，全租户无成员扫描 | 有逐人正式送达和留档要求时另行设计任务与容量 |
| 出站如何部署 | 独立身份、独立网络、只从 API 获取单次材料 | 增加托管邮件平台、区域专用出口或硬件密钥托管时复审 |
| 生产上限如何确认 | 当前数值为 M1/M10 估计和试验阈值。先完成 P3 独立交付门禁 | P5 根据真实字节、尾延迟、峰值及提供商合同重新计算 |

## 21. 评审记录

| 日期 | 评审角色 | 结论 | 核查范围 |
|---|---|---|---|
| 2026-12-27 | 设计编写阶段 | 待评审 | 本文给出 P3 取舍及验收方法。未实施服务、开通厂商账号或开展真实送达演练 |
| 待安排 | 仓库所有者、架构组及相关服务负责人 | 未评审 | 确认接管与核验提交点、授权截止时间、计费边界、受理与送达定义、分区和回滚方案 |

## 附录 A 后续阶段与接入清单

| 编号 | P3 留下的接口与限制 | 承接阶段与验收 |
|---|---|---|
| NT-N-1 | 租户停用使旧授权代次失效，未发任务停止，保留本地对账、删除与去标识化处理能力 | P4 租户注销包含 notify，见[清理与注销](p4-purge.md)第 7.3 节。先停止出站，再按租户清理配置、地址、个人正文与偏好，凭据不可恢复，逐表给出清理回执 |
| NT-N-2 | 通知只引用最小业务标识，接收人不凭通知获得对象权限 | P7 如增加资产相关目标和详情，重验发布者与读者的资产子树范围，不修改历史收件授权 |
| NT-N-3 | 负载估算采用单目标基线，临时外部故障可产生未知 | P5 独立压测多目标扇出、回证账龄与恢复。演练跨月故障和物理收件去重 |
| NT-N-4 | 保留冻结修订与可审查变量 schema | 后续规则包导入只生成草稿。严禁带出端点令牌、地址或审批，目标重新绑定并执行零外发样例 |

跨服务接入时先核对以下差异。P2 的 `pkg/mq.NotifySubject` 第二参数是通用 channel，本服务只传 `request`。旧 NATS 通用用户需撤销，`notify-send` 和 `notify-timer` 按不同流分别授权。push 兼容增加本人类型后，订阅校验应显式判断需要设备的类型，不能继续使用“只要不是任务就必须有设备”的条件。IAM 权限目录更新递增目录版本，`notify:route:use` 单列，内部权限不得进入用户菜单。上线节点和旧副本都要覆盖无权限订阅测试。

P4 新增消费者 `notify-dom-iam`，把口令、多因素认证、外部身份与三员任免的变化直接写入本人的 `SECURITY` 分类站内信，见 [P4 IAM 设计](p4-iam.md)第 9 节。

## 附录 B 示例与对账

### B.1 冷柜提醒模板

样例只展示允许公开的内容，无可用连接信息。两个语言变体用相同的一组变量。`count` 表示来源给出的业务件数，合并摘要另取 `member_count`，二者不能互换。

```yaml
category: ALARM
default_locale: zh-CN
variables:
  - key: severity
    type: INTEGER
    minimum: 1
    maximum: 5
  - key: count
    type: INTEGER
    minimum: 1
    maximum: 1000
localizations:
  - locale: zh-CN
    inbox:
      title: "冷柜告警提醒"
      body: "等级 {{severity}}，共 {{count}} 件，请登录查看。"
  - locale: en
    inbox:
      title: "Freezer alert"
      body: "Severity {{severity}}, {{count}} incidents. Sign in for details."
```

收件语言为 `en-GB` 时先匹配 `en`，首选 `fr` 且路由默认为 `zh-CN` 时选中文。`count=0`、缺 `severity` 或试图引入设备名时编译或渲染失败。对普通单件告警填 `count=1`，对风暴汇总保留来源件数。合并变体中的 `member_count` 由投递器注入，只读且不得由来源覆盖。

### B.2 三个目标的恢复演算

一次通知有站内信、短信和机器人三个不同收件目标。每行是提交后的完整状态。下表顺序只为演示一次合法交错，实际以修订号为准。

| 事实 | 待发 | 受理 | 送达 | 失败 | 未知 | 总结论及可执行动作 |
|---|---:|---:|---:|---:|---:|---|
| 已解析 | 3 | 0 | 0 | 0 | 0 | PROCESSING |
| 站内信已提交，短信返回流水，机器人写出后断开 | 0 | 1 | 1 | 0 | 1 | PARTIAL，短信只查证，机器人不重发 |
| 机器人迟到报告证明受理，短信返回明确失败 | 0 | 1 | 1 | 1 | 0 | PARTIAL，短信已有受理事实。失败发生在受理之后，不能再次发送 |
| 收到旧版本“短信等待” | 0 | 1 | 1 | 1 | 0 | 保留已确认的更高修订，未重发任何分支 |

若首轮机器人实际从未连上，协议栈有确定的未写出证明且自动次数用尽，才允许原服务请求一次补偿。把同一 `expected_revision` 提交两次，最多增加一个物理尝试。全程只有一封站内信，短信仍按首个厂商流水查证。

### B.3 现场排障次序

1. 从来源按 `root_mid` 找动作、授权版本、`notification_id` 与请求 outbox ID。核对 `NOTIFY` 中 `notify-send` 的积压和最早未确认时间，区分来源未发布与已接管。
2. 按通知 ID 从管理 API 读取版本和计数，按目标查看许可时间、提供商是否受理、证据级别、最近一次查证结果和可重试资格。不要求操作员直接查询明文数据。
3. 在 `iot-notify` 看板核对 `max by (channel,kind) (iot_notify_ready_age_seconds)` 与 `sum by (channel,reason) (iot_notify_unresolved)`。用 trace 关联 `notify.Arm` 与 `notify.Report`。只有前者而无后者时优先检查出站进程及回报通路。
4. 验证受理与最终送达所需依据后，再由原服务对符合条件的明确失败项操作。记录修复人、原修订、新修订、动作编号与最终证据类型。结果仍未知时保留原状态并升级值班，不通过手工改表制造成功。
