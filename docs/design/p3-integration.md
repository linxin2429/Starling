# P3 既有服务接入设计

| 项目 | 内容 |
|---|---|
| 阶段与状态 | P3，待评审，2026-12-27 |
| 负责范围 | device、product、iam、apigw、processor、command、script、push，及 connector、pki 的安全样本入口和 data 的资格校验 |
| 设计依据 | [总体设计](../architecture/platform-design.md) §5.9、§6、§10，[P2 数据面](data-plane.md)，[规则调研](rulego-research.md) R1～R7、R9 的测点缺报 |
| 跨服务决策 | [执行与动作](../adr/0049-p3-rule-execution.md)、[信号与交付](../adr/0050-p3-signals-and-delivery.md)、[范围和隔离](../adr/0052-p3-access-and-isolation.md) |
| 实施入口 | [阶段设计](p3.md)、[契约汇总](p3-contracts.md)、[验收设计](p3-acceptance.md)、[改动记录 0239](../0239-p3-detailed-design.md) |

## 1. 背景、目标和边界

设备从 A 组转到 B 组后，下一次上报应按生效时的组别触发告警。A 组旧消息的重投不能启动 B 组的动作。排队的控制指令要在补发前确认仍有权控制该设备。站内信与告警提示各自按接收人和对象过滤。仅在发布时查一次权限无法满足这条链路。

本专题冻结既有服务的增量行为，数值是设计预算与后续验收门槛。比对主线 `58fc39f` 和 `feat/p2@72160c3` 的同路径，两个版本在 `api/proto/iot/` 的差异只涉及 `event/v1/trace.proto`。需要区分已有接口和已实现的后端。

| 基线 | 核对到的行为 | P3 验收目标 |
|---|---|---|
| [device](device.md) D-N-25、D-N-28、Q4 | 两版均有 [TargetScope](../../api/proto/iot/device/v1/types.proto)、[ResolveDeviceTargets](../../api/proto/iot/device/v1/internal_service.proto) 和静态成员表。成员增删只变更人数。P2 补齐模拟注入 | 正常负载下分组及属性变更提交后 10 秒内所有就绪副本生效。断档显式暂停。模拟消息无业务写入 |
| [product](product.md)、[iam](iam.md)、[apigw](apigw.md) | P2 已扩充内部调用方和北向路由。IAM 的 [4 个内部方法](../../api/proto/iot/iam/v1/internal_service.proto) 仍无法用用户 ID 复核长期授权 | 发布后收权、停用后快速复启、跨租户请求、密钥轮换均有反例。失权后新一批派发被拒 |
| [processor](processor.md) 与最新值 | P2 的 `timedEvent` 按报文或批次分组设置 backfill，`PropertyPoint` 只有字段 1～3。`pkg/latest` 的普通值不保存来源资格 | 新旧点夹杂时只让合格点影响控制。回填与旧值不能通过跨设备条件、缺报续期或周期聚合间接触发动作 |
| [command](command.md) C-N-2 | 主线有 [北向契约](../../api/proto/iot/command/v1/command_service.proto)。P2 的 `internal/biz/create.go` 先查重，`dispatch.go` 有首次、重试、上线补发与扫尾路径，`internal/data/publisher.go` 给每次状态变化分配独立 outbox ID | 同一业务动作只建一条指令。能查明响应丢失、未确认、迟到与重复事件的结果 |
| [script](script.md) S-N-1 | 主线 [ScriptRef](../../api/proto/iot/script/v1/internal_service.proto) 与 P2 的 `internal/biz/script.go` 均按产品建键，P2 在 `internal/data/source.go` 核对摘要 | 规则脚本独立建键、限额和熔断。重投复用首份已提交的转换结果 |
| [push](push.md) PS-N-1、PS-N-2 | [realtime.proto](../../api/proto/iot/push/v1/realtime.proto) 只有四种更新。P2 的 `internal/data/realtime.go` 对非任务消息尝试解码设备事件，`internal/biz/access.go` 只认三类任务 | 健康连接下告警提交至客户端收到提示 ≤ 5 秒。无权限、设备不可见或非接收人均收不到 |

[调度](p3-scheduler.md) 与 [数据查询和导出](p3-data.md) 单列设计。Q4 选择整体后移，P3 发布时拒绝影子写入。D-N-8、Jobs、网关拓扑和注销清理归 P4，见 [P4 设计](p4.md)。资产指标与围栏在 P7，离线规则包在 P8。保留 R9 的缺报判断，效果确认、跨流关联、R8 的可移植规则包不进入本次验收。

## 2. 架构与信任边界

实线为调用和主数据流，虚线为异步事件。北向 HTTP 与托管订阅 WebSocket 使用独立入口。

```mermaid
flowchart LR
  subgraph north["北向边界"]
    APP["签名应用"] -->|"HTTPS"| GW["apigw"]
    APP -->|"WSS 单次票据"| WS["rule-eval 订阅入口"]
    USER["用户"] -->|"HTTPS"| GW
    USER -->|"WebSocket 或 SSE"| PUSH["push"]
  end
  subgraph source["既有权威服务"]
    IAM["iam"]
    DEV["device"]
    PROD["product"]
    PROC["processor"]
    DATA["data-api"]
    CMD["command"]
    SCRIPT["script-runner"]
  end
  subgraph business["P3 业务服务"]
    RULE["rule-eval 控制面及后台派发"]
    ALARM["alarm"]
    NOTIFY["notify-api 与 worker"]
  end
  subgraph bus["NATS"]
    DOM[["DOMAIN"]]
    EVT[["EVENTS 分区"]]
    RT[["core rt"]]
  end
  GW -->|"gRPC"| RULE
  GW -->|"gRPC"| ALARM
  GW -->|"gRPC"| NOTIFY
  WS -->|"本服务鉴权"| RULE
  RULE -->|"权限复核"| IAM
  RULE -->|"快照及增量"| DEV
  RULE -->|"配置与物模型"| PROD
  RULE -->|"规则聚合与归档核对"| DATA
  RULE -->|"动作"| CMD
  RULE -->|"批量转换"| SCRIPT
  NOTIFY -->|"接收人"| IAM
  DEV -.->|"范围变更"| DOM
  IAM -.->|"吊销提示"| DOM
  DOM -.->|"失效"| RULE
  PROC -.->|"逐点资格"| EVT
  CMD -.->|"指令状态"| EVT
  EVT -.->|"本地匹配"| RULE
  ALARM -.->|"告警提示"| RT
  NOTIFY -.->|"站内信提示"| RT
  RT -.->|"按租户订阅"| PUSH
```

- 各服务由 `server` 装配。传输层从已验证主体或经校验的消息建立调用上下文。biz 定义范围、授权与派发端口，data 实现 gRPC 客户端、PG、outbox 和订阅。禁止服务互相 import 或绕过公开契约读取对方表、Valkey 键。跨设备最新值只经 `pkg/latest` 的受限只读接口取得。
- 分区消费只用本地已就绪的索引和范围版本。冷启动、权限续租、模型刷新、脚本转换、命令派发和对账在独立后台工作池执行。禁止逐条 EVENTS 回源。脚本转换安排在意图持久化后、外发前。
- 内部方法统一使用 `iot.<svc>.v1.InternalService`，无 HTTP 映射。调用前清除上游令牌，使用本服务签名的短期令牌和网格 mTLS。iam 受众为 `iot-internal-iam`，其余为 `iot-internal`。校验 kid 与服务名、`internal: true`、`PRINCIPAL_TYPE_SERVICE`、权限码与 `internal.callers`。每批单租户，租户只取自验证后的主体、意图或可信事件，核对资源归属后在租户事务启用 RLS。
- 按 [API-80～83](../standards/api-design.md) 在变更、批量方法提供 `request_id`（OPTIONAL、UUID4）。内部有副作用的调用首次派发前固定 UUIDv4，重试原样复用。服务端按租户、方法和请求 ID 保留 24 小时结果。机密响应只保留摘要和完成标志。重复请求核对调用者和规范请求摘要。同键异内容拒绝，处理中返回冲突。批量只读复核调用方不填写该可选字段，每次取最新快照。业务主键、事件 ID、动作 ID 使用 UUIDv7。
- protovalidate 约束非零枚举、UUID、长度、数量、oneof 及互斥关系。非法请求返回 `INVALID_ARGUMENT`，功能越权返回 `PERMISSION_DENIED`，对象越权与不存在同为 `NOT_FOUND`。变更设 `audit=true`，业务表、审计、需可靠交付的事件同事务写入。审计保留主体、目标、版本、摘要和结论。按 [错误规范](../standards/error-codes.md) 登记 reason 与中英文模板。

## 3. IAM、授权与租户停用

### 3.1 主体和对象

| 操作 | 最低边界 | 复核点 |
|---|---|---|
| 草稿、查看、纯试跑 | 具有对应 RPC 权限及每个源、条件和依赖的对象权限。受限范围只能读取可见对象 | 每次调用。试跑取固定样本，外发端口全部替换，见 [规则服务](rule.md) |
| 发布、启用、回滚、批准长期外发、重试业务动作 | 本租户直接登录的 USER、`DATA_SCOPE_ALL`，排除平台代租户、APP 和 SERVICE。验证对应写权限与编译出的源读、依赖和动作权限 | 申请时、异步激活前、每批派发前。创建者与授予运行权限的用户可不同，后者取完成授权的操作者 |
| 托管绑定、规则子调用、通知、转发 | 意图保留源授权引用、执行版本、目的地版本与授权主体。每段授权均有效才派发 | 受理时验证上游身份与归属，发送前核对本地启停状态与每段授权。禁止以服务身份替代原授权 |
| 人工触发、入站 Webhook | 人工入口按用户权限。Webhook 仅允许经签名的 APP，绑定指定规则、应用和输入 schema | 触发方额外验权。目标、子规则、收件路由、脚本和外部地址由已授权版本确定 |
| 导出、下载与查询 | 所属业务读权限和数据范围，导出另验导出权限。业务要求 ALL 时从严 | 创建任务时固定范围与对象集合上界，各步和签发前重查。已生成文件含失权对象时整份拒签 |
| 托管订阅读取 | APP、`DATA_SCOPE_ALL`、指定组 ACL 和对应消费权限 | 每次 HTTP 调用、WS 握手及续租、出队前。发布与消费分别验证 |
| 推送与本人站内信 | 复用 push 登录用户与会话校验，站内信仅本人。设备、平台告警、任务分别授权 | 订阅、权限变化、写出前按会话代次核对，见第 8 节 |

权限清单由编译器从计划确定，取并集、排序去重、纳入版本摘要。例如读取分组设备属性并设置设备，需要规则发布对应权限、`device:deviceGroup:read`、`device:device:read`、`data:property:read`、`product:thingModel:read` 和 `command:property:set`。调用服务、M2M 分别追加 `command:service:invoke`、`command:message:send`，使用通知路由追加 `notify:route:use`。下游按动作类别校验最低必需码，拒绝缺项或客户端自报的通配权限。

受限查询将 `DATA_SCOPE_DEPARTMENT_AND_BELOW`、`DEPARTMENT`、`CUSTOM` 的部门 ID 或 `SELF` 的 `creator=user:<id>` / `app:<id>` 装入既有 `TargetScope`，未指定时空集。每批最多 1,000 个明确 ID 调用 device，先过滤再计数、分页和统计。要求整批可见时逐 ID 比对。冻结部门子树时保存当时实际可见的设备集，旧根部门重新展开可能扩大范围。签发和导出时要求 device 强复核部门树，见第 4 节。

### 3.2 权威复核接口

`iam.BatchCheckGrants` 需要 `iam:grant:batchCheck`，调用者限 rule、alarm、notify、command 和 data 的授权工作进程。外网进程经本服务内侧取得单次派发许可，不取得 iam 服务令牌或角色目录。

| 字段 | 定义 |
|---|---|
| 请求 | `tenant_id`、`checks[1..100]`、可选 `request_id`。每项含批内唯一 `check_id`、`principal_type`、`authorizer_id`、`purpose` 和权限集合。常规 `PERMISSIONS` 必须有 1～64 个业务码，唯一的空集用途见下文。APP 必填 `access_key_ref` 与 `app_revision`。初次授权可省略 `expected_epochs`。续租和派发时每项必传原授权的 `expected_epochs{tenant_epoch,principal_epoch,grant_epoch}`，三项同时存在且为正。只接受当前调用方登记的业务码 |
| 响应 | `tenant_id, enabled, tenant_epoch, grant_epoch, tenant_revision, pv, org_tree_version, checked_at`，按输入顺序回 `check_id, purpose, allowed, principal_epoch, scope, department_ids, uv, app_revision, expire_time`。部门 ≤ 50 个，`expire_time` 限制有过期时间的密钥。拒绝项不回范围和角色 |
| 权威读取 | 主库同一 REPEATABLE READ 快照读 tenant、tenant_setting、有效主体、角色及组织关系。合成逻辑复用 iam，权限匹配复用 `pkg/authz`。USER 验未删除、在用和 `iam_user.authz_version`。APP 验负责人、应用状态、套餐 open_api、角色与 scopes 交集、密钥归属与有效期、应用修订 |
| 失败行为 | 默认 deadline 1 秒。超时、漏项、重复或错序、版本缺失、未识别范围和租户不符均不给许可。按租户退避，过载返回 `RESOURCE_EXHAUSTED`，无写入。超过 64 码拆分时，全部快照的主体、租户和授权版本必须一致，否则整批重查 |

**本人联系方式验证。** 仅 notify 内侧可使用 `purpose=SELF_ADDRESS_VERIFY`。请求限一个直接 USER，无代租户、APP、资源选择器或权限码。初次登记只能从已认证的本人取 ID。iam 在主库核验租户、用户归属与启用状态，并返回三项代次及 `scope=SELF`，不返回部门和资源权限。派发与核码时必须等于原身份和三代次。缺用途、空的常规权限集合、混合两种用途的批次、目的不符的响应均拒绝。不得将结果用于资源管理、路由审批或发布规则。

本人挑战另按 §3.3 单独解析同一 USER 的 EMAIL 或 PHONE，保存 `user_revision=revision` 和地址指纹。核对授权与地址时都用当前主库，用户修订或指纹不符即作废，包括换址又换回。固定模板、渠道审批、预算与发送许可另以获准渠道的授权复核，不能用该通路给其他目标发送。外部联系人继续按[通知设计](notify.md)执行独立审批。

长期授权记录 `grant` 包含 `tenant_id, authorizer_id, principal_type, required_permissions, scope_snapshot, tenant_epoch, principal_epoch, grant_epoch` 和关联业务版本，保存当时 `uv,pv,org_tree_version` 供追溯。不存 JWT、SK 或会话 Cookie。普通登录、刷新和登出不改变三项代次。即时令牌授权版本仍按 [IAM 版本规则](iam.md) 独立维护。

| 权威列 | 必须在原变更事务内递增的情形 | 恢复和失效范围 |
|---|---|---|
| `tenant.tenant_epoch` | 租户由 active 变为 disabled，同时更新 `sessions_not_before` 和 `revision` | 整个租户。恢复启用只推进既有修订，不归还原代次。`TenantStateChangedPayload` 和 `TenantState` 兼容追加 `tenant_epoch`，旧消息缺值只触发复核 |
| `iam_user.principal_epoch`、`app.principal_epoch` | 主体停用、删除、部门或数据范围变化、移除角色、撤销权限。APP 另含负责人更换、收窄 scopes 及撤销密钥。用户状态或部门影响其负责的 APP 时，同事务推进这些 APP 的代次，无法证明影响范围时推进全租户 `grant_epoch` | 该主体的全部授权。复启、归还角色和扩大权限不会恢复旧代。APP 的密钥引用、有效期和应用修订还需单独匹配 |
| `tenant_setting.grant_epoch` | 共享角色权限或范围收缩、删除角色、部门树变化、套餐及 feature 收缩、内置目录升级撤权。无法证明原授权连续时也推进，包含无法局部判定的批处理 | 保守暂停整个租户的既有授权，其他租户独立。即使一轮轮询内连续撤销又恢复，最终权限相同也不恢复旧授权 |

- 三类列均为 `bigint NOT NULL DEFAULT 1`，检查值大于零。按 [IAM 现有版本更新](../../services/iam/internal/data/versions.go) 的串行规则加锁，涉及租户配置和主体依赖时统一先锁目标租户的 `tenant_setting`，再锁平台租户记录或主体及引用行。各行按 ID 固定顺序更新。同一事务的同一列只需原子加一，回滚不生效。审计记录原因和变更前后代次。禁止离线覆盖或计数回绕。
- 申请、异步激活、排队、重试、定时、订阅和写出均绑定原三代次。授权链逐个主体冻结。复核时 IAM 在同一快照比较三项，调用方也核对响应及当前权限。任一项缺失、不等或回退均不得放行。调用方不能把复核响应中的新值回填到原意图。失权版本暂停，旧代未发意图终止或隔离，重新授权只能生成新版本和意图。已提交状态和实际回执继续收敛。涉及外部只读查证时，限定原账户、流水与查证授权，禁止借对账发起新投递。
- `ResolveAccessKeyResponse` 兼容追加 `access_key_ref=app_access_key.id`、`app_revision=app.revision`。apigw 为 APP 内部主体增加 `ak_ref,app_rev` 声明，经 `pkg/principal`、`pkg/authn` 签验。缺字段的旧令牌只能用旧接口。轮换按旧密钥自身失效时间裁剪。用户侧不得注入替代声明。
- 每个副本经 `pkg/mq/broadcast` 订阅 `dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`，持有 APP 能力的副本另订阅 `dom.iam.app.changed`。只令缓存失效，禁止用广播授予权限。按租户、主体、三代次、密钥引用、业务版本和权限摘要隔离。从发起复核起租约最长 5 秒，每 2 秒主动续租，过期、重连或 slow consumer 时作废。在途响应早于本地失效代次时丢弃并重查。
- 5 秒租约用于本地匹配与连接。同租户、主体、三代次、密钥引用、应用修订与权限清单完全一致时可以合用一个 IAM 检查项。各业务版本仍分别核对启用状态、范围、目标修订和授权代次，不能共用业务结论。实际派发前由后台按批发起新检查，每次只给已领取的一批具体动作放行，许可从发起强复核到写出开始最长 1 秒，过时重查。授权成功至外部实际接收之间仍有在途窗口，已发请求无法撤回。记录复核时刻、意图、开始写出时刻和最终状态。未知结果转对账。

**授权租约的状态转移**由授予者及租户版本共同决定。

```mermaid
stateDiagram-v2
  [*] --> Checking
  Checking --> Active: 主库确认同代并有权
  Active --> Checking: 租约到期或失效广播
  Checking --> Paused: 依赖故障或快照冲突
  Paused --> Checking: 退避后重新复核
  Checking --> Revoked: 主体失权或任一代次变化
  Active --> Revoked: 本地撤销业务版本
  Revoked --> [*]: 旧授权结束
```

### 3.3 通知收件人

`iam.ResolveNotificationRecipients` 仅授权 notify 内侧 worker，权限 `iam:notificationRecipient:resolve`。不开放北向批量查询，不放宽 `BatchGetUsers`。

1. 只接受同一租户的 1～64 个 selector。单项 oneof 为 `user_id`、`role_id` 或 `department_id`，仅部门可带 `include_descendants`。另带 `requested_fields=NONE/EMAIL/PHONE` 和可选 `only_user_ids`（最多 500 个）。不接受任意查找条件、全租户遍历或外部地址。
2. 主库一次只读快照检查租户和组织关系，排除禁用、已删除用户。按用户 ID 去重后取前 501 人，超 500 整批拒绝。通过上限检查后才与 `only_user_ids` 求交，重试不得扩大原收件人集合。
3. 返回租户状态、`tenant_epoch`、按用户 ID 排序的 `user_id, revision, matched_selector_indexes` 和仅所请求的联系方式。缺联系方式返回不可用状态。iam 用 `pkg/crypto` 解封对应字段，标为 `SENSITIVITY_PII`，禁止进入事件、日志和追踪。调用只审计业务引用、选择器种类、数量与结果。值班组由 alarm 解析，偏好、语言和去重归 [notify](notify.md)。

### 3.4 平台安全样本

认证失败、连接抖动、证书将过期、配额逼近的阈值和清除条件归 [alarm](alarm.md)。仅有可信租户归属的计数进入 `dom.iam.security.sampled`、`dom.device.security.sampled`、`dom.pki.security.sampled`，P4 增加配额用量的 `dom.data.security.sampled`（[配额与计量](p4-quota.md)第 9.4 节）。各自 PG 的 outbox 发布 `DomainEvent`，载荷为 `iot.event.v1.SecuritySample`，由 `rule-security` 消费。未知租户、平台根 CA 只进运维指标。

- connector 没有业务 PG，按启动实例 `boot_id` 与已知租户汇总 1 分钟的 MQTT 认证失败及短连接。独立工作池调用 `device.ReportSecurityWindow(tenant_id, window_start, window_end, boot_id, auth_failures, short_sessions, complete, request_id, retired)`，权限 `device:security:report` 只给 connector。计数非负，按 UTC 分钟对齐。窗口封桶时固定 UUIDv4 请求 ID、计数和退场标记，进程内限时重试。仅在无活动会话且连续第 5 个完整空闲零桶封口时允许 `retired=true`。未提供退场标记的旧客户端按仍参与处理。实例重启换新 boot_id，不重构丢失的计数。device 在窗口结束 30 秒后汇总，按租户和启动实例去重。源中断、缺桶、晚到和覆盖不完整不得推导恢复。采样故障不阻断设备认证。
- iam 按已知租户统计登录失败，device 从本库用量和生效配额取数，pki 读取租户叶证书状态，吊销或替换时给原证书 ID 发解除样本。固定 `kind, scope, subject_id, window_start, window_end, value, limit, complete, resolved`，不得带账号、IP、凭据、设备密钥或伪造设备 ID。同一来源、对象、类型和窗口只生成一次 outbox 事实。平台监控面保留独立故障告警。

## 4. 设备范围和产品模型

### 4.1 设备变化如何编号

[现有分组写路径](../../services/device/internal/data/group.go) 的成员增删只更新 `member_count` 和过渡列 `member_count_v2`。[设备删除](../../services/device/internal/data/device.go) 也会物理移除成员并扣减人数。沿用分组 etag 会漏掉这些变化。新增租户内连续的 `scope_seq`，保留原有设备 revision、分组 etag、认证吊销水位和连接 epoch 的独立含义。

1. 建设备、批量导入、更新标签、昵称和部门、启停、软删除及产品删除清理，分组创建、改条件、成员实际增删和删除，均写范围变化。未实际变更、仅查密钥、轮换凭据、连接状态和位置变化不推进序号。设备 ID 永不靠名字复用。
2. 保持原设备、分组、成员和配额加锁顺序。已有业务写完成后，最后按租户锁 `device_scope_clock`，空行先以 `ON CONFLICT DO NOTHING` 建立。每个有变更的事务仅一次条件更新 `head_seq=head_seq+1 RETURNING head_seq`，随后只追加本次变化、outbox 与审计，严禁再获取设备锁或发 RPC。事务回滚不留洞。`changed_at` 取注入时钟与前条时间加 1 微秒的较大值，只用于观测。它不代表数据库精确提交时间。
3. 按 `(scope_seq,ordinal)` 保存变更前后稳定列或成员增删操作，`ordinal` 从 0 连续递增，随记录带 `part_count`。批量导入沿用已有分批事务。设备删除只写设备墓碑，规则侧通过反向索引失效该 ID 的静态关系。整组删除只写组墓碑，禁止对十万成员逐行发消息。墓碑保留旧版本的逻辑关联，供历史决定查询。
4. 每次事务按涉及的实体种类追加失效提示。两类提示可能乱序、重复或全部缺失。rule-eval 每个副本通过 [MQ-19](../standards/messaging-nats.md) 的 core 广播订阅，只安排后台追赶，不用广播内容替换授权或变更索引。P3 不为它们新增 durable，禁止给 data-api 这两个提示的直接发布权。P4 的持续型任务另用 `command-dom-device` 消费，只把其中的设备 ID 当作候选，回源判定，见 [Jobs 设计](p4-jobs.md)第 5.10 节。

| subject 与 ce-type | `DomainEvent.payload` | 载荷约束 |
|---|---|---|
| `dom.device.device.updated`，`iot.device.device.updated.v1` | `iot.device.v1.DeviceUpdatedPayload` | `scope_seq, changed_at, device_ids, changed_fields, full_refresh`。列名仅枚举类别，标签只含键。ID ≤ 500，超预算仅发范围失效 |
| `dom.device.group.members_changed`，`iot.device.group.members_changed.v1` | `iot.device.v1.GroupMembersChangedPayload` | `scope_seq, changed_at, group_id, kind, added_ids, removed_ids, full_refresh`。单组成员实际变化合计 ≤ 500。动态条件变化发定义失效，整组删除发墓碑提示 |

两类信封均取 `aggregate_type=device_scope, aggregate_id=tenant_id, aggregate_version=scope_seq`，每条消息使用独立 outbox ID。`DomainEvent.type` 为对应的 `device.device.updated` 或 `device.group.members_changed`。按序列化大小控制在 64 KiB 内，禁止在提示中放标签值、完整 DSL 或人员资料。写入权归 device。设备删除所引起的跨组变化由设备墓碑统一表达。消费者按日志追赶，不能因为两条消息共用序号而漏应用事务的一部分。

### 4.2 读模型与时间边界

扩展 [device 内部接口](../../api/proto/iot/device/v1/internal_service.proto)。前三个方法只向 rule 开放 `device:ruleScope:read`，deadline 2 秒，每页编码后 ≤ 3 MiB。所有列表以签名游标做键集分页，绑定租户、查询维度、起点、终点和最后完整键。超过 15 分钟作废，禁止跨租户续用。

| 方法 | 请求与响应 | 约束 |
|---|---|---|
| `ListRuleScope` | `tenant_id, section=DEVICE/GROUP/MEMBER, page_size, page_token`，返回 `base_seq, rows, next_page_token` | 先读主库 `base_seq=S`，按 section 依次扫描。设备 ≤ 256 个/页，组 ≤ 500 个/页，静态关系 ≤ 1,000 对/页。每页独立短事务，后续 section 的令牌由上一段末页签发 |
| `ListRuleScopeChanges` | `tenant_id, after_seq, through_seq, page_size, page_token`，返回 `floor_seq, through_seq=H, head_seq, changes, next_page_token` | 第一次省略终点，由主库固定 H，只读 `(after_seq,H]`，每页 ≤ 256 行。跨页事务要收齐 `part_count` 才交换索引。起点早于已清理水位或途中缺项返回 `FAILED_PRECONDITION`，重新建模 |
| `BatchGetRuleScope` | `tenant_id, device_ids[1..256], group_ids[0..32]`，返回同一主库快照的 `scope_seq, devices, groups, membership` | 单点或小批修复、派发前查来源与目标，按请求顺序返回可见性和成员位图，缺失对象禁止再发。只读局部响应不能推进全量水位 |
| `ResolveDeviceTargets` | 追加可选 `require_current_scope=9, expected_org_tree_version=10, include_connectivity=11`。原有 `scope` 和四种目标语义不变 | 原权限 `device:deviceTarget:resolve` 增加 rule、alarm。要求强校验且范围涉及下级部门时，绕过展开缓存调用 `iam.ExpandDepartments`，版本不等重查授权。P3 的受限历史查询、导出与签发均启用。响应追加 `DeviceTarget` 的 `optional bool disabled=4`、`google.protobuf.Timestamp create_time=5` 和 `DeviceConnectivity connectivity=6` |

`DeviceTarget` 在可见性过滤后才回启用状态和创建时间，二者与身份在同一主库快照获取。P2 的 `internal/data/internal_targets.go` 已在流式和批量路径读取 `device.created_at` 填充 `biz.DeviceTarget.CreatedAt`，需补齐 disabled 的查询与扫描，并在 `internal/service/internal_targets.go` 明确序列化两字段。旧响应不能用零值推断在用或早已存在。控制依赖缺失时阻断。data 按 UTC 毫秒向下取整创建时间，用于核实连接状态的历史前缀。旧前缀超出保留期时优先使用 [data](p3-data.md) 保存的可信检查点。缺乏连续证据的区间记 UNKNOWN。

`ResolveDeviceTargets.include_connectivity=true` 仅开放给 data 的明确设备 ID 批次，要求 `require_current_scope=true`。按当前权限在同一快照左联 `device_connectivity`，为已授权目标给出 `DeviceConnectivity{state,epoch,change_time}`。对象存在且 `state=UNSPECIFIED,epoch=0` 并且无时刻，专指已查明无连接记录。整个字段缺失、只给部分状态或读错均为未知。P2 数据库按 `(epoch,online=1/sleeping=2/offline=3)` 合并。切换时封上行并排空包括 `device-status` 的在途输入，只给可核对的切换后区间建立基线。禁止从当前在线状态倒推旧历史。

在独立的规则目录查询中，仅 `BatchGetRuleScope` 可设 `include_connectivity=true`，额外返回同一主库快照的 `DeviceConnectivity{state,epoch,change_time}`，供后台在离线动作派发前核对最新已防抖状态。缺失为 UNKNOWN，禁止推断离线。普通设备投影只含 `device_id, product_id, product_key, device_name, display_name, department_id, tags, disabled, revision`。分组投影只含 `group_id, type, filter, revision`。不返回凭据、位置或当前会话。动态组沿用 `protocol/dsl` 的优先级、缺值和比较语义，P3 只接受 `name, product_key, device_name, display_name, department, tags.*`，不接受嵌套组。P4 增加设备上报标签 `reported_tags.*`（[设备数据与文件](p4-device-ops.md)第 5.7 节）。`state` 依赖连接热变化，`firmware_version` 的数据在 P4 提供，但版本变化不写范围日志（[OTA](ota.md)第 6.10 节），两者都不能用于规则范围。引用这些字段时拒绝发布，已绑定分组改成不支持的表达式时暂停关联版本。在线、离线由 STATUS 触发器处理。

**快照与增量的交叉**由一个租户序号和 rule 自己的生效时间处理。

```mermaid
sequenceDiagram
  autonumber
  participant D as device 主库
  participant B as DOMAIN 广播
  participant R as rule 目录维护者
  participant E as 各评估副本
  R->>D: 读 S 并分页取设备、分组与关系
  D->>D: 并发变更提交为 S 加 1
  D-->>B: outbox 发布失效提示
  B-->>E: 标记待核对
  R->>D: 末页之后固定 H 并重取 S 到 H 的变化
  D-->>R: 返回有序变更及结束水位
  alt 连续且完整
    R->>R: 按对象覆盖并在本库提交区间和目录代
    E->>R: 读取本服务已提交的目录
    E->>D: 核对变化水位
    E->>E: 原子切换本地索引
  else 缺页或版本回退
    R->>R: 记录缺口并重建
    E->>E: 暂停受影响的判定
  end
```

- 副本先安装广播，再从本服务目录装载已生效区间。首次建模从 S 开始扫描，末页后才固定 H。按日志顺序将完整后像覆盖到扫描结果，删操作用墓碑，成员使用集合增删。即使扫描页已读到中途的新值，重放到 H 后各键均以最后一次绝对操作为准。最后剔除指向已删除设备或分组的关系。首次激活从这一完整视图开始，不追溯启动前的消息。
- 每个租户由一个目录维护者推进。它先在事务外拉连续增量、按变更标签键和分组反向索引重新计算，再用预期旧 `scope_seq` 与 `catalog_generation` 条件提交。多个候选并发时只有一个提交成功。新成员段的 `effective_at` 由 rule 目录事务确定，单调且不早于上段。保留半开区间、对象段和已决定输入，历史匹配按可信 `receive_time`。成员移出时关闭旧段，取消等待、停止未派发处置，重入开新段。离组不伪造阈值恢复。
- 其他副本复用同一目录时间线，每 2 秒按活动租户核对一次 `ListRuleScopeChanges`，广播可提前唤醒。同一租户仅一个检查在途。发现缺口先标记该租户范围不可判定，等目录追到目标水位再换入。水位租约从最近一次一致核对的请求开始时计 10 秒，重连、慢消费者或版本倒退立即失效。未知范围按 [规则重试语义](rule.md) 保留待处理输入，不推进窗口，不判无匹配。最新归属不满足时禁止实际派发。
- 增量日志保留 7 天。超保留或 PITR 回退要清除暂存、重取基线、对账历史区间，标记无法证明的缺口并隔离其输入。禁止用恢复后的成员填补历史。受影响租户停止新派发直到核实，不影响其他租户。正常 10 秒预算分配为探测 2 秒、追赶与目录提交 5 秒、分发与换入 3 秒，按源事务提交到最后一个就绪副本生效实测。

### 4.3 逐段复核来源与目标

`scope_seq` 是租户变化进度，无法标识同一设备的多次加入。rule 目录给每个持续有效的成员区间分配一个不可复用的 UUIDv7 `membership_segment_id`。区间维度至少含租户、绑定及修订、选择条件、设备。按明确 ID 或产品选择时也为设备启用和归属建立区间。无设备的触发及外部目标分别核对其业务版本和权限，不伪造设备段。

1. 目录按 `scope_seq,ordinal` 逐项处理。单次拉取即使收齐了同一设备“移出、重入”两笔变化，也先永久关闭旧段、登记撤销，再分配新段。相同生效时刻按序号及行号排序，时间边界取最后一次变化后的集合。零时长中间段不参与匹配，撤销证据仍保留。禁止只比较一批首尾的成员位图。首次全量建模只为已确认的当前成员开段，重建时无法证明连续的旧段全部失效。
2. 创建执行或等待时同时冻结来源和已知目标的原区间。条件分支中后续才确定的具体动作，仍从原决定的目标集合与区间取证，不可在等待结束后按当前集合重选。每项存 `role, binding_id, binding_revision, selector_id, device_id, membership_segment_id`，角色区分来源和目标。跨设备条件及子调用连同上游证据累积传递。批量动作逐目标冻结，汇总按全部依赖冻结。动作和派发意图引用不可变凭据清单及其摘要，不接受调用者临时改填。A 触发 B 时必须分别检查 A 和 B。
3. 每个具有设备依赖的动作派发前，rule 在事务外按租户调用 `device.BatchGetRuleScope`，强读设备、关系、启停与同一主库快照的水位 H。相关组按原选择条件重新计算。多批拆分时必须取得相同 H，不一致则限时重读。核对本服务主库目录已连续覆盖到 H。落后、断页或恢复中先停止发许可，唤醒后台增量追赶，追齐后发起新的强读。目录已超过 H 时同样重新取快照。不得直接用局部查询结果提升目录水位。
4. 在短事务核对每项仍是原成员段、该段当前有效、已知变化中不存在待生效的移出、停用或撤销。知悉撤销时立即阻断，不等目录切换时间。核对授权时使用同一意图的三代次和当前版本，许可限一次尝试，从最早一次强读起最长 1 秒。发现更新水位、撤销、过期或工作租约变化时作废。判定未知则退避，已关闭的原段不能靠重入恢复。实际写出后的并发撤销只可记录与对账。
5. `rule.AuthorizeCommandDispatch`、`rule.AuthorizeSinkAttempt`、`rule.CheckNotificationAuthorization` 及订阅发布、交付使用上述路径。命令、sink 和 notify 不得跳过来源检查直接凭当前目标有效性发送。设备告警的 `ApplySignal` 携带原成员段，`alarm.CheckNotificationAuthorization` 通过 `rule.CheckManagedObjects` 核对每个原对象，SCENE 和实际处置复核时必须随 `device_ids` 同序携带 `action_ids`，逐项比对 `in_scope,scope_revision,membership_segment_id,authorized`。每次最多 500 台，rule 内部遵守 device 的批量上限。原信号来自跨设备执行时，按持久化的原动作核对全链。任一依赖断代则整份通知停止派发，禁止删除失效成员后按原摘要外发。

### 4.4 产品和模拟事件

- 只为 rule、alarm 增加 [product 内部方法](../../api/proto/iot/product/v1/internal_service.proto) 的 `product:productConfig:resolve`、`product:thingModel:resolve`。使用 `ProductRef{tenant_id,product_id}`。先查已发布配置，固定 `revision, thing_model_version, script_version`，再以显式正版本调用 `ResolveThingModel`，校验 `content_sha256` 并用 `tsl.ParseCanonical` 解析。没有已发布模型或脚本时，拒绝依赖它们的计划。禁止取得 `productSecret`、产品脚本源码和存储 DDL 权限。
- 发布预检覆盖属性类型、单位、可写性、事件参数、服务同步性、Topic 类方向与通配语义。冻结依赖的标识符和类型签名。`pkg/productclient` 订阅 `dom.product.product.changed` 失效并在后台刷新。物模型新版本不自动改写旧计划。新增无关字段允许继续，单位、范围、事件等级或 Topic 授权改变时先暂停受影响绑定并报告原因，重新发布后再启用。删除和版本回退需向主库重查，摘要不一致一律隔离。物理下发前复核当前产品状态和最新输入约束。
- [DeviceEvent](../../api/proto/iot/event/v1/device_event.proto) 的 PROPERTY 已有 `thing_model_version`，EVENT 目前没有。PROPERTY 按实际版本复核依赖，未知或缺失版本不能猜作最新。EVENT 使用发布计划声明的模型投影和字段校验，不从设备报文接收模型或授权声明。RAW 的 `script_code=6800/6801/6802` 时禁止把转换失败的 `content_json` 当成有效输入。只有显式批准原始报文转发的计划才能取原文。
- 所有新增 EVENTS 消费者先核对信封、ce-type、租户、分区和载荷类型。合法 `simulated=true` 只计数并 ack，早于候选查找、缓存、等待、去重表、TRACE、执行记录、告警和授权续租。`backfill=true` 默认跳过实时路径，不补活等待或续期测点。生产模拟消息和用户显式的离线试跑走不同入口。P2 的原始报文日志、带模拟标记的实时展示仍保留。仅显式批准接收补传的无状态转发可消费真实 backfill。alarm 不增第二个 EVENTS 评估器。

### 4.5 processor 确定逐点资格

`api/proto/iot/event/v1/device_event.proto` 中的 `iot.event.v1.PropertyPoint` 保留 `property_id=1, value=2, sample_time=3`，兼容追加 `optional bool rule_eligible = 4`。true 和 false 都显式编码。缺席表示旧生产者未提供证明，不能按当前产品配置补算。沿用 `iot.evt.{p}.prop.{tenant}.{pid}`、`rt.{tenant}.prop` 与 `iot.device.property.reported.v1`，不改 P2 的事件 ID、拆分次序、`event_time`、`backfill` 或 `event_time_corrected`。

仅 processor 能对新上报生成此字段。产品和物模型按本次规范化使用的 `Product` 快照取值。复用已有的 `product:productConfig:resolve`、`product:thingModel:resolve`，不逐点回源。校验上下文不可用时沿用 P2 等待与重试处理。不能降级为默认合格。正常产品未设置阈值时取 [产品默认值](../../api/proto/iot/product/v1/product_service.proto) 1 小时，允许值 1 分钟至 7 天。设备、脚本、调试入口、DLQ 重放工具均不得设置或修补此位。

**判定顺序**沿用 P2 的时间规范化、严格或宽松校验、分组和拆分。对每个最终保留的属性点，令 R 是信封接收时间，T 是该点实际采用的采样时间，L 是本次已生效的 `LateThreshold`。按有效毫秒值比较，`rule_eligible = !simulated && !backfill && 0 <= R - T && R - T <= L`。两端均闭。原有报文级 backfill 保持独立否决权。只使用可信事件时间，不读消费者处理时间，重放原事件时保持原判定。

| 输入 | P2 已有的有效时间与报文边界 | 新增判定 |
|---|---|---|
| `property/post` | 事件时间取顶层 ts，缺省为 R。点取自身 time，缺省继承顶层。报文只按事件时间判 backfill | 新报文中夹带旧点，旧点为 false，同报文其他合格点继续。报文本身是补传时，即使某点为 R 也必须是 false |
| `batch/post` | 按有效采样时间分组并为每组生成一条 PROPERTY。各组独立计算 backfill。批中的 EVENT 另走自身时间规则 | 使用本组的 backfill 和各点的 T。不能沿用第一组或批顶层结果。相同时间的多点保留各自 ID 和原序号。无新增跨组依赖 |
| `pack/post`（P4，见[数据面](p4-dataplane.md)第 5.4 节） | 每个身份按有效采样时间分组，每组一条 PROPERTY。按该身份所属产品的 L 计算 backfill | 同 `batch/post`，各身份互不影响 |
| `history/post`（P4，见[数据面](p4-dataplane.md)第 5.4 节） | 每个身份一条 PROPERTY，含全部采样时间，`backfill=true` | 每个点显式为 false |
| `thing.property.get` 的 `get_reply` 及 `down_raw_reply` 解码结果 | 只有成功应答、data 为对象且通过物模型校验的字段才另产 PROPERTY。按直接取值解析，忽略应答 ts 和包装 time，事件及点均取 R。无合格字段时只保留 REPLY | 真实有效属性按 T=R、backfill=false 判。REPLY 不具有属性资格，也不作为命令成功证明。模拟应答按原入口拒绝 |
| 透传解码、缺省与越界时间 | 透传经既有解析进入相同分支。超前接收时间超过 5 分钟时按 P2 改用 R。早于 2000 年或无法解析的点依原严格与宽松规则拒绝或丢弃 | 更正后按实际 T 判断。仍在未来但未被更正的点为 false。报文级 corrected 可能来自同组其他点，不可将整组强判为真或假。拒绝及丢弃的点不产资格位 |

P2 的 `services/processor/internal/biz/normalize.go` 在 `accumulator.addProperty` 才知道该点属于哪个事件。在该方法中先确定组事件，再计算资格并写入 `biz.Point`。在 `internal/data/event.go` 的 `properties` 边界显式写入字段存在性。不得从原始 JSON 解出同名字段作为资格。REPLY、EVENT、STATUS、RAW、COMMAND 和原有 TRACE 无此字段。

### 4.6 各读取路径的隔离

1. rule 校验信封来源、租户、设备、类型、模型、有效时间和字段存在性。实时路径要求报文非模拟、非补传，且每个使用的点显式合格。旧报文未设置的资格视为未知，不能因处理时阈值放宽而重新授权。主点不合格时该点不触发候选、窗口、计数、缺报续期、恢复、等待唤醒或动作。单点资格仍受成员段和状态起点约束，最终采样时刻早于 `valid_from` 时不得更新新段。条件引用同报文的不合格字段时仅得到 UNKNOWN，脚本输入与模板也不能取得该点。实时路径禁止借整报文透传把被剔除的属性重新带出。显式批准接收历史的无状态转发独立编译，不接控制、通知、告警、等待、子场景或实时状态。模拟输入没有例外。
2. data-writer 在 `internal/service/ingest_decode.go` 的 `payload` 和 `point` 保留信封限制、来源、模型版本、原 mid 与逐点资格。沿 `ingest.Point` 和最新值报告传递，在 `internal/data/valkey/latest.go` 的 `toPoints` 及 `latest.Update` 明确转交。P2 的两处转换都重建对象，单改 proto 会在此丢失证明。最新值和 TDengine 两个消费者独立校验，不假定另一侧已先提交。补传仍按 P2 的保留与校验规则进入普通历史和最新值，不能据此恢复资格。
3. 跨设备条件走[运行时](rule-runtime.md)定义的 `pkg/latest` 读路径。`iot:dp:<tenant32>:{<device32>}` 和 `iot:dp-proof:<tenant32>:{<device32>}` 同槽。data-writer 独写，在同次条件合并中维护被采纳字段和对应证明。rule 只读并原子比对同一代的值与证明。缺键、过期、旧版值、字段不符、证明失效或回填不能证明来源时返回 UNKNOWN。禁止单读普通键、改读更早的合格值或回查通用历史绕过。data-api 及 push 的普通展示接口不增加规则权限。
4. 周期聚合只经 `data.QueryRuleAggregate`（`data:property:aggregate`）查询 [data 的合格属性镜像](p3-data.md) `iot_d*.rprop_{pid}`。`data-writer-tdengine` 在普通表及应写的合格数值镜像均完成后才确认。不合格点与旧报文不写镜像，禁止回退普通属性表、通用降采样或插值。查询携带 `expected_model_version,expected_org_tree_version,read_id,correction`，同轮跨页固定 UPLINK 截点向量，未完整覆盖的窗口按 `DATA_COVERAGE_INCOMPLETE` 阻断，空窗及证据不足不推断设备恢复。普通查询、导出与 `rt` 属性展示沿用原始数据语义，不以展示结果供控制。
5. 同一 data 内部服务的 `ListRuleExecutionRecords`（`data:ruleExecution:read`）与 `BatchCheckRuleExecutionRecords`（`data:ruleExecution:batchCheck`）分别负责查询与归档核销。连同 `QueryRuleAggregate`，三者均只接受 SERVICE rule，无网关映射。核销每批限同一租户、规则和 UTC 日，deadline 2 秒，按 1～100 个原 `check_id,record_time,record_id,expected_digest` 同序检查，批内唯一检查号错位即整批拒绝，只在 MATCH 时核销。MISSING、CONFLICT 和 UNKNOWN 分开处置。不返回记录正文，不授予调用方额外业务读取权，也不得作为设备动作依据。

**最新值的同代校验**沿用 P2 的合并规则。`pkg/latest.Writer.Apply` 对同一属性按采样毫秒合并，相同时间取后写入项。P3 必须把胜出点及其资格一起选中，不能分别挑值和证明。未入选的旧点不改变该字段的值或证明。胜出的点无资格、缺模型或版本不能确认时，同一写脚本撤销该字段的旧证明，即使时间和值字节完全相同也不得沿用。仅普通历史回填 `MarkBackfilled` 在原可信值毫秒和序列化字节均不变、代次匹配时可保留既有证明。回填自身永远不能签发证明。

- data-writer 仅为明确合格的获选值生成证明。使用当前部署的 UUIDv7 `proof_epoch`，和键上的 `@proof_epoch` 比对，换代先清除旧证明再登记新代，禁止将未覆盖的旧字段改标为新一代。普通键 `@backfilled` 只说明回填完成，不能证明任何点有资格。
- rule 使用 `latest.Reader.GetManyFields` 在主节点用同槽只读脚本 `EVALSHA_RO` 或 `EVAL_RO` 取所需字段和证明。逐设备核实回填完成、当前代次、产品、模型、原 mid、采样与接收时间、带毫秒前缀的原值摘要及业务新鲜度。缺证据或不一致只产生 UNKNOWN。网络失败按依赖故障处理。跨设备没有全局一致快照。data-writer 独占两个命名空间写权限，rule-eval 只获两键投影读取权限。普通最新值 API 不读证明，也不得补写。
- 仅可信发布链允许写入属性事件。processor 保持原 subject ACL。受控重放按原 mid、原正文和原资格位送达，禁止根据当前接收时间、当前产品阈值或普通历史重建合格点。旧代码反序列化再投导致资格缺失时拒绝据此触发实时动作。旧 push 只映射原属性值、时间、补传与模拟标记，不向北向暴露内部资格，command 保持消费原有 REPLY、DELIVERY 与 STATUS。

### 4.7 首次规范化和写入证明

首次向总线发布前冻结同一上行的完整规范化判定，详见[上行重投和完整性](p3-ingest.md)。`PropertyReport` 附带 `int64 source_seq=4, string source_epoch=5, optional uint32 source_partition=6`。序号来自 UPLINK 实际投递元数据，分区 0 是有效值。SCRIPT_RETRY、拆分与受控重放沿用原始坐标。模型切换、阈值变更、脚本返回变化或回执丢失都不能改写首个判定。无此证明的旧报告不得参与新规则聚合。

同一设备、路径与采样毫秒的合格数值在镜像保留各事件原行，按 `(receive_time,mid)` 取最大项。实时最新值遵从[运行时](rule-runtime.md)的保守策略。若同一采样毫秒出现不同来源或证明矛盾，即使重投原值也不恢复资格，直至有严格较新的合格观测。冷键回填完毕还须跨过 `@proof_floor`。不能用普通历史复原旧资格。

## 5. 网关、入站 Webhook 与托管订阅

### 5.1 注册及主体

在 `services/apigw/server/backends.go` 登记 rule、alarm、notify 的公开服务，给 data 增加分析、导出和降采样的公开服务。同步更新后端配置、公开路由与聚合 OpenAPI 对账测试。只登记有 HTTP 注解且通过 [API-121](../standards/api-design.md) 的方法。`InternalService`、script-runner、出站进程和推送 WebSocket 均不可从 apigw 透传。notify 由出站工作负载主动查询供应商回执，网关不开放匿名供应商回调。

每次扩展同步更新 `services/iam/internal/data/catalog` 中的菜单、角色模板、套餐、目录版本和扫描测试。对照 proto 描述符核对每个北向权限，SERVICE 权限不进入可授予菜单。账号管理员、审计员、安全管理员遵循原有职责分离。对新增管理和外发权限逐项核查现有角色的通配符，不默认扩大普通操作员权限。访问密钥与内部签名公钥按服务名验签，旧网关尚未具备 APP 密钥引用时 P3 的签名业务入口保持关闭。

### 5.2 入站触发

`iot.rule.v1.RuleService.TriggerRuleWebhook` 映射 `POST /api/v1/{name=rules/*}:triggerWebhook`，权限 `rule:rule:triggerWebhook`，显式 `PRINCIPAL_TYPE_APP`，审计开启。现有应用可以通过 [AK/SK 签名](../../pkg/authn/aksk.go) 调用，不发放 URL 密钥。每次签名都覆盖具体路径与请求体。

| 层次 | 接受条件与结果 |
|---|---|
| 网关认证 | HTTPS，签名头为 `X-Iot-AccessKey`、`X-Iot-Timestamp`、`X-Iot-Nonce`、`X-Iot-Signature` 和 `X-Iot-Signature-Version`，版本 `v1`。时间偏差 ≤ 5 分钟，nonce 16～64 字符。复用既有签名规范、来源 IP 白名单、租户封禁、应用与 IP 限流及 nonce 表恢复策略。拒绝混用 Bearer、伪主体头和代租户 |
| 已签正文 | 必填 `source_event_id`（应用稳定 UUIDv4）、`input_json`（有效 UTF-8 JSON 对象，1 B～64 KiB）及可选 `request_id`（UUIDv4）。输入按版本 schema 校验，递归深度 ≤ 16，拒绝重复字段、额外值、未声明字段及租户、目标、因果和时间控制字段。拒绝后不建执行 |
| 服务授权 | 从主体取租户、应用与密钥引用，校验当前 APP 授权、规则入口已启用和固定 `app_id` 白名单。仅允许一个确定的入口绑定。发布计划对目标与参数类型作约束，APP 只能填充声明的业务参数 |
| 提交 | rule PG 按 `(tenant_id,app_id,rule_id,source_event_id)` 唯一，保存输入摘要、首次命中版本和 `execution_id` 至少 7 天。去重记录、可信接收时间、新根 mid 与执行意图同事务提交后返回 `execution_id`。禁止在 HTTP 请求内等待编排完成 |
| 重试 | 先验权后查业务键。同键同内容返回原执行，同键异内容返回 `INVALID_ARGUMENT`，处理中返回 `CONFLICT`。版本升级不能使同一业务事件重投命中新版本。签名重试使用新 nonce、时间戳和签名，保留业务键。网关 `Idempotency-Key` 与服务的 `request_id` 各遵守 24 小时规则，均不能替代业务键 |

v1 规范请求不覆盖 `Idempotency-Key`。业务去重只认已签正文中的 `source_event_id`。网关返回 `outcome_unknown` 时，由有权的租户维护者按业务键核对受理与审计记录。需要重试时换用新网关键，保留原业务键。APP 不能借此读取执行详情。外部调用方在 7 天窗口后应先对账，不保证过期业务键仍可查重。公网重复请求大量占用去重表时应用级限流先拒绝，不能提前清理尚在窗口内的成功键。

### 5.3 订阅传输边界

[托管订阅](rule-sink.md) 负责消费组、租约、积压、缺口和重投，push 不代管消费位置。令 `G=ruleSubscriptions/{subscription_id}/groups/{group_id}`。

- HTTP 走 `POST /api/v1/{G}:issueTicket`、`:pull`、`:ack`、`:nack`、`:extend`。分别要求 `rule:subscriptionGroup:issueTicket/pull/ack/nack/extend` 对应的单独权限。拉取最长等待 2 秒，保留网关默认 5 秒截止。含票据、正文或回执令牌的响应标 `SENSITIVITY_SECRET`，网关与服务端均不缓存原文，重试返回 `CONFLICT` 与 `completed_not_replayable`。
- WSS 经 Ingress 的 `GET /ws/v1/ruleSubscriptions/{subscription_id}/groups/{group_id}` 直达 rule-eval 的独立 HTTP 监听器。只接受受信代理转发的 TLS 会话，按 SEC-67 还原来源 IP。APP 为服务端集成方式，拒绝浏览器 Origin、Cookie、查询串凭据、跨域和 HTTP 降级。
- 应用以新签名经 HTTP 换取 30 秒单次票据，仅在连接首帧提交。服务端只保存摘要，绑定租户、应用、密钥引用、应用修订、三代次、来源 IP、订阅、组和组修订。先核对路径与归属，再条件消费，同票并发最多一个成功。失败与超时关闭连接，已消费票据不恢复。签发权限不代替后续各操作权限。票据、连接、消费租约和回执令牌都绑定同一组三代次。每次领取或确认按原 APP 复核，只要 APP、密钥、授权与租约代次一致且仍在有效期限内，既有回执可以跨连接确认。更换 WS 票据不能续期或复活已失效的回执。
- WS 一次拉取最长等待 20 秒，连接最长 5 分钟，届时重新换票。按第 3 节的 5 秒租约复核，不越过 AK 的失效时刻。等待期间收到撤权信号立即停止写出，丢弃未发送队列并复核。租户换代、密钥失效、组 ACL 变化或主体失权时关闭连接，未确认消息按订阅租约处理。禁用跨应用 ack 与跨组复用令牌。

## 6. 命令派发、因果与幂等

### 6.1 接口和授权

新增 `command.InternalService` 的两个方法，白名单仅 rule。P2 北向方法仍按原主体检查。新入口显式构造受限的内部调用上下文，复用构建、校验与状态机，禁止把 SERVICE 转成伪造 USER。指令 `created_by=system:rule`，另存真实授权主体和动作来源。

| 方法 | 关键请求 | 响应和时限 |
|---|---|---|
| `IssueRuleCommand`，`command:ruleCommand:issue` | `tenant_id, rule_id, version_id, action_id, request_id, issue_time, expire_time, root_mid, causation_mid, hop, device_id, grant` 和 `oneof set/invoke/message` | `command_mid, revision, state, error_reason, delivery_unconfirmed, terminal_revision`。异步 deadline 5 秒。同步为设备等待时间加 3 秒，至多 33 秒 |
| `GetRuleCommand`，`command:ruleCommand:read` | `tenant_id, action_id`，限定该租户的规则来源指令 | 返回同一状态快照，另带 `device_id, version_id, finish_time` 供核对，deadline 1 秒。用于回执遗漏和 RPC 结果未知 |
| 反向调用 `rule.AuthorizeCommandDispatch`，`rule:commandDispatch:authorize` | 仅 command 调用，传 `tenant_id, action_id, device_id, version_id, request_hash` | `allowed, grant, tenant_epoch, valid_until`。deadline 1 秒。按第 4.3 节核对已提交意图、来源及目标段、版本可执行状态和当前水位。三代次在 `grant` 中，独立返回的 `tenant_epoch` 必须一致。不得等待 command 返回，也不在持锁事务内调用 |

- `set` 包含 1～200 个可写属性及可选 TTL。`invoke` 包含 `service_id` 与至多 50 个参数，由已发布 TSL 指定同步性。同步只允许 `timeout` 1～30 秒，默认 5 秒。异步只允许 `ttl` 10 秒～7 天，默认 24 小时。规则实际采用更短的执行期限。整数超出安全精度时沿用协议的十进制字符串。透传产品仍由 command 经产品脚本编码。
- `message` 复用 `SendDeviceMessage` 的 `path,payload,qos,ttl`。path 只取设备 `/user/` 下的 1～5 级路径，总长 ≤ 150 B，禁止通配，设备可订阅的 Topic 类必须匹配。报文 1 B～255 KiB，QoS 0 或 1，默认 1。M2M 固定目标设备 ID，禁止拼接完整 Topic、系统 Topic、广播及替代设备名。批量控制留给 Jobs。
- 对首次下发、刷新会话后的第二次写出、定时重试、上线补发和扫尾恢复，在实际调用 `Outbound.Send` 前逐次检查。先按已提交映射向 rule 取得许可，再核对当前 IAM 权限、设备 ID、产品、启用状态与模型。设备已禁用或已删除一律不发。检查完成时所有许可须同时有效。授权超时且可证明尚未写出时才按未发退避。明确失权时，确定未写出的指令转 FAILED，记 `COMMAND_RULE_AUTHORIZATION_REVOKED`。若先前可能已写出则停止再发，沿用未知投递证据继续查回执。不得把授权拒绝解释成设备未执行。
- 首次可派发时持久化 `issued_at`，在线路中用 `issue_time`。`expire_time` 不晚于本次执行结算后 24 小时。实际 TTL 取请求有效期与剩余执行时间的较小值，低于 10 秒则拒绝异步创建。同步调用必须在到期前完成发送。命令入口另拒绝年龄超过 7 天的首次受理，保留旧动作映射 30 天且不早于指令终结。处置过期记录只允许查询和审计。
- 继续执行 P2 的指令租约、覆盖旧设置检查和 10 分钟去重窗口上限。任何需要等待的步骤都不得延长派发许可。租约释放、到期或请求缓存命中均不说明设备是否收到了指令。

### 6.2 提交点和对账

**示例**中，RPC 响应丢失后，rule 使用原动作查找已创建的指令。图中 PG 均指各自服务拥有的库。

```mermaid
sequenceDiagram
  autonumber
  participant R as rule 后台
  participant M as command
  participant P as command PG
  participant D as 设备接入
  participant E as EVENTS
  R->>R: 提交动作、请求 ID 和摘要
  R->>M: IssueRuleCommand
  M->>P: 查请求键和动作键
  alt 首次有效动作
    M->>P: 同事务建指令、映射、定时意图和状态 outbox
    P-->>M: 提交成功
    M->>R: AuthorizeCommandDispatch
    R-->>M: 返回当前授权和有效期
    M->>M: 复核 IAM、设备与模型
    M->>P: 按当前代次提交 SENDING
    M->>D: 许可仍有效时请求写出
    D-->>M: WRITTEN 或其他回执
    M->>P: 条件更新状态并写 outbox
  else 已存在
    P-->>M: 返回原指令或拒绝异摘要
  end
  M-->>R: 返回状态，响应可能丢失
  P-->>E: relay 发布 COMMAND
  E-->>R: 按动作和指令版本收敛
  R->>M: 未知时 GetRuleCommand
  M-->>R: 权威记录
```

- `command_request` 保留 P2 的唯一索引 `(tenant_id,method,request_id)` 和 24 小时清理。新增不分区的 `command_rule_action`，唯一 `(tenant_id,action_id)`，记录 `command_id, command_created_at, rule_id, version_id, device_id, request_id, request_hash, grant_snapshot, root_mid, causation_mid, hop`。现有指令表按创建时间分区，其分区主键不能单独提供跨月动作去重。
- rule 在提交动作时确定请求摘要，两侧共用相同的编码和测试向量。摘要输入为格式版本、租户、规则、版本、动作、请求 ID、目标设备、签发与到期时间、根与直因、跳数、含三代次与来源和目标成员段清单摘要的不可变授权引用、经校验的 oneof 类型和实参。排除命令受理后才生成的指令 ID、当前许可、重试次数和追踪字段。按固定字段顺序、长度前缀、排序字段名和规范数值编码，取 SHA-256。已有动作必须逐项核对请求 ID 和摘要。异内容拒绝，处理中 `CONFLICT`，结束时返回原指令状态，禁止再次触发构建和下发。
- command 在创建事务内同时插入动作映射、请求映射、指令、定时意图、状态事件和审计。并发唯一冲突后回滚，另开事务查原映射。未提交的依赖失败可以原请求退避。提交后响应丢失，先按动作对账。首次查不到时可能是并发事务仍在途，只允许使用同一双键重新进入查重。超出业务重试期、过期映射无法证明原结果或已知外部结果不明时，停止自动重发，交业务处置。
- 每次实际写出前，`AuthorizeCommandDispatch` 都以来源 PG 已提交的不可变摘要核对意图。新请求不可借可信调用方构造任意动作。不同请求并发复核只读，不会反向触发 rule 执行。授权接口单设并发池，避免同步等待 command 的 worker 占满后形成相互等待。

### 6.3 接收端幂等与写出结果

P2 的 `internal/data/downlink.go` 将 `ErrAckTimeout` 映射为 `Unknown, RetryOnce=true`。`biz/dispatch.go` 会刷新会话后再发一次，`biz/outcome.go` 的 `retry()` 也把 Unknown 列为异步重试。P2 的 `Command.MessageID()` 对 CUSTOM 返回空串。M2M 即使只建一条指令，设备也可能执行多次。规则来源单独执行以下限制，原北向命令保持 [P2 约定](command.md)。

1. rule 与 command 使用同一份经评审的只读清单 `rule_command_targets`，按租户、产品、模型或脚本版本、动作类型、属性名或服务 ID 或具体 Topic 精确匹配。每项有修订、风险等级、接收端幂等键位置、有效时长和验收证据摘要。无匹配、修订不符或危险性未知均拒绝发布与派发。多属性取最严格要求。rule 在命令授权中冻结清单修订与摘要，command 以自己的配置复算。用户不能自行声明“安全”或“支持去重”。
2. 会造成不可逆操作、重复计量或设备安全风险的动作必须证明接收端可按稳定业务键持久去重，重复请求返回原结果，不能重复执行。验证覆盖接收端重启、切换连接、重复投递以及业务效果与去重记账间的崩溃。保留期必须覆盖允许重发、网络和协议重投的整个时段，无可证上界则不开放该危险目标。普通 Alink 使用首次分配的 `device_message_id`，数字 ID 兼容保持原值。透传必须验证编码保留同一键和原业务内容。自定义报文按已审 schema 固定放入 `action_id`，接收方及 command 均可定位并校验才可认定具备幂等。普通非危险报文未提供幂等时须在预览和授权时提示可能重复，结果未知禁止重发。
3. MQTT QoS 1 本身允许重复交付。协议重传、会话恢复与平台再发是不同路径。消息 mid、MQTT 包号、一次 `WRITTEN`、一个 command_mid、10 分钟计时或连接层回执都不能证明接收端只执行一次。危险目标无法满足第二项就拒绝，降低 QoS 不放宽约束。
4. `command_rule_action` 增加 `write_state, write_generation, target_policy_digest, payload_digest, first_attempt_at`。初始状态 READY，代次 0。创建、领取、预置 P2 标记均不能越过本步骤。在首次和每次后续 `Outbound.Send` 之前，按行锁及旧代次 CAS，将 `READY` 变为 `SENDING` 并递增代次，与指令租约和 `unconfirmed_at` 一起核对后提交。随后再次检查时限再在事务外写出。状态事务结果不明时不发送，回查记录。租约过期后残留 SENDING 按可能已写处理。迟到结果按代次补证，不得解除其他尝试的占用。已有 `unconfirmed_at` 单独作为 P2 的保守标记，不得据此重置写出状态。
5. 所有首次、刷新会话、定时、上线补发、扫尾恢复和人工补偿共用同一处判定。规则路径在进入 `second`、`decide`、`release` 和 `acquire` 前均检查，不能仅清除 `RetryOnce`。每次拟重试都复核原三代次、成员段、权限、目标策略和时限。沿用原动作、请求、指令、设备幂等键与内容。透传重编码摘要不一致时阻断。

| 可证明的结果 | 状态与下次处理 |
|---|---|
| 尚未调用发送、确定没有响应节点、接入层明确在写入前拒绝，且无更早的未知尝试 | 按代次确认 `READY` 才可重试。会话刷新也计一次新写出。永久拒绝、授权失效或已过期按原原因终结 |
| 已写出或收到可核实的设备回执 | `WRITTEN` 并按 P2 状态机收敛。禁止平台重复发送，设备效果仍依赖实际回证 |
| 请求超时、未知错误、断连、响应丢失、崩溃遗留 SENDING，或不能排除已有写入 | `UNKNOWN`，保留 `delivery_unconfirmed`。阻止二次发送，不再排发送定时器，旧定时只对账。停止上线补发与自动恢复下发。按原 command_mid 等回证，截止仍无法核实时持久记录未知，禁止转为“确定失败可再发”。`GetRuleCommand` 按映射和指令合并返回，超时或过期仍保留未确认标志，迟到的权威回执只能补证 |
| 已验证接收端持久幂等的未知结果 | 仍先停止自动重发。仅经业务处置确认同键、同内容、接收端仍覆盖去重时限，且原指令可执行，才允许受审计的同键补偿。P3 公共接口不提供强制重置写出状态的开关。不能证明时只对账，禁止换新动作或凭请求重放补发 |

### 6.4 状态回流与防环

| 标识 | 取值和持久化 |
|---|---|
| `DeviceEvent.mid` | 保持 P2 语义，每个 COMMAND 状态变化或补记使用一个新 outbox ID，同一事件重投沿用原 ID |
| `CommandRecord.command_mid, revision` | 对应指令 ID 和整行单调版本。新增 `action_id=22`，仅规则来源填写。先核对同租户、设备、动作及指令关联。事件先于 RPC 响应时按动作绑定，冲突隔离 |
| `CommandRecord.delivery_unconfirmed=23` | optional bool。新 command 显式填入与 `GetRuleCommand` 同一修订的写出证据。非规则来源也按自身派发证据填充。缺失只代表未知。不得从 `sent_time` 为空推断确定未发 |
| `CommandRecord.terminal_revision=24` | optional int64。第一次进入终态的修订。未终态或无法确认原修订时缺席，终态补记保留其值。禁止用补记时的 `updated_at` 改写 `finish_time` |
| `DeviceEvent.hop=12, root_mid=13, causation_mid=14` | 复用 hop，兼容新增后两字段。源输入按 `root_mid=mid, hop=0` 归一。规则派生动作时继承根 ID，直接输入 mid 为 `causation_mid`，hop 加一。指令状态与迟到补记复用落库的动作因果。下一跳超过 8 时阻断业务动作 |
| 旧版与异常输入 | 无因果的旧版普通事件按根处理。`created_by=system:rule` 却缺动作或因果的 COMMAND 不得成为新根，隔离并对账。设备自由字段不能指定平台链路。独立的设备回报没有可证明的动作关联，按新根处理，同时执行频率、冷却和租户上限 |

只有权威 COMMAND 状态可以更新指令结果。REPLY、DELIVERY 先由 command 核对真实设备和指令。rule 按 `(tenant_id,command_mid)` 只推进更高 revision，同状态补记只修正证据，终态不因迟到回复逆转。状态边沿去重独立于 mid，跨版本跳跃不编造中间状态。缺回执时用 `GetRuleCommand` 修复本地动作，禁止从缺失的事件合成新触发。自定义 Topic 的成功只表示 P2 所定义的传输完成，无法证明设备物理效果。

- command 在进入 SUCCEEDED、FAILED、TIMEOUT、EXPIRED、CANCELED 的同一事务固定 `terminal_revision=revision` 和 `finish_time`，与状态事件和 outbox 一致。P2 已终结却不能证明首个终态修订的行保持 NULL。旧生产者退出后才允许新触发器生效。
- 指令结果触发只接收 `revision=terminal_revision` 的真实终态原事件。按 `finish_time` 选择目录、对象和成员段，独立以 `(tenant_id,command_mid)` 判重。先到的高修订补记只能补充结果，不阻止原事件随后按旧时刻求值。`GetRuleCommand` 用来核实写出情况或缺项，不从查询结果创建新触发。未证写出时阻止自动再发及任何依赖“确定失败”的后继。
- command 处理定时或上线提示时先将原动作标为待复核，原提示按 P2 状态条件事务确认。专用派发任务再取许可，禁止在设备消息消费事务内等待 rule 或 iam，见 [LAY-43](../standards/layering.md)。

## 7. 规则脚本隔离

规则转换只处理已经过字段裁剪的输入，不读取设备目录、最新值或网络。来源为 [规则版本](rule.md) 的不可变脚本节点。`ScriptRef` 继续表示产品版本，新增的 `RuleScriptRef` 只用于规则。缓存、编译、熔断和子进程帧都必须能区分来源。

| 方法 | 主体与权限 | 关键约束 |
|---|---|---|
| `script.BatchTransformRule` | rule，`script:ruleScript:batchTransform` | 同一 `RuleScriptRef{tenant_id,rule_id,version_id,node_id,source_sha256}`，1～16 条 `ScriptInput`，可选 `request_id`，返回同序 `ScriptOutput`。单次 deadline 2 秒 |
| `rule.ResolveRuleScript` | 规则专用 script 池，`rule:ruleScript:resolve` | 只接受完整引用，按租户、规则、已发布版本和节点回源，返回源码和摘要。deadline 1 秒，受整批准备预算约束。禁止返回草稿、其他节点或自动回退到最新版本 |
| `script.RunDraftRuleScript` | rule，`script:ruleScript:runDraft` | `tenant_id, rule_id, node_id, source, input`，只执行一条样例，返回 `output, duration`，deadline 5 秒。编译失败由 `STATUS_COMPILE_ERROR` 表示，不缓存。用于发布准备和显式试跑，普通校验不执行脚本 |

1. 规则节点 ID 按规则定义校验，源码 1 B～128 KiB，摘要取源码 UTF-8 原文 SHA-256 的 64 位小写十六进制。引用、回源摘要和本地计算值三者相同才可缓存。已删除或未发布返回 `SCRIPT_NOT_FOUND`，摘要不符隔离版本并告警。禁止把源码、输入或脚本打印结果放进日志、追踪和错误返回。
2. P2 `biz.Key{TenantID,ProductID,Version}` 扩展为带种类的互斥引用。规则键至少包含租户、规则、版本、节点、摘要。`pkg/scriptclient`、服务端、子进程协议和编译缓存同步升级。保持已有枚举编号，新增入口 `transform(input)`。单条输入 `id` 在批内唯一，`topic` 留空，`data` 为 ≤ 256 KiB 的 JSON 对象。只接受合法 JSON 对象或数组输出，≤ 256 KiB。校验批内条数、顺序、ID、状态及每个目标更低的字节上限。数组作为一份结果，不自动扩展外发次数。
3. 继承 [P2 沙箱](script.md) 及其熔断。每条执行 CPU 预算 50 ms，硬终止和墙钟保护按 P2 的 100 ms 与 250 ms 实现，整批 1.5 秒。每批输入合计 ≤ 3.5 MiB，16 条输出合计最多 4 MiB，复用 P2 已扩展的 gRPC 发送和接收上限。不得把时钟、随机源、计时器、网络、进程、文件、服务客户端、凭据或其他输入的全局变量暴露给租户脚本。
4. 规则池 `script-r0` 与产品池分开路由。服务名仍为 script，独立 kid 和网络策略，只信任 rule 并回源 rule。原池只接受原调用方。首期本地单副本，生产每池至少双副本。沿用租户哈希、专池覆盖和排空机制，禁止忙时回落产品池。每副本 4 个执行槽，最多 256 批或 128 MiB 等待，每租户 2 槽、32 批或 48 MiB。租户限额独立于其他池。

**执行失败按是否产生可交付结果处理。**

| 情形 | 处置 |
|---|---|
| 成功 | 在 rule 已领取动作上按预期代次写入首份转换结果、输入和输出摘要、版本。与待交付状态同事务提交，之后才允许 sink 或订阅使用。崩溃后尚未提交的纯计算允许重做，竞争失败丢弃本次输出 |
| 输入格式、语法、执行超时、内存超限、非法输出、超目标上限 | 仅失败条目进入对应分支的受控失败状态，不放行原始内容，不吞并其他条目成功结果。熔断按租户、规则、版本、节点隔离，草稿不污染已发布脚本 |
| `SCRIPT_TENANT_BUSY` 或平台过载 | 保留本地待办，按租户退避，使用 `retry_after_ms` 和动作到期时间。其他租户仍可调度。禁止阻塞分区消费或借用 processor 的 SCRIPT_RETRY |
| `UNAVAILABLE`、流中断、调用超时 | 每个 RPC 只发一次，沿用 P2 调用方对池和可疑版本的隔离探测。熔断打开时按版本快速失败，后台重试受任务次数与总时限约束，不能不断重放已崩溃输入 |
| 已外发但结果不明 | 查下游交付状态，保留既有字节和幂等键。禁止换脚本、替换目标或重新执行已完成的兄弟分支 |

## 8. push 兼容增量

### 8.1 事件与帧

沿用 `mq.RealtimeSubject` 构造 `rt.{tenant}.{type}`，租户 token 为 32 位小写紧凑 UUID。发布者只有对应业务服务，提交后经 core 尽力推送，不增加 JetStream 消费者。每次生成独立 ce-id，ce-time 为已提交的更新时间。禁止将含全部证据和接收信息的领域事件直接透传给客户端。

| subject、ce-type | 新增 `iot.event.v1` 提示体 | `iot.push.v1` 外部表示与授权 |
|---|---|---|
| `rt.{tenant}.alarm`，`iot.alarm.instance.updated.v1` | `AlarmUpdate{tenant_id,alarm_id,revision,device_id,platform,change,update_time}`。平台对象必须无设备，设备对象必须有设备。变化为 RAISED、ACKNOWLEDGED、HANDLING、CLEARED、CLOSED、RESUMED 或 COUNT | 设备 `UPDATE_TYPE_ALARM=5`，需 `alarm:alarm:read` 且设备可见。平台 `UPDATE_TYPE_PLATFORM_ALARM=6`，另需 ALL 与 `alarm:security:read`。共用 `ServerFrame.alarm=11` |
| `rt.{tenant}.inbox`，`iot.notify.inbox.updated.v1` | `InboxUpdate{tenant_id,user_id,inbox_id,revision,change,update_time}`，变更类型为 CREATED、READ、DELETED | `UPDATE_TYPE_INBOX=7`、`ServerFrame.inbox=12`。仅 `tenant_id + USER.id` 同时匹配的本人，ALL、管理员或同部门均不能绕过本人检查 |
| `rt.{tenant}.task`，`iot.<svc>.<kind>.task_updated.v1` | 复用 [TaskUpdate](../../api/proto/iot/event/v1/task.proto)，校验 service、kind 和资源名三者一致 | 继续使用 `UPDATE_TYPE_TASK=4`，逐种任务校验权限。禁止输出对象地址、签名 URL 和结果正文 |

外部消息只含资源名、修订、变化类型、更新时间及可见的关联设备名或平台标志。去掉租户 ID、收件人 ID、联系人、正文、数量证据和原始报文。告警的 `AlarmUpdate.revision` 使用 `display_revision`，包含 COUNT。领域事件 `InstanceChanged.revision` 仍使用控制修订，重复命中不改变人工操作的 etag。客户端按资源显示修订归并告警，按各自修订归并站内信，按 `update_time` 归并任务。详情和未读数从原服务按当前权限查询。

### 8.2 任务、订阅与撤权

按 [ADR-0052](../adr/0052-p3-access-and-isolation.md) 收紧两类 rule 任务的可见性。Get、List 与 push 使用同一可见条件，不能让 P2 的 ALL 通用分支先行放行。

| `service,kind` | 资源与附加权限 | 可见性 |
|---|---|---|
| `data,export` | `dataExportTasks/{id}`，`data:dataExportTask:read` | 本人或 ALL |
| `alarm,export` | `alarmExportTasks/{id}`，`alarm:alarmExportTask:read` | 本人或 ALL |
| `rule,recompute` | `ruleRecomputeTasks/{id}`，`rule:recomputeTask:read` | 仅直接发起的 USER 本人，推送不含差异内容 |
| `rule,publish` | `rulePublishTasks/{id}`，`rule:publishTask:read` | 直接发起的 USER 本人。托管内部任务不发布北向提示，禁止伪造创建者 |

1. 现有 `Subscription` 的 CEL `t != 4` 会误判所有非任务类型。改成仅当存在 `PROPERTY/STATUS/COMMAND/ALARM` 时必须有设备集合，纯任务、站内信、平台告警必须无设备。更新类型上限从 4 增到 7。保持每连接去重后 500 台设备、每批 SSE 20 个订阅的既有上限。新增类型单独开订阅，避免旧副本拒绝混合请求。
2. P2 的 `route.decode` 先按 subject 和 ce-type 分流，新增提示不能落到 `DeviceEvent` 解码器。核对订阅租户、头和消息体三者相同，验证 revision、ID、oneof 关联和类型。无效消息丢弃计数。补齐 `Kind` 位图、`deviceKinds`、`LookupTask`、`PermissionCodes`、任务可见性及 WS/SSE 编码。分发用租户内设备、用户、平台三类索引，重叠订阅按连接去重。
3. 会话鉴权仍走 [ADR-0045](../adr/0045-push-session-revocation-broadcast.md)。权限或范围变化时先暂停分发、废弃待写旧授权帧，再更新授权和索引。写出前再次比较会话代次、登录用户、设备授权和任务创建者。已有请求正写入套接字的帧无法撤回。拒绝权限降级后直接恢复旧队列。站内信不加入设备解析批次，用户无角色仍可接收本人提示。
4. 保留 P2 的撤权窗口。广播健康时租户或登录会话吊销目标 P99 ≤ 5 秒，静默丢失由最长 15 分钟访问令牌到期兜底。权限与设备可见性按原刷新周期，正常 5 分钟内更新。该窗口独立于规则运行授权的 5 秒租约。提示不含详情，任何后续读取都要重新鉴权。
5. 慢消费者沿用有界队列、`DataLoss` 合并和限速关闭。推送失败只记指标，漏收后由客户端查告警列表、本人站内信和相应任务状态。ack 业务消息不依赖 push 成功，用户阅读仍要调用 notify 的本人接口。

## 9. 数据模型和容量

### 9.1 持久化增量

下图只列本专题涉及的列。`security_sample` 在 iam、device、pki 各自库中独立建表。图中的来源关联只表示逻辑关系，禁止跨库读写或创建外键。

```mermaid
erDiagram
  tenant {
    uuid id PK "平台租户"
    bigint revision "既有聚合版本"
    bigint tenant_epoch "停租代次"
  }
  tenant_setting {
    uuid tenant_id UK "租户"
    bigint grant_epoch "共享权限失效代次"
  }
  iam_user {
    uuid id PK "用户"
    uuid tenant_id "租户"
    bigint principal_epoch "用户授权代次"
  }
  app {
    uuid id PK "应用"
    uuid tenant_id "租户"
    bigint principal_epoch "应用授权代次"
  }
  device_scope_clock ||--o{ device_scope_change : "租户序号"
  device_scope_clock {
    uuid id PK "主键"
    uuid tenant_id UK "租户"
    bigint head_seq "最后完整提交"
    bigint floor_seq "已被清理的最大序号"
    timestamptz changed_at "上次变更"
  }
  device_scope_change {
    uuid id PK "主键"
    uuid tenant_id "租户"
    bigint scope_seq "事务版本"
    int4 ordinal "事务内序号"
    int4 part_count "本事务总行数"
    text kind "实体和操作"
    uuid object_id "变化对象"
    jsonb image "受限前后像或成员变化"
  }
  command ||--o| command_rule_action : "规则下发"
  command {
    uuid id PK "既有指令 ID"
    timestamptz created_at PK "分区列"
    uuid tenant_id "租户"
    bigint revision "状态修订"
  }
  command_rule_action {
    uuid id PK "主键"
    uuid tenant_id "租户"
    uuid action_id "业务动作"
    uuid command_id "逻辑关联 command.id"
    timestamptz command_created_at "逻辑关联 command.created_at"
    uuid request_id "稳定请求 ID"
    bytea request_hash "规范内容摘要"
    jsonb grant_snapshot "含三代次和成员依据摘要"
    text write_state "写出证据"
    bigint write_generation "发送代次"
    bytea target_policy_digest "目标策略摘要"
    bytea payload_digest "首次发送内容摘要"
    timestamptz first_attempt_at "首次尝试时间"
    uuid root_mid "链路根"
    uuid causation_mid "直接来源"
    int4 hop "生成动作时的跳数"
  }
  device_security_window {
    uuid id PK "主键"
    uuid tenant_id "租户"
    uuid boot_id "启动实例"
    timestamptz window_start "分钟窗口"
    uuid request_id "重试键"
    bigint auth_failures "拒绝次数"
    bigint short_sessions "异常短连接数"
    boolean complete "覆盖是否完整"
    boolean retired "实例确认退场"
  }
  device_security_source {
    uuid id PK "主键"
    uuid tenant_id "租户"
    uuid boot_id "尚未退场的启动实例"
    timestamptz last_end "最后参与的窗口终点"
  }
  security_sample {
    uuid id PK "主键"
    uuid tenant_id "租户"
    text kind "样本类型"
    text scope "来源范围"
    uuid subject_id "归属对象"
    timestamptz window_end "窗口终点"
    bigint value "计数或时长"
    boolean complete "覆盖是否完整"
    boolean resolved "解除证据"
  }
```

- 除现有平台表 `tenant`，每表有 `id, tenant_id, created_at, updated_at, created_by, updated_by`，全部表列写 COMMENT，开启并强制 RLS。由 goose 扩展迁移，业务账号仅获所需 DML。所有时间存 UTC。主体按 PG-15 记录。新增快照只保存可验证身份与授权依据，设备稳定列排除密钥、位置与原始报文。原字段有加密约束时延续其要求。
- `device_scope_change` 唯一 `(tenant_id,scope_seq,ordinal)`。单行 image ≤ 32 KiB，超限按对象或成员拆行。清理先在同事务确认最小保留时间，按连续完整事务批删除并推进 `floor_seq`，不允许清理半批。工作池按租户轮转，每批最多 500 个序号。未切换旧副本不得发布新范围。
- 既有 `command` 追加可空 `terminal_revision bigint`，显式检查 `1 ≤ terminal_revision ≤ revision`。每次终态补记只读首修订，新增写出证据与指令修订在同一事务改变。检查分区滚动升级和旧读兼容，保留现有历史时间与索引。
- `command_rule_action` 除第 6 节列出的字段，保留 `issued_at,expire_at`，唯一 `(tenant_id,command_id)`，另建 `(tenant_id,created_at,id)` 清理索引。与既有指令行同事务插入，发布状态时按同租户和指令读取映射。若 `created_by=system:rule` 却缺失映射，立即隔离，既禁止写出，也禁止将状态作为普通根事件发布。
- 当设备离线队列包含规则动作时，`command_resend_cursor` 按 `(tenant_id,device_id)` 唯一保存会话代次、下一批首个指令、独占令牌及最早领取时间。持有 `finalize.command` 租约的任务通过 `command_platform` 扫描到期项，仅可从该表 SELECT `tenant_id,id,next_at`，按 `(next_at,id)` 排序。回到应用连接，在租户事务内核实会话、领取、推进或清理游标。过期接管必须替换令牌，旧持有者不能推进。写出前仍逐条核实许可和设备状态。
- `device_security_window` 以 `(tenant_id,boot_id,window_start)` 和 `(tenant_id,request_id)` 分别唯一。存窗口终点、退场标记和请求摘要，保留 7 天，覆盖 24 小时请求去重期。`device_security_source` 用 `(tenant_id,boot_id)` 唯一记录未退场实例最近的窗口终点。按同一事务接管计数并复核退场前连续 5 个完整零桶。原始计数过期不清除未退场实例，漏报和重入首桶均不能推导恢复。各服务 `security_sample` 唯一 `(tenant_id,kind,scope,subject_id,window_end)`，另有 `window_start, limit_value, event_id`，规范样本至少保留 30 天。到期证书的最后在用与解除证据保留到业务对账完成。每个来源的 outbox 由原 relay 管理。
- 按 [PG-28](../standards/database-postgresql.md) 登记跨租户后台任务。device、command 分别枚举待清理的变化批次和动作映射。device、pki 分别枚举本服务安全窗口、配额或证书的采样及清理候选。各用本服务 `<svc>_platform` 连接与 `db.AsPlatform`，P3 增量只授予租户 ID、候选键、时间及过滤状态列的 SELECT。既有 CRL 等用途继续执行原授权范围。每轮审计主体、范围、起止和结果。回到应用连接，在单租户事务内重查条件、聚合或删除。平台连接禁止读取用户联系方式、完整设备投影、授权快照及证书密钥。
- iam 的安全采样与过期清理由 `iam_app` 读取平台表 `tenant` 的租户 ID，沿用[会话清理与目录同步](iam.md)的逐租户 `db.WithTenant` 事务。常驻进程不得挂载供离线密钥轮换使用的 `iam_platform`。
- PG 事务中只做本地检查、条件写入与可靠事件登记，RPC、外网和长计算均在事务外。读模型依赖的原始资料属 device，生效区间、入口去重和转换结果归 rule。push 与 script 无新增持久库。

### 9.2 预算、限额与降级

M1 取 10 个租户、每租户 1 万设备，每台每 10 秒一条属性，共 1 万条/秒。M10 是 P5 的 100 万设备、10 万条/秒规划。附加压力假设单列，避免把全量属性吞吐乘上每个附属接口的写放大。以下均为单份逻辑数据量，部署还要按实际索引、WAL、膨胀、备份和副本数预留空间。

| 项目 | 可复算的起始预算 | 进入过载时的处理 |
|---|---|---|
| 逐点证据 | `optional bool` 字段本体每点 2 B，外层长度前缀可能增加。以 M1 每条 2 点计，字段本体约 40,000 B/s。证明额外按每设备 384 B、每属性 192 B 估算，M1 共 73.24 MiB，M10 共 732.42 MiB，均为单份 | 用生成代码实测最大报文和真实键内存。任何超限都不得通过剥离资格位继续授权。镜像写入与保留空间按 [data 预算](p3-data.md) 单列 |
| 范围变更 | 独立假设全平台平均每秒 10 行变化、每行含索引 1 KiB，7 天约 605 万行、5.77 GiB。大标签按实测行宽重算 | 每租户独立核对，按日志行数、字节和时间限制分页。超过 10 秒暂停该租户相关范围，禁止切到空组 |
| 全量扫描与索引 | M1 每租户 1 万设备，每页 256 个，至少 40 页。假设投影平均 1 KiB，10 万设备约 98 MiB/副本。每设备平均 4 个静态关系、每关系 64 B 另约 24 MiB。双缓冲下约 244 MiB，未计 Go 对象和规则索引 | 默认每副本 1 GiB 范围预算，预检按最坏同时存在两代估算。超额时拒绝新绑定或扩容，禁止靠淘汰成员继续匹配。M10 需另做容量验收 |
| 增量核对与授权 | 假设 2 个 eval 副本、10 活跃租户，每 2 秒各查一次约 10 RPC/s。每租户 ≤ 100 项去重后的授权时，续租另约 10 RPC/s。M1 100 个持久动作/s，若每个动作有设备依赖且只需一批，单个派发层在不合并、无重试时另需 100 次 IAM 和 100 次 device 强复核/s | 业务派发与刷新分池。跨服务多段复核按段数相加。按租户限并发，额外订阅、报警与导出负载单测。耗尽名额时不发新许可 |
| 命令动作映射 | 独立命令工况 10 动作/s，每个映射按 1 KiB，30 天约 2,592 万行、24.72 GiB | 单独限额，先拒新受理，已接管的回执和对账留独立预算。跨月查重不扫描指令分区 |
| 安全样本 | 10 租户、每租户 3 个分钟序列、30 天约 129.6 万行，另加用量与证书。按 512 B/行约 633 MiB | 采样缺失标不完整，授权和设备接入优先，补齐证据后再恢复连续判定 |
| 规则脚本 | 假设每条占槽 5 ms、4 槽、留 50% 余量，则每副本约 400 条/s。按 50 ms 慢输入只余约 40 条/s | 独立租户队列、版本熔断和专池。最慢租户不得拖垮产品编解码 |
| 推送 | 独立取每秒 100 个告警提示，平均扇出 20、帧 512 B，净荷约 0.98 MiB/s。站内信仅发本人连接 | 按连接限队列与写出，慢消费者收到丢失提示或关闭。健康连接以提交到收帧时差验收 |

### 9.3 配置、默认值和硬边界

在各服务 `conf` 绑定配置，在 `server` 启动时校验。部署清单、密钥与进程矩阵归[运行设计](p3-operations.md)。下表中的时间和字节数对应第 3、4、7 节的判定与预算。调大安全时限、减少证据保留期或放宽调用方范围须重新评审契约。

| 配置归属 | 建议初值 | 启动和变更检查 |
|---|---|---|
| rule、alarm、notify、command、data 复核客户端 | `grant.renew_interval=2s`、`grant.max_age=5s`、`grant.dispatch_ttl=1s` | 均为正数。续租间隔小于最长租约，租约和派发许可不得超过表中时限。进程重启不恢复内存许可 |
| data-writer 与 rule-eval | 同一部署切换使用同一 `latest.proof_epoch`，首次启用时生成 UUIDv7 | 启用前核对配置与写入代次，不能每副本随机生成。旧写入链恢复过、权限隔离失守或无法证明连续性时必须换代 |
| rule 范围索引 | `scope.poll_interval=2s`、`scope.max_age=10s`、`scope.memory_bytes=1073741824` | 轮询与过期不得慢于表中时限。预算连两代暂存都无法覆盖时拒绝切换，保持受影响租户未就绪 |
| device 和 command 清理 | `scope.change_retention=168h`、`rule_action.retention=720h` | 取保留期下限。缩短到下限以上仍须确认没有更长的未决对账依赖。清理不按单页时间截断未完成的批次 |
| 调用方和脚本池 | `internal.callers` 显式列服务与权限码，Helm 初值 `script.rulePools=[r0]` | 未登记的方法默认拒绝。脚本池名称、签名 kid、地址、流量路由均与产品池互斥。校验失败不发布该副本 |

## 10. 可靠性、安全和运维

### 10.1 失败与重放

| 故障 | 可恢复事实和处置 |
|---|---|
| 旧 writer 重连、代次不一致、回填覆盖与镜像缺口 | 立即停止受影响的规则读取与派发，保留普通历史。核查 writer 与回填进程、连接、ACL 和切换水位。按第 11.3 节重新立代。禁止使用无资格历史补造实时证明 |
| 设备事务提交后 relay 停止 | 变更序号和后像已经同事务落库。无需伪造广播，后台按序追赶。超过日志窗口重建，明确标记历史缺口 |
| IAM 停用后立即恢复，两个广播都丢失 | 新鲜主库读得到更大的 `tenant_epoch`。主体与共享权限撤销后再恢复也分别留下更大的 `principal_epoch` 和 `grant_epoch`。旧授权、票据、任务和离线命令均不得获得新许可。PITR 导致代次倒退时隔离受影响租户，核对审计，恢复前统一作废旧授权和票据 |
| 某个调用方在授权后失联 | 过期许可作废。尚未写出时重新领取并复验，已可能写出时进入对账。授权结果不得用作业务幂等依据 |
| 同步调用超时后收到迟到的成功应答 | 保留 P2 的 TIMEOUT 终态，允许高版本补充应答，禁止重开动作。原执行中未完成的其他分支独立处置 |
| 分区重投、人工请求重发、死信重放 | 核对来源、租户、事件 ID、版本、动作与内容摘要。禁止把 DLQ 当授权来源。命令、通知、转发和托管订阅由原业务服务核对意图、状态和当前授权后补偿。已禁用或无法证明的输入只做审计 |
| 规则脚本池不可用、转换返回后进程崩溃 | 产品池继续运行。无已提交输出时按原引用重算，有输出时由待发记录恢复。禁止改用产品脚本或原文降级 |
| push 丢包或积压 | 告警、站内信和任务原服务继续提交，客户端重新查基线。禁止以 push 失败触发第二次业务通知 |

### 10.2 STRIDE 检查

| 类别 | 特有风险 | 控制与剩余边界 |
|---|---|---|
| S 身份伪造 | 冒充 rule、APP、connector 或外部收件人 | 双向认证、kid 策略、按方法白名单、APP 重新核实密钥引用、来源 IP 与签名请求。仅验证来源仍无法证明已失陷节点的聚合计数真实 |
| T 篡改 | 伪造分组事件、脚本版本、命令回执或订阅票据 | 失效广播只触发主库复核，脚本按引用核对摘要，回执按动作与原记录核对，票据原子消费。投递未知必须对账 |
| R 抵赖 | 用后台 SERVICE 遮蔽实际操作人 | 审计保留发起者、授权者、审批者、来源版本、操作键、结果和拒绝原因。按 SEC-120 留存，查询日志不替代审计 |
| I 泄露 | 导出包含撤权对象、跨用户帧、幂等缓存重放机密 | 权限变化后拒签，下载 URL 短时有效且不可回放。已签发链接在自身期限内可能仍可用。推送仅传提示，订阅授权逐组检查 |
| D 拒绝服务 | 变更广播风暴、超大组展开、脚本超时、恶意长连接 | 按租户归并刷新、分页和字节上限、独立池、队列和写时限。源日志滞后可以降低可用性，不得扩大执行范围 |
| E 提权 | 通过子规则、Webhook 参数或脚本拼出另一目标 | 计划固定目标与权限清单，执行时校验整个授权链。APP 不得发布规则。任意目的地外发只能由独立出站角色在 `pkg/egress` 的允许范围内执行 |

### 10.3 可观测性与排障

看板在现有服务面板增设 P3 行。每项告警随实现提交 PrometheusRule、规则测试和带 `runbook_url` 的处置文档。指标不带租户、用户、设备、规则、应用、动作或脚本 ID。所有分类标签使用固定枚举，每指标每实例 ≤ 1,000 条序列。明细由授权查询和 OTel 追踪关联，按事件 mid、执行、动作和指令 ID 逐跳核对，凭据和业务正文不得进入 span。

| 观测与建议触发条件 | 处置顺序 |
|---|---|
| `iot_processor_rule_points_total{result}` 按 `eligible,simulated,backfill,late,future` 分项。已切换路由出现缺位的新样本，或新代仍有旧写者立即告警 | 比对 processor 版本、信封与点时间、阈值、两个 writer 消费水位和当前证明代次，防止将缺位统计混入合法明确拒绝 |
| `iot_rule_scope_lag_seconds` 为副本活动范围最老未核对时长，连续 30 秒 ≥ 10 秒。`iot_rule_scope_gaps_total{reason}` 在 5 分钟内增加 | 对比 device 的 head、floor 与 rule 目录进度。核实断页、版本回退、租户锁和索引占用，修复后再开放受影响范围 |
| `iot_iam_grant_checks_total{caller,result}` 中 error 占比 5 分钟 > 1% 且样本 ≥ 100。`iot_iam_notification_resolutions_total{result}` 出现调用方越权立即告警 | 核对 IAM 主库、调用方 kid、时钟和开关。拒绝次数单列，禁止通过调长授权租约止警 |
| `iot_command_rule_dispatch_total{trigger,result}` 中 `hash_mismatch` 或 `epoch_regression` 有新增 | 立即隔离来源、查询原命令、动作意图和审计。只读核实后解除。禁止重新生成请求键 |
| `iot_script_circuit_open_total` 规则池增量与租户排队超限 | 排查受影响的版本和池，分别验证普通租户与产品池。源码故障重新发布，平台故障按池恢复 |
| `iot_push_p3_update_age_seconds{kind}` 从提示时间到写出，5 分钟 P99 > 5 秒。新增 `iot_push_p3_dropped_total{kind,reason}` | 按类型检查发布端、core、授权刷新和慢连接，重新获取原服务事实。另以端到端探针核对用户收帧，服务器写成功不能替代收帧 |
| `iot_device_security_windows_total{result}` 连续 2 个分钟桶缺少完整覆盖 | 对照启动实例和 connector 队列，核实重启、窗口偏差和范围，先恢复采样，再由有效样本解除告警 |

各服务沿用 app 的存活、就绪和优雅退出接口。应用启动核实迁移、调用方和流定义。rule 在单租户未就绪时只隔离该租户。失效订阅未启动、全局索引不可用时不得接管消息。后台统一用注入时钟和 errgroup，先停新领取，等待写入与短事务结束，再关调用池和广播。SLO 与告警演练按 [验收设计](p3-acceptance.md) 的业务端点执行，授权绕过或跨租户泄露任一发生即失败。

## 11. 实施依赖、验证和发布回滚

### 11.1 实施单元

每行是可拆分的实施任务，正式编号按开工时的改动记录分配。自有服务的任务表可引用以下入口，避免重复建设目录、白名单、路由和状态机。

| 顺序 | 依赖 | 文件范围与交付 | 可执行验收 |
|---|---|---|---|
| I1 兼容契约 | P2 基线合入、共享契约评审 | `api/proto/iot/{iam,device,command,script,event,push,data}/v1`、rule 反向方法、公共错误、`pkg/mq` 构造和 TEST-37 样例，生成代码与 OpenAPI | `make generate`、buf lint 与 breaking。新旧二进制交叉读，未知字段不改变旧语义 |
| I2 授权与目录 | I1 | `services/iam/internal/{biz,data,service}`、迁移、内嵌目录与 `conf`，`pkg/{authn,principal,iamclient}`，apigw 签发 APP 声明 | 角色和菜单对账、主体序列化往返、失权、租户快速复启、501 人超限、错误 kid 拒绝 |
| I3 范围和模型 | I1、I2 | `services/device/internal/{biz,data,service}`、设备及分组仓储、迁移、`services/{device,product}/conf`，rule 目录按第 4 节接入 | 分组 etag 不变也能追赶。快照中删除重建、重放、失效丢失、部门树更新、7 天缺口和重启用例通过 |
| I3a 逐点资格 | I1、P2 processor 和 data 写入基线 | `services/processor/internal/{biz,data}`、`services/data/internal/{service,biz,data}`、`pkg/latest`、`services/rule/internal/data`、Valkey ACL 与 schema.data | 三种属性路径、真值和缺席的跨版本编解码、同槽脚本、回填、旧写端退出、镜像覆盖与三项 data 内部方法的鉴权，按 V14～V17 和[上行设计](p3-ingest.md)的冻结与恢复负例验收 |
| I4 平台样本 | I1、I2、alarm 的样本定义 | `services/{connector,device,iam,pki}` 的分桶、汇总、来源迁移、窗口验权和 outbox | 真实与未知租户分开，缺节点不构成恢复，发两次同窗口只入账一次，窗口截止后到达不改写已发布结论 |
| I5 命令与脚本 | I1～I3、rule 的动作表、不可变版本与目标风险清单 | `services/command/internal/{biz,data,service}`、`services/script/internal/{biz,data,service}`、`pkg/scriptclient`、新调用方与规则专池 | 指令事务提交后丢响应、跨月和 24 小时后重投、上线前撤权、未知结果拦截、接收端去重、回执先到、脚本池故障和摘要错配全部可复现 |
| I6 网关与推送 | I1～I3、业务模块对外契约 | `services/apigw/{server,conf}`、`services/push/internal/{biz,data,service}`，WS/SSE 夹具、网关安全和 OpenAPI 唯一性测试 | 内部方法 404、签名原文和路径篡改拒绝、单票争用、跨用户接收为零、四类新增任务与旧订阅并存 |
| I7 上线与联调 | I1～I6，含 I3a 及业务模块 | `configs/`、`deploy/{compose,helm,nats,observability}`、`docs/ops/runbooks/`、`test/{integration,e2e,load}` | 按第 11.2 节复演，记录版本和环境。执行 `make ci`、`make test-integration` 和 `make up && make e2e`，并提交专项压测和故障报告 |

### 11.2 必须交付的反例

单测使用表驱动、可控时钟和 eventually。真实 PG、NATS 与 Valkey 用 testcontainers，覆盖 RLS、并发事务、队列和重启。解析类输入补 fuzz。下列判据均用独立测试观察值核实，不能仅凭日志判成功。

| 编号 | 操作 | 必须观测到的结果 |
|---|---|---|
| V1 | A 离组、B 加入、动态条件变化、批量导入与扫描并发。打乱并丢失两类广播，再重放变更前的输入 | 源提交到每个就绪副本 ≤ 10 秒。旧输入不触发新成员动作，旧 timer 无效，重入新建状态段。超保留时进入明确缺口 |
| V2 | 注入满足阈值的 `simulated=true`，再分别发相同值的真实上报和 backfill | 模拟消息只有消费确认和计数，真实样本才推进窗口，补传不续期。核对业务表、等待、告警、通知、命令、订阅、转发均无模拟副作用 |
| V3 | 受限部门查询、导出中移出设备、授予者角色缩小、租户停用并立即启用，定向丢弃授权广播 | 不可见对象逐项排除，统计与列表一致，原文件不签发。旧任务、WS、命令和已排队外发拿不到新代许可，未撤权租户正常 |
| V4 | 同一输入两次签名、同 nonce 重放、换路径、重用事件 ID 改正文、伪造内部 metadata | 合规重签只产生一个执行。签名或 nonce 错误在入口失败，异内容明确冲突。对外描述符和路由表无内部接口 |
| V5 | 两副本同时创建动作，提交后丢响应。跨月及请求记录清理后重试。断线期间撤销授权再上线 | 一个动作只有一个 command_mid。补发前被拒。已写出可能性继续保留，旧应答不复活超时动作。未失权对照设备正常 |
| V6 | 原始 REPLY 伪成功，COMMAND 乱序和迟到补记。以 hop 7、8、9 分别触发同一规则 | 原始回复不能推进成功，同一状态只触发一次。7 可生成 8，8 不再生成动作，9 拒绝继续处理，根 ID 全链一致 |
| V7 | 同租户同 ID 的产品与规则脚本分别返回不同值，注入死循环、超限、内存故障及版本摘要错配 | 互不命中对方缓存和熔断器，无逃逸或明文泄露。转换提交前崩溃只重做纯计算，提交后重试外发字节相同 |
| V8 | 两个用户加平台管理员同时订阅，切换权限、慢连接、重连，并发兑换同票和跨组 ack | 健康用户 5 秒内看到授权告警。站内信只到本人，平台告警要求额外权限，越权帧数为零。同票至多一条连接，错误组不能推进游标 |

**授权连续性和重复写出专项**使用可控时钟、真实 PG 与两个后台副本，主动屏蔽失效广播。按动作同时采集命令的 `Outbound.Send` 调用、接入节点接收次数、设备传输次数和接收端业务效果。每个反例都应有未变更对象及新授权的正向对照。

| 编号 | 故障与并发 | 断言 |
|---|---|---|
| V9 | 在一次 2 秒续租间隔内，分别做 USER 禁用再启用、撤销后归还角色、APP 停启或负责人收权，最终权限与原来相同。另做登出和行更新回滚 | 对应 `principal_epoch` 或影响 APP 的共享代次已递增。旧动作、订阅票据和未确认回执均不能跨代使用。正常登出不撤销持久授权，回滚不消耗代次。旧业务版本不能借新授权复活 |
| V10 | 共享角色先收缩再恢复、部门树移出又迁回、套餐先关后开，丢掉全部广播。复核响应乱序且夹入缺少代次的旧版消息 | `grant_epoch` 严格高于旧值。USER 和 APP 旧意图均被拒。新授权按当前权限建立。缺值、回退及失效前的迟到响应不给许可，未涉及租户无影响 |
| V11 | A 触发 B，下发前只移出 A，或只移出 B。同一轮内再加回，分别覆盖静态组与标签动态组。暂停目录追赶，注入水位已写但撤销尚未到生效时间的变化 | 对命令首次、离线补发、sink、站内信和外部通知逐项断言实际外发次数为零。水位不齐只等待，已验证旧段关闭后不复活。新输入只认新段，目标 B 在组不能替代来源 A |
| V12 | 未提供设备幂等的普通 M2M。模拟接入已写但 ack 丢失，生成 `Unknown + RetryOnce=true`，切换会话、重投定时器、上线、扫尾。另在 SENDING 提交后、写出后及结果提交不明时分别崩溃 | ack 丢失时平台只调用一次发送。写出前崩溃可能零次，各崩溃点恢复后无第二次发送。记录保持未知直至回证。明确未找到接收节点的对照允许重新复核后发送。普通 P2 北向调用仍走原路径 |
| V13 | 危险目标缺证据、目标清单错版、透传丢键或 M2M 缺少约定键。对合规目标做设备重启和 QoS 1 重复交付，另重放已过幂等期限的旧尝试 | 前四种禁止写出。合规目标可收到多个物理帧，同键业务效果和去重落账仅一次，错误摘要冲突隔离。超时限、旧许可或新业务键均不能作为原动作的补偿 |

**属性资格专项**从 processor 的原始信封进入。逐项核对标准事件、普通与合格时序表、值与证明的同槽读取、窗口和动作记录。

| 编号 | 场景 | 通过条件 |
|---|---|---|
| V14 | 固定 R 为整毫秒，L 为 60 秒。新 `property/post` 同报文给 0、60,000、60,001 毫秒前的点，及超前 1、300,000、300,001 毫秒的点。再用补传顶层 ts 配一个新点。测试严格和宽松丢弃、同名伪造字段及阈值变更后重投 | 首组依次为真、真、假、假、假、真。最后一点已更正为 R。补传顶层的点为假。被丢弃点不编码，重投不重算，伪造无效。旧点不改变其他点的资格、缺报计时或控制条件 |
| V15 | `batch/post` 混入新旧组及重复属性。明文和透传的 `get_reply` 覆盖成功、失败、无模型、夹带 ts、非法属性及模拟。旧新 protobuf 交叉解码显式 true、false 和缺席 | 批次逐组判，合格应答的属性均按 R 判断，原 REPLY 与命令判定不变。模拟零业务写。旧读者保留原字段及 push 展示，缺席和 false 都不能驱动实时、等待或周期动作 |
| V16 | 普通最新值先有合格点，同毫秒写入无资格的相同或不同字节，再用更旧点、普通回填及新合格点覆盖。模拟旧进程写入、单键删除、错代、只读 ACL 越权、脚本缓存失效和重启 | 逐次比较原子快照，不出现“新值配旧证”。同毫秒不合格上报撤销旧证明。未胜出点不改变已有结论。普通回填只能在原值同毫秒且字节一致时保留旧证明。缺证据时跨设备条件为 UNKNOWN，不下发。换代后只用新代的合格证据 |
| V17 | 同一数值路径在不同采样时刻写入两个合格点 1 和 3、补传点 100 和普通回填 200，分别查询完整与跨越切换边界的窗口。以 rule、其他 SERVICE、USER 检查三项 data 内部方法 | 普通历史保留四值。完整镜像 COUNT=2、AVG=2，未覆盖窗口拒绝。只有 rule 可调，核销无正文且仅同租户同规则同日的匹配键成功。内部方法无 REST 路由。退回旧写端后旧证明不得再次启用 |
| V18 | 09:59:59 指令超时，10:00 新建 TIMEOUT 规则，10:00:01 来补记且补记先投。另注入缺失写出证据与旧版 disabled | 新规则不触发。旧规则有资格时只认原终态一次，旧版无候选时零次。缺证保持待核实或未知，不得自动补发 |
| V19 | 普通值班员只具本人范围，用当前邮箱申请并验证，换址再换回，另试非 notify 及代租户请求 | 首次合规自助可用。地址修订变化、代次切换、借用权限和冒名申请均拒绝。其他用户看不到验证码 |

### 11.3 发布与回滚

1. 先部署兼容字段、迁移、密钥与白名单、权限目录、网络和 NATS ACL。升级所有设备写入方后再记录起始水位，防止混部的旧写路径漏记。确认旧 IAM 租户、主体、角色、目录、部门与套餐写入方全部退出再签发首批长期授权。任何相关写路径回退时先停派发，核对期间受影响租户并推进代次，未能证明连续性的授权一律重新申请。迁移期间保持新能力关闭。
2. 按 [运行设计](p3-operations.md) 先为切换预留 EVENTS 缓冲，暂停依赖属性证据的判定和派发。所有 P2 writer 和普通回填进程先撤就绪、停止领取、排空，禁止旧实例重调度。停进程、撤销旧写凭据并断开已有连接，实测旧端不能再写。切换期间旧证明全部不可信。
3. 用统一新 `latest.proof_epoch` 启动新 data-writer 和 `schema.data`，验证合格镜像、同槽写入、主节点读取和 ACL，再滚动 processor 与 API。旧生产者的消息继续服务普通历史，缺字段只计为无证明。旧实例和在途消息退出后，按各分区确认水位逐路由声明可信覆盖起点。聚合窗口不得越过起点。全量历史回填不能提前该起点。字段 4 长期保留，不重用编号，不将缺席解释为 true。
4. 升级 IAM 与网关签发逻辑、device 与 product 查询、command、script 专池、push 所有副本，再部署业务服务。在测试租户预热范围和授权，验新帧、凭据轮换、恢复与撤权。外部流量最后开放，先单租户，再逐步扩大。
5. 回滚先关闭相关发布和新入站、停止签发与派发，保留已提交事实、消费位置、去重、对账和必要的只读接口。尚有规则指令或离线队列时不得回退到不检查长期授权和写出状态的旧 command。先终止待发或安全排空，确认无未处理操作后再缩容。生产数据库只前滚，保留新增列和迁移。
6. 若恢复旧 processor、writer 或回填链，先撤销本代证明及受影响镜像覆盖声明，冻结缺报、等待和跨设备依赖，禁止旧输入补活。重新升级时重新排空、换代，再建立完整覆盖和新状态段。业务恢复前检查租户代次、范围水位、授权主体、目标修订与未决结果。按原意图对账，旧票据和被撤销能力作废。PITR 后即使记录显示 READY，若不能排除恢复点之后已写出，一律隔离待核。禁止为补偿批量重放原始事件。回滚无法撤销已送达命令、已发送通知或外部已接收内容。

## 12. 开放问题与评审状态

本专题没有需要实现者在运行时猜测的范围选项。接口与安全策略按上文作为评审基线。生产堆内存、范围追赶吞吐、命令复核时延、脚本池容量和弱网下的推送窗口需要在 I7 留下实测记录。审批、压测和真实外发验收均未执行。
