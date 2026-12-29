# P3 跨服务契约与确认点

| 项目 | 内容 |
|---|---|
| 阶段与状态 | P3，待评审，2026-12-27。实施目标，正式 proto、DDL、清单与网关尚未变更 |
| 使用者 | API、共享库、服务、运维与测试负责人。新增一种输入、动作或异步消费者时从本表双向核对 |
| 基线 | 主线 `58fc39f` 与 P2 实施分支 `72160c3`。[P2 数据面契约](data-plane.md)、[平台设计](../architecture/platform-design.md) §5.4、§5.9、§6、§10 |
| 决策 | [0049 执行](../adr/0049-p3-rule-execution.md)、[0050 交付](../adr/0050-p3-signals-and-delivery.md)、[0051 调度](../adr/0051-p3-scheduling-and-analytics.md)、[0052 授权](../adr/0052-p3-access-and-isolation.md) |
| 交付 | [总览与顺序](p3.md)、[部署与容量](p3-operations.md)、[验收](p3-acceptance.md)、[改动记录 0239](../0239-p3-detailed-design.md) |

## 1. 谁定义什么

这一份固定跨服务的方法、身份、事件、确认点和补偿权限。服务文档定义领域状态、北向 API、错误、存储和限额。正式实施同时更新协议描述符、授权清单、事件注册、运维清单和测试。任何一项不符都不能启用对应生产者。

| 权威事实 | 唯一写入方 | 读取与纠偏 |
|---|---|---|
| 主体、部门、租户代次、联系方式 | iam | 后台按批核对授权。仅 notify 可取本次所需联系方式 |
| 产品、TSL、设备、成员变化 | product、device 各管其库 | [既有服务](p3-integration.md)给配置、范围快照和连续变化。广播只失效 |
| 发布区间、编译计划、窗口、执行和动作 | [rule-eval](rule.md) | [内核](rule-runtime.md)无外部 IO。Valkey 可丢弃重建。状态和意图以 rule 库为准 |
| 转发接管、目标结果、订阅游标 | [rule-sink 与 eval](rule-sink.md) | 同一服务库，按身份隔离。sink 写本组尝试，eval 管目标版本、动作、订阅和授权 |
| 指令状态与物理连接回执 | command | COMMAND 提示与原动作关联，通过内部查询核实。设备原始应答由 command 校验 |
| 策略、告警实例、升级、静默和值班 | [alarm](alarm.md) | rule 维护受托的判定和信号顺序。策略和实例的当前结论回查 alarm |
| 渠道、模板、路由、收件、外发与回证 | [notify](notify.md) | 调用方只读自己的聚合结果。站内信本人查，push 仅提示刷新 |
| 一次性定时的当前版本和 cron 的发布历史 | [scheduler](p3-scheduler.md) | 登记方拥有等待原因和发生后的业务进度，按键核对 |
| 时序、聚合、降采样和决策摘要归档 | [data](p3-data.md) | 数据查询与写入只经 data。告警历史由 alarm 自有 PG 查询与导出 |
| 上行原始坐标、规范化结果与处理前缀 | processor 决定输出，data-writer 合并凭证和推进关闭边界 | [上行设计](p3-ingest.md)定义竞争、投递、回收及无法证明的缺口。data 不能取计划正文 |

**实施基线**。主线已有 [DeviceEvent](../../api/proto/iot/event/v1/device_event.proto)、[TimerFired](../../api/proto/iot/event/v1/timer.proto)、[TaskStep](../../api/proto/iot/event/v1/task.proto) 等定义，服务目录不能代表 P2 已上线。对照的 P2 分支已把报文追踪改成 `MessageTraceBatch` 和 `iot.device.message.traced.v2`。P3 不在 TRACE 增加规则结果或改写原始报文行。按 `input_mid` 关联独立摘要。接入前以实际合入的协议再次做兼容检查，保留旧读者窗口。

## 2. 身份、时间与权限

### 2.1 不同标识的用途

| 标识 | 生成和唯一范围 | 重投、重试或修订 |
|---|---|---|
| `tenant_id` | IAM 租户。已验证主体、授权上下文、消息头、消息体和 subject 中存在的租户段一致 | 租户、授权主体与共享授权依据分别使用 `tenant_epoch,principal_epoch,grant_epoch`，旧授权不能跨代派发 |
| `request_id` | [API-80～83](../standards/api-design.md) 可选 UUIDv4。服务间有副作用调用由发起方在首次派发前保存 | 同租户、方法、ID 保留 24 h，核对主体与规范请求摘要。超过窗口继续使用业务唯一键 |
| `mid` | 原输入或新业务事实的消息 ID，等于 `ce-id`。正常发布也等于 `Nats-Msg-Id` | 技术重投保持。MQ-28 的同源拆分按确定序号派生。独立 outbox 事实在首个事务分配后持久复用 |
| `execution_id`、`action_id` | 一次执行及路径中的一个目标动作。一个步骤向多个目的地投递就有多个动作 | 原路径恢复沿用。人工另发新业务记录前驱和操作者，不能覆盖旧结果 |
| `root_mid`、`causation_mid`、`hop` | 首个可信来源、直接触发事实、跨业务联动次数。根的 `root_mid=mid`、无前因、从 0 开始 | 派生联动增一。8 仍可记录结果，不再生成需要第 9 跳的工作。重投、分页与结果对账不增加 |
| `signal_seq`、`occurrence_seq` | rule 按告警键分配前者，scheduler 按计划键分配后者 | 只推进连续前缀。后者包含显式缺口记录，不等于消息数或流序号 |
| `attempt_id`、`lease_generation` | 每次领取业务意图持久化独立尝试与递增代次 | 过期只证明持有权失效，不能证明未执行。迟到结果按原尝试核实，不能直接覆盖新尝试 |

业务 ID 由 `pkg/idgen` 生成 UUIDv7，已有上行与派生 ID 保留原协议。传输为标准 UUID，subject 和 TDengine 用紧凑小写 32 位。`trace_id`、设备报文编号、行号、JetStream 流序号、凭据代次不能代替业务键。业务键相同且摘要不同进入冲突隔离，即使上一笔请求缓存已过期也不能接受新内容。

### 2.2 选版、观察和派发的三次判断

| 输入 | 首次选版与授权上界 | 判断条件或恢复进度 |
|---|---|---|
| PROPERTY、EVENT、STATUS、RAW | `DeviceEvent.receive_time` 所在的目录和成员区间 | 测点按逐点 `sample_time`，事件按 `event_time`，连接状态按 epoch 与状态秩，RAW 按接收时间 |
| COMMAND | 只有 `revision=terminal_revision` 的首次终态事件按原 `finish_time` 选版和成员段 | 终态边沿按 `(tenant_id,command_mid)` 单独去重。修订投影独立更新，补记及内部查询不能合成触发，未知写出不得按失败重发 |
| 告警变化、安全样本 | `DomainEvent.occur_time` 的历史目录 | 告警实例控制修订或安全观测窗口。缺一桶、缺设备或不完整不代表正常 |
| 人工、入站 Webhook | 服务端持久受理时刻。客户端不能提交生效时间、租户或因果身份 | 原始触发 ID 和已审核输入。重试不产生第二次受理 |
| cron | 已确认计划修订与原 `fire_time`，二者都要在有效区间 | 用原窗口与时区计算。晚到再检查控制动作的时限 |
| wait、delay、升级、风暴封桶 | 原意图的版本和代次 | 复核仍在等待、计划截止及证据。取消或旧代到期不产生效果 |
| 子调用、命令结果、通知回证、技术重试 | 原执行的版本、授权链、目标与游标 | 先吸收结果。需要派发的新后继再校验当前权限，不按回执到达时的最新图重算 |

- 时间字段用 `google.protobuf.Timestamp`，时长用 `Duration`，数据库时间用 UTC。保留源精度，业务区间左闭右开。新状态段不采纳早于原精度 `valid_from` 的旧观测。唤醒时刻不等于业务截止，按冻结的接收时间逐点复核当前截止的迟到上限。窗口算子按[运行时](rule-runtime.md)的毫秒、同刻顺序及水位裁决。保留 `event_time_corrected`，不从处理时间反推采样时间。
- 目录时间线按租户提交。只对 `receive_time < covered_before` 的输入判定当前视图已覆盖，空目录也要取得证明。发布切换不得早于此前已授予的上界。[rule §6.2](rule.md)的 3 秒目录边界、[device 范围](p3-integration.md)的 10 秒连续性与 IAM 的 5 秒租约分别成立才可使用。任何一个未知都不能直接确认“无匹配”。
- 派发前再次确认源与目标的当前归属、授权、代次、租约和动作截止。排队时有权不代表允许执行。授权不明时仅保留待办并在预算内重试。已经受理的事实可继续核对。

**连续授权的反例**。用户被禁用后 1 秒恢复，或设备从同组移出又加入。两条广播都丢失时，当前可见列表与最初相同。授权和意图仍需证明中间没有失效。

- IAM 在租户停用、个人或 APP 授权失效、共享权限依据收缩的对应事务中递增各自的代次。分别核对每段授权、审批和 APP 的三项原始值，任何一项变化即冻结，需要重新授权。不能证明共享变更仅扩权时选择保守失效。用户正常登出不影响已授权任务。
- 冻结来源与目标的 `membership_segment_id`。派发前强读 device 主库范围水位，要求本地目录连续追到该水位、原成员段有效、没有已知待生效撤销。一次追赶中移出后又加入不能合并成“未变化”。控制 B 时也要复核触发它的 A。适用于首次、离线补发、转发、托管信号和通知来源。

### 2.3 认证与错误

1. 北向 REST 仅 apigw。直接本租户 USER + `DATA_SCOPE_ALL` + 明确的管理与依赖权限才可授权长期执行。使用者不能借发布者读取更多对象。签名 APP 在规则域只触发指定 Webhook 或按绑定消费订阅，不成为长期授权人。数据查询与导出按各自操作另行鉴权。用户推送与 APP 可靠订阅使用不同连接。详见 [API-142](../standards/api-design.md)。
2. 内部方法均在 `iot.<svc>.v1.InternalService`，`auth.internal=true`，仅 SERVICE，配置调用者与权限码双重白名单。网格 mTLS、签名 kid、受众、签发者与当前服务身份都要匹配。除 IAM 专属受众外沿用 P2 的 `iot-internal`。入口重新发本服务令牌，不能转发原用户令牌。进程部署名与逻辑身份见[运行设计](p3-operations.md)。
3. 业务写请求的 `request_id` 按 API-81，沿用 P2 `ScheduleTimers`、`CancelTimers` 的版本例外。只读批量方法有可选字段，授权重查不得从幂等缓存取旧许可。机密输出只存已完成标记和核对所需摘要，重试同号返回 `CONFLICT` 与 `completed_not_replayable`。新尝试仅在原尝试已查明、已作废或租约已回收后建立。
4. 每次执行只服务一个租户。调度器的既有跨租户批次逐租户执行。跨租户派发提示 `GetDispatchOffer` 仅从已选出的候选提示取定位信息，不接受任意租户查询。候选枚举按 PG-28，详细操作在应用账号租户事务中执行，写变更与本地审计同事务。
5. 参数、范围和超限使用统一 [reason](../standards/error-codes.md) 与中英文模板。未认证返回 `UNAUTHENTICATED`，缺功能权限 `PERMISSION_DENIED`，对象不可见和不存在均为 `NOT_FOUND`。表单非法 `INVALID_ARGUMENT`，版本竞争 `ABORTED`，过期或未就绪 `FAILED_PRECONDITION`，超配额 `RESOURCE_EXHAUSTED`，依赖故障 `UNAVAILABLE`。deadline 到期先按业务键查证。禁止将空响应、超时、查无权限或少项转成成功。

## 3. 内部调用登记

下表采用 `服务.方法`，同一行的方法与权限按书写顺序对应。只列 P3 新增或扩展的调用关系，保留 P2 已获准的调用方。除明确说明外请求均有 `tenant_id`，版本取正数。方法的详细字段、分页和错误以各节所链接的设计为准。依赖只能通过 `api` 生成客户端访问，所有业务写先有本地意图再从后台发起。不得在数据库事务中等待网络，也不得逐条 EVENTS 同步查询这些方法。

### 3.1 身份、范围、产品和脚本

详见[接入设计 §3～§7](p3-integration.md)。每个未成功的范围核对都使依赖该结果的行动停止。超时不能用空列表代替。

| 调用方 | 目标和权限 | 最小契约 |
|---|---|---|
| rule、alarm、notify、command、data | `iam.BatchCheckGrants`，`iam:grant:batchCheck` | 同租户 1～100 项，每项 `purpose=PERMISSIONS` 要求 1～64 码。仅 notify 允许自助用途 `SELF_ADDRESS_VERIFY`，直接 USER 本人、零权限码，仅返回 SELF，不授予资源权限。返回租户代次、授权版本、范围、主体状态和有效期。主库同一快照，同序全项校验，1 s。续租与派发带 `expected_epochs`，顶层返回 `tenant_epoch,grant_epoch`，逐项返回 `principal_epoch` |
| notify | `iam.ResolveNotificationRecipients`，`iam:notificationRecipient:resolve` | 1～64 个用户、角色或部门选择器，去重后 ≤500 人。按需取邮箱或手机，拒绝越界与截断。本人验证限同一 USER 与一个地址类别，原用户修订、指纹及三代次须一致 |
| rule | `device.ListRuleScope`、`ListRuleScopeChanges`、`BatchGetRuleScope`，均为 `device:ruleScope:read` | 首次快照、固定上界增量、小范围复核。每页 ≤3 MiB，2 s。局部结果不能推进全量水位 |
| rule、alarm、data | `device.ResolveDeviceTargets`，`device:deviceTarget:resolve` | 每批 ≤1000 个 ID。增加强校验组织树、校验预期版本与设备禁用状态。仅 data 可请求同一快照下的连接状态，用于存量设备的已有前缀接续 |
| connector | `device.ReportSecurityWindow`，`device:security:report` | 仅已知租户。以 `boot_id`、UTC 分钟窗口去重上报认证失败、短连接和完整度 |
| rule、alarm | `product.ResolveProductConfig`、`ResolveThingModel`，`product:productConfig:resolve`、`product:thingModel:resolve` | 锁定已发布配置、物模型版本与摘要，禁止读取产品密钥 |
| rule | `script.BatchTransformRule`、`RunDraftRuleScript`，`script:ruleScript:batchTransform`、`script:ruleScript:runDraft` | 已发布节点同引用 1～16 条，2 s。草稿仅单样例，5 s，不入发布缓存 |
| 规则脚本池 | `rule.ResolveRuleScript`，`rule:ruleScript:resolve` | `rule_id,version_id,node_id,source_sha256` 全匹配才取该节点源码，1 s。无草稿、产品脚本回退 |

### 3.2 控制、信号和派发

详见[规则 §6、§9](rule.md)、[告警 §6、§9](alarm.md)与[转发 §5](rule-sink.md)。反向方法只读已提交意图或领取限定的尝试，禁止在方法中沿原调用链同步触发新工作。

| 调用方 | 目标和权限 | 业务键、输出与恢复 |
|---|---|---|
| rule | `command.IssueRuleCommand`、`GetRuleCommand`，`command:ruleCommand:issue`、`command:ruleCommand:read` | 动作 ID、目标、版本、授权、因果与属性/服务/消息三选一。异步 5 s，同步等待总上限 33 s。按原动作查 `command_mid,revision,state,delivery_unconfirmed` |
| command | `rule.AuthorizeCommandDispatch`，`rule:commandDispatch:authorize` | `action_id,device_id,version_id,request_hash` 换已核实的授权、代次与期限。每次实际下发前，还须 command 自行复核 IAM |
| alarm | `rule.UpsertManagedRule`、`DisableManagedRule`、`GetManagedRule`，`rule:managedRule:upsert`、`rule:managedRule:disable`、`rule:managedRule:read` | `policy_id,revision` 顺序控制，写入带 `grant_ref`，登记另带 `spec`。返回绑定、版本、发布 ID、状态、期望和活动修订、生效时刻。单策略显式设备和设备覆盖各 ≤500，托管 spec ≤256 KiB，更大设备集用组或产品 |
| alarm | `rule.PreviewManagedRule`，`rule:managedRule:preview` | `policy_id,spec,grant_ref,samples,simulation_inputs` 只读试跑，输入输出各 ≤1 MiB，最多 256 条 / 24 h，≤4096 份拟动作与回执、32768 次节点执行，5 s。北向再收紧 |
| alarm | `rule.ListManagedSignalFences`，`rule:managedRule:read` | `policy_id,revision,page_size,page_token`，新修订查 `previous_revision,items,next_page_token`，每页 ≤500。逐键给兼容性、状态代及旧版终止序号 |
| rule | `alarm.ListInstanceChanges`，`alarm:instanceChange:read` | `after_seq,through_seq,page_size,page_token`，首次 0 上界固定当前尾。返回 `earliest_seq,last_seq,through_seq,changes,next_page_token`，≤256 个原 DomainEvent，1 s。保留 30 天，越界 OUT_OF_RANGE |
| alarm | `rule.CheckManagedObjects`，`rule:managedRule:checkObjects` | `policy_id,revision,device_ids[1..500],action_ids?`，SCENE 必须同序传动作。返回 `in_scope,scope_revision,membership_segment_id,authorized`。查范围不授权访问设备详情 |
| alarm | `rule.GetAlarmSignal`，`rule:alarmSignal:read` | 按策略、修订、对象、去重值与 `signal_seq` 查询原信号，禁止由告警端自行补造缺失信号 |
| rule | `alarm.GetSignalTarget`，`alarm:signalTarget:read` | 策略和修订定位已启用的 SCENE 目标、动作与去重分量 |
| rule | `alarm.ApplySignal`、`GetSignalResult`，`alarm:signal:apply`、`alarm:signal:read` | 按 `action_id` 幂等，收完整序号前缀。信号 ≤16 KiB，证据 ≤4 KiB。按原动作查最终处置，`BUFFERED` 仅证明已接手 |
| rule-sink 所在组 | `rule.AuthorizeSinkAttempt`，`rule:sink:authorizeAttempt` | 身份和组匹配，`delivery_id` 或 `test_id`、租约代、尝试 ID 单次受理。RPC 上限 2 s，材料使用限 §2.2 的更短许可 |

### 3.3 通知、值班和回证

详见[通知 §6～§10](notify.md)。核验请求与领取材料拆开，egress 不能选地址、模板、用户或密钥，不能查询渠道库。内部 `InternalService.GetRoute` 与公开 `RouteService.GetNotificationRoute` 各有请求与返回视图。

| 调用方 | 目标和权限 | 最小契约 |
|---|---|---|
| rule、alarm | `notify.GetRoute`，`notify:routeSnapshot:read` | 精确路由修订，返回状态、适用来源、变量类型、期限、摘要和可证明的送达能力 |
| 原请求来源 | `notify.GetNotificationResult`、`RetryNotification`，`notify:notificationResult:read`、`notify:notification:retry` | `notification_id,action_id` 查聚合修订和可重试资格。人工补偿另验 `expected_revision,request_id`，只碰符合条件的失败项 |
| notify | `rule.CheckNotificationAuthorization`、`alarm.CheckNotificationAuthorization`，`rule:notification:check`、`alarm:notification:check` | `notification_id,action_id,route_id,route_revision,request_digest` → `authorized,valid_until,event_type,merge_scope,storm,original_mid`。首次制定计划和每批发送前均强复核。仅获准时返回原意图的事件类型、合并范围、风暴标记和初始 mid。缺少证据时停止派发，先升级 rule、alarm。有效期最长 5 s，外发复核仍限 1 s |
| notify | `alarm.ResolveOnCall`，`alarm:onCallGroup:resolve` | `on_call_group_id,at` 按原发生时间取排班修订和 ≤500 用户 ID，成员失效不补入未获准的人 |
| notify-egress | `notify.GetDispatchOffer`、`ArmDispatch`，`notify:dispatchOffer:read`、`notify:dispatch:arm` | 先取租户、任务 ID、代次、提示期限。带证明摘要与请求 ID 领取一个尝试和启动期限 |
| notify-egress | `notify.GetDispatchMaterial`、`ReportDispatch`，`notify:dispatchMaterial:read`、`notify:dispatch:report` | 尝试 ID 与持有证明换最少材料。按同一尝试报告操作、观测时间、结果和证据。报告丢失可重报，冲突隔离 |

`receipt_pending` 是顶层 uint32，包含待查证的 ACCEPTED 和 UNKNOWN。`reconcile_until` 为最晚实际发送尝试后 72 h，无外发时缺席。新获准的补偿尝试可以延后它。SEND 的起发截止不阻断已发项的只读 QUERY。按查询专用权限重新复核，最后一档在尝试后 71 h，保留 1 h 调度和回包余量。原服务按该时间核对末次修订。

### 3.4 时间与数据

详见[调度](p3-scheduler.md)和[分析](p3-data.md)。没有租户提交任意 SQL、下行地址、owner 或平台巡检计划的入口。

| 调用方 | 目标和权限 | 最小契约 |
|---|---|---|
| rule、alarm | `scheduler.ScheduleTimers`、`CancelTimers`、`GetTimer`，`scheduler:timer:schedule`、`scheduler:timer:cancel`、`scheduler:timer:read` | 登记、取消每批 1～500 项，按 owner、租户、kind、key 和版本。P3 取消须有版本上界，逐项核对。按键查最高版本与结果 |
| rule、data | `scheduler.UpsertCron`、`DisableCron`，`scheduler:cron:upsert`、`scheduler:cron:disable` | 单租户单键，以 revision 替换或按 max_revision 停用，保留先停用墓碑。返回当前修订、生效状态与处理结论 |
| rule、data | `scheduler.GetCron`、`ListCronOccurrences`，`scheduler:cron:read` | 按键查当前定义、待发和已决进度。按 `after_seq` 分页核对逐条发布或合并缺口，跨修订不清序号 |
| rule | `data.QueryRuleAggregate`，`data:property:aggregate` | 绑定、版本、发生 ID、`read_id`、`correction`、范围、同产品 1～100 设备、数值路径、枚举运算和已结束的 1 s～31 d 区间。按当次 `expected_org_tree_version` 和固化的 `expected_model_version` 复验。只读已证完整且锁定来源前缀的合格数值镜像。按序返回 `value?,sample_count,quality` 和查询时刻。COUNT 无样本允许 0，质量仍为 EMPTY |
| rule | `data.ListRuleExecutionRecords`，`data:ruleExecution:read` | 规则、范围、`expected_org_tree_version` 和 ≤31 天时间窗，另可按输入/根 mid、版本或执行过滤。每页 ≤100 条，先做权限过滤再返回。不得以调用服务权限披露平台或多设备摘要 |
| rule | `data.BatchCheckRuleExecutionRecords`，`data:ruleExecution:batchCheck` | 仅供内部归档对账。`tenant_id,rule_id` 加同 UTC 日 1～100 个 `(check_id,record_time,record_id,expected_digest)`，可选 `request_id`。截止 2 s，按序只返回批内唯一 `check_id`（uint32，1～100）及 MATCH、MISSING、CONFLICT 或 UNKNOWN。错序、缺项和重复整批拒绝。无用户代理、无范围参数、无正文，禁止用于北向查询 |

每轮 `read_id` 是 UUIDv7，绑定原发生、版本与窗口。初算 `correction=false`，锁首个覆盖窗口结束的 U。授权更正另建 `ruleRecomputeTasks` 任务和读取轮次，`correction=true` 锁首个覆盖受理时刻的 U。所有页、分片与重试沿用原轮次。`UNAVAILABLE / DATA_INGEST_PENDING` 等待原始截点，`FAILED_PRECONDITION / DATA_COVERAGE_INCOMPLETE` 明示缺口。更正不重做动作。

**审计边界**。管理变更、人工补偿、授权签发等按 API-124 和 SEC-120 记录脱敏审计。既有内部定时批次和高频纯数据面操作仅在满足 [SEC-120](../standards/security.md) 的全部条件、设计和 proto 逐项登记时免逐次业务审计，例如通知 `ArmDispatch`、`ReportDispatch`。仍保存业务尝试证据、计量与拒绝告警。`AuthorizeSinkAttempt` 逐次审计，预算单列。业务权限和 API 例外不能互相推导。

## 4. 协议与消息载荷

### 4.1 兼容增量

路径相对 [api/proto/iot](../../api/proto/iot/)。下列编号已对照两条基线。类型后面的数字为字段号或枚举值。旧消息缺少新增字段时只兼容其原有用途，不能凭缺省值取得新授权。新写者启用前验证所有读者均支持相应能力。

| 文件与消息 | 追加内容 | 兼容规则 |
|---|---|---|
| `event/v1/device_event.proto`，`DeviceEvent` | 沿用 `int32 hop=12`，新增 `string root_mid=13, causation_mid=14` | P2 原始输入归一到本消息为根。已声明规则来源的动作必须给完整因果 |
| 同文件 `PropertyPoint` | 保留 1～3，追加 `optional bool rule_eligible=4` | 由 processor 逐点确定，缺失或 false 不参与实时判断、窗口、最新值依赖和规则聚合。普通历史查询继续保留原语义 |
| 同文件 `PropertyReport` | 保留 1～3，追加 `int64 source_seq=4, string source_epoch=5, optional uint32 source_partition=6` | 首次 UPLINK 实际序号、部署代 UUIDv7、原分区。0 是有效分区。缺项、跨代或越界不得进入规则镜像。不能用网关子设备重算原分区 |
| 同文件 `CommandRecord` | 保留 1～21。`string action_id=22, optional bool delivery_unconfirmed=23, optional int64 terminal_revision=24` | 仅规则来源有动作 ID。写出证据缺失时先核实。首次终结冻结修订与完成时刻，补记沿用。无原终态不得触发 |
| `event/v1/timer.proto`，`TimerFired` | `int64 cron_revision=10, string occurrence_id=11, int64 occurrence_seq=12` | 仅 cron 必填，`occurrence_id=fire_id, occurrence_seq=version`。原 1～9 号不变，`payload` 仍 ≤4096 字节 |
| `iam/v1/events.proto`，`TenantStateChangedPayload`，`iam/v1/internal_service.proto`，`TenantState` | 正数 `int64 tenant_epoch`，分别为 3 和 5 | 旧事件只失效，不以零值判定同代。聚合修订仍独立排序 |
| `iam/v1/internal_service.proto`，`ResolveAccessKeyResponse` | `string access_key_ref=12, int64 app_revision=13` | APP 签名上下文带 `ak_ref,app_rev`，只准从校验结果签发，缺失拒绝 P3 入口 |
| `device/v1/internal_service.proto`，`ResolveDeviceTargetsRequest`、`DeviceTarget` | `bool require_current_scope=9, int64 expected_org_tree_version=10, bool include_connectivity=11`，目标 `optional bool disabled=4, google.protobuf.Timestamp create_time=5, DeviceConnectivity connectivity=6` | 四种选择方式和原分页不变。启用强复核前退出旧服务副本，不能把缺字段误作已校验。data 用创建时间核对状态前缀，缺证为未知 |
| `push/v1/realtime.proto`，`UpdateType`、`ServerFrame` | `UPDATE_TYPE_ALARM=5, UPDATE_TYPE_PLATFORM_ALARM=6, UPDATE_TYPE_INBOX=7`，oneof `alarm=11, inbox=12` | 只给明确订阅的新客户端。内部头和接收人路由不回显。旧客户端维持原四类 |

**属性的可信来源。** 设备、租户脚本、重放工具均不能指定 `rule_eligible`。仅在 `!simulated && !backfill` 且 `0 ≤ receive_time - sample_time ≤ 当时产品的 LateThreshold` 时为真，使用处理后的有效毫秒时间。规则入口再验信封与逐点资格。历史路径只开放已批准的无状态转发，模拟事件始终排除。混合新旧点的批次不能用一个报文时间代替逐点检查。详见[接入设计](p3-integration.md)。

- 转存 SCRIPT_RETRY 追加 `Iot-Source-Epoch`、`Iot-Source-Partition`、`Iot-Source-Sequence`、`Iot-Plan-Phase` 和 `Iot-Plan-Digest`。阶段为 decode 或 reply，分别引用 ingress 或 reply 的转存结论。原坐标、可信账号和原始字节共同校验。重放保留第一次上行的来源，见[上行设计 §2](p3-ingest.md)。
- 取跨设备值时同时验 `iot:dp:*` 当前值与同槽 `iot:dp-proof:*` 的证明。同毫秒不同来源或资格矛盾时撤证。冷回填期间及其安全下界以内不签发证明。P2 缓存、无来源的回填、过期或不匹配不能作为真实观测。data-writer 独写两个键，rule-eval 只读。读不到合格证据时依赖值为未知，禁止退到普通历史最后一条。
- data-writer 在原消费者中同时写普通属性与同档位的合格数值镜像 `rprop_{pid}`。镜像按 `(ts,mid)` 写入，合格点同毫秒逐列按 `(receive_time,mid)` 取最大。全部必需写入且连续进度事务提交后才确认。聚合规则仅读镜像，普通降采样读原表。换档、剪枝、镜像上线或中断导致覆盖不完整时阻断相应规则窗口。排空并停用旧写者和回填端，撤回写权限、断开旧连接。新版 writer 使用统一的 `latest.proof_epoch`，之后滚动 processor 与 api，排清旧消息，逐路由声明覆盖起点。回退旧版本后必须换代，不能从旧属性表倒推资格。详见[数据设计](p3-data.md)。

### 4.2 新增消息的共同约束

- 统一的异步信封位于 `iot.event.v1`，领域消息用 [DomainEvent](../../api/proto/iot/event/v1/domain_event.proto) 和登记的 `Any`。解析固定的全限定类型，校验 source、type、aggregate_type、aggregate_id、aggregate_version、actor、租户、时间、subject 与 `ce-type`。未知字段按 MQ-69 忽略，涉及业务授权语义的扩展升级契约版本，禁止以未知枚举选择默认动作。
- `ce-source=/iot/<svc>` 标示逻辑服务，`ce-specversion=1.0`，`ce-datacontenttype=application/protobuf`。租户数据带 `ce-tenant`。`ce-time` 使用原事件时刻的 UTC 毫秒表示，正文保留所需精度。统一传播 `traceparent`，不得依赖 baggage 鉴权。头值与路由都不能证明发布者身份，仍需账号 ACL 和业务核实。
- 消息头与正文合计不超过 MQ-24，按下表执行更紧预算。禁止口令、凭证、令牌、手机号、外部地址和未受控变量。调试日志不能兜底保存原文。正文扩展使用新字段号，废弃字段号和名字同时 reserved。非零枚举、UUID、字符串字节、列表、时刻和互斥关系由 protovalidate 与消费边界共同校验。
- 业务事件和审计由受权服务本地事务写出。发布者只发送持久化过的不可变字节，同一传输 ID 替换内容为永久冲突。通知业务摘要用 [notify §10.2](notify.md) 的定长与长度前缀编码对比。SINK、SUB 的传输摘要用收到的原始字节核对，避免重新序列化造成假冲突。

### 4.3 DOMAIN 载荷

每行 `DomainEvent.id=ce-id=outbox.id`，`type` 等于 subject 去掉 `dom.`，`ce-type=iot.<type>.v1`。设备变化发送频率与权限不取代已有 `dom.device.device.changed` 和 `access_revoked`。

| subject | 精确的 `Any` 类型 | 关键字段、业务约束 |
|---|---|---|
| `dom.device.device.updated` | `iot.device.v1.DeviceUpdatedPayload` | `scope_seq,changed_at,device_ids,changed_fields,full_refresh`。最多 500 个 ID。超限整段失效，不把删减后的列表当全量 |
| `dom.device.group.members_changed` | `iot.device.v1.GroupMembersChangedPayload` | 同一租户序号，带 `changed_at,group_id,kind,added_ids,removed_ids,full_refresh`，增删合计 ≤500。序号对应可能含多项的事务 |
| `dom.iam.security.sampled`、`dom.device.security.sampled`、`dom.pki.security.sampled` | `iot.event.v1.SecuritySample` | `kind,scope,subject_id,window_start,window_end,value,limit,complete,resolved`。按来源、对象、类型、窗口唯一。仅有真实租户归属的观测，固定来源对应类型。缺失、不完整或已淘汰的样本不能解除告警 |
| `dom.alarm.instance.changed` | `iot.alarm.v1.InstanceChanged` | `alarm_id,revision,alarm_change_seq,policy_id,policy_revision,object,state,level,change,disposition,action_id?,mid,root_mid,causation_mid,hop`。以实例控制修订为聚合版本。计数增加和备注不触发新联动 |
| `dom.notify.delivery.changed` | `iot.notify.v1.DeliveryChanged` | `notification_id,source,action_id,business_key,route_id,route_revision,revision,state,counts,reason,updated_at,receipt_pending,reconcile_until`。以通知 ID 与聚合修订定位完整结果。受理、终结及证据更正按更高修订收敛，不能借不同来源的结果建任务 |

告警传输的 `DomainEvent.id` 与 `InstanceChanged.mid` 分别为新事实 ID 与业务证据中的输入 ID。联动消费以新事实 ID 去重，保留原始证据链。平台对象走 DOMAIN，不构造设备、产品或 EVENTS 分区，保留 `iot.evt.*.alarm.>` 不启用。

### 4.4 工作与归档

| subject、ce-type | `iot.event.v1` 消息 | 身份、约束和保留 |
|---|---|---|
| `notify.{tenant}.request`，`iot.notify.notification.requested.v1` | `NotificationRequested` | `mid,tenant_id,notification_id,source,action_id,business_key,route_id,route_revision,occurred_at,expires_at,variables,root_mid,causation_mid,hop`。来源仅 RULE、ALARM。≤8 KiB，默认 1 h，配置 1 min～24 h。业务键 ≤128 字节。不得包括原始联系方式 |
| `sink.{tenant}.{target}`，`iot.rule.sink.requested.v1` | `SinkDelivery` | 公共字段加 `target_id,target_revision,group,route_revision,payload_digest`。传指针，含头 ≤4 KiB。到期与是否可发按原动作复核 |
| `sub.{tenant}.{subscriptionId}`，`iot.rule.subscription.published.v1` | `SubscriptionMessage` | 公共字段加 `subscription_id,subscription_revision,schema_revision,content_type,payload_cipher,payload_digest,expire_time`。明文 ≤32 KiB，含头与密文 ≤48 KiB。逻辑保留 1～72 h |
| `rule.exec.{tenant}`，`iot.rule.execution.recorded.v1` | `RuleExecutionRecorded` | `record_id=ce-id=outbox.id`。每条摘要自身不可变，同一执行的不同修订用不同记录。每条按 2 KiB 估容量，不能计入原始测点 |
| `timer.{svc}.{kind}`，`iot.scheduler.timer.fired.v1` | `TimerFired` | `owner,tenant_id,kind,key,version,fire_id,fire_time,schedule_time,payload` 加 §4.1 的可选 cron 字段。`ce-id=fire_id`，`ce-time=fire_time` |
| `ingest.receipt.{p}` 或 `ingest.receipt.script`，`iot.processor.ingest.confirmed.v1` | `IngestReceiptBatch` | 平台级消息，同代单一来源，UUIDv7 批 ID 同时作 mid 与 ce-id。1～64 个真实成功序号和已确认下游上界。无业务内容，头及体共 ≤ 4 KiB |
| `task.rule.publish`、`task.rule.recompute`、`task.alarm.export`、`task.data.export`，`iot.<svc>.<kind>.step_scheduled.v1` | `TaskStep` | `(task_id,step)` 条件推进，任务检查点、进度和后续 outbox 同事务。导出对象另在 S3 受控保存。不能直接将敏感结果放入任务 |
| `audit.{svc}.{entity}.{action}`，`iot.audit.record.created.v1` | `AuditRecord` | 同一审计 ID 只追加一次，按来源和操作核对前后摘要。复用 `iam-audit` |

`IngestReceiptBatch` 采用 `string mid=1, string source_epoch=2, SourceKind source_kind=3`，用 `oneof source` 保留来源存在性，二选一为 `uint32 source_partition=4` 或 `string script_pool=5`，后接 `repeated int64 source_sequences=6, int64 max_retry_seq=7, repeated int64 max_event_seq=8`。枚举 0 拒绝，1 为 UPLINK，2 为 SCRIPT_RETRY。分区与路由或已登记真实池一致，原序号为正、升序且不重复，禁止以范围替代。转存上界无产出为 0，EVENTS 向量长度为 P，各项非负、无产出为 0。按平台级记录处理，禁止携带 `ce-tenant`，即使为空也拒绝。接收方检查原始头的缺席，不能仅用 `Tenant()==uuid.Nil` 推断合法。内部审计使用登记的平台租户。

- SINK 与 SUB 公共部分为 `tenant_id,tenant_epoch,dispatch_id,action_id,execution_id,binding_id,binding_revision,version_id,input_mid,root_mid,causation_mid,hop,event_time,deadline`。按对象填 `product_id,device_id` 或 `object_type,object_id`。`ce-id=action_id`，不同目标分配不同动作。派发截止、客户可读期限、流实际保留和原始意图留存分开计算。
- 执行摘要含 `tenant_id,rule_id,record_id,record_time,execution_id,binding_id,version_id,revision,state,input_mid,root_mid,causation_mid,hop,source_kind,duration,action_count,failed_count,restricted`。单设备或单动作才附相应 ID，另可带节点和原因。写入 `iot_ops.rule_exec` 的 `ts=record_time` 毫秒、`mid=record_id`，不同修订可在同毫秒共存。原始载荷、脚本、地址和回证原文不入库。列序与读取见 [data §5.3](p3-data.md)。
- cron 以 `owner,tenant_id,key` 隔离。`UpsertCron` 同时固定 `expression,time_zone,tzdb_version,misfire_policy,start_time,payload`，非 UTC 必须有时区库版本。`version` 为计划键上发生记录的流水号。`GAP` 只出现在对账历史，不派生假的 TimerFired。过期控制不补发。一次性定时器仍以原种类、业务键与版本判断，只提供当前版本及保留窗口内的结果。`GetTimer` 的 PENDING、FIRED 返回原 payload 字节的 32 字节 SHA-256 摘要 `payload_digest`。原回包和提示都丢失时，只有同键、同版本、同刻、同摘要、同已知 fire_id 或由权威记录确证的 fire_id 才可恢复。P3 有效取消落 CANCELED，无摘要，不能用旧版本已发送的标志补做新代。

### 4.5 实时提示

| core 路由与 ce-type | 载荷 | 授权及补读 |
|---|---|---|
| `rt.{tenant}.alarm`，`iot.alarm.instance.updated.v1` | `AlarmUpdate{tenant_id,alarm_id,revision,device_id,platform,change,update_time}` | `alarm:alarm:read` 且设备可见。平台另验 ALL 和 `alarm:security:read`。用显示修订，包括 COUNT。丢失回查 alarm |
| `rt.{tenant}.inbox`，`iot.notify.inbox.updated.v1` | `InboxUpdate{tenant_id,user_id,inbox_id,revision,change,update_time}` | 同租户本人，变更仅创建、已读、删除。丢失回查本人列表和未读数 |
| `rt.{tenant}.task`，`iot.<svc>.<kind>.task_updated.v1` | `TaskUpdate` | `rulePublishTasks`、`ruleRecomputeTasks` 仅直接发起人。`alarmExportTasks`、`dataExportTasks` 本人或 ALL，均另验任务读权限。任务完成不能代替文件下载授权 |

先订阅并缓冲提示，再读权威基线，按版本合并。客户端发生 DataLoss、断连或版本跳跃时重新同步。服务端没有受权连接时不保留 core 消息。离线补读用服务的查询契约，可靠客户订阅另走 SUB。

## 5. 输入到动作结果的责任交接

### 5.1 一条上报的两种收尾

```mermaid
sequenceDiagram
  autonumber
  participant E as EVENTS 分区
  participant R as rule-eval
  participant P as rule 主库
  participant V as Valkey
  participant W as 后台派发
  participant A as alarm
  E->>R: DeviceEvent 和可信路由
  alt 已验证模拟或排除的补传
    R-->>E: 计数后确认
  else 目录齐全且仅有可重算的无状态未命中
    R-->>E: 直接确认
  else 需要改变状态或依赖可变事实
    R->>V: 读取有代次的状态投影
    R->>P: 按租户登记 inbox 并复核修订
    alt 已有决定
      P-->>R: 返回原版本和分支
    else 首次提交
      R->>P: 状态、等待、分支及动作原子提交
      P-->>R: 已提交的修订
    end
    R-->>E: 确认这条输入
    R-->>V: 更新投影，失败可重建
    W->>P: 领取已提交动作，核对授权
    W->>A: ApplySignal 携原动作及信号序号
    A-->>W: 已接手或给出最终结果
    W->>P: 核对代次并记录，未决继续查证
  end
```

- 技术重投不得在可变快照上重算原决定。快速结束仅限可以证明当时也走相同纯判断的路径。未知范围、历史版本、授权或必要状态时，暂停该输入并按故障分类处理。成功提交后即使确认丢失也不重新分配动作或推进一次窗口。
- 同一输入的全部命中分支一起决定，状态与预算校验冲突时整体重算。没有覆盖所有分支就不能给整条输入成功确认。延迟、脚本转换、外部查询只登记为有界后续步骤，完成后在独立事务推进游标。
- 不持有 PG 锁等 Valkey、下游、NATS 或对象存储提交。缓存读失败可回源，投影失效时按已提交代次恢复。后续步骤的租约过期可以转交，只有当前持有者能直接提交结果。外部返回的迟到事实按尝试 ID 查证并追加更正。

### 5.2 各段成功能证明什么

| 路径 | 交给下游的依据 | 允许显示的结果 | 缺证时先做什么 |
|---|---|---|---|
| 命令 | command 指令与动作映射已提交 | 已受理、已写连接、已获设备应答分层。没有物理效果证明 | 按原 `action_id` 查 command。原始 REPLY 和 DELIVERY 不能直接判成功。M2M 已可能写出时，立即重试、租约回收、扫尾、上线补发均需可靠下游去重证明，否则只查证 |
| 告警 | `ApplySignal` 入连续前缀或持久缺口缓冲 | 暂存或已应用、跳过、旧代 | 按动作查结果。alarm 按缺失序号反查 rule，禁止大序号顶掉小序号 |
| 通知 | notify 存入候选任务，再核实来源 | 逻辑受理、目标分项、实际回证与聚合修订 | 来源查聚合。notify 按原渠道账号和尝试核对供应商，未知不重发 |
| 外部转发 | 消息入流后，本组 sink 在 PG 创建唯一 delivery | 目标受理或相应协议的更强证明 | 先查接管、写出阶段和业务键，再按该适配器的幂等能力处理 |
| 托管订阅 | SUB 取得 PubAck 且 PG 已建索引 | 可拉取，另记每个组的确认位置与缺口 | 检查原序号、保留边界、索引高水位和租约，内容已丢失只能显式报缺口 |
| 归档 | 规则在同一事务登记摘要、outbox 与 `rule_archive_pending` | data-writer 整行落 TD 后按摘要逐条核销。归档延迟不反向撤销控制 | 按 §9.4 核对原 `record_id`。补写限同一 `(ts,mid)` 的原始归档行 |
| 定时器 | 已登记、已到期、已获 PubAck、业务已处理为四件事 | 一次性按当前版本核对，周期按发生序号和缺口查询 | 先核对原意图与到期事实，已停用或过期的控制不能强行补发 |

**兼容切换**。策略 q 改为 r，仅修改冷柜 B。A 的 300 s 持续时间若在切换前一刻满足，rule 已写入 q 的 RAISE，r 又继承了同一活动状态。直接抛弃 q 会永久漏开警。切换在锁下封存逐键 `final_signal_seq` 和状态代。alarm 用 `ListManagedSignalFences` 逐页取得交接清单，按键补齐兼容、授权仍连续的旧前缀后再应用 r。CLEAR 同理。迟于交接的重复只核对结果。停用、失权和不兼容对象明确留存处置理由，不把一次切换当作恢复。

**失败隔离**。例如同一事件触发开风扇和通知。指令已受理、通知超时时，只推进通知的查询与恢复。用户后来重试一项，原指令、已解除告警和已读站内信均保持原样。跨链路以根 mid、动作、修订、尝试查询，绝不以日志行数作为执行次数。

## 6. 流、路由和创建顺序

### 6.1 建流

以下为 P3 使用的主要流，复用 AUDIT、DLQ 和 P2 其他流。使用 `pkg/mq` 构造并由 `iotctl nats init` 校验，文件存储，开发 R1、生产 R3。MaxBytes 是每副本预算，容量、实例数与磁盘余量统一在[运行设计 §5](p3-operations.md)维护。

| 流 | 绑定范围 | 保留 / 到期 / 淘汰 / 去重 | 独立边界 |
|---|---|---|---|
| `EVENTS_{p}` | `iot.evt.{p}.>` | Interest / 24 h / new / 2 min | 生产 8 个分区。新增消费者会延长保留。RAW 要先建匹配的 durable |
| `PROC_PLAN_{p}` | `ingest.plan.<e>.<p>.block.>` | Limits / 不自动过期 / new / 条件创建 | 临时存储，每 subject 一条，禁止覆盖或单删，关闭后按精确范围回收。八区合计开发、M1、M10 各 2、32、256 GiB |
| `PROC_GUARD` | `ingest.control.<e>.*.guard` 和 `ingest.control.<e>.*.verify.*` | Limits / 不自动过期 / new / 条件校验 | 八分区共 16 MiB，其他规模取 16 MiB 与分区数 × 65 × 2 KiB × 2 的较大值。每 subject 留最新一条，禁止删除与 Purge。每分区 64 个静态校验槽 |
| `INGEST_RECEIPTS` | `ingest.receipt.*` | WorkQueue / 24 h / new / 10 min | 开发 1 GiB、生产 8 GiB。消费后在 PG 保留连续证明 |
| `DOMAIN` | `dom.>` | Limits / 7 d / old / 10 min | 核对实际最早可读时间。命中 MaxBytes 会早于 7 天淘汰 |
| `TIMERS` | `timer.>` | WorkQueue / 7 d / new / 10 min | 按 owner 过滤，cron 和预置巡检不另建流 |
| `TASKS` | `task.>` | WorkQueue / 7 d / new / 10 min | 每个服务和任务种类精确过滤 |
| `NOTIFY` | `notify.>` | WorkQueue / 24 h / new / 10 min | 只启用逻辑请求，不按渠道建消费者 |
| `RULE_EXEC` | `rule.exec.*` | WorkQueue / 24 h / new / 10 min | 独立流，开发 1 GiB、生产 8 GiB，保护原任务队列 |
| `SINK_{group}` | 每个成员 `sink.{tenant}.>` | WorkQueue / 72 h / new / 2 min | 单目标 2048 条，`DiscardNewPerSubject=true`。禁止一租户跨组或空组自动扩成全匹配 |
| `SUB` | `sub.>` | Limits / 72 h / old / 2 min | 每订阅 100 万条，另受总字节限制。允许明确报告缺口，客户不能延长物理保留 |

两类 PROC 流仅作技术存储，无业务 consumer、DLQ 或业务去重头。`e` 为去连字符小写流代。全部使用精确流名、普通 leader GET 和条件写，AllowDirect=false。验证要先取得所选整批字节，在 PROC_GUARD 内比较原 guard，拒绝超时和 Duplicate。按[上行设计 §3～4](p3-ingest.md)验证后才能发布业务消息。普通业务消息与批次凭证仍遵守 MQ-26。

### 6.2 创建与恢复

1. 先配置磁盘和 NATS 服务端预算，再更新流与授权。P2 已有 [NotifyStream、SinkStream、SubStream](../../pkg/mq/stream.go) 的构造函数，P2 初始化路径仍未统一创建这些流。P3 增加 `RuleExecStream`，对 SINK 显式传 2048 与租户清单，对 SUB 增加每 subject 上限。校验 `Subjects,Storage,Replicas,Retention,MaxAge,MaxBytes,Discard,Duplicates,MaxMsgsPerSubject,DiscardNewPerSubject` 等配置，拒绝会丢数据的在线缩减和跨组重叠。
2. 部署接收侧，建立 durable，在各分区做经授权的合成探针。先封新上行、排清原消费者、核实逐流基线，原 `data-writer-tdengine` 原地扩至 `iot.evt.*.>`，Interest 上与 `rule-eval` 一起先就绪再允许承诺 RAW 和规则生效。上线时记每分区起始水位和首个目录生效点，验证来源代、guard 及凭证链。事后补建不能恢复此前无兴趣的消息。既有 durable 丢失时冻结相关发布和派发，核准位置和损失后再恢复。
3. P3 新 WorkQueue 和 SUB 首建 `DeliverAll`。EVENTS 与领域 durable 首建同样从仍可用的记录开始，早于本期启用点的事实不能产生动作。复核相同 durable 的过滤集合、起始策略、确认策略、MaxDeliver、MaxAckPending、AckWait 及停机后的持久性。脚本池 R0 不消费 P2 SCRIPT_RETRY。
4. 总线和接收侧就绪后才能开启新 outbox、计划或实际下发。整条链退役时先停生产者并收敛存量。单 Pod 退出按 MQ-62 先撤就绪、停拉、限时等待在途、逐条确认或退回，再 Drain 和释放 relay。不得为消除积压删除 durable。容量告警和运维操作按[部署 §6～§8](p3-operations.md)。

#### TLA+ 模型

[InterestCutover](tla/operations/InterestCutover.tla) 用一个分区、一条 RAW、writer 和 rule 两个读者检查放流。两者就绪且 durable 持续存在时，9 个状态满足消费前保留。另有 29 个状态允许放流后丢失一个 durable。此时即便拿到 PubAck，另一读者确认后也可能[失去保留依据](tla/operations/README.md#放流后丢失消费者)。演练须分别核对 Pod 重启时原 durable 仍在，以及 durable 真正丢失时冻结与核损，不能用重新建好代替补齐缺口。未建模容量淘汰、MaxAge、检测时延或跨分区恢复。

## 7. 消费登记与背压

### 7.1 参数

每个名字在指定流代表一个共享 pull durable，`AckExplicit`。B 是每次拉取条数，C 是每副本并发 handler 个数，M 是每个 handler 的最大条数。单条 M=1，均按条提交和返回。参数为本期起点，超过上限需重算。表中“确认 / 处理 / 次数”为 AckWait 秒、处理秒、MaxDeliver。“上限 / 基数”前者为 MaxAckPending，后者为最多副本数乘 `B+C×M`，每个分区单算。共享上限见 [JetStream pull consumers](https://docs.nats.io/learn/jetstream/pull-consumers)。

| durable | 流与过滤 | B / C / M | 确认 / 处理 / 次数 | 副本 | 上限 / 基数 |
|---|---|---|---|---|---|
| `rule-eval` | `EVENTS_{p}`，`iot.evt.*.>` | 64 / 2 / 32 | 30 / 10 / 5 | 16 | 4096 / 2048 |
| `rule-timer` | TIMERS，`timer.rule.>` | 64 / 2 / 32 | 30 / 10 / 5 | 16 | 4096 / 2048 |
| `rule-alarm` | DOMAIN，`dom.alarm.instance.changed` | 32 / 4 / 1 | 30 / 10 / 5 | 16 | 1024 / 576 |
| `rule-security` | DOMAIN，§4.3 三个具体 `security.sampled` | 32 / 4 / 1 | 30 / 10 / 5 | 16 | 1024 / 576 |
| `rule-notify` | DOMAIN，`dom.notify.delivery.changed` | 32 / 4 / 1 | 30 / 10 / 5 | 16 | 1024 / 576 |
| `rule-task-publish` | TASKS，`task.rule.publish` | 8 / 2 / 1 | 30 / 10 / 5 | 16 | 512 / 160 |
| `rule-task-recompute` | TASKS，`task.rule.recompute` | 8 / 2 / 1 | 30 / 10 / 5 | 16 | 512 / 160 |
| `rule-sub-index` | SUB，`sub.>` | 64 / 16 / 1 | 30 / 10 / 5 | 16 | 4096 / 1280 |
| `rule-sink-<group>` | `SINK_{group}`，`sink.>` | 64 / 16 / 1 | 30 / 10 / 5 | 8 | 4096 / 640 |
| `alarm-timer` | TIMERS，`timer.alarm.>` | 32 / 4 / 1 | 30 / 10 / 5 | 8 | 1024 / 288 |
| `alarm-notify` | DOMAIN，`dom.notify.delivery.changed` | 32 / 4 / 1 | 30 / 10 / 5 | 8 | 1024 / 288 |
| `alarm-task-export` | TASKS，`task.alarm.export` | 1 / 2 / 1 | 180 / 90 / 5 | 8 | 32 / 24 |
| `notify-send` | NOTIFY，`notify.*.request` | 32 / 8 / 1 | 30 / 5 / 5 | 8 | 1024 / 320 |
| `notify-timer` | TIMERS，`timer.notify.orphan_check` | 1 / 1 / 1 | 30 / 10 / 5 | 8 | 32 / 16 |
| `data-rule-exec` | RULE_EXEC，`rule.exec.*` | 256 / 2 / 500 | 60 / 30 / 8 | 4 | 8192 / 5024 |
| `data-ingest-receipt` | INGEST_RECEIPTS，`ingest.receipt.*` | 64 / 4 / 1 | 30 / 10 / 8 | 4 | 2048 / 272 |
| `data-timer` | TIMERS，`timer.data.>` | 8 / 2 / 1 | 30 / 10 / 5 | 4 | 128 / 40 |
| `data-task-export` | TASKS，`task.data.export` | 1 / 2 / 1 | 180 / 90 / 5 | 4 | 32 / 12 |

- 以上为 18 项新增登记。P2 的 `data-writer-tdengine` 只扩过滤范围，沿用原 durable 和处理参数。原 `processor-uplink` 与 `processor-script-{pool}` 改在 §4.4 的处理凭证也获确认后再确认源项。
- 余量覆盖单项 NAK，需满足 `预计 NAK/s × 最大停留秒数 ≤ 上限 - 基数`。按保守的 300 s 计算，rule-eval 每分区最多容纳 6 条/s 持续孤立错误，alarm-task-export 只容纳每 300 s 8 条。到阈值前暂停相应拉取并告警，保留流内积压。系统性依赖故障立即暂停，不能靠提高 MaxDeliver 吸收。
- 每次发布增长的批量、并发或副本都要按真正同时运行的数量重算，包括滚动升级的临时副本。按表中上限限制可拉取的实例数，超出者先仅就绪待接管或先缩旧副本。复核业务池、PG 连接、在途内存和退出等待。
- `rule-eval`、`rule-timer` 凑批至多 2 ms，`data-rule-exec` 100 ms。真正进入 PG 事务时拆回同租户、可独立确认的业务单元。批次中单条失败不能确认另一条未处理的输入。数据归档批次不写业务 PG。

### 7.2 幂等和确认

| 类别 | 可确认的最早时刻 | 另需复核 |
|---|---|---|
| rule-eval、rule-security | §5.1 明确无副作用或 inbox 与完整决定提交 | 安全样本按主体与桶。范围未覆盖时可以暂存，不能提前确认或登记已处理 |
| rule-alarm | inbox 与原始事件、连续序号待办同事务接管 | 按连续前缀提交完整决定。同序不同摘要隔离，缺号及尾丢按 §9.3 补齐 |
| rule-timer、alarm-timer、notify-timer | `mq_inbox` 与本地等待代、周期提示、升级或巡检待办提交 | wait、delay、escalation、storm、cron 只能引用原持久意图，巡检按计划日唯一 |
| data-timer | 计划行与发生序号、巡检计划日条件推进，提交后确认 | MQ-32 状态条件更新。只排入待办，不等待整小时计算完成 |
| rule-notify、alarm-notify | 非本来源跳过。本来源核对意图，inbox 与更高聚合修订一起提交 | 禁止根据回执倒建意图或跳过目标身份核对 |
| rule-sink、rule-sub-index | 接管 inbox 与投递行或订阅索引同事务 | 外部成功另记 `rule-sink-confirmed` inbox，限本组授权。没有这个名字的 JS durable |
| notify-send | 合法候选按传输 ID 进 inbox 并接管，同事务提交 | 后台先按请求摘要核实原服务，才绑定唯一逻辑通知和创建目标工作 |
| data-rule-exec | 归档行已写入且同记录可幂等重投 | MQ-32 的下游确定主键。未落库不能仅凭生成了 SQL 确认 |
| data-ingest-receipt | 同代实际位序、下游上界、连续前缀按 PG 事务合并后确认 | MQ-32 状态条件更新。重组批次不能二次累计。原 data-writer-tdengine 也要提交实际 EVENTS 处置进度，非目标的已知类型只登记序号 |
| 四个新 TASKS 消费者 | `pkg/lro` 以任务和步骤条件更新，检查点和下一步提交 | ADR-0036 的状态条件更新。重复检查点只核对结果，不双扣限额 |

`mq_inbox` 的唯一键为 `(consumer,mid)`，先核实消息归属再登记，至少保留 30 天。每个 producer 的业务事实仍用租户和业务键独立校验。过期证据不足时禁止自动产生新的副作用。`BatchHandler` 不使用框架级提前去重。需要 inbox 时通过 [inbox.MarkTx](../../pkg/mq/inbox/inbox.go) 与业务写共用事务。

### 7.3 时间路由

| owner | 一次性 kind | cron | 平台巡检的 UTC 计划 |
|---|---|---|---|
| rule | `wait,delay` | 自动化、周期聚合 | 02:00 |
| alarm | `escalation,storm` | 无 | 02:05 |
| data | 无 | 按租户的降采样 | 02:10 |
| notify | 无 | 无 | 02:15 |

预置巡检固定 `kind=key=orphan_check`、平台租户、空 payload、`version=YYYYMMDD`，仅由 scheduler 按内建清单发出。漏日合并一次巡检，保留未覆盖日期。scheduler 本库另按分片推进。P2 processor、command 的定时与 owner 不变。

## 8. NATS 与存储最小权限

### 8.1 NATS 增量清单

各消费单元按第 7 节逐流逐名授予 consumer info、拉取、确认、回包、所属流的必要查询，以及 MQ-50 的通告和按序号补转死信所需权限。初始化身份独立。运行身份不得管理整账号、删流或修改其他 durable。配置与实际客户端逐项对照，详见[消息规范 §13](../standards/messaging-nats.md)。

| 部署单元 | 允许业务发布 | 允许读取和限制 |
|---|---|---|
| rule-eval | 白名单租户的 `sink.<tenant32>.*`、`sub.<tenant32>.*`，`rule.exec.*`、`notify.*.request`、`task.rule.publish`、`task.rule.recompute`、`rt.*.task` | 第 7 节 rule 各项中除 sink 外的 durable。SUB 内容按序号取。范围及 IAM、产品失效广播。不为业务查询授予跨组 SINK 读取 |
| 每组 rule-sink | 仅本组死信及协议必要应答，不发业务消息 | 本组 SINK 的指定 durable 与本流补转权限。不能读取 SUB、EVENTS、其他组、目标明文表或主密钥 |
| alarm | `dom.alarm.instance.changed`、`notify.*.request`、`task.alarm.export`、`rt.*.alarm`、`rt.*.task` | alarm 的三个 durable 与必要失效广播，不订阅 EVENTS 判条件 |
| notify-api | `dom.notify.delivery.changed`、`rt.*.inbox` | `notify-send`、`notify-timer` 与授权失效广播。notify-egress 无 NATS 身份 |
| processor | 新增 `ingest.receipt.{p}` 与 `ingest.receipt.script`、已授分区的计划头、片及本槽 verify | 限本代的计划流和控制流普通 MSG.GET。不能改 guard、删记录、清流 |
| data-writer | 唯一 relay 增发 `task.data.export`，保留已有任务等权利 | `data-rule-exec` 与 `data-ingest-receipt`。增 UPLINK 和 SCRIPT_RETRY 的 STREAM.INFO 及已登记 processor 的精确 CONSUMER.INFO。禁止拉取这些上游消息或计划原文 |
| ingest-plan-maintainer | 仅获准分区的 guard 条件写，无业务发布 | writer 的独立连接，只开必要 INFO 和枚举的 `$JS.API.STREAM.PURGE.PROC_PLAN_{p}`。无 MSG.GET、无改流。流级权限不能约束请求体，维护任务按已确认范围构造精确过滤并审计 |
| data-api | 经确认可重放的业务到期和原允许的设备输入，`rt.*.task`，不发上述新任务 | `data-task-export`、`data-timer`、授权广播与既有 DLQ 运维读取。第 9 节逐类限制 |
| scheduler | 增发 §7.3 的精确 `timer.<svc>.<kind>` | 保留分片租约，无权向任意领域发布 |
| iam、device、pki | 仅各自的安全样本，device 另增两项范围失效 | 保留既有调用。connector 通过 device 汇总，不能直接发布安全事实 |
| push、command | 各自保留 P2 发布边界 | push 按活跃租户且本地复核授权。command 增加长期授权失效监听 |

- 另只对各库的 relay 开 `audit.<svc>.>`，死信按实际 consumer 的 `dlq.<svc>.<consumer>`，选主 KV 按实际 key，回包使用各自 inbox 前缀。失效广播沿用 `pkg/mq/broadcast` 无队列组，每副本订阅。仅授权需要的主体访问 `dom.iam.permission.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled`、`dom.iam.app.changed`、`dom.product.product.changed` 和设备两项广播。
- data-api 在既有 ACL 上显式排除 §4.3 **全部七个**具体 subject、`timer.*.orphan_check`、`notify.>`、`sink.>`、`sub.>`、`rule.exec.>`、`task.>`、`ingest.>`。对 timer 仅开放原 processor、command 和已登记的 rule、alarm、data 业务种类。保持 MQ-65 的历史受信边界和拒绝项。验证允许与拒绝两侧真实请求，不能仅审查生成的 YAML。
- SUB 内容仅由授权的 eval 从 `$JS.API.STREAM.MSG.GET.SUB` 取原序号。客户只提交组内租约和回执，不得指定流名、流序号或 subject。运维按序号补转另受最小化的 API 权限限制。

### 8.2 数据与服务身份

- 每库只允许所属服务读写。`_app` 和各组登录账号为非 owner、NOBYPASSRLS。服务内事务通过 `db.WithTenant` 生效，显式 tenant 过滤与业务对象权限缺一不可。PgBouncer 后端必须保留实际登录名，禁止将不同组强制映射为同一数据库用户。
- `rule_sink_app` 为 NOLOGIN。组名禁用 `app` 和 `confirmed`，分别防止账号与 inbox 名称碰撞。每组受限登录仅能接管并记录本组尝试。rule 库的 `mq_inbox` 对此账号额外施加行列策略，验证 dispatch 归属与消费阶段。其他库沿用 PG-21。脱敏授权、组织关系、密钥和反查索引不得侧向开放。
- data-writer 以 `data_writer_app` 独立登录，维护循环共用此 PG 池。PG-27 五张摄入进度平台表不含租户业务数据。data-api 不持有 writer 凭据。
- 平台任务按 PG-28 登记并逐次或按租约起止审计。常驻 iam 先用普通账号读平台级 `tenant` 清单，再逐租户统计。不能为了取样挂载离线密钥轮换账号。外部地址的凭据只经 §3 指定的单次尝试返回，底层连接仍须经过 [SEC-70～72](../standards/security.md)。

## 9. 丢失、重放和对账

### 9.1 先分类再处理

```mermaid
flowchart TD
  F["发现消息或结果缺失"] --> Q{"有业务接管或结果吗"}
  Q -->|"有"| S["核对原动作和修订，只更新缺失进度"]
  Q -->|"证据不全"| U["保留未知，暂停危险重发并查证"]
  Q -->|"确认没有"| P{"原发布是否已确认"}
  P -->|"未获确认"| R["原待办、原 mid 继续发布"]
  P -->|"已确认"| A{"类别、身份、期限与证据允许补偿吗"}
  A -->|"允许"| C["责任服务登记补偿，沿用业务键和 ce-id"]
  A -->|"不允许"| G["记录缺口、过期或人工处置"]
  R --> V["核对实际接管或最终证据"]
  C --> V
  V -->|"结果不明"| U
```

1. 先区分受理、确认、写出、终态和回证。网络超时不证明原事务失败。普通发布重试沿用 `Nats-Msg-Id` 并检查期望流，未知结果先按业务 ID 查询。`Duplicate=true` 只说明近期有同 ID 的发布，不能证明原消息仍可读取或已经送达。
2. [outbox.Writer.Add](../../pkg/mq/outbox/outbox.go) 以事件 ID 为记录主键。未获 PubAck 的原行按退避继续发送，隔离行经审核用 `outbox.Requeue` 恢复。已获 PubAck 的记录不能再以相同主键插入。SINK、SUB 由事务同写的 `rule_dispatch` 接手，不占通用领域 outbox。SUB 已淘汰不得借补偿重建旧位置。
3. 确需**传输补偿**时，原服务在租户事务中锁意图与受理证据，记录 `rule_replay` 或 `alarm_replay`。唯一键 `(tenant_id,original_mid,replay_no)`，另存原始 subject、头与正文、摘要、审批人、理由、授权修订、截止和处置结果。锁内单调分配 n。发送时沿用原 `ce-id`、业务时间与载荷，更新 `Nats-Msg-Id=<mid>-r<n>` 和 `Iot-Replay: n`，同次通信重试复用 n。受理方仍按原动作去重。事后证据不足不得合成原始字节。
4. 业务补偿从授权的资源方法进入，核实原结果和可重试目标。已写出又无可靠幂等或收件证明的项只查证或人工处置。新下单才创建新业务 ID。不能通过改 mid、改请求 ID 或删 inbox 绕过。
5. DLQ 由 `pkg/mq` 补上原始路由、流序号、消费者、次数、原因和时间，单列转存的消息 ID。只在转存得到确认后结束原消息。消费者进程死亡的末次投递按 MQ-50 补转，超过原流保留期无法补转时告警并登记缺口。死信也受容量和 14 天期限限制。

### 9.2 data-api 的处置矩阵

| 来源 | 查看和审计处置 | 允许 data-api 发布回原路由吗 | 最终核实者 |
|---|---|---|---|
| `rule-eval` | 原始头、路由、版本、分区和租户校验。内容受对应范围限制 | 仅 P2 已登记的 PROPERTY、EVENT、STATUS、REPLY、DELIVERY、RAW 和 COMMAND，原模拟、历史和接收时间保留 | rule 按原区间、状态和动作键核实。重发会投向该 subject 的所有匹配消费者，不能假定只进 rule |
| rule、alarm、data 业务定时 | 核实 owner、kind、真实路由和时间格式 | 仅 §7.3 的已登记业务 kind，禁止 `orphan_check` | 对应 owner 仍要验证原意图、发生历史或定时代次，消息本身不能恢复授权 |
| 新 DOMAIN、SINK、SUB、NOTIFY、RULE_EXEC、TASKS | 脱敏元数据、授权查询和审计丢弃 | 否。无对应发布权 | 原 owner 按持久事实和规定的补偿方法处理。过期控制、不可核实的事件及丢失的订阅正文记缺口 |
| INGEST_RECEIPTS 和内部 PROC 流 | 凭证只能审计定位。计划正文无管理端读取入口 | 否。技术流无死信，凭证禁止裸重放 | processor 与 data-writer 核实原始依据，未证则保留缺口 |
| core 提示和广播 | 无耐久死信 | 否 | 订阅方以权威查询、补读或重新同步恢复 |
| 原 P2 消费者 | 按原矩阵 | 不因新增过滤范围而扩大 | P2 登记的责任服务 |

- data 维护的 durable 表和规范表逐一做契约测试。主线与 P2 仍有规划占位项，本阶段实现时须移除相应跳过逻辑。每项记录匹配流、过滤集合、允许原样重投或只许受控补偿、服务归属和消息校验器。未登记时默认拒绝。查看死信的权限不能解密业务载荷。
- 受控重放先提交审计，涉及危险效果时核对原状态与授权，通过后原 subject、原正文、原 `ce-id`，按 MQ-60 另加 `Iot-Replay` 与传输重放键。只在 PubAck 后清除已处置死信，拒绝或结果未知另外记审计。重放时仍须核查撤权和已过期意图，禁止复活控制。
- 恢复 UPLINK 或 SCRIPT_RETRY 时附可信原来源坐标，保持阶段、摘要与业务字节。不得跨代或为缺证、已退役的原位置重新判定。EVENTS 只重发原文。`data-writer-tdengine` 扩宽过滤后仍仅允许原 PROPERTY、EVENT、STATUS 三类重放，额外技术登记不产生发布权。

### 9.3 三类必须跟踪连续性的事实

| 事实 | 缺口恢复 | 不可恢复时 |
|---|---|---|
| 设备范围 | 核对 `scope_seq`、完整事务的 ordinal 和分量数，按固定上界读取。目录未覆盖前暂停。每次移出再加入产生新成员段 | 超过增量保留先建新基线，缺失的历史显式隔离 |
| 告警开关与联动 | 按每键 `signal_seq` 交给 alarm。告警变化另按每租户 `alarm_change_seq` 同步，检查连续前缀，2 s 核对活动租户尾部，缺口回查 | 过保留或摘要冲突停止相应自动动作，持久化缺口，禁止从最新状态补造历史边沿 |
| 周期发生记录 | 按原计划键的 `occurrence_seq` 对账，`PUBLISHED` 与 `GAP` 都进入前缀。缺口按计划时区和当时定义解释 | 过 30 天可查窗口后按业务事实补统计或人工核实，禁止把所有漏点当作控制任务重新执行 |

通知和指令使用带修订的完整结果，可核实当前状态。告警联动订阅状态变化。先收到确认、后收到开警时不能只取最大修订。

### 9.4 归档按条核销

`RuleExecutionRecorded` 的摘要为不可变 protobuf 原始消息体的 SHA-256 小写十六进制。rule 在序列化后固化原字节。data-writer 在解码前就取同一消息体计算 `wire_digest`，不对解码后的消息重编码求摘要。投递头、重放序号和追踪头均不参与。PubAck 只表示流已接收，不能删除独立于已发 outbox 的待核销事实。

1. rule 在发布 60 s 后开始核对，每 10 s 按租户、规则与 UTC 日合批，以 `BatchCheckRuleExecutionRecords` 查证。服务不可用、权限错误、未知表结构、查询被截断或超出可信保留期都不得解释成 MISSING。只有原三元组对应的记录存在且摘要相同才核销。不同内容报 CONFLICT 并隔离。
2. 已确认发布后，等过去重窗口 10 min 再向权威库复查。若仍可证实缺失，按 §9.1 的 `rule_replay` 限速补发原记录，复用原业务键、时间和消息体，网络重试不改变本次补偿序号。可自动执行的仅有可验证的不可变归档，由专用后台主体按预设策略留审批依据。没有重新发出控制、通知或创建新执行的权限。
3. 仅对 RULE_EXEC，清理已发 outbox 时已 MATCH 且有存根的记录正常清理，未决记录须先在同一租户事务保证待核销表已经取得 `published_at`，防止对账停顿超过 7 天时丢失发布证据。已发 outbox 正常清理后仍保留待核销内容。满 30 天仍无法核实，需显式登记可查询的 GAP、范围和原因并完成审计才能关闭。迟到查实的记录追加修复证据。核销延迟、滞留字节、冲突、补发次数和未修复缺口独立告警。

## 10. 实施变更集

| 路径 | 可独立评审的工作 | 必须通过的契约测试 |
|---|---|---|
| `api/proto/iot/{rule,alarm,notify}/v1` 与 §4.1 既有包 | 资源、InternalService、错误、权限、事件、帧与 HTTP 映射。先出描述符和生成客户端 | buf 兼容、AIP、路径唯一、权限目录差集、未知字段、请求摘要黄金向量、租户和调用方否定用例 |
| `protocol/dsl`、`pkg/ruleengine`、`pkg/cronexpr` | 轻量语法与受限强类型执行分离。固定时间、组件版本和时区数据 | fuzz、朴素解释器等价、旧版本回放、DST、试跑无网络写入和无永久状态 |
| `pkg/principal`、`pkg/authn`、`pkg/iamclient` 与授权工作池 | APP 声明、代次、租约与可信主体校验。旧写者退场才允许建立长期授权 | 停启和角色撤销再恢复且广播全丢，同名用户、设备、APP 重建，强复核超时和回包跨代 |
| `pkg/mq`、`pkg/mq/outbox`、`apps/iotctl`、`deploy/nats` | 新流和构造、精确 ACL、启动核验、SUB 按序号读、分类发布错误、共用选主下的分队列预算、归档清理前转存发布证据 | 每个正负 ACL、全分区缺一、subject 交叉、原地升级、杀进程、毒消息、回执丢失和重放键不变 |
| `pkg/latest`、processor 与 data-writer | 逐点判定、同槽证明、镜像双写与可信起点 | 同毫秒覆盖、普通补传、冷回填、旧写者、重投及档位切换均不能制造合格样本 |
| `pkg/mq`、processor、data-writer、iotctl | 按 [ADR-0053](../adr/0053-p3-ingest-evidence.md) 增精确条件写、普通读回、原发布序号、处理凭证、连续位图、独立清理和激活基线 | 禁常规去重头，拒重复确认、跨代、错误槽及未证清理。满流切主、同一上行重投、乱序空洞、恢复原截止点 |
| `pkg/lro`、`pkg/tdx`、schema 管理器 | 更正步骤 `AdvanceAt` 同事务延后下一步，导出步骤的可选收尾超时和清理钩子，固定表与内部读写约束 | 旧默认值、取消竞争、跨月唯一键、提交后丢回包、跨档位重复、部分窗口不可见 |
| `services/*/internal/{biz,data,service}`、`server` | 业务语义、端口实现、传输适配与手工装配。共享连接通过有界池和生命周期管理 | 受控时钟与 goroutine 退出，跨租户 RLS，API 与实际数据、回执、指标、审计逐跳对账 |

每条变更须有自己的改动记录。新增依赖另核许可证与维护状态。共享协议和授权先兼容旧数据，随后建立索引、流、消费者和接收者，最后才切写入者。回退时保持旧字段、新表、消费者位置、已接管意图和密钥代次，先停止新的授权和派发，再按[部署设计](p3-operations.md)处置。

## 11. 锁定版本的 JetStream 行为核验

2026-12-27 在本机以 [pkg/go.mod](../../pkg/go.mod) 锁定的 nats-server v2.15.2 和 nats.go v1.55.0 做隔离协议实验。以嵌入式 Go server 开独立目录和回环端口，FileStorage，R1 与三节点的 R3 分别建流并等 leader 就绪。实际运行在同一测试进程内，R3 用独立 server 实例、存储和 route。每轮清空实验环境后再建，带 race 检测重复三轮。实验只检查客户端可见语义，未测生产吞吐、磁盘耗尽、节点网络故障或跨机容灾。

| 步骤 | R1 与 R3 均观察到的结果 | 对实施的要求 |
|---|---|---|
| 先建 `TASKS` 承接 `task.>`，另建流绑定 `task.data.rule_exec` | 创建失败，`400/10065 subjects overlap with an existing stream` | 归档使用 `rule.exec.*`。禁止给同一 subject 另建独立流 |
| 实验 SINK 绑定 `sink.>`，WorkQueue，4096 B，单 subject 2 条，DiscardNew 与 DiscardNewPerSubject 同开，去重 2 min。先给 A 发 128 B 的 m1，再给 B 用同一 ID | 第二次 `Duplicate=true`，两次序号都是 1 | 同流的两个目标不能沿用同一输入 mid，各用其动作 ID。实验简写的匹配范围不能进入部署清单 |
| 给 A 发 m2 再发 m3，给 B 发 m4 | A 第三次拒绝，`503/10077 maximum messages per subject exceeded`。B 仍接受 m4 | 仅在已确认策略与该精确错误同时匹配时，判定目标满并单项失败 |
| 对新目标依次发 1024 B 不同 ID 的正文，直到总字节不足 | 已存 6 条、3885 B。下次返回 `503/10077 maximum bytes exceeded` | 不能仅按错误码丢弃单项。全流满、未知描述、无确认均保留待办并按组退避 |
| 建 Interest 流 `EVENTS_0`，无匹配 durable 时发 i1 到 RAW。补建 `rule-eval` 后在窗口内重发 i1，再发 i2 | 首发有 PubAck、序号 1、保留 0 条。重发 i1 返回重复，i2 序号 2，最终只存 1 条 | 先建消费者并验证消费记录。事后同 ID 重试不能填回缺失的输入 |

将上述步骤固化到 `pkg/mq` 和 `iotctl` 集成测试，升级依赖时重新核对描述和分类。另覆盖 SUB 建索引后确认再按原序号 GET、保留到期返回缺失、确认不延长保留。参见 [NATS 流的 subject 归属](https://docs.nats.io/learn/jetstream/your-first-stream#subjects-bind-to-exactly-one-stream)、[发布与去重](https://docs.nats.io/learn/jetstream/publishing)、[消息头语义](https://docs.nats.io/reference/jetstream/api/headers/)及[保留策略](https://docs.nats.io/learn/jetstream/retention-policies)。
