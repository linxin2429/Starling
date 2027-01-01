# P4 跨服务契约

| 项目 | 内容 |
|---|---|
| 阶段与状态 | 2026-12-29，[批次 1](p4.md#51-批次)已提供 proto、契约样例、共享库及第 9 版权限目录。上线顺序与开关见第 10 节 |
| 使用者 | API、共享库、各服务、运维与测试负责人。新增一种请求、内部方法、消费者或配额时从本文双向核对 |
| 基线 | `main` 的 `62fcc7b9`，[P2 数据面契约](data-plane.md)、[P3 共享契约](p3-contracts.md)、[设备接入协议](../protocol/device-protocol-v1.md) |
| 决策 | [0055](../adr/0055-gateway-topology-and-sub-sessions.md)～[0067](../adr/0067-cascading-purge.md)，见 [ADR 索引](../adr/README.md) |
| 交付 | [总览](p4.md)、[部署与运维](p4-operations.md)、[验收](p4-acceptance.md)、[改动记录 0265](../0265-p4-detailed-design.md) |

## 1. 谁定义什么

本文固定跨服务的字段、方法、事件、键、权限码、预算与上线顺序。专题文档定义领域状态、北向 API、表结构、错误与内部实现。两者不一致时以本文为准，并在同一次修改中更正。

| 权威事实 | 唯一写入方 | 其他服务怎样使用 |
|---|---|---|
| 设备与网关的归属关系 | device，存于子设备行 | connector 随认证上下文取得，processor 按批解析，alarm 按批查询，见[网关](p4-gateway.md) |
| 子设备会话 | connector，沿用会话注册表 | command、device、processor 经 `pkg/session` 只读 |
| 影子、远程配置、设备文件、上报标签 | device | rule、command 经内部方法写期望值，见[设备数据与文件](p4-device-ops.md) |
| 注册资格与 `deviceSecret` | device | connector 只做传输，product 校验签名，见[设备凭据](p4-credentials.md) |
| 租户 CA、证书绑定与吊销 | pki | connector 持有只读信任集合并按批复核 |
| 批量任务与逐设备执行状态 | command | ota、device 提供报文或写入动作，ota 回报判定结果，见[Jobs](p4-jobs.md) |
| 升级包、平台签名、设备模块版本、升级占用 | ota | command 查询升级包并取得升级通知，device 保存默认模块版本的只读副本，见[OTA](ota.md) |
| 套餐、限额、租户生命周期 | iam | 各服务按租户取有效限额并在本地扣减，见[配额与计量](p4-quota.md) |
| 用量时序、统计、仪表盘 | data | 其他服务提供当前绝对值，由 data 定时读取 |
| 设备日志、任务流水、模块变化流水 | data-writer | 生产方分别为 processor、command、ota |
| 清理进度与回执 | 删除对象的归属服务：device、product、iam | 参与方核实后清理并回执，见[清理与注销](p4-purge.md) |

## 2. 全阶段适用的裁定

| 编号 | 裁定 | 理由 |
|---|---|---|
| R1 | 不新增 JetStream 流，也不修改 UPLINK、EVENTS、SCRIPT_RETRY、INGEST_RECEIPTS 的配置 | 已激活来源代的环境只允许增加 `SINK_` 组（`apps/iotctl/internal/natsinit/topology.go`），来源流的容量进入拓扑摘要，变化会冻结检查点 |
| R2 | 设备请求统一为 `req.<name>` 事件，由属主服务处理并应答。`job`、`ota` 两个类型只承载 command、ota 发布的归档记录 | 请求与归档的生产者、幂等方式和落库方式不同，按 subject 才能限定生产者 |
| R3 | processor 对 `req.*` 只做格式校验与转发，不查去重窗口，不代为应答 | 影子、配置、文件的应答必须携带数据，去重窗口只保存了结果码 |
| R4 | 一条设备请求只有一个属主服务消费。`file/download` 由 processor 按 `fileId` 前缀分派：`fw-` 归 ota，其余归 device | 避免两个服务各消费一次、相互猜测归属 |
| R5 | 逐设备的执行状态只存在 command。北向只有一个创建入口 `CreateJob`，配置、影子、OTA 作为操作类型接入，不设受管任务接口 | 同一批操作只有一套暂停、恢复、取消与权限 |
| R6 | 失败率按设备、按当前阶段计算，见[第 6.3 节](#63-失败率与阶段的统一口径) | 重试不放大比例，前面阶段的成功不稀释后面阶段的故障 |
| R7 | 用量由 data 定时读取各处的绝对值，不经消息上报 | 不需要新流与发布权，绝对值重复读取天然幂等，读取失败不丢累计值 |
| R8 | 清理请求走领域事件，核实与回执走内部方法。旧的 `*.deleted` 事件不触发不可逆清理 | 存量删除事件已过保留期，data-api 持有 `dom.>` 重放权，事件不能作为删除依据 |
| R9 | 配额日界为 UTC 自然日，执行窗口使用任务自带的 IANA 时区 | iam 没有租户时区，与既有每日配额一致 |
| R10 | 新能力先部署读者与消费者，再打开生产者开关，见[第 10 节](#10-上线顺序与开关) | Interest 流不补发消费者建立前的消息，未知类型会在 P3 来源证明中留下缺口 |

## 3. 设备请求与新增事件

### 3.1 事件类型

`DeviceEvent`（[device_event.proto](../../api/proto/iot/event/v1/device_event.proto)）现有类型到 7、载荷到 26。P4 追加四种：

| `DeviceEventType` | 载荷字段 | subject 类型 | ce-type | 生产者 | 消费者 |
|---|---|---|---|---|---|
| `REQUEST = 8` | `DeviceRequest request = 27` | `req.<name>` | `iot.device.request.received.v1` | processor | 第 3.3 节的属主 |
| `LOG = 9` | `DeviceLogReport log = 28` | `log` | `iot.device.log.reported.v1` | processor | data-writer |
| `JOB_EXECUTION = 10` | `JobExecutionRecord job_execution = 29` | `job` | `iot.command.job_execution.recorded.v1` | command（outbox） | data-writer |
| `OTA_MODULE = 11` | `OtaModuleRecord ota_module = 30` | `ota` | `iot.ota.module.recorded.v1` | ota（outbox） | device、data-writer |

- 四种类型都进入 `EVENTS_{p}`，分区按 `device_id` 计算。`data-writer-tdengine` 的过滤已是 `iot.evt.*.>`，必须先识别它们：`req.*` 登记序号但不写库，其余三种写入对应超级表。
- 四种类型都不属于 P3 的来源证明。data-writer 处理后即确认序号，写入失败进入死信，不登记 `coverage_gap`。否则一条写坏的设备日志会让连续前缀停住，阻塞全部租户的周期规则。
- `req.<name>` 占两个 subject 段。租户与产品一律从 subject 尾部取，解析函数放在 `pkg/mq`，data 的 `gapScope` 与 DLQ 重放共用。
- rule 不消费这四种类型，未知 ce-type 直接跳过的行为保持不变。rule-eval 另须先支持补传事件中同一标识符带多个采样时间，否则现有实现会把它们判为永久错误并送入死信。
- 保留的 `shadow`、`topo` 类型在 P4 不发布，文档标为保留。

### 3.2 `DeviceRequest`

| 字段 | 类型与约束 | 说明 |
|---|---|---|
| `topic = 1` | ≤ 256 字节 | 原 Topic，应答 Topic 由属主用 `protocol/topic` 推导 |
| `method = 2` | ≤ 128 字节 | 按 Topic 推导，影子取报文内的动作名 |
| `device_message_id = 3` | ≤ 64 字节 | 报文 `id`，版本与进度上报没有 `id` 时为空 |
| `params = 4` | bytes，≤ 256 KiB | `params` 的原始 JSON 字节，不重新编码 |
| `want_ack = 5` | bool | `sys.ack` 不为 0，且该 Topic 有应答 |
| `node = 6`、`connection_id = 7`、`epoch = 8` | 同信封约束 | 原连接，应答只回到这条连接 |
| `certificate_fingerprint = 9` | 空或 64 位小写十六进制 | 仅 `cert/renew`，取自信封属性 `auth.certificate` |

- `DeviceEvent.mid` 沿用信封 mid，`gateway_id` 沿用信封，`simulated=true` 时属主只确认、不处理、不应答。
- processor 发现 JSON 非法、`method` 不一致、`id` 缺失或超限时直接应答 400 或 413，不产出事件。`params` 的业务校验归属主。
- 属主处理时刻晚于 `receive_time` 30 秒以上时照常处理，不再应答。原事件重投沿用 `mid` 和 `receive_time`。设备重新发起请求会得到新的 `mid` 和接收时刻，即使用同一报文 `id`，仍按下表的幂等依据与当前业务状态判定应答。
- 两类请求过期后直接确认，不执行也不应答。分片下载晚于 10 秒时设备已经重发。`sub/register` 晚于 30 秒时应答送不到网关，继续执行会作废现有密钥，网关须用新的 `id` 重新注册。
- 报文签名、`csr` 与密钥类字段不写日志、不写追踪。

### 3.3 路由与幂等

| Topic | `<name>` | durable（服务） | 幂等依据 | 应答 |
|---|---|---|---|---|
| `shadow/update` | `shadow` | `device-shadow`（device） | 影子行锁内的版本与最近请求标识 | `S/shadow/get`，`method=reply` |
| `thing/config/get` | `config` | `device-request`（device） | 只读 | `_reply` |
| `thing/deviceinfo/update`、`delete` | `tag` | `device-request` | 内容比较 | `_reply` |
| `thing/topo/add`、`delete`、`get` | `topo` | `device-request` | 关系状态比较 | `_reply` |
| `thing/sub/register` | `topo` | `device-request` | inbox，重投不重新生成密钥 | `_reply` |
| `thing/file/upload/request` | `file` | `device-file`（device） | 上传会话状态 | `_reply` |
| `thing/file/download`，`fileId` 非 `fw-` 前缀 | `file` | `device-file` | 只读 | `_reply`，二进制帧 |
| `thing/file/download`，`fileId` 为 `fw-` 前缀 | `firmware` | `ota-firmware`（ota） | 只读 | `_reply`，二进制帧 |
| `thing/ota/firmware/get`、`/ota/device/inform`、`/ota/device/progress` | `ota` | `ota-report`（ota） | 模块行的上报次序键 | 仅 `firmware/get` 有应答 |
| `thing/job/update` | `job` | `command-job`（command） | 执行行的状态条件更新 | `_reply` |
| `thing/cert/renew` | `cert` | `pki-request`（pki） | 同一公钥返回同一证书 | `_reply` |

不进入 `req.*` 的 P4 Topic：

| Topic | 处理方 | 行为 |
|---|---|---|
| `/ext/ntp/…/request` | processor | 直接应答，不产出事件 |
| `thing/log/post` | processor | 校验后产出 `log`，取得 PubAck 后应答 200 |
| `thing/history/post`、`thing/pack/post` | processor | 拆成 `prop`、`event`，取得 PubAck 后应答，见[数据面](p4-dataplane.md) |
| `/ext/session/…/combine/*` | connector | 同步处理并应答，见[网关](p4-gateway.md) |
| `/ext/register/…`、`POST /v1/register` | connector 与 device | 同步调用，不进 UPLINK，见[设备凭据](p4-credentials.md) |

### 3.4 归档记录

- `JobExecutionRecord`：每台设备每次尝试结束时一条，之后不再修改。行主键的 `ts` 为本次尝试的结束时间 `end_time`，`mid = idgen.Derive(execution_id, attempt)`，由普通 data-writer 覆盖写入 `job_log`。结束时间随 outbox 记录固定，重投写同一行。执行创建时间是普通列，因为离线设备的执行可能等待数十天，用它作主键会早于档位保留期而被丢弃。字段见 [Jobs](p4-jobs.md)。
- `OtaModuleRecord`：模块版本变化或一次升级占用结束时一条，带 `revision`。device 只取默认模块的版本，按 `revision` 条件更新 `firmware_version`。data-writer 写入 `ota_log`。字段见 [OTA](ota.md)。
- 当前状态以 command、ota 的 PG 为准，时序库只作历史查询。

## 4. 内部调用登记

全部方法在 `iot.<svc>.v1.InternalService`，`auth.internal=true`，仅 SERVICE 主体，调用方与权限码双重白名单，规则沿用 [P3 契约 §2.3](p3-contracts.md#23-认证与错误)。

### 4.1 设备、网关与凭据

| 调用方 | 方法与权限码 | 最小契约 |
|---|---|---|
| connector | `device.ResolveDeviceAuthContext`（既有） | 响应追加 `gateway_id = 8`，子设备登录据此核对归属 |
| processor | `device.BatchResolveSubDevices`，`device:subDevice:resolve` | `tenant_id, gateway_id, devices[1..50]{product_key, device_name}` → 同序 `{found, device_id, product_id, attached, enabled, revision}`，500 ms。不含密钥 |
| connector | `device.CheckAttachedProducts`，`device:subDevice:check` | `tenant_id, gateway_id, product_keys[1..50]` → 同序 `attached`，供广播订阅判定 |
| alarm | `device.BatchGetDeviceGateways`，`device:deviceGateway:read` | `tenant_id, device_ids[1..1000]` → 同序 `{found, gateway_id, gateway_product_id, revision}` |
| connector | `device.AuthorizeDeviceRegistration`、`RegisterDevice`，`device:registration:authorize`、`device:registration:execute` | 前者校验限速、`et`、nonce 与签名并占用 nonce。后者在行锁内复核并生成新密钥，响应的 `device_secret` 为机密字段 |
| connector | `device.ProvisionDevice`，`device:provision:execute` | JITP 建设备，`tenant_id, product_id, device_name, tenant_ca_id, source_ip` → `device_id, created` |
| pki | `device.BatchGetDeviceStatus`，`device:deviceStatus:read` | `tenant_id, device_ids[1..500]` → 同序 `{exists, disabled}`，只用于证书轮换的身份核实 |
| connector | `pki.ListTrustedTenantCas`，`pki:trustedCa:read` | 分页全量，每页 ≤ 200，或按 `tenant_ca_ids[0..200]` 只取指定的 CA。返回证书、状态、允许产品的 `product_id` 与 `product_key`、`revision` |
| connector | `pki.AuthorizeCertificateProvisioning`、`BindDeviceCertificate`、`ReportCertificateFirstUse`、`BatchResolveCertificateBindings` | 权限码依次为 `pki:certificate:provision`、`bind`、`reportUse`、`resolve`。JITP 校验同时返回已绑定的 `bound_device_id`。复核每次一个租户、≤ 500 个指纹，同序返回 `{state, device_id, certificate_id, first_use_pending}`，状态取 `ACTIVE`、`REVOKED`、`EXPIRED`、`NOT_FOUND` |
| pki、ota | `product.ResolveProductConfig`（既有，增加调用方） | 校验租户 CA 与升级包的产品属于该租户并取得 `product_key` |
| ota | `device.ResolveDeviceTargets`（既有，增加调用方） | 查看设备模块版本时的对象级授权 |

### 4.2 影子、配置与规则

| 调用方 | 方法与权限码 | 最小契约 |
|---|---|---|
| rule | `device.WriteRuleShadow`、`GetRuleShadowWrite`，`device:ruleShadow:write`、`device:ruleShadow:read` | `action_id` 幂等，带规则授权代次、截止与因果字段。返回 `version, changed, write_time`，同一动作内容不同返回 `CONFLICT` |
| command | `device.WriteJobShadow`，`device:jobShadow:write` | `tenant_id, job_id, scope(TargetScope), desired(≤ 16 KiB), items[1..200]{execution_id, device_id}` → 逐项 `{version, changed, error_reason}`，以 `execution_id` 幂等。`scope` 为授权人当前范围 |
| command | `device.BuildConfigPush`，`device:configPush:build` | `tenant_id, product_id, config_id` → 全部执行共用的 `params_json`、`url_expire_time`、`refresh_time`、`size_bytes`。command 到 `refresh_time`（最长 60 秒）重新调用。配置不是当前生效版本时返回 `FAILED_PRECONDITION`，command 暂停任务 |
| command | `device.ResolveDeviceTargets`（既有） | 请求追加 `candidate_device_ids = 12`（≤ 500），仅与 `filter` 或 `group` 同用，返回交集。目标为分组时首页返回 `group = 4{display_name, kind, filter, creator}` |
| device | `iam.BatchCheckGrants`（既有，增加调用方） | 复核 `WriteRuleShadow` 携带的授权代次。device 另订阅 `dom.iam.app.changed`、`dom.iam.token.revoked`、`dom.iam.tenant.disabled` 使授权租约失效 |

`iam.BatchCheckGrants` 按调用方分别登记可复核的权限：

| 调用方 | 新增的可复核权限 |
|---|---|
| command | `command:job:create`、`device:productConfig:publish`、`device:deviceShadow:update`、`ota:package:deploy` |
| rule | `device:deviceShadow:update` |
| device（新调用方） | `device:device:read`、`device:deviceShadow:update` |

### 4.3 Jobs 与 OTA

| 调用方 | 方法与权限码 | 最小契约 |
|---|---|---|
| command | `ota.GetUpgradePackage`，`ota:upgradePackage:resolve` | 创建任务时读取，返回产品、模块、版本、类型、基线版本、大小、状态与可用下载方式 |
| command | `ota.PrepareUpgrades`，`ota:upgrade:prepare` | `items[1..100]{execution_id, attempt, device_id, message_id, deadline_time}` 与任务级升级参数 → 逐项结论与待发报文，以 `(execution_id, attempt)` 幂等，3 s |
| ota | `command.ReportJobExecutions`，`command:jobExecution:report` | `reports[1..100]{job_id, execution_id, attempt, state, progress, error_reason, status_details, occur_time}` → 逐项 `APPLIED`、`CONFLICT`、`NOT_FOUND`。只接受 `ota_upgrade` 类任务 |

`PrepareUpgrades` 的结论与执行状态的对应关系如下。OTA 占用和阶段名额的衔接见 [ADR-0071](../adr/0071-ota-stage-admission.md)，执行逻辑尚未实施。command 调用本方法时关闭传输层自动重试，否则一次放行可能发出两次准备请求，无法判断名额能否退还。

| 结论 | 执行状态 | 是否计入失败率 |
|---|---|---|
| `READY` | 模块已可查询。发送升级通知，即使确定未写出也进入 `IN_PROGRESS`，不归还阶段与在途名额，之后按 [Jobs 第 5.7 节](p4-jobs.md)退避重新通知 | 结束后计入 |
| `ALREADY_APPLIED` | `SUCCEEDED`，原因 `ALREADY_APPLIED` | 首次放行即得出时不计。重试或重新通知时得出，按最近一次结果为成功处理 |
| `SKIPPED`（产品不符、源版本不符、版本无法比较、不允许降级、模块被其他任务占用） | `CANCELED`，原因为具体值，附冲突任务 ID。冲突任务在 command 中已经结束或正在强制取消，或该设备在冲突任务中的执行已经结束时，占用只是尚未释放，按 `DEFERRED` 处理 | 不计 |
| `DEFERRED`（设备尚未上报版本、上一次占用未释放或其结果尚未回报） | 保持 `QUEUED`，首次 60 s 后重新放行，之后每次翻倍，上限 1 小时 | 不计 |

设备上线后重新通知 `IN_PROGRESS` 的执行时也会调用本方法。此时得到 `DEFERRED` 或 `SKIPPED`，command 不发送通知，执行保持 `IN_PROGRESS`，等待 ota 回报或到期超时。

准备请求超时或接管未完成的放行时，原请求仍可能生效。按[Jobs 第 5.4 节](p4-jobs.md)保留 `QUEUED` 中的 `RELEASING`，在原截止前按同一尝试恢复。恢复时 `DEFERRED` 也不归还名额。请求已过模块截止或撞到同一执行的更晚尝试时，ota 整批回滚，分别返回 `DEADLINE_EXCEEDED`、`ABORTED`，command 按结果未知处理。收到回报时按执行 ID 与尝试号结算。

升级包、签名密钥、下载方式或任务状态不满足时，整次调用返回 `FAILED_PRECONDITION` 或 `NOT_FOUND`。command 暂停任务并记录原因，执行保持 `QUEUED`，不逐台判失败。

### 4.4 身份、配额、用量与清理

| 调用方 | 方法与权限码 | 最小契约 |
|---|---|---|
| device、product、connector、processor、rule、command、ota、data、pki | `iam.BatchGetTenantQuotas`，`iam:tenantQuota:read` | `tenant_ids[1..100]` → `{tenant_id, plan, quotas map<string,int64>, revision}`，始终返回全部键的有效值，不存在的租户不返回 |
| device | `iam.ResolveResourceGrants`，`iam:resourceGrant:resolve` | 二选一：`subject, role_codes[0..50], resource_type` → 该主体未过期的授权；`resource_names[1..10]` → 是否仍被授权引用。另返回 `resource_grant_version` |
| iam | `iam-egress.ExchangeOidcCode`、`GetOidcMetadata`、`VerifyLdapCredential`、`BatchGetLdapUsers`，依次为 `iam:oidcCode:exchange`、`iam:oidcMetadata:read`、`iam:ldapCredential:verify`、`iam:ldapUser:read` | 仅接受 iam 身份，请求带 `tenant_id, provider_id` 与凭据，不落盘。前三个方法 3 s，因为北向请求总时限为 5 s，要留出写登录日志与应答的时间；`BatchGetLdapUsers` 只由后台核对调用，5 s。包名 `iot.iam.egress.v1`。私网放行网段只来自 iam-egress 的部署配置，不随请求传入 |
| data | `<svc>.BatchGetTenantUsage`，`<svc>:tenantUsage:read` | 提供方为 device、product、rule、command、ota、iam、pki。`tenant_ids[1..100]` → `map<string,int64>`，键为第 9.1 节的配额键，没有数据的租户不返回。消息定义在 `iot.common.v1` |
| data | `device.SummarizeDevices`，`device:deviceSummary:read` | 按调用者数据范围返回总数、激活、禁用、在线数，可按产品分组 |
| data | `processor.RenderUplink`，`processor:uplink:render` | `items[1..100]` 原始报文 → 规范化后的事件，不发布、不写缓存、不应答 |
| data、command | `device.ListTenantDeviceIds`，`device:deviceTarget:list` | 分页返回租户设备 ID，含已软删除的行，供按键删除 |
| 清理参与方 | `<编排者>.ResolvePurge`、`ReportPurge`，`<svc>:purge:resolve`、`<svc>:purge:report` | 编排者为 device、product、iam。device 同时参与产品级与租户级清理，product 同时参与租户级清理。消息与错误 `PURGE_NOT_FOUND`、`PURGE_ROUND_MISMATCH` 定义在 `iot.common.v1`，字段见[清理与注销](p4-purge.md) |

[回执契约](../../api/proto/iot/common/v1/purge.proto)按 [ADR-0069](../adr/0069-purge-completion-evidence.md) 在 `ReportPurgeRequest` 追加字段 8 `bool zero_deletion_verified`。缺失或为假均表示本轮未证明零删除，不能从删除计数下限推导。旧编排方会忽略该字段，升级与回退条件见[运维设计 §5](p4-operations.md)。

iam 为调用 iam-egress 持有一把 SERVICE 主体的内部令牌密钥，受众只限 iam-egress。这是 [ADR-0027](../adr/0027-internal-principal-token-keys.md)「iam 不持有内部主体密钥」的唯一例外，见 [ADR-0063](../adr/0063-mfa-and-external-identity.md)。

内部调用不得出现在上报热路径中。例外沿用 LAY-43 的登记，P4 增加一项：processor 对 `history/post` 与 `pack/post` 调用 `BatchResolveSubDevices`，结果按 `device.changed` 失效并在本地缓存。

## 5. 下行来源与送达回执

`pkg/downlink` 由调用方传入服务名并写入 `ce-source`，connector 按类别核对来源：

| `DownlinkKind` | 允许的来源 | QoS | 说明 |
|---|---|---|---|
| 属性、服务、自定义、透传 | command | 1 | 不变 |
| `NOTIFY` | command、device | 1 | command 发送 Job 通知、升级通知与配置推送。device 发送影子 `control` / `delta`、拓扑变更与生命周期通知 |
| `SYSTEM_REPLY` | processor、device、command、ota、pki | 0 | 只回到请求所在连接，10 s 过期 |

- device 的 `NOTIFY` 统一先写意图表 `device_notice`，再由派发器发送，影子与网关通知共用，定义见[网关](p4-gateway.md)。
- `pkg/downlink` 的接收处理函数须能取得已核对的来源。connector 只为来源是 command 的 QoS1 下行产出 `DELIVERED`。device 的通知不产出回执，避免 command 计入未匹配。
- command 收到 `DELIVERED` 时先匹配指令，再按 `(tenant_id, device_id)` 匹配未结束执行的 `message_id`，仍未命中才计未匹配。
- 目标是子设备时，指令类与 `NOTIFY` 从会话条目的 `gw` 取 `gateway_id`，`SYSTEM_REPLY` 从原请求取。四种生命周期通知按变更发生时的归属取网关，不要求子设备已登录，也不复核子设备的订阅权限。

## 6. Jobs 与操作提供方的分工

### 6.1 操作类型

| 类型 | 放行时做什么 | 成功依据 | 创建时另需的权限 |
|---|---|---|---|
| `property_set`、`service_invoke` | 创建带 `job_id` 的指令 | 指令 `SUCCEEDED` | `command:property:set`、`command:service:invoke` |
| `message` | 发送 `thing/job/notify` | 设备上报 `SUCCEEDED` | `command:message:send` |
| `config_push` | 用 `BuildConfigPush` 的公共报文发送 `thing/config/push` | 收到送达回执。设备以 QoS0 订阅时写出即成功 | `device:productConfig:publish` |
| `shadow_update` | 调用 `WriteJobShadow` | 期望值已写入，不要求设备在线 | `device:deviceShadow:update` |
| `ota_upgrade` | 调用 `PrepareUpgrades` 并发送升级通知 | ota 判定设备上报了目标版本 | `ota:package:deploy` |

同一产品同时只允许一个未结束的 `config_push` 任务，避免新旧配置交替推送。发布新配置后，旧任务在下一次 `BuildConfigPush` 时因版本失效而暂停，用户取消旧任务后再创建新任务。

### 6.2 放行与回报

```mermaid
sequenceDiagram
  autonumber
  participant J as command Jobs 循环
  participant O as ota
  participant C as connector
  participant D as 设备
  J->>J: 事务内占用执行，扣减速率与在途名额
  J->>O: PrepareUpgrades(execution_id, attempt)
  O->>O: 行锁内核对版本并登记占用
  O-->>J: READY 与升级报文
  J->>C: NOTIFY /ota/device/upgrade
  C-->>J: WRITTEN
  J->>J: 进入 IN_PROGRESS，开始计时
  D->>O: progress、inform（经 processor 的 req.ota）
  O->>O: 更新模块行，标记待回报
  O->>J: ReportJobExecutions
  J->>J: 条件更新执行、计数与阶段
  Note over J,O: 任务结束或取消时发布 dom.command.job.changed，ota 释放该任务剩余的占用
```

- ota 的待回报标记与版本更新在同一事务，由后台派发器合并发送。command 不可用时标记保留，不进入死信。
- 单台执行超时由占用行的 `deadline_time` 自行失效，不逐台通知 ota。
- 设备对 `ota_upgrade` 任务上报 `thing/job/update` 时按不存在处理。

### 6.3 失败率与阶段的统一口径

- **分母**：当前阶段内至少结束过一次尝试的设备数。取消、排队、等待上线、首次放行即得出的 `ALREADY_APPLIED` 不计。重试或重新通知时的 `ALREADY_APPLIED` 按第 4.3 节计为最近一次成功。按 [ADR-0071](../adr/0071-ota-stage-admission.md)，接管后重做才得出该结论时，原准备可能已使升级可取，也按再次放行成功处理，同一设备只计一次。
- **分子**：分母中最近一次尝试结果为 `FAILED`、`TIMED_OUT` 或 `REJECTED` 的设备数。等待重试时仍计为失败，重试成功后移出。
- **触发**：分母达到 `min_finished`（默认 10）且分子 ÷ 分母 ≥ 阈值时，任务转 `PAUSED`，停止放行与重试，在途执行继续到结束。阶段内已放行的设备全部结束时，不要求达到 `min_finished`，直接按比例判定一次，避免小阶段全部失败却自动进入下一阶段。分母为 0 时不触发。
- **评估轮次**：进入新阶段或人工恢复时轮次加一，分子、分母从零开始，只计本轮次内结束过尝试的设备。不用「减去基线」的增量，旧设备重试成功会使增量为负并掩盖新的失败。
- **在途上限**：`max_in_flight` 限制放行中与进行中的执行总数，OTA 任务必填，其他类型默认 5000。没有该上限时，长超时会让大量设备在首批失败出现之前已经开始升级。
- **阶段**：以累计放行台数或百分比表示。阶段内已放行的设备全部结束、未触发阈值且满足观察时长后进入下一阶段，或等待人工确认。尚未放行的离线设备不占阶段名额。OTA 将能通过通知或 `firmware/get` 取得参数的设备计入同一累计上限。放行后掉线、通知失败、尝试结束或取消均不抹去已有的放行记录。

#### TLA+ 模型

[UpgradeStage](tla/ota/UpgradeStage.tla) 的[修订场景](tla/ota/UpgradeStage.charged.cfg)检查首阶段两台设备争用一个名额，含一次接管和一次重试。TLC 探索 1704 个不同状态，阶段计数及实际取得参数的设备数均不超过一，模块占用始终计入阶段。未验证真实下载、跨阶段推进与混用实现。详见[验证附录](tla/ota/README.md#灰度阶段内可取得升级的设备数)。

§4.4 的 [TenantProof](tla/purge/TenantProof.tla) 以一个批次代表阶段 1、2，最多三轮。默认 194 个状态，混入缺字段回执 200 个状态，均要求签发前有整轮零删除的证据。未模拟旧编排方忽略新字段。

## 7. 兼容字段与领域事件

### 7.1 字段编号

编号以基线 proto 的当前最大值为准，合并时若被占用则顺延并同步本表。旧消息缺少新字段时只保留原有含义。

| 文件与消息 | 追加内容 | 兼容规则 |
|---|---|---|
| `event/v1/processing_plan.proto`，`ProcessingPlan` | `format_version` 允许 1、2；`repeated Subject subjects = 34`（≤ 51）；`Output.subject_index = 5` | 只有 `history/post`、`pack/post` 写格式 2。读者全部升级后才打开 |
| `event/v1/envelope.proto`，`UplinkEnvelope.properties` | 键 `auth.certificate`；`auth.method` 增加 `jitp` | 前者只在 `cert/renew` 的 PUBLISH 出现 |
| `event/v1/node_control.proto`，`reason` | `gateway_offline`、`topo_removed` | connector 先于 device 升级。`sub_logout` 只在本节点处理，仅作为连接状态的原因 |
| `event/v1/trace.proto`，`ConnectionTrace` | `gateway_id = 18` | data-writer 先识别 |
| `event/v1/alarm.proto`，`SecuritySample` | `KIND_REGISTRATION_ANOMALY = 5`；`SCOPE_REGISTRATION = 5`、`SCOPE_TENANT_CA = 6`、`SCOPE_QUOTA_PRODUCTS = 7`、`SCOPE_QUOTA_TSL_BYTES = 8`、`SCOPE_QUOTA_RULES = 9`、`SCOPE_QUOTA_FILE_BYTES = 10`、`SCOPE_QUOTA_FIRMWARE_BYTES = 11`、`SCOPE_QUOTA_QUEUED_COMMANDS = 12`、`SCOPE_QUOTA_CONNECTIONS = 13`、`SCOPE_QUOTA_DAILY_MESSAGES = 14` | 组合约束的 CEL、alarm 与 rule 的来源校验同时更新，凭据与配额两个专题合并为一次提交 |
| `alarm/v1/types.proto`，`AlarmPlatform` | 来源增加 `data`，种类增加 `REGISTRATION_ANOMALY`，范围增加上一行的全部取值 | rule、alarm 先升级 |
| `alarm/v1/types.proto`，`AlarmSample` | `optional int64 limit = 13`，配额试跑时由样本给出正的生效上限，其他样本禁止设置 | 旧客户端省略时该桶判定为未知。旧版 alarm 或 rule 不使用这一字段，两端升级后才启用配额试跑 |
| `alarm/v1/alarm_policy_service.proto`，`AlarmInhibition` | `by_gateway = 4`，父子设备列表改为按该字段判定是否必填 | 缺省为假，沿用显式列表 |
| `event/v1/audit_record.proto`，`AuditRecord` | `repeat_count = 22` | 缺省按 1 |
| `iam/v1/audit_service.proto`，`AuditLog` | `repeat_count = 26` | 旧行为 1 |
| `data/v1/device_log_service.proto` | `MessageLog.gateway = 19`、`ConnectionLog.gateway = 15` | 空值表示直连 |
| `event/v1/task.proto`，`TaskUpdate.State` | `STATE_PAUSED = 6` | push 先升级 |
| `device/v1/internal_service.proto` | `DeviceAuthContext.gateway_id = 8`、`ResolveDeviceTargetsRequest.candidate_device_ids = 12`、`ResolveDeviceTargetsResponse.group = 4` | 空值表示未挂载或不限定 |
| `device/v1/types.proto`，`TargetScope` | `subject = 4`（`user:<uuid>` 或 `app:<uuid>`）、`role_codes = 5`（≤ 50）、`action = 6`（`READ`、`UPDATE`、`CONTROL`） | 缺省时不参与资源授权，只按数据范围判断。批量任务展开目标时不填 `action` |
| `device/v1`，`Device` | 只读 `firmware_version = 15`、`gateway = 16`、`attach_time = 17`、`reported_tags = 18` | 空值表示未上报或未挂载 |
| `device/v1/errors.proto`，`DeviceErrorReason` | 现有最大值 32。网关使用 33～39，凭据 40～49，IAM 资源授权 50～59，设备数据与文件 60～79 | 只追加 |
| `iam/v1/errors.proto`，`IamErrorReason` | IAM 使用 31～37、56～58、70～94，租户注销使用 100～105 | 只追加 |
| `connector/v1`，`DeviceSession` | `gateway = 10` | 空值表示直连 |
| `pki/v1` | `ResolveCertificateBindingResponse.first_use_pending = 5`、`ResolveCertificateRevocationListRequest.active_only = 2`、`CertificateRevokedPayload.reason = 6`、`DeviceCertificate` 的 `issuer_type = 17`、`replaces = 18`、`first_use_time = 19`、`retire_time = 20`、`revoke_reason = 21` | `active_only` 缺省时 pki 仍返回全部已吊销证书，因为旧 connector 把列表缺少旧序列号判为数据回退。`reason` 缺省按人工吊销处理 |
| `device/v1/events.proto` | `DeviceChangedPayload.CHANGE_TOPOLOGY = 6`、`DeviceAccessRevokedPayload.REASON_TOPO_REMOVED = 4` | connector 先识别再发布 |
| `device/v1/rule_scope.proto`，`RuleScopeDevice` | `map<string, string> reported_tags = 12` | rule 先升级 |
| `rule/v1/definition.proto`，`RuleActionNode.effect` | `write_shadow = 19` | 目录增加组件后才能发布 |
| `iam/v1/tenant_service.proto` | `Tenant.State` 增加 `DELETING = 3`、`PURGING = 4`、`DELETED = 5`；`quota_overrides = 15`、`quotas = 16`、`delete_time = 17`、`purge_time = 18`、`initial_security_admin = 19`、`initial_auditor = 20`；`Plan.quotas = 6`；`UpdateTenant` 的 `update_mask` 允许既有字段 `storage_tier` | 内部 `ListTenantStates` 对三种新状态仍返回 `DISABLED` |
| `iam/v1`，用户与登录 | `User.mfa_enrolled = 20`、`local_password = 21`；`LoginResponse.mfa_challenge = 2`；`ChangeExpiredPasswordRequest.mfa_code = 7`、`ChangeExpiredPasswordResponse.mfa_challenge = 2`；`LoginLog.Event.EVENT_MFA_CHALLENGE = 5`、`LoginLog.identity_provider = 12` | 旧客户端收到没有令牌的响应时按登录未完成处理 |
| `iam/v1/internal_service.proto`，`TenantState` | `purge_phase = 6` | 旧副本忽略，继续按停用处理 |
| `iam/v1/events.proto`，`PermissionChangedPayload` | `resource_grant_version = 5`、`REASON_RESOURCE_GRANT_CHANGED = 7` | 变化时重新解析设备可见性，不使令牌失效。授权租约须先忽略该原因，否则一次授权变化会使该租户全部长期自动化重新复核 |
| `iam/v1/security_policy_service.proto`，`SecurityPolicy` | `mfa_policy = 9` | 缺省按管理员必须启用处理 |

### 7.2 领域事件

| subject | 生产者 | 载荷要点 | 消费者 |
|---|---|---|---|
| `dom.device.device.changed`、`access_revoked`（既有） | device | 增加拓扑变化与解除原因 | connector、processor |
| `dom.device.device.updated`（既有） | device | `changed_fields` 增加 `reported_tags.<key>` | rule、command |
| `dom.command.job.changed` | command | `job_id, type, purpose, ref, product_id, module, state, pause_reason, counts, revision`，`counts` 含 `already_applied`。在任务创建与每次任务级状态变化时发布 | ota，创建时登记升级包引用，结束时释放占用 |
| `dom.pki.tenant_ca.changed` | pki | `tenant_ca_id, revision, change`，`change` 取 `ENABLED`、`DISABLED`、`PRODUCTS_CHANGED`、`DELETED` | connector（core 广播，MQ-19 第 10 项例外）。丢失由每 5 分钟全量重读弥补，data-api 不得重放 |
| `dom.iam.tenant.updated`（既有） | iam | `changed_fields` 出现 `plan`、`quota_overrides` 时使限额缓存失效，出现 `storage_tier` 时由既有 `data-dom-tenant` 触发档位迁移 | 限额使用方（core 广播，MQ-19 第 9 项例外）、data |
| `dom.iam.user.credential_changed` | iam | `user_id, change, occurred_at` | notify |
| `dom.data.security.sampled` | data | 配额逼近样本 | rule |
| `dom.device.device.purge_requested`、`dom.product.product.purge_requested`、`dom.iam.tenant.purge_requested` | device、product、iam | `purge_id, scope, attempt` | 各参与方 |

data-api 的死信重放账号持有 `dom.>` 发布权，须显式拒绝 `dom.pki.tenant_ca.changed`、三个 `purge_requested`、`dom.iam.user.credential_changed` 与 `dom.data.security.sampled`，既有的三种 `security.sampled` 拒绝项保留。

固件版本变化不写设备范围日志，也不发布 `device.updated`。因此 `firmware_version` 可用于设备检索和一次性任务的目标，不可用于规则范围引用的动态分组和持续型任务的目标条件，保存时返回 `INVALID_ARGUMENT` 并指明字段。持续型 OTA 用任务参数 `source_versions` 在放行时筛选版本。

### 7.3 新增 durable

| 流 | durable | 服务 | 过滤 | DLQ 重放 |
|---|---|---|---|---|
| `EVENTS_{p}` | `device-shadow` | device | `iot.evt.*.req.shadow.>` | 允许 |
| `EVENTS_{p}` | `device-request` | device | `iot.evt.*.req.config.>`、`req.tag.>`、`req.topo.>` | 允许 |
| `EVENTS_{p}` | `device-file` | device | `iot.evt.*.req.file.>` | 禁止 |
| `EVENTS_{p}` | `device-ota` | device | `iot.evt.*.ota.>` | 允许 |
| `EVENTS_{p}` | `pki-request` | pki | `iot.evt.*.req.cert.>` | 允许 |
| `EVENTS_{p}` | `command-job` | command | `iot.evt.*.req.job.>` | 允许 |
| `EVENTS_{p}` | `ota-report` | ota | `iot.evt.*.req.ota.>` | 允许 |
| `EVENTS_{p}` | `ota-firmware` | ota | `iot.evt.*.req.firmware.>` | 禁止 |
| `DOMAIN` | `command-dom-device` | command | `dom.device.device.updated`、`dom.device.group.members_changed` | 禁止 |
| `DOMAIN` | `ota-dom-command` | ota | `dom.command.job.changed` | 允许，按 `revision` 条件更新 |
| `DOMAIN` | `notify-dom-iam` | notify | `dom.iam.user.credential_changed` | 禁止 |
| `DOMAIN` | `<svc>-dom-purge` | data、command、ota、pki 订阅三个 `purge_requested`；alarm、rule 订阅设备与租户；device 订阅产品与租户；product、notify、scheduler 只订阅租户 | 左列 | 禁止 |
| `TASKS` | `iam-task-user-import`、`iam-task-audit-export`、`iam-task-login-export` | iam | `task.iam.<kind>` | 禁止 |
| `TASKS` | `ota-task-verify` | ota | `task.ota.verify` | 禁止 |
| `TASKS` | `data-task-message-replay` | data-writer | `task.data.message_replay` | 禁止 |

- 既有 `data-writer-tdengine`、`rule-security` 分别增加可写类型与 `dom.data.security.sampled` 过滤，不新建同名消费者。`connector-dom-device` 改为批量处理，一批 ≤ 50 条共用一次 `WAITAOF`，`MaxAckPending` 600：实测逐条约 54 ms，删除一个满载网关会让其他租户的吊销等待约 81 秒。
- 每个 durable 同时登记五处：`apps/iotctl/internal/natsinit/topology.go` 的 `legacyConsumer()`、data 的 `dlq` 登记表、`test/internal/p3check/consumers.go`、[消息规范](../standards/messaging-nats.md)登记表、`deploy/nats/nats-server.conf` 的权限块。
- iotctl 预建并核对 `rule-security` 的四项过滤。混跑期间 `nats status` 兼容 P3 的三项过滤，`nats init` 原地扩展并保留确认位置，详见[配额设计第 14 节](p4-quota.md#14-事件)。

## 8. 存储与身份

### 8.1 Valkey

| 键 | 写入方 | 只读方 | 内容 |
|---|---|---|---|
| `iot:sess:{<subPk>.<subDn>}` | connector | command、processor、device | 子设备会话，`gw` 为网关 ID，`conn` 为网关连接 |
| `iot:node:conn:{<tenant32>}` | connector | data-writer | 每节点的在线连接数与到期时间 |
| `iot:rl:connector:jitp:*` | connector | — | 每个租户 CA 的 JITP 限速 |
| `iot:rl:device:*`、`iot:nonce:device:*` | device | — | 注册、拓扑请求、标签、影子与上传会话限速，注册 nonce |
| `iot:proc:quota:{<tenant32>}:<yyyymmdd>` | processor | data-writer | 每个写者当日的消息、字节、数据点与拒绝数绝对累计 |
| `iot:proc:hist:*`、`iot:proc:pack:*`、`iot:proc:req:*`、`iot:proc:log:*` | processor | — | 历史补传、打包、设备请求与设备日志的限速 |
| `iot:iam:mfa:*`、`iot:iam:oidc:*` | iam | — | 登录第二步与外部登录的一次性状态 |

新增 ACL 用户 `device`：读写 `iot:rl:device:*`、`iot:nonce:device:*`，只读 `iot:sess:*`。`data-writer` 增加 `iot:proc:quota:*`、`iot:node:conn:*` 的只读权限。用量键的读取实现放在 `pkg/usage`，键结构由写入方定义。

### 8.2 对象存储

| bucket 与键前缀 | 身份 | 清理责任 |
|---|---|---|
| `iot-files/{tenantId}/device/…` | `iot-device` | device 的选主清理任务 |
| `iot-firmware/{tenantId}/ota/…` | `iot-ota`（新增） | ota |
| `iot-exports/{tenantId}/command/uploads/…` | `iot-command`（新增） | command，另有 7 天生命周期 |
| `iot-exports/{tenantId}/data/…` | `iot-data-writer`（扩大到整个 `data/`） | data |
| `iot-exports/{tenantId}/iam/…`、`iot-archive/{tenantId}/iam/…` | `iot-iam`（新增） | iam。清除证明存 `iot-archive/{平台租户 ID}/iam/purge/{purge_id}.json` |
| `iot-audit-seal/…`（新增桶，建桶时启用对象锁，桶级默认 `COMPLIANCE` 保留） | `iot-iam` | 按保留期到期 |

`iot-app` 身份移除 `iot-files`、`iot-firmware` 与 `iot-archive`，否则持有它的进程可以改写审计归档与清除证明。冒烟测试改用其他桶做正反例。各服务身份在自己的前缀上增加 `List`，租户注销按前缀删除时需要。SeaweedFS 的 filer、master 与卷服务器端口不对业务网络开放，直接访问它们可以绕过对象锁。清理不依赖桶生命周期，本地 SeaweedFS 不执行生命周期规则。对象存储只用同一部署环境内的 SeaweedFS（[ADR-0037](../adr/0037-self-hosted-object-storage.md)），CDN 只作下载缓存。

### 8.3 PostgreSQL 与 TDengine

- 新库只有 `iot_ota`，库与角色已预留。每个有库的服务增加 `<svc>_purge` 角色：可登录、不绕过 RLS、只有清单内表的必要 `SELECT` 与 `DELETE`。`super_table`、`schema_request`、`tenant_storage`、`usage_near_limit` 四张平台级表启用行级安全，对其他角色放行，只约束 `data_purge` 删除当前租户的行。
- 设备档位库新增超级表 `device_log`（子表前缀 `dlog_`）、`job_log`（`job_`）、`ota_log`（`ota_`），`iot_ops` 新增 `usage`（`u_`，每租户一张）。`usage` 每 5 分钟一行，主键只有 `ts`，标签只有 `tenant_id`。DDL 仍只由 data 的 schema 管理器执行。
- 部署单元新增两个：`ota` 与 `iam-egress`。后者与 iam 使用同一镜像，不配置 PG、NATS 与 KMS。

## 9. 配额键与权限码

### 9.1 配额键

套餐目录（`plans.yaml`）必须给出全部键，值为正整数。初值见[配额与计量](p4-quota.md)。

| 键 | 执行方 | 计数方式 | 超限时设备看到的结果 |
|---|---|---|---|
| `devices_per_tenant` | device | 事务内精确 | 注册 6900，MQTT 建连 0x97 / 0x03 |
| `auto_registered_devices_per_product` | device | 事务内精确，只计动态注册与 JITP。计数放在独立表 `device_product_usage`，因为建设备事务已持有 `device_product_state` 的共享锁，更新同一行会死锁 | 同上 |
| `sub_devices_per_gateway`，不高于 1500 | device | 持有网关行锁后计数 | 6205 |
| `file_storage_bytes_per_tenant` | device | 上传前预留 | 412 |
| `products_per_tenant`、`tsl_bytes_per_tenant` | product | 事务内精确 | — |
| `rules_per_tenant`、`subscriptions_per_tenant` | rule | 事务内精确 | — |
| `queued_commands_per_tenant` | command | 近似，Job 产生的指令不计 | — |
| `active_jobs_per_tenant`、`continuous_jobs_per_tenant` | command | 事务内精确 | — |
| `firmware_storage_bytes_per_tenant` | ota | 上传前预留 | — |
| `tenant_cas_per_tenant` | pki | 事务内精确 | — |
| `users_per_tenant`、`apps_per_tenant` | iam | 锁定租户行后按实际行数判定，不另设用量表 | — |
| `online_connections_per_tenant` | connector | 每次建连以 Lua 判定 | 0x97 / 0x03 |
| `uplink_messages_per_day` | processor | 近似，有明确超发上界 | 6900，连接保持 |

第一行的 6900 用于 HTTPS、MQTT 注册应答与 `sub/register`，0x97 / 0x03 用于 JITP 建连。日消息配额用尽后，属性、事件、批量、历史补传、打包、透传、自定义 Topic 与设备日志被拒绝；设备请求、指令应答与 NTP 计数但不拒绝。所有超限响应的 metadata 带 `quota` 与 `limit`。

取不到限额时：已有旧值继续使用；从未取到时，控制面写操作返回 `UNAVAILABLE`，processor 与 connector 放行并告警。

### 9.2 新增北向权限码

| 模块 | 权限码 |
|---|---|
| command | `command:job:{create,read,pause,resume,cancel}` |
| device | `device:topology:{read,update}`、`device:deviceShadow:{read,update}`、`device:productConfig:{read,create,publish,delete}`、`device:deviceFile:{read,download,delete}` |
| ota | `ota:package:{create,read,update,delete,download,deploy}`、`ota:deviceModule:read`、`ota:signingKey:read` |
| pki | `pki:tenantCa:{read,create,update,delete,verify,importCrl}` |
| data | `data:deviceLog:read`、`data:jobLog:read`、`data:otaLog:read`、`data:messageReplayTask:{create,read,cancel}`、`data:usage:read`、`data:tenantUsage:read`、`data:statistics:read`、`data:dashboard:{create,read,update,delete}` |
| iam | `iam:tenant:{delete,undelete}`、`iam:tenantPurge:read`、`iam:identityProvider:{create,read,update,delete,test}`、`iam:resourceGrant:{create,read,delete}`、`iam:user:resetMfa`、`iam:officer:{appoint,dismiss}`、`iam:userImportTask:{create,read,cancel}`、`iam:auditLogExportTask:{create,read,cancel}`、`iam:loginLogExportTask:{create,read,cancel}`、`iam:platformOverview:read` |

权限目录、菜单与角色模板由 iam 汇总，`catalog_version` 只递增一次。`data:tenantUsage:read` 与 `iam:platformOverview:read` 只授予平台角色。三员任免使用独立的 `iam:officer`，因为系统管理员模板持有 `iam:user:*`。

## 10. 上线顺序与开关

```mermaid
flowchart LR
  A["1 契约与共享库<br/>proto、pkg/mq、pkg/downlink、pkg/purge"] --> B["2 读者<br/>data-writer、data-api、rule、alarm、push、notify"]
  B --> C["3 iam-egress、apigw、iam"]
  C --> D["4 connector 全部副本<br/>新开关全部关闭"]
  D --> E["5 消费者就绪<br/>product、device、command、ota、pki、scheduler"]
  E --> F["6 processor 全部副本<br/>可读计划格式 2"]
  F --> G["7 打开 processor、connector 开关<br/>与用量采样"]
  G --> H["8 开放北向入口<br/>Jobs、OTA、注册、清理、注销"]
```

- 第 1 步合入全部北向方法的 proto 声明与权限目录第 9 版，方法实现可以在后续步骤完成。已同步到第 9 版的租户不会再次同步，分批补权限码会漏掉它们。
- 第 2 步与第 3 步在同一维护窗口内连续完成。其间 rule 取不到限额，创建规则与订阅返回 `UNAVAILABLE`，已有规则不受影响。
- iam 必须先于 connector、device：它们要读取限额与资源授权。
- connector 必须先于 device：北向挂载接口没有开关，device 升级后即可发布新的拓扑变化与解除原因，旧 connector 会把未知原因判为永久错误并改写代标记。

| 开关 | 服务 | 默认 | 打开条件 | 关闭后的行为 |
|---|---|---|---|---|
| `features.device_requests` | processor | 关 | 上图第 1～6 步完成，全部 durable 已核对 | 恢复回 501 |
| `features.split_uplink` | processor | 关 | 全部 processor 可读格式 2，全部 rule-eval 支持多采样补传 | `history/post`、`pack/post` 回 501。回退 processor、rule-eval 或 device 前先关闭并排空 |
| `features.sub_devices` | connector | 关 | 全部 connector 能处理子设备条目与新原因 | `combine/*` 回 501，已登录的子设备会话先下线 |
| `features.registration`、`features.jitp` | connector | 关 | device、pki 就绪。`features.jitp` 打开后，先核对每个副本的信任集合已完成首次加载，再开放租户 CA 的北向入口 | 拒绝注册连接，只信任平台 CA |
| `features.jobs` | command | 关 | device、ota、data-writer 就绪 | 拒绝创建，已有任务停止展开与放行，状态不变，重新打开后继续。超时、取消与结束照常处理，仍会产生归档 |
| `usage.sampling_enabled` | data-writer | 关 | 第 4～6 步完成，七个用量提供方已升级 | 停止采样与逼近样本，已有数据保留 |
| `purge.enabled` | 全部有库的服务 | 关 | 先打开参与方，最后打开 device、product | 停在当前游标，两个内部方法照常应答 |
| `features.tenant_purge` | iam | 关 | 全部参与方就绪，残留核对通过 | 拒绝 `DeleteTenant`。冷静期到期的注销不进入清除，已开始的不受影响 |

除上表的部署依赖外，按[总览第 5.4 节](p4.md#54-反例对应的交付条件)核对专项验收。重算没有独立开关，在第 2 步之前核对。具体步骤、回退与核对命令见[部署与运维第 5 节](p4-operations.md)。

## 11. EVENTS 预算

M1（10 万设备、1 万条/秒）空 EVENTS 需保住 40 分钟缓冲。28 GiB ÷ 2400 s = 11.95 MiB/s，减去现有约 10.84 MiB/s，P4 的平均入流不得超过 **1.11 MiB/s**。以下为分配上限，属设计假设，尚未压测：

| 类别 | 平均上限 | 限制手段 | 超限行为 |
|---|---:|---|---|
| 设备日志 `log` | 0.30 MiB/s | 产品开关默认关闭，processor 按平台与租户限字节 | 429 |
| 历史补传的 `prop`、`event` | 0.45 MiB/s | processor 按拆分后的字节折算限速，1 折算点为 56 字节，平台 8000 点/s、租户 2000 点/s | 429，设备以同一 `id` 重试 |
| 设备请求 `req.*` | 0.20 MiB/s | 分三类独立额度：控制 91 KiB/s，版本上报 32 KiB/s，分片与文件 82 KiB/s | 有应答的回 429，进度与版本上报丢弃并计数 |
| 归档 `job`、`ota`，任务下行的送达回执与 Job 指令的终态 `cmd` | 0.14 MiB/s | 每台约 2.4 KB。平台总放行速率默认 3600 台/分钟，全部任务共用，提高前须重算本表。Job 指令只发布终态及其后的 `cmd` | 放行变慢 |
| 合计 | 1.09 MiB/s | — | — |

- 打包拆出的事件与子设备各自上报等价，计入 M1「每秒 1 万条设备事件」的基础流量，不占上表。它有单独的限速，平台 40000 折算点/s、租户 10000 点/s，用来约束一条报文最多展开 500 条事件的放大。
- 版本上报单独计额，因为它没有应答，丢失会把已成功的升级判为超时并可能触发任务暂停。
- 预算约束的是 40 分钟内的累计字节。10 万台设备集中重连时，版本上报与影子读取合计约 169 MB（按实测编码推算），由突发额度吸收。需要更高速率时只能随新的来源代扩容。键、突发与依赖故障时的行为见[数据面](p4-dataplane.md)。

## 12. 协议与规范修订

协议中 P4 部分的缺口随本设计修订，见协议附录 B。规范类文档包含与代码比对的登记表，随对应实施任务修改：

| 文档 | 修订内容 | 随哪个任务 |
|---|---|---|
| [messaging-nats.md](../standards/messaging-nats.md) | 类型清单与生产者、第 7.3 节 durable、MQ-19 第 9、10 项、新账号与授权、`data-writer-tdengine` 过滤的过时登记 | 契约与平台 |
| [database-tdengine.md](../standards/database-tdengine.md) | 新超级表与前缀、TD-13 的 `usage` 主键、TD-25 中 `job_log` 的 `ts` 取尝试结束时间、TD-36 登记「接收时间 −（KEEP − 2 天）」的丢弃界限、TD-39 登记过旧的设备日志由 writer 改用接收时间、TD-40 的平台级用量查询例外、TD-60 覆盖 `rprop_`、固定表与全部档位库 | data |
| [database-postgresql.md](../standards/database-postgresql.md) | PG-46 改为服务本地用量表，登记「先锁父行再按实际行数计数」与排队指令近似计数；PG-17 登记影子以及 command 的 `job.operation_json`、`job_execution.status_details_json` 以 JSON 文本存储，因为 `jsonb` 拒绝合法的 `\u0000`；PG-03、PG-21、PG-27、PG-28 登记清理、用量、审计封口、平台总览、证书清扫与信任集合读取的表、角色与平台任务，以及分区归档的例外 | 配额、清理、设备数据、Jobs、凭据、iam |
| [api-design.md](../standards/api-design.md) | API-71 指向 `JobService`，API-80 登记 `PrepareUpgrades`、`ReportJobExecutions` 以执行 ID 与尝试次数幂等的例外；包名允许 `iot.<domain>.<unit>.v1`，用于同一服务的独立部署单元（`iot.iam.egress.v1`） | Jobs、OTA、iam |
| [observability.md](../standards/observability.md) | P4 新增指标、告警与 SLO 的登记 | 各专题的观测任务 |
| [security.md](../standards/security.md) | SEC-23 重加密由服务子命令执行，SEC-31、32 的 TOTP 与 id_token 例外，SEC-55 注册键例外，SEC-71 的 iam-egress，SEC-120 批量任务审计粒度 | iam、Jobs、凭据 |
| [testing.md](../standards/testing.md) | TEST-51 的 ZAP 改为必须，TEST-40 改走租户注销 | 验收 |
| [layering.md](../standards/layering.md)、[configuration.md](../standards/configuration.md) | LAY-43 的新增例外，CFG-62 删除未实现的系统参数与字典 | 契约、iam |

## 13. 已确定的取值

以下取值会改变对外承诺或业务语义。2026-12-28 由仓库所有者授权设计者确定，过程见 [0269](../0269-p4-design-decisions.md)。以后需要调整时，修改最后一列所列的位置。

| 编号 | 决定 | 理由 | 涉及位置 |
|---|---|---|---|
| Q1 | OTA 平台签名绑定产品、模块、版本、差分源版本、大小与 SHA-256，`MD5` 包不签名，升级通知增加可选字段 `baseVersion` | 只签文件摘要时，合法的旧固件可以被换到其他产品或版本上使用。平台从未下发过升级通知，没有存量设备受影响，只有按协议旧文字预先开发的固件需要修改 | [OTA](ota.md)、协议 §8.2 |
| Q2 | JITP 遇到同名设备已存在且证书未绑定时，绑定到该设备。已绑定或已吊销的指纹不改绑 | 使用自有 CA 的租户换证后可以直接连接，不需要逐台放行。租户 CA 泄露会波及所列产品的现有设备，由产品开关、CA 的产品范围、逐次审计与停用 CA 限制 | [设备凭据](p4-credentials.md)第 7.3 节、协议 §2.7.2 |
| Q3 | 三档套餐采用[配额与计量](p4-quota.md)第 5.4 节的数值 | `standard` 等于现有部署默认值，存量租户不受影响。没有真实客户数据，个别租户用覆盖值调整 | `plans.yaml` |
| Q4 | 日消息配额按 UTC 日重置，即北京时间 08:00 | 全平台只有一个日界线，计数键与日结算不需要按租户时区拆分。接口返回 `reset_time`，界面按用户时区显示 | [配额与计量](p4-quota.md)第 8 节 |
| Q5 | 设备文件默认保留 30 天，不做病毒扫描并明确标注 | 平台不打开、不执行文件，下载强制为附件。保留期是配置项 | [设备数据与文件](p4-device-ops.md) |
| Q6 | 租户注销冷静期 30 天，生产下限 15 天 | 清除后不能找回，要留出发现误操作和结清账务的时间 | [清理与注销](p4-purge.md) |
| Q7 | 清除证明只承诺在线系统的逻辑清除，写明时序库物理残留与备份的最迟到期日 | 社区版时序库不能主动压实，承诺物理擦除无法做到。对外使用的证明文案在生产打开 `features.tenant_purge` 之前须经法务审核 | [清理与注销](p4-purge.md)第 12 节 |
| Q8 | 字典、系统配置、菜单与套餐的在线编辑不做，移出 P4 与总体设计验收清单 | 没有使用方，现有机制已经承担 | [IAM](p4-iam.md)第 3 节、总体设计 §6 |
| Q9 | 创建任务时展示分组条件、创建者与目标数，接受动态分组冒名的剩余风险 | 任务按发起人的设备范围展开，冒名不能让分组的创建者操作自己范围外的设备。剩余风险是管理员选错目标，下发前的预检可以发现。限制分组改名会妨碍日常使用 | [Jobs](p4-jobs.md) |
| Q10 | P4 可先行实施，阶段验收前在同一候选版本补完 P2、P3 未完成的验收项 | 未完成项主要是压测与真实渠道，不阻碍开发。回归基线仍须在批次 0 建立 | [验收](p4-acceptance.md)第 1.3 节 |
| Q11 | 所有管理员升级后首次登录即须绑定 TOTP，不设宽限期 | 等保三级与 SEC-43 要求管理员使用多因素认证，P1 登记的偏差以 P4 为截止。绑定在登录过程中完成，不会把人拒之门外，`iam user reset-mfa` 用于补救 | [IAM](p4-iam.md) |
| Q12 | 审计与登录日志归档保留 1 年，锁定桶保留 790 天。加上在线分区，审计共约 2 年 | 法定留存为六个月。锁定桶的保留天数只能延长，因此先取较短的值。M1 每秒 135 条审计，1 年归档约 4.2 TB（压缩前）。客户或行业要求更长时调大两项配置，最长 10 年 | [IAM](p4-iam.md)第 14 节、[部署与运维](p4-operations.md)第 3.4 节 |
| Q13 | 签名有效的 `topo/add` 可以把子设备从旧网关改挂到新网关，并通知旧网关 | 签名证明请求方持有子设备密钥。更换网关是常见的现场操作，要求先在旧网关解除时，旧网关损坏就无法更换 | [网关](p4-gateway.md)第 5.1 节 |
