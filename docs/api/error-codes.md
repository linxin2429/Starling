# 错误码一览

<!-- 本文件由 tools/cmd/errcodes 根据 api/proto 生成，请勿手工修改；修改 proto 后执行 make proto 更新。 -->

本文列出平台全部错误原因（reason），由 `make proto` 从 proto 描述集生成；`make lint-proto` 与 `make check-generated` 会校验 reason 全局唯一、本文与 proto 一致。错误模型、HTTP 映射与新增 reason 的流程见 [错误码规范](../standards/error-codes.md)。

- 错误枚举 19 个，reason 301 个。
- reason 在全平台唯一（ERR-02）；`CANCELED`、`UNKNOWN` 由 `pkg/errorx` 保留，不得在 proto 中定义。
- 「HTTP 状态」为北向 REST 返回的状态码：默认由错误类别决定（`errorx.Code.HTTPStatus`），标注 `http_status` 的 reason 使用固定状态码。

## iot.alarm.v1

### AlarmErrorReason

- 定义：`iot/alarm/v1/errors.proto` 中的 `iot.alarm.v1.AlarmErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：AlarmErrorReason 定义告警域的错误原因。跨租户、不可见和不存在返回相同原因。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `ALARM_NOT_FOUND` | `NOT_FOUND` | 404 | 告警资源未找到。 |
| `ALARM_POLICY_NOT_FOUND` | `NOT_FOUND` | 404 | 策略未找到。 |
| `ALARM_EXPORT_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 导出任务未找到。 |
| `ALARM_POLICY_INVALID` | `INVALID_ARGUMENT` | 400 | 策略不合法，metadata 指出字段名。 |
| `ALARM_OVERRIDE_INVALID` | `INVALID_ARGUMENT` | 400 | 稀疏覆盖不合法。 |
| `ALARM_SCHEDULE_INVALID` | `INVALID_ARGUMENT` | 400 | 排班或时间范围不合法。 |
| `ALARM_CHANGE_RANGE_INVALID` | `OUT_OF_RANGE` | 400 | 告警变化区间已过期或倒置，metadata 提供 earliest\_seq 和 last\_seq。 |
| `ALARM_SIGNAL_CONFLICT` | `ALREADY_EXISTS` | 409 | 同一动作内容不符，或同一序号出现冲突动作。 |
| `ALARM_STATE_INVALID` | `FAILED_PRECONDITION` | 400 | 当前状态禁止此操作。 |
| `ALARM_REVISION_IN_USE` | `FAILED_PRECONDITION` | 400 | 修订仍被引用或正在交接。 |
| `ALARM_ROUTE_DISABLED` | `FAILED_PRECONDITION` | 400 | 引用的路由未启用、版本不符或尚未获批。 |
| `ALARM_HISTORY_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 历史未保留或证据不完整。 |
| `ALARM_EXPORT_LIMIT_EXCEEDED` | `FAILED_PRECONDITION` | 400 | 导出超过行数或活动任务限制。 |
| `ALARM_EXPORT_FILE_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 文件尚不可用、已过期或无法核实摘要。 |

## iot.apigw.v1

### ApigwErrorReason

- 定义：`iot/apigw/v1/errors.proto` 中的 `iot.apigw.v1.ApigwErrorReason`
- 默认类别：`INVALID_ARGUMENT`
- 说明：ApigwErrorReason 是 apigw 域（ErrorInfo.domain = apigw.iot）的错误原因，只用于网关自身作出的判定。生成的 Reason() 去掉 APIGW\_ERROR\_REASON\_ 前缀，例如 APP\_IP\_DENIED。能用已有原因表达的场景不在此重复定义：令牌与签名校验用 iot.authn.v1，路由与请求体用 iot.common.v1，租户停用与目标租户不存在复用 iot.iam.v1 的 TENANT\_DISABLED 与 TENANT\_NOT\_FOUND，限流用 RATE\_LIMITED，同一幂等键仍在处理用 CONFLICT。设计见 docs/design/apigw.md 第 8.4 节。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `APP_IP_DENIED` | `PERMISSION_DENIED` | 403 | 应用（AK/SK）调用的来源 IP 不在应用的 IP 白名单内。只在签名校验通过之后、占用 nonce 之前判定，不持有 SK 的请求得不到该原因，不能借此探测 AccessKey 是否存在。来源 IP 按可信代理规则还原（SEC-67）。metadata：无。 |
| `IDEMPOTENCY_KEY_REUSED` | `INVALID_ARGUMENT` | 400 | 同一 Idempotency-Key 已用于内容不同的请求（请求摘要不一致，API-81、API-82）。客户端应为新请求生成新的键。metadata：无。 |

## iot.authn.v1

### AuthnErrorReason

- 定义：`iot/authn/v1/errors.proto` 中的 `iot.authn.v1.AuthnErrorReason`
- 默认类别：`UNAUTHENTICATED`
- 说明：AuthnErrorReason 是平台认证（用户令牌、内部主体令牌、AK/SK 签名）的错误原因，由 pkg/authn 使用。生成的 Reason() 会去掉 AUTHN\_ERROR\_REASON\_ 前缀，例如 TOKEN\_EXPIRED。认证失败统一为 UNAUTHENTICATED；为防止探测，消息与 metadata 不说明具体是哪一项校验失败。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `TOKEN_INVALID` | `UNAUTHENTICATED` | 401 | 令牌格式、签名、签发方、受众、类型或密钥标识无效。不携带 metadata。 |
| `TOKEN_EXPIRED` | `UNAUTHENTICATED` | 401 | 令牌已过期，客户端应使用 refresh token 换取新的访问令牌。不携带 metadata。 |
| `SIGNATURE_INVALID` | `UNAUTHENTICATED` | 401 | AK/SK 签名缺失、格式非法、版本不支持、AccessKey 不存在或签名不匹配。不携带 metadata。 |
| `SIGNATURE_EXPIRED` | `UNAUTHENTICATED` | 401 | AK/SK 签名的时间戳超出允许的时间窗（默认 ±5 分钟），客户端应校准时钟后重新签名。不携带 metadata。 |
| `NONCE_REPLAYED` | `UNAUTHENTICATED` | 401 | AK/SK 签名的 nonce 在时间窗内已被使用（疑似重放）。不携带 metadata。 |
| `SESSION_REVOKED` | `UNAUTHENTICATED` | 401 | 令牌签名有效，但所属登录会话已被吊销（注销、强制下线、改密、禁用、删除、refresh 重放或会话超额），refresh token 同样失效，客户端应重新登录。只在签名校验通过之后返回。不携带 metadata。 |
| `TOKEN_REFRESH_REQUIRED` | `UNAUTHENTICATED` | 401 | 令牌签名有效，但其中的授权信息已经陈旧（用户授权版本低于下限、权限版本落后，或在网关吊销表恢复窗口内签发），客户端应使用 refresh token 换取新的访问令牌后重试；连续出现时应退避。后端 authz 判定权限版本落后时携带 perm\_version（令牌中的权限版本）；其余场景不携带 metadata。 |

## iot.command.v1

### CommandErrorReason

- 定义：`iot/command/v1/errors.proto` 中的 `iot.command.v1.CommandErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：CommandErrorReason 是 command 域（ErrorInfo.domain = command.iot）的错误原因。生成的 Reason() 去掉 COMMAND\_ERROR\_REASON\_ 前缀，例如 COMMAND\_NOT\_FOUND。同一组 reason 用于北向方法返回的错误、任务和执行明细的 error\_reason，以及指令记录的 error\_reason（Command.error\_reason、iot.event.v1.CommandRecord.error\_reason）。指令创建之后才失败时，错误的 metadata 带 command（commands/{command}），调用方可以据此读取记录。能用公共原因表达的场景不在此重复定义：请求字段不合法 INVALID\_ARGUMENT（metadata field.\*）；数据范围不足PERMISSION\_DENIED（metadata check=data\_scope）；下行限流、广播频率、同步调用与列表查询的并发 RATE\_LIMITED（metadata retry\_after\_ms）；同步调用超时、列表查询超时 TIMEOUT；scheduler、script-runner、接入节点等依赖不可用，以及 device、product 在指令创建之前超时 UNAVAILABLE；指令正在下发、request\_id 对应的请求仍在处理 CONFLICT。本服务返回 UNAVAILABLE、RATE\_LIMITED、COMMAND\_QUEUE\_FULL 时保证本次请求没有下发到设备，以后也不会下发，可以沿用同一 request\_id重试；下发与广播返回 TIMEOUT 时设备可能已执行或仍会执行，先按 metadata 的 command 或 broadcast 查询记录。没有 ErrorInfo 或 domain 为 apigw.iot 的 UNAVAILABLE、TIMEOUT 来自连接中断或网关超时，不适用上述保证，结果未知。设计见 docs/design/command.md 第 9.5 节与 docs/design/p4-jobs.md 第 7.3、7.4 节。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `COMMAND_NOT_FOUND` | `NOT_FOUND` | 404 | 指令不存在、已超过保留期、属于他租户，或目标设备不在调用方的数据范围内。metadata：command。 |
| `COMMAND_DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 | 目标设备不存在、已删除、属于他租户或不在调用方的数据范围内（BOLA 统一返回本原因）。metadata：device。 |
| `COMMAND_PRODUCT_NOT_FOUND` | `NOT_FOUND` | 404 | 广播的 product\_key，或人工干预脚本熔断的产品不存在、已删除或属于他租户，三者不区分。metadata：product\_key 或 product。 |
| `BROADCAST_NOT_FOUND` | `NOT_FOUND` | 404 | 广播记录不存在、已超过保留期或属于他租户。metadata：broadcast。 |
| `COMMAND_NOT_CANCELABLE` | `FAILED_PRECONDITION` | 400 | 指令不在排队状态，不能取消（已取消的指令再次取消返回当前记录，不报错）。metadata：command、state。 |
| `COMMAND_THING_MODEL_NOT_PUBLISHED` | `FAILED_PRECONDITION` | 400 | 产品的物模型尚未发布，不能设置属性、获取属性或调用服务。metadata：product。 |
| `COMMAND_PARAMETER_INVALID` | `INVALID_ARGUMENT` | 400 | 参数不符合已发布的物模型：标识符不存在、类型或取值不合法、属性只读、服务不存在。metadata：identifier、code（设备协议 §4.4 的 6101～6108，如只读属性 6104）。 |
| `COMMAND_TOPIC_NOT_ALLOWED` | `FAILED_PRECONDITION` | 400 | 自定义下行的 path 不匹配该产品任何允许设备订阅（ACCESS\_SUB 或 ACCESS\_ALL）的 Topic 类。metadata：path。 |
| `COMMAND_PAYLOAD_TOO_LARGE` | `INVALID_ARGUMENT` | 400 | 下行报文超过上限。组装时超限不创建指令；透传产品经脚本编码后超限时指令已创建，metadata 另带 command，补发时超限只出现在指令记录中。metadata：limit\_bytes、size\_bytes。 |
| `COMMAND_SCRIPT_FAILED` | `FAILED_PRECONDITION` | 400 | 透传产品的解析脚本无法编码下行报文：没有已发布脚本、执行失败、执行超时、该脚本版本处于熔断状态或内容损坏。重试不会成功，须先修复或重新发布脚本。metadata：code（设备协议 §4.4 的 6800、6801、6802）。 |
| `COMMAND_SCRIPT_VERSION_MISMATCH` | `FAILED_PRECONDITION` | 400 | 人工干预脚本熔断时，请求的脚本版本不是该产品当前已发布的版本：产品已发布新版本，或没有已发布的脚本（current\_version 为 0）。metadata：product、script\_version、current\_version。 |
| `DEVICE_OFFLINE` | `FAILED_PRECONDITION` | 400 | 设备没有会话，同步调用不排队，直接失败。metadata：command、device。 |
| `DEVICE_NOT_SUBSCRIBED` | `FAILED_PRECONDITION` | 400 | 设备在线但没有订阅该下行 Topic，同步调用直接失败。metadata：command、topic。 |
| `COMMAND_REPLY_FAILED` | `FAILED_PRECONDITION` | 400 | 设备的应答码不是 200。只作为同步调用的返回错误，指令记录的 error\_reason 为空，应答内容见 reply\_code、reply\_message 与output。metadata：command、reply\_code、reply\_message。 |
| `COMMAND_DELIVERY_REJECTED` | `FAILED_PRECONDITION` | 400 | 接入节点以永久性原因拒绝投递：Topic 不在设备允许范围、下行无法解析，或已超过下行的过期时间。metadata：command、detail（DeliveryAck.detail 的取值或 expired）。 |
| `COMMAND_QUEUE_FULL` | `RESOURCE_EXHAUSTED` | 429 | 设备的离线队列已满，且产品的覆盖策略为拒绝新指令。metadata：command、limit。 |
| `COMMAND_QUEUE_EVICTED` | `FAILED_PRECONDITION` | 400 | 设备的离线队列已满，本指令作为最旧的一条被淘汰（覆盖策略为丢弃最旧）。只出现在指令记录中。metadata：无。 |
| `COMMAND_DELIVERY_UNKNOWN` | `FAILED_PRECONDITION` | 400 | 投递结果未知，且首次可能写出后 10 分钟内没有收到送达回执或应答。设备可能已执行，也可能没有收到；服务调用在此期间不会重复下发，其他指令已停止重发。有效期先到的指令为 STATE\_EXPIRED，不使用本原因。再次下发前须核实设备状态。只出现在指令记录中。metadata：无。 |
| `COMMAND_SUPERSEDED` | `FAILED_PRECONDITION` | 400 | 属性设置在写出前已被同一设备更晚创建、且含相同属性的设置取代，不再写出。多出现在指令记录中；首次下发等待期间被取代时，SetDeviceProperties 也返回本原因。metadata：command。 |
| `COMMAND_ATTEMPTS_EXHAUSTED` | `FAILED_PRECONDITION` | 400 | 请求路径未能完成首次下发，后台重新投递达到次数上限。只出现在指令记录中。metadata：无。 |
| `COMMAND_RULE_AUTHORIZATION_REVOKED` | `FAILED_PRECONDITION` | 400 | 已确定未写出，规则授权、成员身份、设备资格或原目标风险清单已失效。 |
| `COMMAND_RULE_TARGET_UNSAFE` | `FAILED_PRECONDITION` | 400 | 规则目标缺少对应产品、版本或幂等证据的审核项，禁止下发。 |
| `JOB_NOT_FOUND` | `NOT_FOUND` | 404 | 任务不存在、已过期、属于他租户或调用方不可见。 |
| `JOB_STATE_CONFLICT` | `FAILED_PRECONDITION` | 400 | 任务当前状态不允许该操作。metadata：state。 |
| `JOB_TARGET_INVALID` | `INVALID_ARGUMENT` | 400 | 目标列表为空、分组不存在或 CSV 格式错误。metadata：line 或 field。 |
| `JOB_TARGET_TOO_LARGE` | `INVALID_ARGUMENT` | 400 | 匹配设备数超过任务上限。metadata：limit。 |
| `JOB_REFERENCE_NOT_READY` | `FAILED_PRECONDITION` | 400 | 升级包状态不允许该用途，或配置不是当前生效版本。 |
| `JOB_CONTINUOUS_CONFLICT` | `ALREADY_EXISTS` | 409 | 该产品模块已有持续型升级任务。metadata：job，仅调用方可见时提供。 |
| `JOB_UPLOAD_NOT_READY` | `FAILED_PRECONDITION` | 400 | CSV 上传不存在、未完成、已过期或不是本人上传。 |
| `JOB_DISABLED` | `FAILED_PRECONDITION` | 400 | 批量任务功能未开启。 |
| `JOB_CONFIG_PUSH_CONFLICT` | `ALREADY_EXISTS` | 409 | 该产品已有未结束的配置推送任务。metadata：job，仅调用方可见时提供。 |
| `JOB_CANCELED` | `FAILED_PRECONDITION` | 400 | 仅作执行记录原因。用户已取消任务。 |
| `JOB_ENDED` | `FAILED_PRECONDITION` | 400 | 仅作执行记录原因。已到任务计划结束时间。 |
| `JOB_TARGET_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 仅作执行记录原因。放行时设备已删除或超出当前授权范围。 |
| `DEVICE_DELETED` | `FAILED_PRECONDITION` | 400 | 仅作执行记录原因。设备已被清理流程删除。 |
| `ALREADY_APPLIED` | `FAILED_PRECONDITION` | 400 | 仅作成功记录原因。设备已经是目标版本，无须升级。 |

## iot.common.v1

### CommonErrorReason

- 定义：`iot/common/v1/errors.proto` 中的 `iot.common.v1.CommonErrorReason`
- 默认类别：`INTERNAL`
- 说明：CommonErrorReason 是平台通用错误原因，各服务专属原因在各自的 proto 中定义。生成的 Reason() 会去掉 COMMON\_ERROR\_REASON\_ 前缀，例如 INVALID\_ARGUMENT。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `INVALID_ARGUMENT` | `INVALID_ARGUMENT` | 400 | 请求参数非法。 |
| `UNAUTHENTICATED` | `UNAUTHENTICATED` | 401 | 未认证或凭据无效。 |
| `PERMISSION_DENIED` | `PERMISSION_DENIED` | 403 | 无权限。 |
| `NOT_FOUND` | `NOT_FOUND` | 404 | 资源不存在。 |
| `ALREADY_EXISTS` | `ALREADY_EXISTS` | 409 | 资源已存在。 |
| `CONFLICT` | `ABORTED` | 409 | 并发冲突（如 etag / 版本不匹配）。 |
| `PRECONDITION_FAILED` | `FAILED_PRECONDITION` | 400 | 前置条件不满足。 |
| `RATE_LIMITED` | `RESOURCE_EXHAUSTED` | 429 | 被限流。 |
| `QUOTA_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 配额耗尽。 |
| `UNIMPLEMENTED` | `UNIMPLEMENTED` | 501 | 功能未实现。 |
| `INTERNAL` | `INTERNAL` | 500 | 服务内部错误。 |
| `UNAVAILABLE` | `UNAVAILABLE` | 503 | 服务暂不可用。 |
| `TIMEOUT` | `DEADLINE_EXCEEDED` | 504 | 处理超时。 |
| `TENANT_MISMATCH` | `PERMISSION_DENIED` | 403 | 跨租户访问。 |
| `ROUTE_NOT_FOUND` | `NOT_FOUND` | 404 | HTTP 入口（pkg/httpx 的网关路由）没有与请求路径匹配的接口。metadata：无。 |
| `METHOD_NOT_ALLOWED` | `UNIMPLEMENTED` | 405 | HTTP 入口的请求路径存在，但不接受该请求方法（含 form POST 到只有 GET 的路径）。没有对应的 gRPC 状态码，类别取 UNIMPLEMENTED。metadata：无。 |
| `REQUEST_BODY_TOO_LARGE` | `INVALID_ARGUMENT` | 413 | 请求体超过入口配置的大小上限（SEC-62）。metadata：limit\_bytes（上限字节数）。 |
| `PURGE_NOT_FOUND` | `NOT_FOUND` | 404 | 清理记录不存在或与目标租户不符。metadata：无。 |
| `PURGE_ROUND_MISMATCH` | `ABORTED` | 409 | 回执轮次与编排方的当前轮次不符，参与方应重新核实。metadata：round（当前轮次）。 |

## iot.connector.v1

### ConnectorErrorReason

- 定义：`iot/connector/v1/errors.proto` 中的 `iot.connector.v1.ConnectorErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：ConnectorErrorReason 定义 connector.iot 管理接口的专属错误。权限、参数校验、限流与依赖故障使用公共错误。设备侧的认证与连接失败用 MQTT 原因码表达（设备协议 §2.10、§11.7），不在此登记。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `DEVICE_SESSION_NOT_FOUND` | `NOT_FOUND` | 404 | 设备当前没有会话。设备不存在、属于其他租户、超出数据范围与设备离线不区分，避免枚举设备。metadata：device\_session（请求中的资源名，不表示设备是否存在）。 |

## iot.data.v1

### DataErrorReason

- 定义：`iot/data/v1/errors.proto` 中的 `iot.data.v1.DataErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：DataErrorReason 是 data 域（ErrorInfo.domain = data.iot）的错误原因。生成的 Reason() 去掉 DATA\_ERROR\_REASON\_ 前缀，例如 DATA\_PROPERTY\_NOT\_FOUND。能用公共原因表达的场景不在此重复定义：租户并发查询超限与 device 返回的限流 RATE\_LIMITED；TDengine、NATS 或 device 不可用UNAVAILABLE；查询超时 TIMEOUT；字段格式、窗口参数与分页令牌 INVALID\_ARGUMENT（metadata field.\*）；活动任务数超限 QUOTA\_EXCEEDED；死信接口的调用者不是平台租户用户 PERMISSION\_DENIED。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `DATA_DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 | 设备不存在、已删除、属于他租户或不在调用者的数据范围内，不区分（BOLA）；窗口聚合时还包括设备不属于 parent 产品。metadata：devices（最多前 10 台，逗号分隔）。 |
| `DATA_PROPERTY_NOT_FOUND` | `INVALID_ARGUMENT` | 400 | 请求的属性不在产品已发布物模型的累积要素中，或产品尚未发布物模型。metadata：property\_ids（最多前 10 个，逗号分隔）。 |
| `DATA_AGGREGATION_UNSUPPORTED` | `INVALID_ARGUMENT` | 400 | 属性类型不支持所请求的聚合函数或填充方式，或属性存储在扩展表而不支持聚合。metadata：property\_path、function 或 fill。 |
| `DATA_QUERY_RANGE_EXCEEDED` | `OUT_OF_RANGE` | 400 | 起始时间早于租户档位（报文与连接日志为 15 天）的保留期。metadata：earliest\_time（RFC 3339）。 |
| `DATA_QUERY_POINTS_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 单条序列的窗口数或整个响应的点数超过上限。metadata：limit、requested。 |
| `DATA_RESPONSE_SIZE_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 不分页的响应（最新值、窗口聚合）超过大小上限，不返回截断的结果；调用方应减少设备或属性，聚合还可以加大窗口。metadata：limit\_bytes。 |
| `MESSAGE_TRACE_NOT_FOUND` | `NOT_FOUND` | 404 | 按 mid 找不到记录：不存在、已过期、属于他租户或所属设备不可见，不区分；产品没有开启调试时，成功的属性上报也没有记录。metadata：message\_trace。 |
| `DLQ_MESSAGE_NOT_FOUND` | `NOT_FOUND` | 404 | 死信不存在：序号无效、已过期、已重放或已丢弃；创建批量重放任务时表示来源消费者没有死信。metadata：dlq\_message 或dlq\_consumer。 |
| `DLQ_MESSAGE_NOT_REPLAYABLE` | `FAILED_PRECONDITION` | 400 | 死信不允许重放。metadata：rule：consumer\_unregistered（来源消费者不在重放登记表中）、subject\_mismatch（原 subject 不在该消费者的过滤范围内）、subject\_denied（原 subject 不可重放，如 task.> 与 core 广播）、headers\_invalid（ce-id、ce-type、ce-source、Iot-Dlq-Subject、Iot-Dlq-Consumer 缺失或格式非法，或 Iot-Dlq-Consumer 与来源消费者不符）。 |
| `DLQ_REPLAY_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 批量重放任务不存在。metadata：dlq\_replay\_task。 |
| `DLQ_REPLAY_TASK_FINISHED` | `FAILED_PRECONDITION` | 400 | 任务已成功或已失败，不能取消。metadata：state。 |
| `DATA_EXPORT_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 导出任务不存在或不可见。 |
| `DATA_EXPORT_TASK_FINISHED` | `FAILED_PRECONDITION` | 400 | 导出任务已经结束。 |
| `DATA_EXPORT_FILE_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 导出文件未就绪或已过期。 |
| `DATA_EXPORT_LIMIT_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 导出超过行数、单元格、字节或检查点限制。 |
| `DATA_COVERAGE_INCOMPLETE` | `FAILED_PRECONDITION` | 400 | 该时间段内缺少可信的完整数据。 |
| `DATA_ROSTER_BUDGET_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 查询所需的汇总名册超过预算，请缩短时间范围。 |
| `DATA_INGEST_PENDING` | `UNAVAILABLE` | 503 | 数据尚未处理完毕，请在原读取轮次稍后重试。 |
| `DATA_ROLLUP_POLICY_NOT_FOUND` | `NOT_FOUND` | 404 | 汇总策略不存在或不可见。 |
| `DATA_ROLLUP_POLICY_EXISTS` | `ALREADY_EXISTS` | 409 | 该产品已有汇总策略。 |
| `DATA_MESSAGE_REPLAY_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 重算任务不存在或不可见。 |
| `DATA_MESSAGE_REPLAY_TASK_FINISHED` | `FAILED_PRECONDITION` | 400 | 重算任务已成功或失败，不能取消。 |
| `DATA_MESSAGE_REPLAY_SOURCE_EMPTY` | `FAILED_PRECONDITION` | 400 | 所选范围内没有保存的报文原文，请先开启产品调试。 |
| `DATA_MESSAGE_REPLAY_LIMIT_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 重算候选报文数超过上限。metadata 为 limit 和 count。 |

## iot.device.v1

### DeviceErrorReason

- 定义：`iot/device/v1/errors.proto` 中的 `iot.device.v1.DeviceErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：DeviceErrorReason 是 device 域（ErrorInfo.domain = device.iot）的错误原因。生成的 Reason() 去掉 DEVICE\_ERROR\_REASON\_ 前缀，例如 DEVICE\_NOT\_FOUND。能用公共原因表达的场景不在此重复定义：etag 冲突 CONFLICT；配额 QUOTA\_EXCEEDED（metadata quota：devices\_per\_tenant、device\_groups\_per\_tenant、devices\_per\_static\_group、active\_tasks\_per\_tenant、import\_uploads\_per\_tenant\_per\_day、export\_tasks\_per\_tenant\_per\_day、sub\_devices\_per\_gateway）；批量操作、密钥操作设备数、在线调试注入与按租户的范围查询并发的限流 RATE\_LIMITED（metadata retry\_after\_ms）；字段格式与检索 DSL INVALID\_ARGUMENT（metadata field.\*，DSL 为 field.filter = "<rule> at <pos>"）；查询超过语句超时 TIMEOUT。设计见 docs/design/device.md 第 9.6 节。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 | 设备不存在、已删除、属于他租户或不在调用方的数据范围内（BOLA 统一返回本原因）；认证上下文接口中还包括产品不存在或产品已删除（有墓碑），与设备不存在不区分。metadata：device（按名称查找时为 product\_key、device\_name）。设备协议 §4.5 的专用映射为 404。 |
| `DEVICE_DISABLED` | `FAILED_PRECONDITION` | 400 | 设备已禁用，不允许需要启用状态的操作：DebugDevice 返回；P4 起还有动态注册与 JITP（设计文档附录 A D-N-10、D-N-20）。connector 依据认证上下文的 disabled 直接拒绝认证（设备协议 §2.10），不经本原因。metadata：device。设备协议 §4.5 的专用映射为 6901。 |
| `DEVICE_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 产品内已有同名的未删除设备（deviceName 在产品内唯一，删除后可复用）。metadata：product、device\_name。 |
| `DEVICE_PRODUCT_NOT_FOUND` | `NOT_FOUND` | 404 | 创建设备、批量创建、导入或在线调试注入时，产品不存在、属于他租户或已删除（device 中有产品墓碑）。metadata：product。 |
| `DEVICE_DEPARTMENT_INVALID` | `INVALID_ARGUMENT` | 400 | 部门不存在或不在调用方的数据范围内（两者不区分），或调用方的数据范围为部门类（本部门、本部门及下级、自定义）却未指定部门（全部数据与本人范围的调用方可以不指定部门）。metadata：department。 |
| `DEVICE_NODE_TYPE_UNSUPPORTED` | `FAILED_PRECONDITION` | 400 | 产品的节点类型不支持经设备接口登记设备：边缘（P8 由 edge 登记）与视频（P9 由 video 登记）。创建设备、批量创建、导入时返回。metadata：product、node\_type。 |
| `DEVICE_DEBUG_TOPIC_NOT_ALLOWED` | `FAILED_PRECONDITION` | 400 | 该 Topic 不能用于在线调试注入：不属于允许的物模型上行，Topic 中的 productKey 或 deviceName 不是该设备的，或产品没有为设备授予这个自定义 Topic 的发布权限（DebugDevice）。metadata：topic。 |
| `DEVICE_GROUP_NOT_FOUND` | `NOT_FOUND` | 404 | 设备分组不存在、已删除或属于他租户。metadata：device\_group。 |
| `DEVICE_GROUP_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 租户内已有同名（display\_name）的设备分组。metadata：display\_name。 |
| `DEVICE_GROUP_TYPE_MISMATCH` | `FAILED_PRECONDITION` | 400 | 分组类型不支持该操作：对动态分组增删成员，或给静态分组设置条件。metadata：device\_group、type。 |
| `DEVICE_IMPORT_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 导入任务不存在、属于他租户或对调用方不可见（任务按创建者隔离：数据范围不是全部数据的调用方访问他人创建的任务，设计文档第 6.10 节）。metadata：device\_import\_task。 |
| `DEVICE_EXPORT_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 导出任务不存在、属于他租户或对调用方不可见（按创建者隔离，同上）。metadata：device\_export\_task。 |
| `DEVICE_TASK_FINISHED` | `FAILED_PRECONDITION` | 400 | 任务已成功或已失败，或导入任务已进入收尾且目标终态为成功或失败（仍显示为 STATE\_RUNNING），不能取消（对已取消、或收尾目标为取消的任务再次取消返回当前任务，不报错）。metadata：state（终态或收尾的目标终态）。 |
| `DEVICE_IMPORT_FILE_INVALID` | `INVALID_ARGUMENT` | 400 | 导入文件不合法：上传对象不存在、不是由调用方签发的上传地址上传或超过大小上限，或文件整体不合法（表头缺少 deviceName 或含未知列、编码错误、行数超过上限、单行过长）。创建任务时（对象不存在、超过大小）或任务首步（文件内容）返回，后者记入任务的 error。metadata：rule（upload\_not\_found、too\_large、header、encoding、too\_many\_rows、line\_too\_long）、row（可空）。 |
| `DEVICE_EXPORT_LIMIT_EXCEEDED` | `FAILED_PRECONDITION` | 400 | 导出的设备数超过上限，任务失败（记入任务的 error），应缩小过滤条件后重新导出。metadata：limit。 |
| `DEVICE_TASK_FILE_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 任务的结果文件不可下载。metadata：file（failures、result、devices）、rule：not\_ready（任务尚未结束，稍后再试）、absent（任务已结束但没有该文件：导入没有对应的行或终态路径不生成文件，导出未成功）、expired（已按生命周期过期）。 |
| `DEVICE_RULE_SCOPE_GAP` | `FAILED_PRECONDITION` | 400 | 规则范围增量超过保留水位、版本回退或事务分量不连续。重新建立基线，隔离不能证明的历史输入。 |
| `DEVICE_ORG_TREE_CHANGED` | `FAILED_PRECONDITION` | 400 | 当前组织树与请求预期的版本不同，调用方须重新取得授权快照。 |
| `DEVICE_SECURITY_WINDOW_CLOSED` | `FAILED_PRECONDITION` | 400 | 上报时已经超过分钟桶的封口时间，不再修改最终样本。 |
| `DEVICE_NOT_GATEWAY` | `FAILED_PRECONDITION` | 400 | 指定的设备不属于网关产品。 |
| `DEVICE_NOT_SUB_DEVICE` | `FAILED_PRECONDITION` | 400 | 指定的成员不属于子设备产品。metadata：device。 |
| `DEVICE_ALREADY_ATTACHED` | `FAILED_PRECONDITION` | 400 | 子设备已挂载到其他网关。metadata：device，不泄露原网关的 ID。 |
| `DEVICE_ALREADY_ACTIVATED` | `FAILED_PRECONDITION` | 400 | 设备已有激活时间或当前在线，不能再次动态注册。设备码 6601。 |
| `DEVICE_REGISTRATION_NOT_ALLOWED` | `FAILED_PRECONDITION` | 400 | 注册方式未开启、产品不可用或设备不满足预注册要求。设备码 6600。 |
| `DEVICE_REGISTRATION_SIGNATURE_INVALID` | `UNAUTHENTICATED` | 401 | 签名无效、已过期或随机串重复，不区分具体原因。设备码 6603。 |
| `DEVICE_GROUP_GRANTED` | `PERMISSION_DENIED` | 403 | 分组仍被有效的资源授权引用，只有拥有全部数据范围的调用方可以调整成员。 |
| `DEVICE_GROUP_IN_USE` | `FAILED_PRECONDITION` | 400 | 分组仍被有效的资源授权引用，删除分组前必须先撤销授权。 |
| `DEVICE_SHADOW_VERSION_CONFLICT` | `ABORTED` | 409 | 设备写入的影子版本不符或无法判定写入顺序。metadata：version。设备码 6300。 |
| `DEVICE_SHADOW_INVALID` | `INVALID_ARGUMENT` | 400 | 影子的结构、键名、数值、层数或键数不合法。metadata：rule。设备码 6301。 |
| `DEVICE_SHADOW_TOO_LARGE` | `FAILED_PRECONDITION` | 400 | 合并后的影子超过 16 KiB，或设备上报的 params 超过 64 KiB。设备码 6302。 |
| `DEVICE_SHADOW_WRITE_EXPIRED` | `FAILED_PRECONDITION` | 400 | 规则动作已超过截止时间，未写入期望值。 |
| `DEVICE_PRODUCT_CONFIG_NOT_FOUND` | `NOT_FOUND` | 404 | 配置不存在，或产品没有生效版本。设备码 6700。 |
| `DEVICE_PRODUCT_CONFIG_STATE_INVALID` | `FAILED_PRECONDITION` | 400 | 不能删除生效版本或推送非生效版本。metadata：state。 |
| `DEVICE_FILE_NOT_FOUND` | `NOT_FOUND` | 404 | 文件不存在、不可见或未授权给请求分片的设备。设备码 404。 |
| `DEVICE_FILE_UPLOAD_NOT_FOUND` | `NOT_FOUND` | 404 | 上传会话不存在、已放弃或过期。设备码 6501。 |
| `DEVICE_FILE_TOO_LARGE` | `INVALID_ARGUMENT` | 400 | 单个设备文件超过大小上限。设备码 6500。 |
| `DEVICE_FILE_QUOTA_EXCEEDED` | `FAILED_PRECONDITION` | 400 | 租户或设备的文件用量超限。metadata：quota（file\_storage\_bytes\_per\_tenant、file\_bytes\_per\_device 或 files\_per\_device）、limit。设备码 412。 |
| `DEVICE_FILE_CONTENT_MISMATCH` | `INVALID_ARGUMENT` | 400 | 上传的对象不存在，或大小、摘要与申请时不符。设备码 460。 |
| `DEVICE_FILE_RANGE_INVALID` | `OUT_OF_RANGE` | 400 | 下载请求的偏移或分片大小越界。设备码 6401。 |

## iot.iam.v1

### IamErrorReason

- 定义：`iot/iam/v1/errors.proto` 中的 `iot.iam.v1.IamErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：IamErrorReason 是 iam 域（ErrorInfo.domain = iam.iot）的错误原因。生成的 Reason() 去掉 IAM\_ERROR\_REASON\_ 前缀，例如 USER\_NOT\_FOUND。能用公共原因表达的场景（etag 冲突 CONFLICT、限流 RATE\_LIMITED、字段校验 INVALID\_ARGUMENT）不在此重复定义。认证类原因（LOGIN\_FAILED、REFRESH\_TOKEN\_INVALID）为防探测，不区分具体失败项，也不携带 metadata。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `TENANT_NOT_FOUND` | `NOT_FOUND` | 404 | 租户不存在，或调用方无权访问该租户。metadata：tenant\_id。 |
| `TENANT_CODE_DUPLICATED` | `ALREADY_EXISTS` | 409 | 租户编码已被占用（编码全平台唯一，删除后也不复用）。metadata：code。 |
| `TENANT_DISABLED` | `FAILED_PRECONDITION` | 400 | 租户已停用：拒绝登录、刷新令牌与该租户内的写操作。只在凭据校验通过后返回，避免泄露租户状态。metadata：无。 |
| `PLATFORM_TENANT_PROTECTED` | `FAILED_PRECONDITION` | 400 | 平台租户受保护，不能停用、注销或修改套餐、档位与覆盖项。metadata：无。 |
| `PLAN_NOT_FOUND` | `NOT_FOUND` | 404 | 套餐不存在。metadata：plan。 |
| `FEATURE_NOT_ENABLED` | `FAILED_PRECONDITION` | 400 | 租户未开通该功能（套餐与功能开关决定）。metadata：feature。 |
| `SECURITY_POLICY_INVALID` | `INVALID_ARGUMENT` | 400 | 安全策略超出平台允许的范围（例如口令最小长度低于平台下限）。metadata：field。 |
| `USER_NOT_FOUND` | `NOT_FOUND` | 404 | 用户不存在，或调用方无权访问该用户（BOLA 统一返回本原因）。metadata：user\_id。 |
| `USERNAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 租户内登录名已存在。metadata：username。 |
| `USER_DISABLED` | `FAILED_PRECONDITION` | 400 | 用户已禁用：拒绝登录与刷新令牌；只在凭据校验通过后返回。metadata：无。 |
| `USER_PROTECTED` | `FAILED_PRECONDITION` | 400 | 受保护的用户不允许该操作：禁用 / 删除自己、租户最后一个系统管理员、平台超级管理员。metadata：user\_id。 |
| `LOGIN_FAILED` | `UNAUTHENTICATED` | 401 | 登录失败：租户编码、登录名或口令错误（三者不区分，防止枚举）。不携带 metadata。 |
| `ACCOUNT_LOCKED` | `FAILED_PRECONDITION` | 400 | 账号因连续登录失败被锁定（锁定一律自动到期），只在口令校验之前由锁标记判定、与口令是否正确无关；对不存在的登录名同样可能返回（防枚举）。metadata：retry\_after\_seconds（距自动解锁的秒数）。 |
| `CAPTCHA_REQUIRED` | `FAILED_PRECONDITION` | 400 | 本次登录需要验证码：客户端先调用 GenerateCaptcha，再携带 captcha\_id 与 captcha\_answer 重试。metadata：无。 |
| `CAPTCHA_INVALID` | `INVALID_ARGUMENT` | 400 | 验证码错误、已过期或已被使用（验证码一次性）。metadata：无。 |
| `PASSWORD_POLICY_VIOLATED` | `INVALID_ARGUMENT` | 400 | 新口令不满足租户口令策略。metadata：rule（min\_length、character\_classes、contains\_username、max\_length、weak\_password（命中内嵌弱口令表）、reused（与最近 history\_count 次口令相同）、deployment\_secret（仅 iam bootstrap：生产环境的部署口令检查未通过，如开发前缀、占位符或已登记的开发口令））。 |
| `PASSWORD_EXPIRED` | `FAILED_PRECONDITION` | 400 | 口令已过期或首次登录必须修改：凭据正确，但须先调用 ChangeExpiredPassword。metadata：无。 |
| `PASSWORD_MISMATCH` | `INVALID_ARGUMENT` | 400 | 修改口令时原口令不正确。metadata：无。 |
| `LOGIN_IP_DENIED` | `PERMISSION_DENIED` | 403 | 登录来源 IP 不在租户安全策略的白名单内；只在凭据校验通过后返回。metadata：无。 |
| `REFRESH_TOKEN_INVALID` | `UNAUTHENTICATED` | 401 | refresh token 无效、已过期，或所属会话已被吊销 / 过期（不区分）。不携带 metadata。 |
| `REFRESH_TOKEN_REUSED` | `UNAUTHENTICATED` | 401 | 检测到已轮换的 refresh token 被重复使用，整个会话族已被吊销，必须重新登录。不携带 metadata。 |
| `USER_SESSION_NOT_FOUND` | `NOT_FOUND` | 404 | 会话不存在、已结束，或不属于调用方可管理的用户。metadata：session\_id。 |
| `MFA_REQUIRED` | `UNAUTHENTICATED` | 401 | 刷新时会话未满足现行策略，或过期改密缺少验证码。 |
| `MFA_CODE_INVALID` | `INVALID_ARGUMENT` | 400 | 验证码或恢复码错误或已使用。TOTP 暂停时 metadata 为 methods=recovery\_code。 |
| `MFA_CHALLENGE_INVALID` | `UNAUTHENTICATED` | 401 | 挑战无效、已过期、次数用尽或来源 IP 变化。 |
| `MFA_NOT_ENROLLED` | `FAILED_PRECONDITION` | 400 | 尚未绑定验证器。 |
| `MFA_ALREADY_ENROLLED` | `FAILED_PRECONDITION` | 400 | 已绑定验证器。 |
| `MFA_ENFORCED` | `FAILED_PRECONDITION` | 400 | 当前安全策略要求启用多因素认证。 |
| `REAUTHENTICATION_REQUIRED` | `FAILED_PRECONDITION` | 400 | 没有本地口令且当前会话已超过 10 分钟。 |
| `DEPARTMENT_NOT_FOUND` | `NOT_FOUND` | 404 | 部门不存在，或调用方无权访问该部门。metadata：department\_id。 |
| `DEPARTMENT_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 同一上级部门下显示名重复。metadata：display\_name。 |
| `DEPARTMENT_NOT_EMPTY` | `FAILED_PRECONDITION` | 400 | 部门仍有下级部门或成员，不能删除。metadata：department\_id。 |
| `DEPARTMENT_TREE_INVALID` | `FAILED_PRECONDITION` | 400 | 部门树约束不满足：移动到自身或下级之下、层级超过上限（10 层）、部门总数超过上限（5000）。metadata：limit。 |
| `ROLE_NOT_FOUND` | `NOT_FOUND` | 404 | 角色不存在，或调用方无权访问该角色。metadata：role。 |
| `ROLE_CODE_DUPLICATED` | `ALREADY_EXISTS` | 409 | 租户内角色编码已存在。metadata：code。 |
| `ROLE_IN_USE` | `FAILED_PRECONDITION` | 400 | 角色仍被用户或应用使用，不能删除。metadata：role。 |
| `ROLE_BUILTIN_IMMUTABLE` | `FAILED_PRECONDITION` | 400 | 内置角色的编码、权限与数据范围由平台维护，不能修改或删除。metadata：role。 |
| `PERMISSION_PATTERN_INVALID` | `INVALID_ARGUMENT` | 400 | 权限模式格式非法（须为 {模块}:{资源}:{动作}，段可为 \*）。metadata：permission。 |
| `PERMISSION_NOT_GRANTABLE` | `PERMISSION_DENIED` | 403 | 越权（防止越权提升）：授出的权限超出调用方自身拥有的权限或属于平台专用权限；授出的数据范围宽于调用方；或被操作的用户 / 应用的有效权限、数据范围未被调用方覆盖（目标可管理性）。metadata：check（permission / data\_scope / target），以及对应的 permission、department、user\_id 或 app\_id。 |
| `ROLE_SEPARATION_CONFLICT` | `FAILED_PRECONDITION` | 400 | 角色权限并集跨越两类职责。metadata 包含冲突的两类名称。 |
| `OFFICER_LAST_SECURITY_ADMIN` | `FAILED_PRECONDITION` | 400 | 不能免去最后一名在用的安全管理员。 |
| `OFFICER_IDENTITY_LINKED` | `FAILED_PRECONDITION` | 400 | 已关联外部身份的用户不能担任该职务。 |
| `APP_NOT_FOUND` | `NOT_FOUND` | 404 | 应用不存在，或调用方无权访问该应用。metadata：app\_id。 |
| `APP_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 租户内应用显示名重复。metadata：display\_name。 |
| `APP_DISABLED` | `FAILED_PRECONDITION` | 400 | 应用已禁用，不能创建或轮换访问密钥。metadata：app\_id。 |
| `ACCESS_KEY_NOT_FOUND` | `NOT_FOUND` | 404 | 访问密钥不存在、已禁用或已过期（内部查询统一返回本原因，apigw 再映射为 SIGNATURE\_INVALID）。metadata：无。 |
| `ACCESS_KEY_LIMIT_EXCEEDED` | `FAILED_PRECONDITION` | 400 | 应用的有效访问密钥已达上限（2 个，用于轮换过渡）。metadata：limit。 |
| `IDENTITY_PROVIDER_NOT_FOUND` | `NOT_FOUND` | 404 | 身份源不存在或不可见。 |
| `IDENTITY_PROVIDER_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 身份源名称已存在。 |
| `IDENTITY_PROVIDER_IN_USE` | `FAILED_PRECONDITION` | 400 | 已有关联用户，不允许修改可改变身份归属的参数。 |
| `IDENTITY_PROVIDER_UNAVAILABLE` | `UNAVAILABLE` | 503 | 连接、TLS、协议或超时错误。metadata 只给出 stage，不回显外部响应。 |
| `IDENTITY_NOT_LINKED` | `FAILED_PRECONDITION` | 400 | 尚未关联该外部身份。 |
| `IDENTITY_ALREADY_LINKED` | `ALREADY_EXISTS` | 409 | 外部身份已关联。 |
| `IDENTITY_USERNAME_CONFLICT` | `ALREADY_EXISTS` | 409 | 自动开通的登录名已被使用或格式非法，不能合并账号。 |
| `IDENTITY_STATE_INVALID` | `UNAUTHENTICATED` | 401 | OIDC 状态、浏览器绑定、nonce 或令牌校验失败。 |
| `LAST_CREDENTIAL` | `FAILED_PRECONDITION` | 400 | 不能解除最后一种登录方式。 |
| `RESOURCE_GRANT_NOT_FOUND` | `NOT_FOUND` | 404 | 资源授权不存在或不可见。 |
| `RESOURCE_GRANT_DUPLICATED` | `ALREADY_EXISTS` | 409 | 资源授权已存在。 |
| `IAM_TASK_NOT_FOUND` | `NOT_FOUND` | 404 | 用户导入、审计或登录日志导出任务不存在或不可见。 |
| `IAM_TASK_FINISHED` | `FAILED_PRECONDITION` | 400 | 导入或导出任务已结束。 |
| `IAM_TASK_FILE_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 结果文件未准备好、不存在或已过期。 |
| `USER_IMPORT_FILE_INVALID` | `INVALID_ARGUMENT` | 400 | 用户导入文件不合法。metadata 为 rule。 |
| `LOG_EXPORT_TOO_LARGE` | `FAILED_PRECONDITION` | 400 | 日志导出超过 100 万行。metadata 为 rule。 |
| `TENANT_NOT_DISABLED` | `FAILED_PRECONDITION` | 400 | 申请注销前必须先停用租户。metadata：无。 |
| `TENANT_DELETING` | `FAILED_PRECONDITION` | 400 | 租户处于注销冷静期，不能修改、启用或停用。metadata：无。 |
| `TENANT_NOT_DELETING` | `FAILED_PRECONDITION` | 400 | 租户没有可撤回的注销申请。metadata：无。 |
| `TENANT_PURGE_STARTED` | `FAILED_PRECONDITION` | 400 | 清除已开始或已完成，不能再撤回、修改或变更租户状态。metadata：无。 |
| `TENANT_PURGE_DISABLED` | `FAILED_PRECONDITION` | 400 | 租户注销功能未启用。metadata：无。 |
| `TENANT_PURGE_NOT_FOUND` | `NOT_FOUND` | 404 | 目标租户没有注销记录。metadata：无。 |

## iot.notify.v1

### NotifyErrorReason

- 定义：`iot/notify/v1/errors.proto` 中的 `iot.notify.v1.NotifyErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：NotifyErrorReason 是 notify.iot 的领域错误。异步投递结论通过结果资源表达。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `NOTIFY_RESOURCE_NOT_FOUND` | `NOT_FOUND` | 404 | 资源不存在或当前主体不可见。 |
| `NOTIFY_RESULT_NOT_FOUND` | `NOT_FOUND` | 404 | 原来源和动作未找到可核实的结果。 |
| `NOTIFY_TEMPLATE_INVALID` | `INVALID_ARGUMENT` | 400 | 模板或变量不符合声明。 |
| `NOTIFY_SELECTOR_INVALID` | `INVALID_ARGUMENT` | 400 | 接收人选择不符合渠道或范围约束。 |
| `NOTIFY_NAME_DUPLICATED` | `ALREADY_EXISTS` | 409 | 同租户内已存在同名资源。 |
| `NOTIFY_APPROVAL_REQUIRED` | `FAILED_PRECONDITION` | 400 | 未获得对应内容的有效批准。 |
| `NOTIFY_VERSION_DISABLED` | `FAILED_PRECONDITION` | 400 | 依赖的确切版本不可用。 |
| `NOTIFY_RECEIPT_UNSUPPORTED` | `FAILED_PRECONDITION` | 400 | 指定渠道不支持要求的确认方式。 |
| `NOTIFY_RETRY_FORBIDDEN` | `FAILED_PRECONDITION` | 400 | 没有可安全补偿的失败目标。 |
| `NOTIFY_TARGET_UNVERIFIED` | `FAILED_PRECONDITION` | 400 | 地址所有权或同意尚未核实。 |
| `NOTIFY_EGRESS_DENIED` | `PERMISSION_DENIED` | 403 | 不符合允许的出站身份、端点或一次性许可约束。 |

## iot.ota.v1

### OtaErrorReason

- 定义：`iot/ota/v1/errors.proto` 中的 `iot.ota.v1.OtaErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：OtaErrorReason 为 ota.iot 的错误原因。字段格式错误使用公共 INVALID\_ARGUMENT，乐观锁冲突使用 CONFLICT，存储字节配额不足使用 QUOTA\_EXCEEDED，限额不可用使用 UNAVAILABLE。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `OTA_PACKAGE_NOT_FOUND` | `NOT_FOUND` | 404 | 升级包不存在、已删除或不属于当前租户。 |
| `OTA_PRODUCT_NOT_FOUND` | `NOT_FOUND` | 404 | 产品不存在、已删除或不属于当前租户。 |
| `OTA_DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 | 设备不存在、已删除、跨租户或不在当前主体的数据范围内。 |
| `OTA_PACKAGE_DUPLICATED` | `ALREADY_EXISTS` | 409 | 同一产品、模块、目标版本和差分源版本已存在未删除且未核对失败的升级包。 |
| `OTA_PACKAGE_STATE_INVALID` | `FAILED_PRECONDITION` | 400 | 升级包当前状态不允许执行此操作。metadata.state 为当前状态。 |
| `OTA_PACKAGE_UPLOAD_INVALID` | `FAILED_PRECONDITION` | 400 | 上传对象缺失或内容与声明不符。metadata.rule 为 not\_found、size\_mismatch 或 digest\_mismatch。 |
| `OTA_PACKAGE_IN_USE` | `FAILED_PRECONDITION` | 400 | 未结束的任务仍在引用该包。metadata.job 为引用任务的资源名。 |
| `OTA_PACKAGE_LIMIT_EXCEEDED` | `RESOURCE_EXHAUSTED` | 429 | 当前租户已达到 1000 个升级包的数量上限。 |
| `OTA_SIGNING_KEY_UNAVAILABLE` | `FAILED_PRECONDITION` | 400 | 创建时指定的签名密钥没有私钥，或升级包的签名密钥已移除。 |
| `OTA_DOWNLOAD_PROTOCOL_UNSUPPORTED` | `FAILED_PRECONDITION` | 400 | 升级包超过 16 MiB，不能通过 MQTT 分片下载。 |
| `OTA_JOB_ENDED` | `FAILED_PRECONDITION` | 400 | 任务已结束，不能再次准备升级。 |

## iot.pki.v1

### PkiErrorReason

- 定义：`iot/pki/v1/errors.proto` 中的 `iot.pki.v1.PkiErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：PkiErrorReason 定义 pki.iot 的专属错误。权限、并发、限流与依赖故障使用公共错误。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `PKI_CERTIFICATE_NOT_FOUND` | `NOT_FOUND` | 404 | 证书不可见或指纹没有有效绑定，不区分其他租户和不存在。 |
| `PKI_DEVICE_NOT_FOUND` | `NOT_FOUND` | 404 | 签发设备不存在、已删除、属于其他租户或超出签发者数据范围。 |
| `PKI_DEVICE_DISABLED` | `FAILED_PRECONDITION` | 400 | 设备已禁用，不能签发新证书。 |
| `PKI_CSR_INVALID` | `INVALID_ARGUMENT` | 400 | CSR 的格式、签名、算法、公钥或 CN 不合规，不回显请求体。 |
| `PKI_VALIDITY_INVALID` | `INVALID_ARGUMENT` | 400 | 有效期超出签发策略或 CA 的剩余有效期。 |
| `PKI_ISSUER_NOT_FOUND` | `NOT_FOUND` | 404 | 中间 CA 不存在或不再提供吊销列表。 |
| `PKI_TENANT_CA_NOT_FOUND` | `NOT_FOUND` | 404 | 租户 CA 不存在、已删除或对当前主体不可见。 |
| `PKI_TENANT_CA_STATE_INVALID` | `FAILED_PRECONDITION` | 400 | 租户 CA 当前状态不允许此操作。 |
| `PKI_TENANT_CA_INVALID` | `INVALID_ARGUMENT` | 400 | CA 证书不满足格式、用途、算法或有效期要求，metadata.rule 给出规则名。 |
| `PKI_TENANT_CA_DUPLICATED` | `ALREADY_EXISTS` | 409 | 本租户已登记相同 CA 证书。 |
| `PKI_VERIFICATION_FAILED` | `FAILED_PRECONDITION` | 400 | 验证证书的主体名、签名或有效期不符合要求。 |
| `PKI_VERIFICATION_EXPIRED` | `FAILED_PRECONDITION` | 400 | 验证码已过期，须删除未验证的 CA 后重新登记。 |
| `PKI_CRL_INVALID` | `INVALID_ARGUMENT` | 400 | 吊销列表的格式、签名、编号或时间不符合要求，metadata.rule 给出规则名。 |
| `PKI_PRODUCT_NOT_ALLOWED` | `FAILED_PRECONDITION` | 400 | 产品不属于当前租户，或不满足 CA 的产品范围要求。 |
| `PKI_CERTIFICATE_REVOKED` | `FAILED_PRECONDITION` | 400 | 内部校验发现指纹或序列号已吊销，不得再次绑定。 |
| `PKI_CERTIFICATE_BOUND` | `FAILED_PRECONDITION` | 400 | 内部绑定发现指纹或同一签发者下的序列号冲突，不得改绑。 |

## iot.processor.v1

### ProcessorErrorReason

- 定义：`iot/processor/v1/errors.proto` 中的 `iot.processor.v1.ProcessorErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：ProcessorErrorReason 是 processor 域（ErrorInfo.domain = processor.iot）管理接口的错误原因，生成的 Reason() 去掉PROCESSOR\_ERROR\_REASON\_ 前缀。权限、参数校验、人工干预条目数超限（QUOTA\_EXCEEDED，metadata quota：script\_circuit\_overrides）、依赖故障或请求剩余时间不足（UNAVAILABLE，未执行）与结果未知（TIMEOUT）使用公共原因。设备侧的处理结果用设备协议的结果码表达（设备协议 §4.4），不在此登记。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `PROCESSOR_PRODUCT_NOT_FOUND` | `NOT_FOUND` | 404 | 产品不存在，或不属于当前租户（两者不区分）。metadata：product。 |
| `PROCESSOR_SCRIPT_VERSION_MISMATCH` | `FAILED_PRECONDITION` | 400 | 请求的脚本版本不是该产品当前已发布的版本：产品已发布新版本，或没有已发布的脚本（current\_version 为 0）。重新读取后再操作。metadata：product、script\_version、current\_version。 |

## iot.product.v1

### ProductErrorReason

- 定义：`iot/product/v1/errors.proto` 中的 `iot.product.v1.ProductErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：ProductErrorReason 是 product 域（ErrorInfo.domain = product.iot）的错误原因。生成的 Reason() 去掉 PRODUCT\_ERROR\_REASON\_ 前缀，例如 PRODUCT\_NOT\_FOUND。能用公共原因表达的场景（etag 冲突 CONFLICT、字段格式 INVALID\_ARGUMENT、配额 QUOTA\_EXCEEDED、平台级接口被非平台租户调用PERMISSION\_DENIED）不在此重复定义。物模型发布的规则编码见设计文档第 5.4 节，解析脚本的规则编码见第 5.7 节。内部接口因单个产品的数据损坏返回公共原因 INTERNAL 时，metadata 带 cause=data\_corrupted 与 product\_id（设计文档第 9.5 节）。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `CATEGORY_NOT_FOUND` | `NOT_FOUND` | 404 | 品类不存在或已删除。metadata：category\_id。 |
| `CATEGORY_CODE_DUPLICATED` | `ALREADY_EXISTS` | 409 | 品类编码已被占用（全平台唯一，删除后也不复用）。metadata：code。 |
| `CATEGORY_HAS_CHILDREN` | `FAILED_PRECONDITION` | 400 | 品类有子品类，不能删除。metadata：category\_id。 |
| `PRODUCT_NOT_FOUND` | `NOT_FOUND` | 404 | 产品不存在，或调用方无权访问该产品（BOLA 统一返回本原因）。metadata：product\_id（按 productKey 查找时为 product\_key）。 |
| `PRODUCT_PUBLISHED_IMMUTABLE` | `FAILED_PRECONDITION` | 400 | 产品已发布，不允许该操作（删除、修改接入配置、修改或删除 Topic 类）；先撤销发布。metadata：product\_id、field。 |
| `PRODUCT_NOT_PUBLISHABLE` | `FAILED_PRECONDITION` | 400 | 产品不能发布：尚未发布任何物模型版本（rule=thing\_model\_not\_published），或数据格式为 DATA\_FORMAT\_RAW 而没有已发布的解析脚本（rule=script\_not\_published）。metadata：product\_id、rule。 |
| `PRODUCT_HAS_DEVICES` | `FAILED_PRECONDITION` | 400 | 产品下仍有设备，不能删除。metadata：product\_id。 |
| `PRODUCT_CONFIG_INVALID` | `INVALID_ARGUMENT` | 400 | 产品配置的跨字段规则不满足（如子设备只能使用一机一密、JITP 要求启用 X.509）。metadata：field、rule。 |
| `PRODUCT_DYNAMIC_REGISTRATION_DISABLED` | `FAILED_PRECONDITION` | 400 | 产品未开启动态注册（只在签名校验通过后返回）。metadata：product\_id。 |
| `PRODUCT_TSL_INVALID` | `INVALID_ARGUMENT` | 400 | 物模型结构不合法（标识符与作用域、struct 字段的保留名、类型与约束、数量上限、取值的最坏编码长度超出存储或报文上限、文档无法解析或超过大小上限、展开后的列名超长或冲突、新增的服务标识符以 \_reply 结尾）。metadata：rule、path。 |
| `PRODUCT_TSL_INCOMPATIBLE` | `FAILED_PRECONDITION` | 400 | 物模型与已发布版本不兼容（改变已发布标识符的类型、改变存储位置等，规则见设计文档第 5.4 节）。metadata：rule、path、base\_version。 |
| `PRODUCT_TSL_BUDGET_EXCEEDED` | `FAILED_PRECONDITION` | 400 | 发布后的累积预算超限，metadata 按 rule 给出当前值与上限：- rule=budget\_exceeded 时，row\_bytes 和 budget\_bytes 为 prop\_{pid} 的累积行长与上限（须小于 40960 字节）。columns 和 max\_columns 为超限表的累积列数与上限（含固定列和标签，最多 4096 列）。仅数值镜像超限时 columns 取 rprop\_{pid} 的总列数，其他情况取 prop\_{pid} 的总列数。- 累积 prop\_ext 属性超过 1000 个：rule=ext\_limit\_exceeded，metadata ext\_properties、max\_ext\_properties；- 发布台账序列化后超过 2 MiB：rule=ledger\_size\_exceeded，metadata ledger\_bytes、max\_ledger\_bytes。 |
| `PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED` | `FAILED_PRECONDITION` | 400 | 存在收紧项（删除已发布的要素、缩小取值范围、删除枚举项、缩短文本或数组上限、属性改为只读等）而发布请求未确认。metadata：count。 |
| `PRODUCT_TSL_UNCHANGED` | `FAILED_PRECONDITION` | 400 | 草稿与最新已发布版本内容相同，不生成新版本。metadata：version。 |
| `PRODUCT_TSL_NOT_PUBLISHED` | `FAILED_PRECONDITION` | 400 | 产品尚未发布物模型。metadata：product\_id。 |
| `PRODUCT_TSL_VERSION_NOT_FOUND` | `NOT_FOUND` | 404 | 物模型版本不存在或不属于该产品。metadata：product\_id、version。 |
| `TOPIC_CLASS_NOT_FOUND` | `NOT_FOUND` | 404 | Topic 类不存在或不属于该产品。metadata：topic\_class\_id。 |
| `TOPIC_CLASS_PATH_DUPLICATED` | `ALREADY_EXISTS` | 409 | 产品内已有相同 path 的 Topic 类。metadata：path。 |
| `TOPIC_CLASS_INVALID` | `INVALID_ARGUMENT` | 400 | Topic 类不合法：通配符用于非订阅类、# 不在末级、实例化后超过 256 字节、只有订阅权限却启用解析脚本（rule=script\_requires\_publish）等。metadata：rule。 |
| `PRODUCT_SCRIPT_NOT_FOUND` | `NOT_FOUND` | 404 | 解析脚本版本不存在、未发布，或产品没有已发布脚本。metadata：product\_id、version（按资源名查找时为版本资源 ID）。ResolveProductScript 与 product 北向脚本接口使用；产品不存在或已删除时返回 PRODUCT\_NOT\_FOUND。 |
| `PRODUCT_SCRIPT_INVALID` | `FAILED_PRECONDITION` | 400 | 脚本草稿不能运行或发布。metadata：product\_id、rule，并按 rule 附带：- empty\_source：草稿为空；- load\_failed：源码不能编译，顶层代码抛出异常或超时，或没有定义任何入口函数，另带 detail（script-runner 给出的说明与位置，不含源码）；- function\_required：缺少产品当前配置必需的入口函数，另带 function（缺少的函数名）与 required\_by（data\_format 或 topic\_class）。 |
| `PRODUCT_SCRIPT_UNCHANGED` | `FAILED_PRECONDITION` | 400 | 脚本草稿与最新已发布版本内容相同，不生成新版本。metadata：version。 |
| `PRODUCT_SCRIPT_REQUIRED` | `FAILED_PRECONDITION` | 400 | Topic 类启用解析脚本的前提不满足：产品没有已发布的解析脚本，或最新版本没有实现 transformPayload。metadata：product\_id、function。 |

## iot.push.v1

### PushErrorReason

- 定义：`iot/push/v1/errors.proto` 中的 `iot.push.v1.PushErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：PushErrorReason 是 push 域（ErrorInfo.domain = push.iot）的错误原因，在 WebSocket / SSE 的 StreamError 帧或建立连接时的HTTP 错误体中返回。生成的 Reason() 去掉 PUSH\_ERROR\_REASON\_ 前缀，例如 PUSH\_SESSION\_MISMATCH。能用已有原因表达的场景不在此重复定义：令牌校验 iot.authn.v1 的 TOKEN\_INVALID、TOKEN\_EXPIRED、TOKEN\_REFRESH\_REQUIRED；登录会话已吊销 iot.authn.v1 的 SESSION\_REVOKED，租户已停用 iot.iam.v1 的 TENANT\_DISABLED，两者都关闭连接，客户端回到登录页；未在时限内认证 UNAUTHENTICATED；帧格式与字段 INVALID\_ARGUMENT（metadata field.\*）；携带 X-Tenant-Id 请求头 TENANT\_MISMATCH；连接数、订阅数与未读取的应答超过上限 QUOTA\_EXCEEDED（metadata quota：push\_connections\_per\_tenant、push\_connections\_per\_user、push\_devices\_per\_connection、push\_subscriptions\_per\_connection、push\_device\_subscriptions\_per\_tenant、push\_unread\_responses，以及 limit）；请求过快 RATE\_LIMITED（metadata retry\_after\_ms）；请求被同一连接上的其他请求取代，或前一个 authenticate 尚未应答CONFLICT；依赖不可用（含认证处理超时）、副本容量已满或正在退出 UNAVAILABLE（metadata retry\_after\_ms）。设计见 docs/design/push.md 第 9.5 节。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `PUSH_SESSION_MISMATCH` | `FAILED_PRECONDITION` | 400 | 连接内提交的新访问令牌有效，但用户、租户或登录会话与建立连接时的令牌不同。连接随即关闭，客户端用新令牌建立新连接。metadata：claim（不一致的声明名：sub、tid 或 sid）。 |
| `PUSH_CONSUMER_TOO_SLOW` | `RESOURCE_EXHAUSTED` | 429 | 客户端接收过慢：从第一次丢弃推送起，发送队列在规定时间内一直没有排空。连接随即关闭，客户端应减少订阅或改善网络后退避重连，并在重连后重新读取最新值。写出仍然受阻时本错误无法送达，客户端只看到连接中断。metadata：retry\_after\_ms。 |

## iot.rule.v1

### RuleErrorReason

- 定义：`iot/rule/v1/errors.proto` 中的 `iot.rule.v1.RuleErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：RuleErrorReason 是规则、执行与托管订阅的稳定错误原因，域为 rule.iot。未知交付、等待和证据不完整属于业务状态，通过资源修订返回。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `RULE_DEFINITION_INVALID` | `INVALID_ARGUMENT` | 400 | 定义不合法，metadata 标明可见的节点和字段路径。 |
| `RULE_CYCLE` | `INVALID_ARGUMENT` | 400 | 图内或版本间存在依赖环。 |
| `RULE_BUDGET_EXCEEDED` | `INVALID_ARGUMENT` | 400 | 编译、模拟或展开超出硬上限。 |
| `RULE_NOT_FOUND` | `NOT_FOUND` | 404 | 规则、关联资源不存在或不可见。 |
| `RULE_EXECUTION_NOT_FOUND` | `NOT_FOUND` | 404 | 执行不存在或不可见。 |
| `RULE_ACTION_NOT_FOUND` | `NOT_FOUND` | 404 | 动作不存在或不可见。 |
| `RULE_REFERENCE_IN_USE` | `FAILED_PRECONDITION` | 400 | 已启用或仍被其他发布引用。 |
| `RULE_MANAGED` | `FAILED_PRECONDITION` | 400 | 告警策略托管的规则只允许经策略入口维护。 |
| `RULE_SCOPE_INCOMPLETE` | `FAILED_PRECONDITION` | 400 | 成员段、物模型、授权范围或目录未覆盖本次判定。 |
| `RULE_RETRY_UNSAFE` | `FAILED_PRECONDITION` | 400 | 目标可能已经执行，拒绝未核实的再次派发。 |
| `RULE_SUBSCRIPTION_RANGE_INVALID` | `INVALID_ARGUMENT` | 400 | 消费范围或游标不合法。 |
| `RULE_SUBSCRIPTION_QUOTA` | `RESOURCE_EXHAUSTED` | 429 | 订阅或租约预算已耗尽。 |
| `RULE_GROUP_PAUSED` | `FAILED_PRECONDITION` | 400 | 消费组暂停或当前授权不可用。 |
| `RULE_DISPATCH_UNAVAILABLE` | `UNAVAILABLE` | 503 | 对应分发通道不可用，须保留待接管记录。 |
| `RULE_RUNTIME_UNAVAILABLE` | `UNAVAILABLE` | 503 | 当前求值副本不支持已发布或准备中的版本，保留原待办供兼容副本重试。 |

### SinkErrorReason

- 定义：`iot/rule/v1/sink_errors.proto` 中的 `iot.rule.v1.SinkErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：SinkErrorReason 定义转发控制面特有的错误。协议确认与结果未知用投递状态表达。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `RULE_SINK_ENDPOINT_INVALID` | `INVALID_ARGUMENT` | 400 | 地址、资源、授权组合或映射不符合受控端点要求。 |
| `RULE_SINK_TEST_REQUIRED` | `FAILED_PRECONDITION` | 400 | 需要对同一修订、凭据与策略完成新的连接测试。 |
| `RULE_SINK_QUOTA` | `RESOURCE_EXHAUSTED` | 429 | 目标、测试或未结投递超过限额。 |
| `RULE_SINK_STATE_INVALID` | `FAILED_PRECONDITION` | 400 | 按当前修订、租约或验证证据不允许执行该操作。 |
| `RULE_SINK_UNVERIFIED` | `FAILED_PRECONDITION` | 400 | 适配器或授权的外部资源未完成验收，禁止发布、试连和实际写出。 |

## iot.scheduler.v1

### SchedulerErrorReason

- 定义：`iot/scheduler/v1/errors.proto` 中的 `iot.scheduler.v1.SchedulerErrorReason`
- 默认类别：`RESOURCE_EXHAUSTED`
- 说明：SchedulerErrorReason 定义 scheduler.iot 的专属错误（ErrorInfo.domain = scheduler.iot），生成的 Reason() 去掉前缀SCHEDULER\_ERROR\_REASON\_。P2 没有专属错误：参数非法、权限与依赖故障使用公共错误（整批请求非法 INVALID\_ARGUMENT，metadata field.timers[i].…；存储不可用 UNAVAILABLE）；配额按条目判定，超限的条目以 ScheduleResult 的结果OUTCOME\_QUOTA\_EXCEEDED 返回，不作为整批错误。设计见 docs/design/data-plane.md 第 8.2 节与 ADR-0040。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `CRON_REVISION_CONFLICT` | `ABORTED` | 409 | 同一周期修订内容冲突，或更高修订的启用时刻未严格前进。metadata 包含 current\_revision，核实后用新修订更正。 |

## iot.script.v1

### ScriptErrorReason

- 定义：`iot/script/v1/errors.proto` 中的 `iot.script.v1.ScriptErrorReason`
- 默认类别：`FAILED_PRECONDITION`
- 说明：ScriptErrorReason 是 script 域（ErrorInfo.domain = script.iot）的专属错误，只用于整批失败。生成的 Reason() 去掉 SCRIPT\_ERROR\_REASON\_ 前缀，例如 SCRIPT\_NOT\_FOUND。逐条执行失败（异常、超时、输出不合法或过大）不用错误，而在 ScriptOutput.status 中用 ScriptOutput.Status 表达。能用公共原因表达的场景不在此重复定义：请求字段不合法 INVALID\_ARGUMENT（metadata field.\*）；回源 product 失败等依赖故障UNAVAILABLE（metadata retry\_after\_ms，调用方只调用一次，作为平台侧故障处理，不经 pkg/grpcx 重试）。源码摘要或版本不符INTERNAL（metadata cause=source\_mismatch，重试不会成功，调用方不转存、不计入按池熔断）。调用方（pkg/scriptclient）按reason 而不是 gRPC code 区分，并按设备协议 §4.5 把本枚举映射为设备码：SCRIPT\_NOT\_FOUND 为 6800，SCRIPT\_COMPILE\_FAILED、SCRIPT\_CIRCUIT\_OPEN 与不再延后的 SCRIPT\_TENANT\_BUSY 为 6801。设计见 docs/design/data-plane.md 第 8.3 节。

| reason | 类别 | HTTP 状态 | 说明 |
|---|---|---|---|
| `SCRIPT_NOT_FOUND` | `NOT_FOUND` | 404 | 请求的脚本版本不存在、未发布，或产品不存在、已删除（回源 product 得到 PRODUCT\_NOT\_FOUND 或 PRODUCT\_SCRIPT\_NOT\_FOUND）。metadata：product\_id、version。设备协议 §4.5 的专用映射为 6800。 |
| `SCRIPT_COMPILE_FAILED` | `FAILED_PRECONDITION` | 400 | 已发布的脚本版本无法编译（语法错误、超过源码大小上限、缺少被调用的入口函数，或编译超时、超出内存上限）。错误信息不含脚本源码。metadata：version。设备协议 §4.5 的专用映射为 6801。 |
| `SCRIPT_CIRCUIT_OPEN` | `FAILED_PRECONDITION` | 400 | 「租户 × 产品 × 脚本版本」的熔断处于打开状态，或在本批执行中打开且本批没有成功的条目，整批没有结果。调用方不重投，按逐条6801 快速失败以隔离该租户的该产品（ADR-0012 约定 4），同一租户其他产品的脚本不受影响。熔断打开是预期的隔离状态，使用FAILED\_PRECONDITION，不重试，也不按服务端故障记录日志与 SLO。metadata：product\_id、version、retry\_after\_ms（距熔断半开探测的毫秒数，只作提示）。设备协议 §4.5 的专用映射为 6801。 |
| `SCRIPT_TENANT_BUSY` | `RESOURCE_EXHAUSTED` | 429 | 租户在本副本的准入额度（批数、请求字节）已满，或本租户自己的批占用执行名额、等待到期，整批不执行。调用方按租户过载延后处理，不计入熔断：processor 转存 SCRIPT\_RETRY 或退避重试，超出转存上限或投递次数用完时才按 6801 应答；command 重新投递；RunDraftScript 原样返回 product。metadata：retry\_after\_ms（只作提示）。设备协议 §4.5 的专用映射为 6801。 |
