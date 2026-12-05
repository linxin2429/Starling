# 0038 P1 apigw P-B：pkg 补强（apigw 前置）

| 项目 | 内容 |
|---|---|
| 编号 | 0038 |
| 日期 | 2026-12-05 |
| 阶段 | P1 |
| 状态 | 已完成 |
| 关联 | [apigw 设计文档](design/apigw.md) §8.3、§8.4、§8.8、§5.6、§5.7、§11、§14、§18（P-B）；[ADR-0031](adr/0031-apigw-state-loss-detection-and-recovery.md) 约定 2、3、4；[0037](0037-apigw-design-and-contracts.md) §2.2 |

## 一、计划

### 1.1 背景与目标

apigw 设计（0037）把 apigw 依赖的 pkg 能力补强拆成独立的前置任务 P-B：网关的请求方法不可改写、出站响应 metadata 不回传、错误体保留后端 domain 并按 `http_status` 输出固定状态码、`Retry-After`、413、本地超时与取消的 reason、用户令牌寿命校验、两个新的认证 reason、远程 JWKS 的北向发布与指标、AK/SK 签名后钩子、durable 确保的缺口回调与 DLQ 回调、不采样的访问日志器等。本任务完成这些 pkg 改动，使 apigw T1～T6 只需装配，不再修改 pkg。

### 1.2 范围

- 做（文件归属以设计第 18 节 P-B 行为准）：
  - **httpx**：`GatewayOptions` 禁用 method override 与 path length fallback、拒绝全部出站 header / trailer metadata、路由错误改用 `errorx.ReasonRouteNotFound` / `ReasonMethodNotAllowed`、`forwardedHeaders` 删除 `x-tenant-id` 与 `idempotency-key`、导出 `GatewayRoute(ctx)`；`ErrorWriter` 输出 `Retry-After`、使用错误自带的来源 domain、带来源 domain 的错误不再本地化、按 `CommonErrorReason` 的 `(iot.common.v1.http_status)` 选项输出固定状态码、把 `error_reason` 写入访问日志；`BodyLimit` 记录超限、`BodyTooLarge(ctx)`；`CORSConfig.ExposedHeaders`；`AccessLog` 支持 `AddLogAttrs(ctx, …)`、4xx 为 INFO（401 / 403 为 WARN）；`Metrics` 增加 `WithDurationBuckets`，`method` 标签归一。
  - **errorx**：`(*Error).WithDomain` / `Domain()`；`ReasonRouteNotFound`、`ReasonMethodNotAllowed`、`ReasonRequestBodyTooLarge`。
  - **grpcx**：`FromError` 保留 `ErrorInfo.domain`；没有 ErrorInfo 的 `DeadlineExceeded` / `Canceled` 映射为 `TIMEOUT` / `CANCELED`；`ToStatus` 透传已有 domain。
  - **authn**：`AuthnErrorReason` 新增 `SESSION_REVOKED`、`TOKEN_REFRESH_REQUIRED`（proto、哨兵、英文模板、`make proto`）；`UserTokenVerifier.Verify` 校验令牌寿命；`(*RemoteJWKS).JWKS(ctx)`、`RemoteJWKSHandler`、`WithRemoteJWKSMetrics(reg)`；`AKSKVerifier` 选项 `WithPostSignatureCheck`。
  - **authz**：`ErrStalePermission` 改用 `TOKEN_REFRESH_REQUIRED`。
  - **mq**：durable 确保在 `Run` 内退避重试（1s 起、上限 30s，`iot_mq_consumer_ensure_errors_total{consumer}`），`ConsumerSpec.OnGap` 与 `ConsumerSpec.OnDeadLetter`。
  - **app**：`(*App).AccessLogger()`。
  - **iamclient**：修正包注释中的装配示例。
  - **文档**：`docs/api/error-codes.md`（生成）、`docs/standards/README.md` 第 5 节删除两行已关闭差距、`docs/standards/logging.md` LOG-71 末句改为描述现状。
- 不做：
  - 不创建 `services/apigw`（T1 起）；不修改 iam 的运行代码（只在 `ErrStalePermission` 的 reason 变化影响测试时调整测试）。
  - 不改 `protoc-gen-go-errors`（0037 已决定 `http_status` 由 httpx 直接读枚举描述符）。

### 1.3 方案要点

1. **固定状态表**：httpx 在包初始化时遍历 `commonv1.CommonErrorReason` 的枚举描述符，读取每个值的 `(iot.common.v1.http_status)` 扩展，构建只读的 `reason → 状态码` 表；reason 取生成的 `Reason()`，不写死字符串与状态码。`WriteStatus` 在 `status == 0` 时，若 reason 命中表且错误没有来源 domain（本入口产生，或 domain 等于 `ErrorWriter.Domain`）则使用表中状态，否则 `e.Code().HTTPStatus()`。
2. **来源 domain**：`errorx.Error` 增加 `domain` 字段（不参与 `Is` 判定）；`grpcx.FromError` 从 ErrorInfo 写入，`ToStatus` 有来源 domain 时优先使用；`ErrorWriter` 的 `ErrorInfo.domain` 取来源 domain，没有时取 `ErrorWriter.Domain`；带来源 domain 的错误使用后端已本地化的消息。内部错误仍统一替换为本地「服务内部错误」并本地化。
3. **Retry-After**：`RESOURCE_EXHAUSTED`、`UNAVAILABLE` 且 metadata 带 `retry_after_ms`（向上取整到秒）或 `retry_after_seconds` 时输出，至少 1 秒。
4. **请求体超限**：`BodyLimit` 用 `http.MaxBytesReader` 包装后再包一层记录 `*http.MaxBytesError`，状态放在请求 ctx 的容器中；`BodyTooLarge(ctx)` 返回上限与是否超限。`ErrorWriter` 写错误时若本请求已超限，统一改写为 `REQUEST_BODY_TOO_LARGE`（metadata `limit_bytes`，413），因此无论超限是被 grpc-gateway 解码还是 AK/SK 读体发现，都输出 413。
5. **访问日志**：`AccessLog` 在 ctx 中放置字段容器，内层经 `AddLogAttrs` 追加（并发安全），`ErrorWriter` 追加 `error_reason`。级别：5xx ERROR，401 / 403 WARN，其余 4xx INFO，成功按 `successLevel`。
6. **mq 确保流程**：

```mermaid
stateDiagram-v2
  [*] --> 确保
  确保 --> 查询durable: 逐个 stream
  查询durable --> 回调OnGap: 不存在（ErrConsumerNotFound）或 AckFloor.Stream + 1 < FirstSeq
  查询durable --> 创建或更新: 已存在且无缺口
  回调OnGap --> 创建或更新: 成功
  回调OnGap --> 退避: 失败
  查询durable --> 退避: 其他错误
  创建或更新 --> 查询durable: 下一个 stream
  创建或更新 --> 订阅通告并拉取: 全部 stream 完成
  创建或更新 --> 退避: 失败
  退避 --> 确保: 1s 起、上限 30s，计 ensure_errors
  退避 --> [*]: ctx 取消，Run 返回 nil
  订阅通告并拉取 --> [*]: ctx 取消
```

   `OnGap` 为 nil 时不做缺口判定。ADR-0031 约定 3 中「以 `DeliverNew` 创建」的实现细节：配置了 `OnGap` 且 `DeliverPolicy` 为 `DeliverNew` 时，durable 不存在的情况下先读取 stream 的 `LastSeq`，再调用回调，随后以 `DeliverByStartSequence`、`OptStartSeq = LastSeq + 1` 创建，即「以 `DeliverNew` 创建」指从回调之前记录的 stream 位置开始投递，回调执行期间发布的消息不会丢失（快照与回调之间的消息可能重复投递，消费端幂等吸收）；durable 已存在时沿用其 `DeliverPolicy` 与 `OptStartSeq`（服务端不允许修改），多副本并发新建时后到者被拒，重试时按已存在处理。`OnDeadLetter(ctx, class)` 在 Permanent、超过 MaxDeliver、MAX_DELIVERIES 通告补转三条路径写入 DLQ 成功且不是重复时同步调用，契约要求回调立即返回（只置标记）。
7. **令牌寿命**：`Verify` 在签名等校验通过后检查 `iat`、`exp` 都存在且 `exp − iat ≤ cfg.TTL`，否则 `ErrTokenInvalid`。
8. **RemoteJWKS**：缓存同时保存解析出的公钥列表（保持 JWKS 顺序），`JWKS(ctx)` 按需刷新后返回缓存（超过 MaxStale 或从未成功返回 UNAVAILABLE）；`RemoteJWKSHandler(r, maxAge, onError)` 输出 `application/jwk-set+json` 与 `Cache-Control`，失败交给调用方的错误写出函数（apigw 传 `ErrorWriter.Write`）；`WithRemoteJWKSMetrics(reg)` 注册 `iot_authn_jwks_fetches_total{result}` 与 `iot_authn_jwks_last_success_timestamp_seconds`；`(*RemoteJWKS).Run(ctx)` 在后台按 `RefreshInterval` 周期刷新（失败按退避重试，期间的按需拉取会顺延下一次后台刷新），没有用户令牌请求的副本缓存与拉取指标也保持新鲜。
9. **AccessLogger**：`app.New` 以同一输出与固定字段、关闭采样再建一个日志器，级别取配置的初始级别。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | iam、obsdemo 使用的 httpx / grpcx 行为变化：路由错误 reason 类别与 proto 一致（`METHOD_NOT_ALLOWED` 为 UNIMPLEMENTED + 405、`ROUTE_NOT_FOUND` 为 NOT_FOUND）；4xx 访问日志降为 INFO；后端错误的 domain 原样保留；`ErrStalePermission` 的 reason 变为 `TOKEN_REFRESH_REQUIRED`（code 仍为 UNAUTHENTICATED）；mq 消费者确保失败不再让进程退出；iam-audit 的 durable 确保失败时改为在进程内持续重试，期间没有积压指标，也没有对应的告警（见 1.5） |
| API / proto | `iot.authn.v1.AuthnErrorReason` 新增 6、7 两个值（只新增，`buf breaking` 通过）；`docs/api/error-codes.md` 重新生成 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无；新增指标 `iot_mq_consumer_ensure_errors_total`、`iot_authn_jwks_fetches_total`、`iot_authn_jwks_last_success_timestamp_seconds` |

### 1.5 风险与回滚

| 风险 | 应对 |
|---|---|
| 消费者确保失败改为重试后，配置错误不再让进程退出 | 每次失败记 WARN 日志并计 `iot_mq_consumer_ensure_errors_total{consumer}`（构造时预置为 0）；运行期 durable 被删除仍按原逻辑返回错误。现有告警尚未覆盖：确保成功前 `refreshMetrics` 不启动，`iot_mq_consumer_pending_messages` 没有该消费者的序列，iam 的 `IotIamAuditConsumerLagHigh` 无法触发；进程不退出，`up == 0` 一类告警也不会触发。stream 缺失仍由 iam 启动时的 `VerifyStreams` 让进程退出，但创建 durable 的权限不足、durable 配置变更被拒等失败期间，iam-audit 会持续不消费，目前只能从 WARN 日志发现。apigw 的两个消费者由设计 §14 的 `IotApigwDomainConsumerStuck`（T6）覆盖；iam 的告警作为后续事项登记在 2.4 节 |
| 带来源 domain 的错误不再本地化，后端未本地化时客户端看到中文默认消息 | 后端经 grpcx 按 `accept-language` 本地化（ERR-40），网关只透传 |
| reason 变化影响 iam、obsdemo 既有测试 | 运行 iam、test 模块的单测与相关集成测试 |

回滚：回退本次提交；proto 只新增枚举值，回退前确认没有服务依赖新 reason。

### 1.6 验证方式

- 对 `pkg`、`api` 运行 golangci-lint、`go test -race`；`make proto` 后 `make check-generated` 等价检查。
- 设计第 18 节 P-B 验收用例：form POST 405 且 GET handler 未调用；固定状态表与 `http_status` 一致性；grpcx 本地超时 / 取消映射与带 ErrorInfo 的保留；令牌寿命三个用例；mq 回调失败不创建 durable、退避后成功、ctx 取消退出、三条 DLQ 路径各调用一次 `OnDeadLetter` 且重复时不调用。
- iam、test/obsdemo 的单测；`pkg/mq`、`pkg/authn` 相关集成测试。
- `rg -n 'P-B' docs/standards` 无结果；`make docs-lint`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `api/proto/iot/authn/v1/errors.proto`、`api/gen/go/iot/authn/v1/errors{,_errors}.pb.go`、`docs/api/error-codes.md` | `AuthnErrorReason` 新增 `SESSION_REVOKED`（6）、`TOKEN_REFRESH_REQUIRED`（7），后者的注释写明 metadata `perm_version`（后端 authz 判定权限版本落后时携带，值为令牌中的权限版本）；`make proto` 重新生成代码与错误码文档 |
| 修改 | `pkg/errorx/errorx{,_test}.go` | `(*Error).WithDomain` / `Domain()`（来源域不参与 `Is`）；`ReasonRouteNotFound`、`ReasonMethodNotAllowed`、`ReasonRequestBodyTooLarge` |
| 修改 | `pkg/grpcx/status.go`，新增 `pkg/grpcx/status_test.go` | `FromError` 保留 `ErrorInfo.domain`；没有 ErrorInfo 的 `DeadlineExceeded` / `Canceled` 映射为 `TIMEOUT` / `CANCELED`（平台默认消息、不带来源域、`WithCause(err)`），其余类别的 reason 取类别名、消息使用平台默认消息（`localStatusMessage`：UNAVAILABLE、RESOURCE_EXHAUSTED、UNIMPLEMENTED 各有专用文案，其余为「请求处理失败」），gRPC 原文只保留在 cause 中；`ToStatus` 优先使用错误自带的来源域 |
| 修改 | `pkg/httpx/errors.go` | 「reason → 固定状态」表（遍历 `CommonErrorReason` 描述符的 `http_status` 选项）；`WriteStatus` 按表输出 405 / 413、`Retry-After`、来源域、带来源域的错误不本地化、请求体超限改写为 `REQUEST_BODY_TOO_LARGE`、`error_reason` 写入访问日志；导出 `MetadataRetryAfterMs`、`MetadataRetryAfterSeconds`、`MetadataLimitBytes`、`LogKeyErrorReason` |
| 修改 | `pkg/httpx/gateway.go` | `WithDisableHTTPMethodOverride`、`WithDisablePathLengthFallback`；出站 header / trailer metadata 全部拒绝；路由错误改用 errorx 常量（`METHOD_NOT_ALLOWED` 类别 UNIMPLEMENTED）；白名单删除 `x-tenant-id`、`idempotency-key`；导出 `GatewayRoute` |
| 修改 | `pkg/httpx/middleware.go` | `AddLogAttrs` 与访问日志字段容器、4xx 级别划分（401 / 403 WARN，其余 INFO）；`MetricsOption` / `WithDurationBuckets`（显式传入的桶须非空且严格递增，nil 与空切片同样返回错误；帮助文本固定、不含桶值，说明入口可使用自定义桶，同一 Registry 内默认桶与自定义桶的入口可以共存）、`method` 归一（集合外 `OTHER`）；`BodyLimit` 记录超限、`BodyTooLarge(ctx)`；`CORSConfig.ExposedHeaders` |
| 修改 | `pkg/httpx/httpx_test.go`，新增 `pkg/httpx/{gateway,errors,errors_internal,metrics}_test.go` | form POST / method override / 方法不允许 405 且 handler 未调用、后端 header metadata 不回传、`GatewayRoute`；`TestGatewayDropsBackendTrailers`（带 `TE: trailers` 的请求，证明后端 trailer metadata 被拒绝）；`TestGatewayHidesLocalStatusMessage`（不带 ErrorInfo 的 UNAVAILABLE 在 zh-CN / en 下都不暴露内部地址）；`TestIncomingHeaderMatcher`（表驱动：转发 `X-Request-Id`、`Accept-Language`、`If-Match`，丢弃 `X-Tenant-Id`、`Idempotency-Key`、`X-Iot-Principal`、`Authorization`）；固定状态表与 proto 一致性；Retry-After、来源域、访问日志级别与字段、请求体 413、指标桶与方法归一、同一 Registry 内默认桶与自定义桶共存、CORS 暴露头 |
| 修改 | `pkg/authn/errors{,_test}.go` | 哨兵 `ErrSessionRevoked`、`ErrTokenRefreshRequired` 与英文模板 |
| 修改 | `pkg/authn/user{,_test}.go` | `Verify` 校验令牌寿命（缺 `iat` / `exp` 或 `exp − iat > TTL` 为 `ErrTokenInvalid`）；`TTL` 注释 |
| 修改 | `pkg/authn/jwks.go`，新增 `pkg/authn/jwks_remote_test.go` | 缓存保存上游公钥列表；`(*RemoteJWKS).JWKS(ctx)`；`RemoteJWKSHandler(rj, maxAge, onError)`；`NewRemoteJWKS` 可变选项 `WithRemoteJWKSMetrics(reg)`（两个指标，`result` 预置为 0）；`(*RemoteJWKS).Run(ctx)` 后台周期刷新，单测覆盖周期刷新与指标、失败后按 `jwksRetryBase` 重试、ctx 取消返回 nil、按需拉取顺延后台刷新 |
| 修改 | `pkg/authn/aksk{,_test}.go` | `NewAKSKVerifier` 可变选项 `WithPostSignatureCheck`：签名通过后、占用 nonce 前执行，错误原样返回、不占用 nonce |
| 修改 | `pkg/authz/authorizer{,_test}.go` | `ErrStalePermission` 改用 `TOKEN_REFRESH_REQUIRED`（类别仍为 UNAUTHENTICATED）；保留原有的 metadata `perm_version`，注释与单测断言其取值为令牌中的权限版本 |
| 修改 | `pkg/mq/consumer.go`、`pkg/mq/metrics.go`、`pkg/mq/consumer_test.go`，新增 `pkg/mq/consumer_ensure_test.go` | durable 确保逐 stream 退避重试（1s 起、上限 30s，`iot_mq_consumer_ensure_errors_total{consumer}` 预置为 0）；`ConsumerSpec.OnGap`（不存在或 `AckFloor.Stream + 1 < FirstSeq`；`DeliverNew` 的 durable 新建时从回调之前记录的 stream 位置按起始序号投递，已存在时沿用其投递起点）；`ConsumerSpec.OnDeadLetter`（三条路径首次写入 DLQ 后调用）；`NewMetrics` 拆出 `registerAll` |
| 修改 | `pkg/app/app{,_test}.go` | `(*App).AccessLogger()`：同输出与固定字段、关闭采样；两个日志器经 `syncWriter` 串行写同一输出 |
| 修改 | `pkg/iamclient/client.go` | 包注释装配示例与实际签名一致 |
| 修改 | `docs/standards/README.md`、`docs/standards/logging.md` | 删除第 5 节两行已关闭的差距；LOG-71 末句改为描述现状 |
| 修改 | `docs/design/apigw.md` | 第 18 节 P-B 行 grpcx 部分：其余 code 的 reason 取类别名，消息使用平台默认消息（见 2.2） |
| 新增 | `docs/0038-pkg-apigw-prereq.md` | 本记录 |

### 2.2 与计划的偏差

- **固定状态码的适用条件**：设计写作「reason 命中且 domain 为平台通用域」。实现为「错误没有来源域，或来源域等于 `ErrorWriter.Domain`」，即本入口自己产生的错误；后端返回的同名 reason（带后端 domain）按类别映射。理由：`http_status` 只用于 HTTP 入口产生的传输类 reason，带后端 domain 说明不是本入口产生的。
- **请求体超限的处理位置**：除导出 `BodyTooLarge(ctx)` 外，`ErrorWriter.WriteStatus`（`status == 0` 时）发现本请求已超限即改写为 413。这样 grpc-gateway 解码、AK/SK 读体等任何读取方包装后的错误都统一为 413，apigw 不需要在每个错误出口单独判断。
- **`RemoteJWKSHandler` 签名**：增加 `onError func(w, r, err)` 参数，JWKS 不可用（503）与方法不允许（405，带 `Allow` 头）交给调用方写出，apigw 传 `ErrorWriter.Write` 即得到统一错误体；`pkg/authn` 不依赖 `pkg/httpx`。
- **`Retry-After` 适用类别**：只对 `RESOURCE_EXHAUSTED`、`UNAVAILABLE` 输出（设计 §8.3）；iam 的 `ACCOUNT_LOCKED`（FAILED_PRECONDITION，带 `retry_after_seconds`）不输出。毫秒值向上取整，最小 1 秒。
- **`AccessLogger` 的级别**：取配置的初始级别，不随 `LevelVar` 的运行期调整变化（`pkg/log` 不支持共享 `LevelVar`，且访问日志按 LOG-71 应保持完整）。为让两个日志器安全地共用输出，`app.New` 用互斥写入器包装输出。
- **mq 重试粒度**：按 stream 逐个确保并各自重试，已确保的 stream 不重做（避免重复执行其他 stream 的缺口回调）；缺口判定只在配置了 `OnGap` 时执行，其他消费者的确保流程与 NATS 权限需求不变。新建 durable 的回调日志为 INFO，已有 durable 出现缺口为 WARN。
- **不带 ErrorInfo 的其余 status 不再使用 gRPC 原文**：计划（设计第 18 节 P-B 行原文）为「其余 code 维持现状」，即消息取 `st.Message()`。后端不可达时该原文是拨号错误，含内部 IP 与端口；`ErrorWriter` 只经消息目录本地化，而目录没有这些类别的模板，会原样输出给北向客户端（匿名路由同样可达），违反 ERR-31。因此改为 reason 取类别名、消息使用平台默认消息、原文只保留在 cause 中，并同步修改了设计第 18 节 P-B 行的这句描述。
- **`RemoteJWKS.Run`**：设计只要求按需刷新与指标。按需刷新时，没有用户令牌请求的副本（夜间、低流量副本）超过一小时不会拉取，`iot_authn_jwks_last_success_timestamp_seconds` 不更新，`IotApigwJWKSStale` 会误报，因此增加后台周期刷新入口（复用 `refreshIfDue` 的最小间隔、退避与合并）。设计第 4 节后台组件、第 18 节 T1 行中的「JWKS 预热」据此理解为「启动预热 + `Run`」（见 2.4），设计文档的这部分不在本任务归属内，未修改。
- **`DeliverNew` 的 durable 新建起点**：计划只写「回调成功后才创建」。若新建时仍用 `DeliverNew`，回调完成到 durable 创建之间发布的消息永远不会投递（吊销事件丢失）。实现改为回调之前记录 `LastSeq`、以起始序号创建（见 1.3 第 6 点），只作用于配置了 `OnGap` 且 `DeliverPolicy` 为 `DeliverNew` 的消费者；新增 `TestConsumerOnGapDeliverNewKeepsCallbackMessages` 覆盖回调期间发布的消息被投递、再次确保与重启后沿用起点。ADR-0031 为「提议」状态，约定 3 中「以 `DeliverNew` 创建」按此理解。
- **`WithDurationBuckets` 的帮助文本**：原实现把桶值写进帮助文本，同名指标的帮助文本因入口而异，allinone 共用 Registry 时第二个入口会注册失败。改为固定帮助文本（说明入口可使用自定义桶，具体桶见 `le` 标签），仍满足 OBS-14；显式传入 nil 也按空切片报错（fail-fast），不静默退回标准桶。
- **`ErrStalePermission` 的默认消息**改为「权限已变更，请刷新令牌后重试」，与新 reason 的客户端动作一致。
- **测试文件归属**：`pkg/grpcx/grpcx_test.go` 不在归属内，未修改；来源域与本地超时 / 取消的用例放在新文件 `pkg/grpcx/status_test.go`。`pkg/httpx/httpx_test.go` 中原 `BodyLimit` 断言移到 `gateway_test.go` 的 `TestBodyTooLarge`，并把 400 的访问日志用例改为 401（4xx 级别变化）。iam 中没有断言 `ErrStalePermission` reason 的测试，未修改 iam。
- **评审修复**：评审共 12 条意见，上面「不带 ErrorInfo 的其余 status」「`RemoteJWKS.Run`」「`DeliverNew` 的 durable 新建起点」「`WithDurationBuckets` 的帮助文本」即其中的代码修正；另外 `TOKEN_REFRESH_REQUIRED` 的 proto 注释写明 `perm_version` 的携带条件，网关测试改为表驱动断言请求头白名单、单独验证后端 trailer 不回传；`OnDeadLetter` 的处置丢失窗口只登记为遗留风险（见 2.4）。
- **其余**：没有新增第三方依赖。

### 2.3 验证结果

| 命令 | 结果 |
|---|---|
| `make proto`、`make lint-proto` | 通过；reason 全局唯一（63 个），错误码文档与 proto 一致 |
| `cd pkg && golangci-lint run ./...`、`gofumpt -l` | 0 issues（`pkg/idgen/idgen.go` 的 gofumpt 提示为既有问题，本次未改动） |
| `cd pkg && go test -race -shuffle=on ./...` | 全部通过；改动包覆盖率：httpx 96.7%、errorx 100%、grpcx 90.9%、authn 95.5%、authz 99.7%、mq 95.5%、app 95.7%、iamclient 97.6% |
| `cd pkg && go test -race -count=5 -run RemoteJWKS ./authn/`、`go test -race -count=3 -run 'TestConsumerOnGap\|TestConsumerEnsure' ./mq/` | 通过（`Run` 与 `DeliverNew` 起点的新用例重复运行无偶发失败） |
| `cd services/iam && go test -race -shuffle=on ./...`、`cd test && go test -race ./obsdemo/...` | 通过 |
| `make test-integration`（全部模块，含 pkg 的 mq / nonce 与 iam、`test/integration` 的 testcontainers 用例） | 通过（EXIT=0） |
| `make docs-lint` | 通过（markdownlint 0 issues，214 个 Mermaid 图校验通过，命名检查通过） |
| `make ci`（提交前最终一次，在 `make test-integration` 之后运行） | 通过：lint、docs-lint、test、cover-check（pkg 96.33%、iam biz 98.26%）、cover-diff（合并集成覆盖率，变更行 96.11%，371/386）、gitleaks 无告警 |
| `rg -n 'P-B' docs/standards` | 无结果 |

设计第 18 节 P-B 验收用例对应：`TestGatewayMethodCannotBeRewritten`（form POST 405 且 GET handler 未调用）、`TestFixedStatusMatchesProto` 与 `TestErrorWriterFixedStatus`（表与 `http_status` 一致、405 / 413）、`TestFromErrorLocalStatus`（本地超时 / 取消、其余类别使用平台默认消息且不含内部地址、带 ErrorInfo 的 `DeadlineExceeded`）、`TestUserTokenLifetime`（等于 TTL 接受、TTL + 1s 拒绝、缺 `iat` 拒绝）、`TestConsumerOnGap` / `TestConsumerEnsureCanceledDuringBackoff` / `TestConsumerRunErrors`（回调失败不创建 durable、退避后成功、ctx 取消退出）、`TestConsumerResultSemantics` 与 `TestConsumerMaxDeliveriesAdvisory`（三条 DLQ 路径各调用一次 `OnDeadLetter`，重复时不调用）。

### 2.4 遗留问题与后续事项

- apigw T1 起使用本次能力：网关剥离 `X-Http-Method-Override` 等转发类头、`WithDurationBuckets` 北向专用桶、`AccessLogger` 与 `AddLogAttrs` 的访问日志字段、`RemoteJWKSHandler` 与 `WithRemoteJWKSMetrics`、`WithPostSignatureCheck`、`OnGap` / `OnDeadLetter` 的装配，均在 apigw 各任务中完成。
- apigw T1 的「JWKS 预热」组件：先调用一次 `Refresh` 作为就绪闸门的条件，再在组件 errgroup 中运行 `RemoteJWKS.Run`，这样 `IotApigwJWKSStale` 的含义才是「一小时内没有成功拉取」，而不是「一小时内没有用户令牌请求」。T1 行的「JWKS 预热」即指预热加 `Run`。
- `OnDeadLetter` 按设计为至多一次：消息写入 DLQ 成功后、待处理标记的后台处置完成前进程退出（含 publishDLQ 已确认而回调尚未执行、重投或通告补转命中去重不再回调），该次处置丢失；`iot_mq_dlq_messages_total` 的增量在抓取前随进程丢失时 `IotApigwConsumerDLQ` 也不会触发。租户侧由周期对账兜住，吊销侧没有自动恢复。需由设计负责人在 apigw 设计第 12 节（第 889 行残余）补充这一窗口并确定兜底，例如启动时检查 `dlq.apigw.apigw-dom-token` 中晚于当前纪元的消息并覆盖纪元，或把回调契约改为至少一次、须幂等（同时修改第 18 节 P-B 验收「重复时不调用」），在 T2 中实现。
- iam 缺少消费者确保失败告警：在 `deploy/observability/prometheus/rules/iam.rules.yaml` 的「审计落库」组新增 `IotIamAuditConsumerEnsureFailing`，表达式 `increase(iot_mq_consumer_ensure_errors_total{consumer="iam-audit"}[5m]) > 0`，`for: 2m`，severity critical，并新增 runbook `docs/ops/runbooks/iam/iot-iam-audit-consumer-ensure-failing.md`（排查 NATS 权限、durable 配置冲突、JetStream 可用性）及 promtool 规则测试。这些文件不在本任务的文件归属内，由一份单独的 iam 改动记录承接（取 apigw T1～T6 之后的下一个编号；须在 apigw 上线、本次 pkg 行为进入生产之前完成）。在此之前，iam-audit 的确保失败只能从 WARN 日志「确保 durable 失败，稍后重试」发现。
- `docs/standards/error-codes.md` ERR-32 中「apigw 同时输出 `Retry-After` 头（随 apigw 的限流实现落地）」不在本任务文件归属内，`ErrorWriter` 已具备输出能力，限流层的落地仍在 T4；T4 完成时一并改为描述现状。
