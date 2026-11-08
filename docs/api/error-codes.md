# 错误码一览

<!-- 本文件由 tools/cmd/errcodes 根据 api/proto 生成，请勿手工修改；修改 proto 后执行 make proto 更新。 -->

本文列出平台全部错误原因（reason），由 `make proto` 从 proto 描述集生成；`make lint-proto` 与 `make check-generated` 会校验 reason 全局唯一、本文与 proto 一致。错误模型、HTTP 映射与新增 reason 的流程见 [错误码规范](../standards/error-codes.md)。

- 错误枚举 2 个，reason 19 个。
- reason 在全平台唯一（ERR-02）；`CANCELED`、`UNKNOWN` 由 `pkg/errorx` 保留，不得在 proto 中定义。
- 「HTTP 状态」为北向 REST 返回的状态码，由错误类别决定（`errorx.Code.HTTPStatus`）。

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
