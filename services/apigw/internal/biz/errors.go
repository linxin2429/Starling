// Package biz 是 apigw 的领域层：路由表、认证判定顺序与主体构造（T1），以及后续任务的吊销与封禁判定、限流策略、
// 幂等状态机。只依赖本包定义的端口（由 internal/data 实现）与纯工具包（errorx、clock、principal），不依赖传输层、
// 缓存、消息与生成的 proto 代码（LAY-21、LAY-22，depguard 强制）。
package biz

import (
	"errors"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 错误原因的 metadata 键。
const (
	// MetadataRetryAfterSeconds 为建议的重试等待秒数，httpx.ErrorWriter 据此输出 Retry-After。
	MetadataRetryAfterSeconds = "retry_after_seconds"
	// MetadataHeader 为格式非法的请求头名（INVALID_ARGUMENT）。
	MetadataHeader = "header"
	// MetadataTenantID 为不存在的目标租户（TENANT_NOT_FOUND）。
	MetadataTenantID = "tenant_id"
)

// errTenantUnknown 是 ErrTenantUnknown 的原因标记：reason 与其他 UNAVAILABLE 相同，认证结果标签据此区分 tenant_unknown。
var errTenantUnknown = errors.New("apigw: 请求涉及的租户在回源对账后仍不在租户状态表中")

// apigw 自身作出判定时返回的错误（设计第 8.4 节）。reason 与各 proto 错误原因枚举一一对应（common、authn、iam、apigw），
// 一致性由 internal/service 的测试校验；消息为中文默认文案，英文模板见 service.RegisterMessages。
var (
	// ErrUnauthenticated 表示需认证的路由没有任何凭据（设计第 8.4 节）。同时携带 Bearer 与 AK 签名头用
	// ErrCredentialConflict（reason 相同）；Authorization 头不是 Bearer 形式按 ErrTokenInvalid 处理。
	ErrUnauthenticated = errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少有效的认证凭据")
	// ErrCredentialConflict 表示同时携带用户访问令牌与 AK 签名头（reason 同 ErrUnauthenticated）。
	ErrCredentialConflict = errorx.Unauthenticated(errorx.ReasonUnauthenticated, "不能同时使用访问令牌与 AK 签名")

	// ErrTokenInvalid 表示访问令牌格式、签名、签发方、受众、类型、kid 或寿命无效。
	ErrTokenInvalid = errorx.Unauthenticated("TOKEN_INVALID", "令牌无效")
	// ErrTokenExpired 表示访问令牌已过期。
	ErrTokenExpired = errorx.Unauthenticated("TOKEN_EXPIRED", "令牌已过期")
	// ErrSessionRevoked 表示令牌所属会话已被吊销，需要重新登录。
	ErrSessionRevoked = errorx.Unauthenticated("SESSION_REVOKED", "登录会话已失效，请重新登录")
	// ErrTokenRefreshRequired 表示令牌中的授权信息已陈旧或吊销表处于恢复窗口，需要刷新令牌后重试。
	ErrTokenRefreshRequired = errorx.Unauthenticated("TOKEN_REFRESH_REQUIRED", "授权信息已变更，请刷新令牌后重试")
	// ErrSignatureInvalid 表示 AK/SK 签名缺失、格式非法、AccessKey 不存在或签名不匹配。
	ErrSignatureInvalid = errorx.Unauthenticated("SIGNATURE_INVALID", "请求签名无效")
	// ErrSignatureExpired 表示 AK/SK 签名的时间戳超出时间窗，或处于 nonce 表恢复窗口内且早于纪元。
	ErrSignatureExpired = errorx.Unauthenticated("SIGNATURE_EXPIRED", "请求签名已过期，请校准时钟后重试")
	// ErrNonceReplayed 表示 AK/SK 签名的 nonce 已被使用。
	ErrNonceReplayed = errorx.Unauthenticated("NONCE_REPLAYED", "请求重复（nonce 已被使用）")

	// ErrTenantMismatch 表示非平台管理员用户（含应用主体）携带 X-Tenant-Id。
	ErrTenantMismatch = errorx.PermissionDenied(errorx.ReasonTenantMismatch, "无权访问其他租户")
	// ErrPrincipalType 表示已认证的用户或应用无权使用该接口。
	ErrPrincipalType = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "该接口不允许此主体类型")
	// ErrTenantDisabled 表示主体所属租户已停用，或代租户的目标租户已停用且请求不是 GET。
	ErrTenantDisabled = errorx.FailedPrecondition("TENANT_DISABLED", "租户已停用")
	// ErrTenantNotFound 表示代租户的目标租户在回源对账后仍不存在（metadata tenant_id）。
	ErrTenantNotFound = errorx.NotFound("TENANT_NOT_FOUND", "租户不存在")
	// ErrAppIPDenied 表示应用调用的来源 IP 不在应用的 IP 白名单内。
	ErrAppIPDenied = errorx.PermissionDenied("APP_IP_DENIED", "来源地址不在应用的 IP 白名单内")
	// ErrIdempotencyKeyReused 表示同一 Idempotency-Key 已用于内容不同的请求。
	ErrIdempotencyKeyReused = errorx.InvalidArgument("IDEMPOTENCY_KEY_REUSED", "幂等键已用于内容不同的请求")

	// ErrStateUnavailable 表示吊销、封禁、nonce 或幂等存储不可用、超时，或租户状态表未同步（503，Retry-After 1）。
	ErrStateUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "认证状态暂不可用，请稍后重试").
				WithMetadata(MetadataRetryAfterSeconds, "1")
	// ErrTenantUnknown 表示请求涉及的租户在回源对账后仍不在租户状态表中，或回源超时、失败（503，Retry-After 1）。
	// 它以原因标记与其他 UNAVAILABLE 区分（IsTenantUnknown），需要附加原因时用 fmt.Errorf("…: %w") 包装，不要 WithCause。
	ErrTenantUnknown = errorx.Unavailable(errorx.ReasonUnavailable, "租户状态暂不可用，请稍后重试").
				WithMetadata(MetadataRetryAfterSeconds, "1").WithCause(errTenantUnknown)

	// ErrRouteMissing 表示 grpc-gateway 匹配到的路由不在路由表中（实现缺陷，fail closed）。
	ErrRouteMissing = errorx.Internal(errorx.ReasonInternal, "路由表缺少匹配到的路由")
	// ErrNoAuthResult 表示出站调用的 context 中既没有主体也没有匿名标记（认证中间件漏挂，实现缺陷，fail closed）。
	ErrNoAuthResult = errorx.Internal(errorx.ReasonInternal, "出站调用缺少认证结果")
)

// IsTenantUnknown 判断 err 是否为 ErrTenantUnknown（reason 与其他 UNAVAILABLE 相同，按原因标记区分）。
func IsTenantUnknown(err error) bool { return errors.Is(err, errTenantUnknown) }
