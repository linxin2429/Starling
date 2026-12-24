package biz

import (
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

var (
	// ErrSessionMismatch 表示换令牌时用户、租户或登录会话不一致。
	ErrSessionMismatch = errorx.FailedPrecondition("PUSH_SESSION_MISMATCH", "新令牌不属于当前会话")
	// ErrSlow 表示客户端消费速度不足以排空队列。
	ErrSlow = errorx.ResourceExhausted("PUSH_CONSUMER_TOO_SLOW", "客户端接收过慢").WithMetadata("retry_after_ms", "1000")
	// ErrTokenInvalid 表示访问令牌无效。
	ErrTokenInvalid = errorx.Unauthenticated("TOKEN_INVALID", "令牌无效")
	// ErrExpired 表示访问令牌已到期。
	ErrExpired = errorx.Unauthenticated("TOKEN_EXPIRED", "令牌已过期")
	// ErrRefresh 表示 pv 或 uv 已陈旧，需要刷新令牌。
	ErrRefresh = errorx.Unauthenticated("TOKEN_REFRESH_REQUIRED", "授权信息已变化，请刷新令牌")
	// ErrRevoked 表示登录会话已被吊销。
	ErrRevoked = errorx.Unauthenticated("SESSION_REVOKED", "登录会话已吊销，请重新登录")
	// ErrDisabled 表示租户已停用，旧令牌不能继续使用。
	ErrDisabled = errorx.FailedPrecondition("TENANT_DISABLED", "租户已停用")
	// ErrUnauthorized 表示未提交认证请求或首帧认证等待超时。
	ErrUnauthorized = errorx.Unauthenticated(errorx.ReasonUnauthenticated, "请先认证")
	// ErrDenied 表示没有租户上下文或来源被拒。
	ErrDenied = errorx.PermissionDenied(errorx.ReasonPermissionDenied, "无权访问")
	// ErrUnavailable 表示当前不可用，可由客户端退避重试。
	ErrUnavailable = unavailable(time.Second)
	// ErrInternal 隐藏内部错误的详细信息。
	ErrInternal = errorx.Internal(errorx.ReasonInternal, "服务内部错误")
	errConflict = errorx.Aborted(errorx.ReasonConflict, "请求冲突")
)

func unavailable(wait time.Duration) *errorx.Error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "服务暂不可用").
		WithMetadata("retry_after_ms", strconv.FormatInt(max(wait.Milliseconds(), 0), 10))
}

func quota(name string, maxCount int) error {
	return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "超过配额").
		WithMetadata("quota", "push_"+name, "limit", strconv.Itoa(maxCount))
}

// HandshakeResult 将错误归入固定的握手标签。
func HandshakeResult(err error) string {
	switch errorx.ReasonOf(err) {
	case "":
		return "ok"
	case "TENANT_DISABLED", errorx.ReasonPermissionDenied, errorx.ReasonTenantMismatch:
		return "denied"
	case errorx.ReasonQuotaExceeded:
		return "quota"
	case errorx.ReasonRateLimited:
		return "rate_limited"
	case errorx.ReasonInvalidArgument, errorx.ReasonRequestBodyTooLarge:
		return "invalid"
	case errorx.ReasonUnavailable:
		return "unavailable"
	case "TOKEN_EXPIRED", "TOKEN_INVALID", "SESSION_REVOKED", "TOKEN_REFRESH_REQUIRED", errorx.ReasonUnauthenticated:
		return "unauthenticated"
	default:
		return "internal"
	}
}

type termination struct {
	requestID string
	cause     error
	code      int
	reason    string
}

func failure(id string, err error) termination {
	c := termination{requestID: id, cause: err}
	switch errorx.ReasonOf(err) {
	case "SESSION_REVOKED":
		c.code, c.reason = 4401, "session_revoked"
	case "TENANT_DISABLED":
		c.code, c.reason = 4403, "tenant_disabled"
	case "TOKEN_EXPIRED":
		c.code, c.reason = 4401, "token_expired"
	case "TOKEN_REFRESH_REQUIRED":
		c.code, c.reason = 4401, "reauthentication_timeout"
	case "TOKEN_INVALID", errorx.ReasonUnauthenticated:
		c.code, c.reason = 4401, "protocol"
	case errorx.ReasonPermissionDenied:
		c.code, c.reason = 4403, "protocol"
	case "PUSH_SESSION_MISMATCH":
		c.code, c.reason = 4403, "session_mismatch"
	case "PUSH_CONSUMER_TOO_SLOW":
		c.code, c.reason = 4408, "slow_consumer"
	case errorx.ReasonQuotaExceeded:
		c.code, c.reason = 4429, "quota"
	default:
		c.code, c.reason = 1011, "internal"
	}
	return c
}
