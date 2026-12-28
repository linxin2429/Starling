package service

import (
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// englishMessages 是 apigw 自身产生的错误原因的英文模板（ERR-42，设计第 8.4 节）；中文消息取自错误的默认文案。
// 令牌与签名类原因由 authn.RegisterMessages 注册；带后端 domain 的错误保留后端已本地化的消息，不经此目录。
var englishMessages = map[string]string{
	errorx.ReasonUnauthenticated:         "Authentication credentials are missing or invalid",
	errorx.ReasonTenantMismatch:          "Access to another tenant is not allowed",
	errorx.ReasonPermissionDenied:        "This principal type is not allowed for the operation",
	errorx.ReasonInvalidArgument:         "Invalid request",
	errorx.ReasonRateLimited:             "Too many requests, please retry later",
	errorx.ReasonConflict:                "The request conflicts with a previous request",
	errorx.ReasonUnavailable:             "Service temporarily unavailable, please retry later",
	errorx.ReasonTimeout:                 "Request timed out",
	errorx.ReasonCanceled:                "Request was canceled",
	errorx.ReasonInternal:                "Internal error, please retry later",
	errorx.ReasonRouteNotFound:           "API not found",
	errorx.ReasonMethodNotAllowed:        "Method not allowed",
	errorx.ReasonRequestBodyTooLarge:     "Request body exceeds the limit of {limit_bytes} bytes",
	biz.ErrTenantDisabled.Reason():       "Tenant is disabled",
	biz.ErrTenantNotFound.Reason():       "Tenant {tenant_id} not found",
	biz.ErrAppIPDenied.Reason():          "The source address is not in the app's IP allowlist",
	biz.ErrIdempotencyKeyReused.Reason(): "The idempotency key was already used for a different request",
}

// RegisterMessages 把 apigw 会产生的错误原因的英文模板注册到 catalog（含 authn 的令牌与签名原因），在装配时调用。
func RegisterMessages(catalog *errorx.Catalog) {
	authn.RegisterMessages(catalog)
	catalog.Register(errorx.LangEnUS, englishMessages)
}

// allErrors 是 biz 中声明的全部错误（测试与 proto 错误原因枚举逐一对照，并确认都有英文模板）。
var allErrors = []*errorx.Error{
	biz.ErrUnauthenticated, biz.ErrCredentialConflict, biz.ErrTokenInvalid, biz.ErrTokenExpired, biz.ErrSessionRevoked,
	biz.ErrTokenRefreshRequired, biz.ErrSignatureInvalid, biz.ErrSignatureExpired, biz.ErrNonceReplayed,
	biz.ErrTenantMismatch, biz.ErrTenantDisabled, biz.ErrTenantNotFound, biz.ErrAppIPDenied,
	biz.ErrIdempotencyKeyReused, biz.ErrStateUnavailable, biz.ErrTenantUnknown, biz.ErrRouteMissing,
	biz.ErrNoAuthResult, biz.ErrPrincipalType,
}
