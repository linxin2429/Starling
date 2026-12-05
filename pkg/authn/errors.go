package authn

import (
	authnv1 "github.com/linxin2429/Starling/api/gen/go/iot/authn/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// 认证错误（类别均为 UNAUTHENTICATED）。消息只做概括，不暴露具体哪一项校验失败，原因经 WithCause 写入边界日志。
var (
	// ErrTokenInvalid 表示令牌格式、签名、签发方、受众、类型或密钥标识无效。
	ErrTokenInvalid = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_TOKEN_INVALID, "令牌无效")
	// ErrTokenExpired 表示令牌已过期。
	ErrTokenExpired = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_TOKEN_EXPIRED, "令牌已过期")
	// ErrSignatureInvalid 表示 AK/SK 签名缺失、格式非法、AccessKey 不存在或签名不匹配。
	ErrSignatureInvalid = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_SIGNATURE_INVALID,
		"请求签名无效")
	// ErrSignatureExpired 表示 AK/SK 签名的时间戳超出允许的时间窗。
	ErrSignatureExpired = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_SIGNATURE_EXPIRED,
		"请求签名已过期，请校准时钟后重试")
	// ErrNonceReplayed 表示 AK/SK 签名的 nonce 在时间窗内已被使用。
	ErrNonceReplayed = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_NONCE_REPLAYED,
		"请求重复（nonce 已被使用）")
	// ErrSessionRevoked 表示令牌签名有效，但所属会话已被吊销，需要重新登录（refresh token 同样失效）。
	ErrSessionRevoked = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_SESSION_REVOKED,
		"登录会话已失效，请重新登录")
	// ErrTokenRefreshRequired 表示令牌签名有效，但其中的授权信息已陈旧，需要刷新令牌后重试。
	ErrTokenRefreshRequired = errorx.FromReason(authnv1.AuthnErrorReason_AUTHN_ERROR_REASON_TOKEN_REFRESH_REQUIRED,
		"授权信息已变更，请刷新令牌后重试")
)

// englishMessages 是认证错误的英文消息模板（ERR-42）。
var englishMessages = map[string]string{
	ErrTokenInvalid.Reason():         "Invalid token",
	ErrTokenExpired.Reason():         "Token has expired",
	ErrSignatureInvalid.Reason():     "Invalid request signature",
	ErrSignatureExpired.Reason():     "Request signature has expired, please check your clock and retry",
	ErrNonceReplayed.Reason():        "Duplicate request (nonce already used)",
	ErrSessionRevoked.Reason():       "Session has been revoked, please sign in again",
	ErrTokenRefreshRequired.Reason(): "Authorization has changed, please refresh the token and retry",
}

// RegisterMessages 把认证错误的英文消息注册到 catalog，在服务装配时调用。
func RegisterMessages(catalog *errorx.Catalog) {
	catalog.Register(errorx.LangEnUS, englishMessages)
}
