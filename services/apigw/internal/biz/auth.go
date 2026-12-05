package biz

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 认证方式：iot_apigw_auth_requests_total 与访问日志 auth 字段的取值（同名同值，设计第 14 节）。
const (
	AuthJWT       = "jwt"
	AuthAKSK      = "aksk"
	AuthAnonymous = "anonymous"
)

// Credential 是需认证路由上的凭据种类。
type Credential int

// 凭据种类。
const (
	// CredentialNone 表示没有凭据。
	CredentialNone Credential = iota
	// CredentialBearer 表示 Authorization 头（用户访问令牌）。
	CredentialBearer
	// CredentialAccessKey 表示 AK/SK 签名头（X-Iot-*）。
	CredentialAccessKey
)

// Auth 返回凭据对应的认证方式（指标标签）；没有凭据时按 jwt 计（控制台是主要来源）。
func (c Credential) Auth() string {
	if c == CredentialAccessKey {
		return AuthAKSK
	}
	return AuthJWT
}

// SelectCredential 按请求中是否带 Authorization 头与 AK 签名头选择认证方式（设计第 5.1 节）：
// 都没有或两者并存时返回 UNAUTHENTICATED，不做任何校验。
func SelectCredential(hasAuthorization, hasAccessKey bool) (Credential, error) {
	switch {
	case hasAuthorization && hasAccessKey:
		return CredentialBearer, ErrCredentialConflict
	case hasAuthorization:
		return CredentialBearer, nil
	case hasAccessKey:
		return CredentialAccessKey, nil
	default:
		return CredentialNone, ErrUnauthenticated
	}
}

// UserToken 是通过签名校验的用户访问令牌声明（领域视图，与 pkg/authn.UserClaims 对应）。
type UserToken struct {
	// Subject 为用户 ID（sub）。
	Subject string
	// TenantID 为用户所属租户（tid）。
	TenantID string
	// SessionID 为登录会话 ID（sid）。
	SessionID string
	// Roles 为角色编码。
	Roles []string
	// DataScope 为数据权限范围。
	DataScope principal.DataScope
	// OrgIDs 为数据范围的根部门。
	OrgIDs []string
	// PermVersion 为签发时的租户权限版本（pv）。
	PermVersion int64
	// UserVersion 为签发时的用户授权版本（uv），与吊销事件的 min_user_version 比较（T2）。
	UserVersion int64
	// PlatformAdmin 表示平台管理员（padm）。
	PlatformAdmin bool
	// IssuedAt 为签发时间（iat），与吊销表纪元比较（T2）。
	IssuedAt time.Time
	// ExpiresAt 为过期时间（exp）。
	ExpiresAt time.Time
}

// Principal 构造用户主体（Type USER，不含 uv、amr，与 authn.UserClaims.Principal 一致，设计第 5.1 节）。
func (t UserToken) Principal() *principal.Principal {
	return &principal.Principal{
		Type:          principal.TypeUser,
		ID:            t.Subject,
		TenantID:      t.TenantID,
		PlatformAdmin: t.PlatformAdmin,
		Roles:         slices.Clone(t.Roles),
		DataScope:     t.DataScope,
		OrgIDs:        slices.Clone(t.OrgIDs),
		SessionID:     t.SessionID,
		PermVersion:   t.PermVersion,
	}
}

// UserRequest 是用户令牌认证的输入。
type UserRequest struct {
	// Token 为 Authorization: Bearer 之后的令牌；Authorization 头不是 Bearer 形式时为空。
	Token string
	// TargetTenant 为 X-Tenant-Id 的原始值（代租户，T2 校验）；未携带时为空。
	TargetTenant string
	// Method 为 HTTP 方法（代租户的目标租户已停用时只放行 GET）。
	Method string
	// Route 为匹配到的路由。
	Route Route
}

// Authenticator 是用户访问令牌的认证用例：签名校验 → 状态判定与代租户（UserGuard）→ 调用主体。可并发使用。
type Authenticator struct {
	tokens UserTokenVerifier
	guard  UserGuard
}

// NewAuthenticator 创建认证用例。
func NewAuthenticator(tokens UserTokenVerifier, guard UserGuard) (*Authenticator, error) {
	if tokens == nil || guard == nil {
		return nil, errors.New("apigw: 认证用例需要令牌校验器与状态判定")
	}
	return &Authenticator{tokens: tokens, guard: guard}, nil
}

// AuthenticateUser 校验用户访问令牌并返回调用主体。Authorization 头不是 Bearer 形式时返回 TOKEN_INVALID；
// 签名校验通过后交给 UserGuard 判定吊销、封禁与代租户（T2）。UserGuard 没有返回主体时按实现缺陷 fail closed。
func (a *Authenticator) AuthenticateUser(ctx context.Context, req UserRequest) (*principal.Principal, error) {
	if req.Token == "" {
		return nil, ErrTokenInvalid
	}
	tok, err := a.tokens.Verify(ctx, req.Token)
	if err != nil {
		return nil, err
	}
	p, err := a.guard.Check(ctx, tok, req)
	if err != nil {
		return nil, err
	}
	if p == nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "状态判定没有返回调用主体")
	}
	return p, nil
}

// 认证结果：iot_apigw_auth_requests_total 的 result 标签（设计第 14 节）。
const (
	ResultOK               = "ok"
	ResultMissing          = "missing"
	ResultTokenInvalid     = "token_invalid"
	ResultTokenExpired     = "token_expired"
	ResultSessionRevoked   = "session_revoked"
	ResultRefreshRequired  = "refresh_required"
	ResultTenantDisabled   = "tenant_disabled"
	ResultTenantMismatch   = "tenant_mismatch"
	ResultTenantNotFound   = "tenant_not_found"
	ResultTenantUnknown    = "tenant_unknown"
	ResultSignatureInvalid = "signature_invalid"
	ResultSignatureExpired = "signature_expired"
	ResultNonceReplayed    = "nonce_replayed"
	ResultIPDenied         = "ip_denied"
	ResultUnavailable      = "unavailable"
)

// AuthResults 是认证结果标签的全集（指标预置与测试使用）。
var AuthResults = []string{
	ResultOK, ResultMissing, ResultTokenInvalid, ResultTokenExpired, ResultSessionRevoked, ResultRefreshRequired,
	ResultTenantDisabled, ResultTenantMismatch, ResultTenantNotFound, ResultTenantUnknown, ResultSignatureInvalid,
	ResultSignatureExpired, ResultNonceReplayed, ResultIPDenied, ResultUnavailable,
}

// resultByError 是领域错误到认证结果标签的映射（按 reason 匹配）。
var resultByError = []struct {
	err    error
	result string
}{
	{ErrUnauthenticated, ResultMissing},
	{ErrTokenInvalid, ResultTokenInvalid},
	{ErrTokenExpired, ResultTokenExpired},
	{ErrSessionRevoked, ResultSessionRevoked},
	{ErrTokenRefreshRequired, ResultRefreshRequired},
	{ErrTenantDisabled, ResultTenantDisabled},
	{ErrTenantMismatch, ResultTenantMismatch},
	{ErrTenantNotFound, ResultTenantNotFound},
	{ErrSignatureInvalid, ResultSignatureInvalid},
	{ErrSignatureExpired, ResultSignatureExpired},
	{ErrNonceReplayed, ResultNonceReplayed},
	{ErrAppIPDenied, ResultIPDenied},
}

// AuthResultOf 返回认证错误对应的结果标签：nil 为 ok；租户未知与 X-Tenant-Id 格式非法按原因标记识别（reason 不足以
// 区分），前者计 tenant_unknown，后者计 tenant_mismatch；其余按 reason 查表，未列出的错误（UNAVAILABLE、取消、超时、
// 内部错误及其他 INVALID_ARGUMENT）计 unavailable。
func AuthResultOf(err error) string {
	if err == nil {
		return ResultOK
	}
	if IsTenantUnknown(err) {
		return ResultTenantUnknown
	}
	if errors.Is(err, errTenantHeaderInvalid) {
		return ResultTenantMismatch
	}
	for _, m := range resultByError {
		if errors.Is(err, m.err) {
			return m.result
		}
	}
	return ResultUnavailable
}
