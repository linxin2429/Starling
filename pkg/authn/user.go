package authn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// UserClaims 是用户访问令牌的声明（SEC-40）。
type UserClaims struct {
	// Subject 为用户 ID（sub）。
	Subject string
	// TenantID 为用户所属租户（tid）；只有平台管理员可以为空。
	TenantID string
	// SessionID 为登录会话 ID（sid），apigw 与 push 据此检查会话吊销表。
	SessionID string
	// Roles 为角色编码（roles）。
	Roles []string
	// DataScope 为数据权限范围（ds）。
	DataScope principal.DataScope
	// OrgIDs 为可访问的部门 ID（orgs）。
	OrgIDs []string
	// PermVersion 为签发时的租户权限版本（pv），权限变更后旧令牌立即失效。
	PermVersion int64
	// UserVersion 为签发时的用户授权版本（uv）：用户的角色或部门变化后递增，
	// apigw 与 push 据 dom.iam.token.revoked 的 min_user_version 判定令牌是否需刷新（ADR-0026）。
	UserVersion int64
	// AMR 为认证方式（amr，RFC 8176），如 pwd、otp、mfa。
	AMR []string
	// PlatformAdmin 表示平台级管理员（padm）。
	PlatformAdmin bool

	// 以下由签发方填写，校验后返回。

	// ID 为令牌 ID（jti，UUIDv7）。
	ID string
	// Issuer 为签发方（iss）。
	Issuer string
	// Audience 为受众（aud）。
	Audience []string
	// IssuedAt 为签发时间（iat）。
	IssuedAt time.Time
	// ExpiresAt 为过期时间（exp）。
	ExpiresAt time.Time
}

// Principal 把用户声明转换为调用主体（Type 为 User）。
func (c *UserClaims) Principal() *principal.Principal {
	return &principal.Principal{
		Type:          principal.TypeUser,
		ID:            c.Subject,
		TenantID:      c.TenantID,
		PlatformAdmin: c.PlatformAdmin,
		Roles:         slices.Clone(c.Roles),
		DataScope:     c.DataScope,
		OrgIDs:        slices.Clone(c.OrgIDs),
		SessionID:     c.SessionID,
		PermVersion:   c.PermVersion,
	}
}

// userJWT 是用户令牌在 JWT 中的编码形式。
type userJWT struct {
	jwt.RegisteredClaims
	TenantID      string              `json:"tid"`
	SessionID     string              `json:"sid,omitempty"`
	Roles         []string            `json:"roles,omitempty"`
	DataScope     principal.DataScope `json:"ds,omitempty"`
	OrgIDs        []string            `json:"orgs,omitempty"`
	PermVersion   int64               `json:"pv"`
	UserVersion   int64               `json:"uv,omitempty"`
	AMR           []string            `json:"amr,omitempty"`
	PlatformAdmin bool                `json:"padm,omitempty"`
}

func (u *userJWT) claims() *UserClaims {
	return &UserClaims{
		Subject: u.Subject, TenantID: u.TenantID, SessionID: u.SessionID,
		Roles: u.Roles, DataScope: u.DataScope, OrgIDs: u.OrgIDs, PermVersion: u.PermVersion,
		UserVersion: u.UserVersion, AMR: u.AMR, PlatformAdmin: u.PlatformAdmin,
		ID: u.ID, Issuer: u.Issuer, Audience: u.Audience,
		IssuedAt: numericTime(u.IssuedAt), ExpiresAt: numericTime(u.ExpiresAt),
	}
}

// UserTokenConfig 是用户访问令牌配置。签发方与校验方的 Issuer、Audience 必须一致。
type UserTokenConfig struct {
	// Issuer 为签发方（iss），默认 starling。
	Issuer string `koanf:"issuer"`
	// Audience 为受众（aud），默认 iot-api。
	Audience string `koanf:"audience"`
	// TTL 默认 15m。签发方：令牌寿命；校验方：可接受的最长寿命（exp − iat），超过即视为无效令牌。
	TTL time.Duration `koanf:"ttl"`
	// Leeway 为校验时允许的时钟偏差，默认 30s。
	Leeway time.Duration `koanf:"leeway"`
}

// DefaultUserTokenConfig 返回默认配置。
func DefaultUserTokenConfig() UserTokenConfig {
	return UserTokenConfig{Issuer: "starling", Audience: "iot-api", TTL: 15 * time.Minute, Leeway: 30 * time.Second}
}

func (c UserTokenConfig) spec() tokenSpec {
	return tokenSpec{typ: typUserAccess, issuer: c.Issuer, audience: c.Audience, leeway: c.Leeway}
}

func (c UserTokenConfig) validate() error {
	if c.Issuer == "" || c.Audience == "" || c.TTL <= 0 || c.Leeway < 0 {
		return errors.New("authn: 用户令牌配置的 issuer、audience 不能为空，ttl 必须为正数")
	}
	return nil
}

// UserTokenIssuer 签发用户访问令牌（iam 使用）。可并发使用。
type UserTokenIssuer struct {
	cfg  UserTokenConfig
	keys *KeySet
	clk  clock.Clock
	ids  idgen.Generator
}

// NewUserTokenIssuer 创建用户令牌签发器；keys 必须包含签名密钥。
func NewUserTokenIssuer(cfg UserTokenConfig, keys *KeySet, clk clock.Clock, ids idgen.Generator,
) (*UserTokenIssuer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if keys == nil || keys.SigningKeyID() == "" {
		return nil, errors.New("authn: 用户令牌签发器需要签名密钥")
	}
	return &UserTokenIssuer{cfg: cfg, keys: keys, clk: clk, ids: ids}, nil
}

// Issue 按 c 中的用户信息签发令牌，返回令牌与补全了 jti / iss / aud / iat / exp 的声明。
// OrgIDs 超过 MaxOrgIDs 时拒绝签发（令牌只放数据范围的根部门，不放展开结果）。
func (i *UserTokenIssuer) Issue(c UserClaims) (string, *UserClaims, error) {
	if c.Subject == "" || (c.TenantID == "" && !c.PlatformAdmin) {
		return "", nil, errNoSubject
	}
	if len(c.OrgIDs) > MaxOrgIDs {
		return "", nil, errTooManyOrgs
	}
	now := i.clk.Now().UTC()
	u := &userJWT{
		RegisteredClaims: registered(i.cfg.spec(), c.Subject, i.ids.New().String(), now, i.cfg.TTL),
		TenantID:         c.TenantID, SessionID: c.SessionID,
		Roles: slices.Clone(c.Roles), DataScope: c.DataScope, OrgIDs: slices.Clone(c.OrgIDs),
		PermVersion: c.PermVersion, UserVersion: c.UserVersion, AMR: slices.Clone(c.AMR),
		PlatformAdmin: c.PlatformAdmin,
	}
	tok, err := signToken(i.keys, typUserAccess, u)
	if err != nil {
		return "", nil, err
	}
	return tok, u.claims(), nil
}

// UserTokenVerifier 校验用户访问令牌（apigw 与 push 使用）。可并发使用。
type UserTokenVerifier struct {
	cfg      UserTokenConfig
	resolver KeyResolver
	clk      clock.Clock
}

// NewUserTokenVerifier 创建用户令牌校验器；resolver 通常为 RemoteJWKS。
func NewUserTokenVerifier(cfg UserTokenConfig, resolver KeyResolver, clk clock.Clock) (*UserTokenVerifier, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if resolver == nil {
		return nil, errors.New("authn: 用户令牌校验器需要 KeyResolver")
	}
	return &UserTokenVerifier{cfg: cfg, resolver: resolver, clk: clk}, nil
}

// Verify 校验令牌并返回声明。过期返回 ErrTokenExpired，其他校验失败返回 ErrTokenInvalid；
// 会话吊销与权限版本由调用方（apigw 与 push）另行检查。
//
// 令牌寿命：缺 iat 或 exp、或 exp − iat 超过 cfg.TTL 的令牌一律无效。吊销条目只保留到「最长寿命 + 时钟偏差」，
// 寿命更长的令牌可能在吊销条目过期后仍然有效（ADR-0031）。签发方把 iat 与 exp 截断到整秒，不需要额外余量。
func (v *UserTokenVerifier) Verify(ctx context.Context, token string) (*UserClaims, error) {
	var u userJWT
	if _, err := parseToken(ctx, token, v.cfg.spec(), v.resolver, v.clk, &u); err != nil {
		return nil, err
	}
	if u.Subject == "" || (u.TenantID == "" && !u.PlatformAdmin) {
		return nil, ErrTokenInvalid.WithCause(errors.New("authn: 令牌缺少 sub 或 tid"))
	}
	if u.IssuedAt == nil || u.ExpiresAt == nil {
		return nil, ErrTokenInvalid.WithCause(errors.New("authn: 令牌缺少 iat 或 exp"))
	}
	if life := u.ExpiresAt.Sub(u.IssuedAt.Time); life > v.cfg.TTL {
		return nil, ErrTokenInvalid.WithCause(fmt.Errorf("authn: 令牌寿命 %s 超过上限 %s", life, v.cfg.TTL))
	}
	return u.claims(), nil
}
