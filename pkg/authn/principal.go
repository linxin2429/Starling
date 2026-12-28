package authn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/golang-jwt/jwt/v5"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// PrincipalTokenConfig 是内部主体令牌配置。签发方与校验方的 Issuer、Audience 必须一致。
type PrincipalTokenConfig struct {
	// Issuer 为签发方（iss），默认 starling。
	Issuer string `koanf:"issuer"`
	// Audience 为受众（aud），默认 iot-internal。
	Audience string `koanf:"audience"`
	// TTL 为有效期，默认 60s（设计文档 §6 apigw）。
	TTL time.Duration `koanf:"ttl"`
	// Leeway 为校验时允许的时钟偏差，默认 5s。
	Leeway time.Duration `koanf:"leeway"`
}

// AudienceInternalIAM 是发往 iam 的内部主体令牌受众（iam 专用，ADR-0027）：iam 只接受该受众，
// 其他服务使用默认受众 iot-internal，grpcx 透传给业务服务的令牌因此不能被重放到 iam。
const AudienceInternalIAM = "iot-internal-iam"

// DefaultPrincipalTokenConfig 返回默认配置。
func DefaultPrincipalTokenConfig() PrincipalTokenConfig {
	return PrincipalTokenConfig{
		Issuer: "starling", Audience: "iot-internal", TTL: time.Minute, Leeway: 5 * time.Second,
	}
}

func (c PrincipalTokenConfig) spec() tokenSpec {
	return tokenSpec{typ: typPrincipal, issuer: c.Issuer, audience: c.Audience, leeway: c.Leeway}
}

func (c PrincipalTokenConfig) validate() error {
	if c.Issuer == "" || c.Audience == "" || c.TTL <= 0 || c.Leeway < 0 {
		return errors.New("authn: 主体令牌配置的 issuer、audience 不能为空，ttl 必须为正数")
	}
	return nil
}

// principalJWT 是内部主体令牌在 JWT 中的编码形式；sub 为主体 ID。
type principalJWT struct {
	jwt.RegisteredClaims
	Type          principal.Type      `json:"pt"`
	Name          string              `json:"name,omitempty"`
	TenantID      string              `json:"tid,omitempty"`
	HomeTenantID  string              `json:"htid,omitempty"`
	PlatformAdmin bool                `json:"padm,omitempty"`
	Roles         []string            `json:"roles,omitempty"`
	DataScope     principal.DataScope `json:"ds,omitempty"`
	OrgIDs        []string            `json:"orgs,omitempty"`
	Scopes        []string            `json:"scopes,omitempty"`
	AccessKeyRef  string              `json:"ak_ref,omitempty"`
	AppRevision   int64               `json:"app_rev,omitzero"`
	SessionID     string              `json:"sid,omitempty"`
	PermVersion   int64               `json:"pv,omitempty"`
}

// validatePrincipal 校验主体：类型已知、ID 非空；除内部服务与平台管理员外必须带租户。
func validatePrincipal(p *principal.Principal) error {
	if p == nil || p.ID == "" {
		return errors.New("authn: 主体 ID 不能为空")
	}
	if !validAppBinding(p) {
		return errors.New("authn: 应用密钥引用和应用修订必须由本租户应用主体成对携带")
	}
	switch p.Type {
	case principal.TypeUser, principal.TypeApp, principal.TypeDevice:
		if p.TenantID == "" && !p.PlatformAdmin {
			return fmt.Errorf("authn: %s 主体必须携带租户", p.Type)
		}
		return nil
	case principal.TypeService:
		return nil
	default:
		return fmt.Errorf("authn: 未知的主体类型 %d", p.Type)
	}
}

// P2 旧 APP 令牌允许两个声明同时缺席，新增的持续授权接口在复核时要求二者齐全。
func validAppBinding(p *principal.Principal) bool {
	if p.AccessKeyRef == "" && p.AppRevision == 0 {
		return true
	}
	key, err := uuid.Parse(p.AccessKeyRef)
	return p.Type == principal.TypeApp && !p.PlatformAdmin && p.HomeTenantID == "" && p.AppRevision > 0 &&
		err == nil && key != uuid.Nil() && key.String() == p.AccessKeyRef
}

// PrincipalTokenIssuer 把已认证的调用主体签为短期内部令牌（apigw、接入层与需要服务身份的服务使用）。可并发使用。
type PrincipalTokenIssuer struct {
	cfg  PrincipalTokenConfig
	keys *KeySet
	clk  clock.Clock
	ids  idgen.Generator
}

// NewPrincipalTokenIssuer 创建主体令牌签发器；keys 必须包含签名密钥。
func NewPrincipalTokenIssuer(cfg PrincipalTokenConfig, keys *KeySet, clk clock.Clock, ids idgen.Generator,
) (*PrincipalTokenIssuer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if keys == nil || keys.SigningKeyID() == "" {
		return nil, errors.New("authn: 主体令牌签发器需要签名密钥")
	}
	return &PrincipalTokenIssuer{cfg: cfg, keys: keys, clk: clk, ids: ids}, nil
}

// Issue 签发主体令牌，返回令牌与过期时间。
func (i *PrincipalTokenIssuer) Issue(p *principal.Principal) (string, time.Time, error) {
	if err := validatePrincipal(p); err != nil {
		return "", time.Time{}, err
	}
	now := i.clk.Now().UTC()
	c := &principalJWT{
		RegisteredClaims: registered(i.cfg.spec(), p.ID, i.ids.New().String(), now, i.cfg.TTL),
		Type:             p.Type, Name: p.Name, TenantID: p.TenantID, HomeTenantID: p.HomeTenantID,
		PlatformAdmin: p.PlatformAdmin, Roles: slices.Clone(p.Roles), DataScope: p.DataScope,
		OrgIDs: slices.Clone(p.OrgIDs), Scopes: slices.Clone(p.Scopes), SessionID: p.SessionID,
		PermVersion: p.PermVersion, AccessKeyRef: p.AccessKeyRef, AppRevision: p.AppRevision,
	}
	tok, err := signToken(i.keys, typPrincipal, c)
	if err != nil {
		return "", time.Time{}, err
	}
	return tok, numericTime(c.ExpiresAt), nil
}

// KeyPolicy 是一把内部令牌验签密钥（kid）允许签发的主体（ADR-0027）：每个签发方持有独立的 kid，
// 被攻破的业务服务只能以自身服务身份签发令牌，不能伪造用户、应用或其他服务。
type KeyPolicy struct {
	// Service 为持有该 kid 私钥的签发方服务名（如 apigw、device）；SERVICE 主体的 sub 必须等于它。
	Service string
	// Types 为该 kid 允许签发的主体类型；apigw 为 USER / APP / SERVICE，业务服务只有 SERVICE。
	Types []principal.Type
}

// allows 判断主体是否符合策略。
func (k KeyPolicy) allows(p *principal.Principal) error {
	if !slices.Contains(k.Types, p.Type) {
		return fmt.Errorf("authn: 签发方 %s 不允许签发 %s 主体", k.Service, p.Type)
	}
	if p.Type == principal.TypeService && p.ID != k.Service {
		return fmt.Errorf("authn: 签发方 %s 不能签发服务主体 %s", k.Service, p.ID)
	}
	return nil
}

// VerifierOption 定制 PrincipalTokenVerifier。
type VerifierOption func(*PrincipalTokenVerifier)

// WithKeyPolicies 按 kid 限定主体类型与服务名（N-4）：配置后未登记的 kid 一律拒绝，
// 校验通过的主体的 IssuedBy 填为 kid 登记的服务名。未配置时不做 kid 绑定（P0 行为）。
func WithKeyPolicies(policies map[string]KeyPolicy) VerifierOption {
	return func(v *PrincipalTokenVerifier) {
		v.policies = make(map[string]KeyPolicy, len(policies))
		for kid, kp := range policies {
			v.policies[kid] = KeyPolicy{Service: kp.Service, Types: slices.Clone(kp.Types)}
		}
	}
}

// PrincipalTokenVerifier 校验内部主体令牌，实现 grpcx.TokenVerifier。可并发使用。
type PrincipalTokenVerifier struct {
	cfg      PrincipalTokenConfig
	resolver KeyResolver
	clk      clock.Clock
	policies map[string]KeyPolicy // nil 表示不做 kid 绑定
}

var _ grpcx.TokenVerifier = (*PrincipalTokenVerifier)(nil)

// NewPrincipalTokenVerifier 创建主体令牌校验器。
func NewPrincipalTokenVerifier(cfg PrincipalTokenConfig, resolver KeyResolver, clk clock.Clock,
	opts ...VerifierOption,
) (*PrincipalTokenVerifier, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if resolver == nil {
		return nil, errors.New("authn: 主体令牌校验器需要 KeyResolver")
	}
	v := &PrincipalTokenVerifier{cfg: cfg, resolver: resolver, clk: clk}
	for _, o := range opts {
		o(v)
	}
	for kid, kp := range v.policies {
		if kid == "" || kp.Service == "" || len(kp.Types) == 0 {
			return nil, fmt.Errorf("authn: kid 策略 %q 的服务名与主体类型不能为空", kid)
		}
	}
	return v, nil
}

// VerifyPrincipalToken 校验令牌并还原调用主体。过期返回 ErrTokenExpired，其他失败（含 kid 策略不符）返回 ErrTokenInvalid。
func (v *PrincipalTokenVerifier) VerifyPrincipalToken(ctx context.Context, token string) (*principal.Principal, error) {
	var c principalJWT
	kid, err := parseToken(ctx, token, v.cfg.spec(), v.resolver, v.clk, &c)
	if err != nil {
		return nil, err
	}
	p := &principal.Principal{
		Type: c.Type, ID: c.Subject, Name: c.Name, TenantID: c.TenantID, HomeTenantID: c.HomeTenantID,
		PlatformAdmin: c.PlatformAdmin, Roles: c.Roles, DataScope: c.DataScope, OrgIDs: c.OrgIDs, Scopes: c.Scopes,
		SessionID: c.SessionID, PermVersion: c.PermVersion, AccessKeyRef: c.AccessKeyRef, AppRevision: c.AppRevision,
	}
	if err := validatePrincipal(p); err != nil {
		return nil, ErrTokenInvalid.WithCause(err)
	}
	if v.policies != nil {
		kp, ok := v.policies[kid]
		if !ok {
			return nil, ErrTokenInvalid.WithCause(fmt.Errorf("authn: kid %q 未登记签发策略", kid))
		}
		if err := kp.allows(p); err != nil {
			return nil, ErrTokenInvalid.WithCause(err)
		}
		p.IssuedBy = kp.Service
	}
	return p, nil
}

// ServiceTokenSource 提供服务身份令牌，实现 grpcx.TokenSource：后台任务等没有上游主体的调用使用它。
// 令牌缓存复用，距过期不足 RefreshBefore 时才重新签发。可并发使用。
type ServiceTokenSource struct {
	issuer        *PrincipalTokenIssuer
	principal     *principal.Principal
	refreshBefore time.Duration

	mu        sync.Mutex
	token     string    // 由 mu 保护
	expiresAt time.Time // 由 mu 保护
}

var _ grpcx.TokenSource = (*ServiceTokenSource)(nil)

// DefaultServiceTokenRefreshBefore 是服务身份令牌的默认提前刷新时长。
const DefaultServiceTokenRefreshBefore = 15 * time.Second

// NewServiceTokenSource 创建服务身份令牌源，主体为 {Type: Service, ID: service, Name: service}。
// refreshBefore 必须小于令牌有效期。
func NewServiceTokenSource(issuer *PrincipalTokenIssuer, service string, refreshBefore time.Duration,
) (*ServiceTokenSource, error) {
	if issuer == nil || service == "" {
		return nil, errors.New("authn: 服务身份令牌源需要签发器与服务名")
	}
	if refreshBefore < 0 || refreshBefore >= issuer.cfg.TTL {
		return nil, fmt.Errorf("authn: 提前刷新时长 %s 必须在 [0, %s) 内", refreshBefore, issuer.cfg.TTL)
	}
	return &ServiceTokenSource{
		issuer:        issuer,
		principal:     &principal.Principal{Type: principal.TypeService, ID: service, Name: service},
		refreshBefore: refreshBefore,
	}, nil
}

// Token 返回有效的服务身份令牌。
func (s *ServiceTokenSource) Token(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token != "" && s.issuer.clk.Until(s.expiresAt) > s.refreshBefore {
		return s.token, nil
	}
	tok, exp, err := s.issuer.Issue(s.principal)
	if err != nil {
		return "", err
	}
	s.token, s.expiresAt = tok, exp
	return tok, nil
}
