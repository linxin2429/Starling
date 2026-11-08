package authn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// PrincipalTokenConfig 是内部主体令牌配置。签发方与校验方的 Issuer、Audience 必须一致。
type PrincipalTokenConfig struct {
	// Issuer 为签发方（iss），默认 iot-platform。
	Issuer string `koanf:"issuer"`
	// Audience 为受众（aud），默认 iot-internal。
	Audience string `koanf:"audience"`
	// TTL 为有效期，默认 60s（设计文档 §6 apigw）。
	TTL time.Duration `koanf:"ttl"`
	// Leeway 为校验时允许的时钟偏差，默认 5s。
	Leeway time.Duration `koanf:"leeway"`
}

// DefaultPrincipalTokenConfig 返回默认配置。
func DefaultPrincipalTokenConfig() PrincipalTokenConfig {
	return PrincipalTokenConfig{
		Issuer: "iot-platform", Audience: "iot-internal", TTL: time.Minute, Leeway: 5 * time.Second,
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
	PlatformAdmin bool                `json:"padm,omitempty"`
	Roles         []string            `json:"roles,omitempty"`
	DataScope     principal.DataScope `json:"ds,omitempty"`
	OrgIDs        []string            `json:"orgs,omitempty"`
	Scopes        []string            `json:"scopes,omitempty"`
	SessionID     string              `json:"sid,omitempty"`
	PermVersion   int64               `json:"pv,omitempty"`
}

// validatePrincipal 校验主体：类型已知、ID 非空；除内部服务与平台管理员外必须带租户。
func validatePrincipal(p *principal.Principal) error {
	if p == nil || p.ID == "" {
		return errors.New("authn: 主体 ID 不能为空")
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
		Type:             p.Type, Name: p.Name, TenantID: p.TenantID, PlatformAdmin: p.PlatformAdmin,
		Roles: slices.Clone(p.Roles), DataScope: p.DataScope, OrgIDs: slices.Clone(p.OrgIDs),
		Scopes: slices.Clone(p.Scopes), SessionID: p.SessionID, PermVersion: p.PermVersion,
	}
	tok, err := signToken(i.keys, typPrincipal, c)
	if err != nil {
		return "", time.Time{}, err
	}
	return tok, numericTime(c.ExpiresAt), nil
}

// PrincipalTokenVerifier 校验内部主体令牌，实现 grpcx.TokenVerifier。可并发使用。
type PrincipalTokenVerifier struct {
	cfg      PrincipalTokenConfig
	resolver KeyResolver
	clk      clock.Clock
}

var _ grpcx.TokenVerifier = (*PrincipalTokenVerifier)(nil)

// NewPrincipalTokenVerifier 创建主体令牌校验器。
func NewPrincipalTokenVerifier(cfg PrincipalTokenConfig, resolver KeyResolver, clk clock.Clock,
) (*PrincipalTokenVerifier, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if resolver == nil {
		return nil, errors.New("authn: 主体令牌校验器需要 KeyResolver")
	}
	return &PrincipalTokenVerifier{cfg: cfg, resolver: resolver, clk: clk}, nil
}

// VerifyPrincipalToken 校验令牌并还原调用主体。过期返回 ErrTokenExpired，其他失败返回 ErrTokenInvalid。
func (v *PrincipalTokenVerifier) VerifyPrincipalToken(ctx context.Context, token string) (*principal.Principal, error) {
	var c principalJWT
	if err := parseToken(ctx, token, v.cfg.spec(), v.resolver, v.clk, &c); err != nil {
		return nil, err
	}
	p := &principal.Principal{
		Type: c.Type, ID: c.Subject, Name: c.Name, TenantID: c.TenantID, PlatformAdmin: c.PlatformAdmin,
		Roles: c.Roles, DataScope: c.DataScope, OrgIDs: c.OrgIDs, Scopes: c.Scopes,
		SessionID: c.SessionID, PermVersion: c.PermVersion,
	}
	if err := validatePrincipal(p); err != nil {
		return nil, ErrTokenInvalid.WithCause(err)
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
