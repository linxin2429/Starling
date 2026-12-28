//go:build integration

package testutil

import (
	"testing"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Signer 是一个内部主体令牌签发方（测试中模拟 apigw 与下游服务，ADR-0027）。
type Signer struct {
	// Key 为签名密钥（kid 为 JWK 指纹）。
	Key authn.SigningKey
	// Verifier 为在 alarm 的 principal_token.keys 中登记的公钥与签发策略。
	Verifier authn.VerifierKeyConfig
	issuer   *authn.PrincipalTokenIssuer
}

// NewSigner 创建签发方：service 为登记的服务名，types 为允许签发的主体类型（user / app / service），
// audience 为令牌受众（发往 alarm 为 iot-internal）。
func NewSigner(t *testing.T, service string, types []string, audience string) *Signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	if err != nil {
		t.Fatal(err)
	}
	ks, err := authn.NewKeySet(&k)
	if err != nil {
		t.Fatal(err)
	}
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	iss, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	if err != nil {
		t.Fatal(err)
	}
	return &Signer{
		Key: k, issuer: iss,
		Verifier: authn.VerifierKeyConfig{PublicKey: string(pub), Service: service, PrincipalTypes: types},
	}
}

// Token 为主体 p 签发内部主体令牌。
func (s *Signer) Token(t *testing.T, p *principal.Principal) string {
	t.Helper()
	tok, _, err := s.issuer.Issue(p)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}
