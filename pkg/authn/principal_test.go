package authn

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

type principalEnv struct {
	clk      *clock.Fake
	keys     *KeySet
	issuer   *PrincipalTokenIssuer
	verifier *PrincipalTokenVerifier
}

func newPrincipalEnv(t *testing.T) principalEnv {
	t.Helper()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	iss, err := NewPrincipalTokenIssuer(DefaultPrincipalTokenConfig(), ks, clk, idgen.V7{})
	require.NoError(t, err)
	ver, err := NewPrincipalTokenVerifier(DefaultPrincipalTokenConfig(), ks, clk)
	require.NoError(t, err)
	return principalEnv{clk: clk, keys: ks, issuer: iss, verifier: ver}
}

func TestPrincipalTokenRoundTrip(t *testing.T) {
	t.Parallel()
	e := newPrincipalEnv(t)
	tests := []struct {
		name string
		p    *principal.Principal
	}{
		{name: "user", p: &principal.Principal{
			Type: principal.TypeUser, ID: "u1", Name: "张三", TenantID: "t1", Roles: []string{"admin", "ops"},
			DataScope: principal.ScopeCustom, OrgIDs: []string{"o1", "o2"}, SessionID: "s1", PermVersion: 3,
		}},
		{name: "app", p: &principal.Principal{
			Type: principal.TypeApp, ID: "AK123", TenantID: "t1", Scopes: []string{"device:device:read"},
		}},
		{name: "service", p: &principal.Principal{Type: principal.TypeService, ID: "rule", Name: "rule"}},
		{name: "device", p: &principal.Principal{Type: principal.TypeDevice, ID: "d1", TenantID: "t2"}},
		{name: "platform_admin", p: &principal.Principal{Type: principal.TypeUser, ID: "root", PlatformAdmin: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tok, exp, err := e.issuer.Issue(tt.p)
			require.NoError(t, err)
			assert.Equal(t, testStart.Add(time.Minute), exp)
			got, err := e.verifier.VerifyPrincipalToken(t.Context(), tok)
			require.NoError(t, err)
			assert.Equal(t, tt.p, got)
		})
	}
}

func TestPrincipalTokenValidation(t *testing.T) {
	t.Parallel()
	e := newPrincipalEnv(t)
	for name, p := range map[string]*principal.Principal{
		"nil":            nil,
		"no_id":          {Type: principal.TypeService},
		"unknown_type":   {Type: principal.TypeUnspecified, ID: "x"},
		"user_no_tenant": {Type: principal.TypeUser, ID: "u1"},
	} {
		_, _, err := e.issuer.Issue(p)
		assert.Error(t, err, name)
	}

	// 签名合法但主体非法：校验方拒绝
	k, err := e.keys.signingKey()
	require.NoError(t, err)
	tok := signWith(t, jwtEdDSA(), k.PrivateKey, map[string]any{"kid": k.ID, "typ": typPrincipal}, map[string]any{
		"iss": "iot-platform", "aud": "iot-internal", "sub": "x", "pt": 9,
		"iat": testStart.Unix(), "exp": testStart.Add(time.Minute).Unix(),
	})
	_, err = e.verifier.VerifyPrincipalToken(t.Context(), tok)
	require.ErrorIs(t, err, ErrTokenInvalid)

	// 用户访问令牌不能当作主体令牌
	ui, err := NewUserTokenIssuer(DefaultUserTokenConfig(), e.keys, e.clk, idgen.V7{})
	require.NoError(t, err)
	userTok, _, err := ui.Issue(sampleUser())
	require.NoError(t, err)
	_, err = e.verifier.VerifyPrincipalToken(t.Context(), userTok)
	require.ErrorIs(t, err, ErrTokenInvalid)

	// 过期
	tok, _, err = e.issuer.Issue(&principal.Principal{Type: principal.TypeService, ID: "rule"})
	require.NoError(t, err)
	e.clk.Advance(time.Minute + 6*time.Second)
	_, err = e.verifier.VerifyPrincipalToken(t.Context(), tok)
	require.ErrorIs(t, err, ErrTokenExpired)
}

func TestServiceTokenSource(t *testing.T) {
	t.Parallel()
	e := newPrincipalEnv(t)
	src, err := NewServiceTokenSource(e.issuer, "rule", DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)

	t1, err := src.Token(t.Context())
	require.NoError(t, err)
	p, err := e.verifier.VerifyPrincipalToken(t.Context(), t1)
	require.NoError(t, err)
	assert.Equal(t, &principal.Principal{Type: principal.TypeService, ID: "rule", Name: "rule"}, p)

	e.clk.Advance(44 * time.Second)
	t2, err := src.Token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, t1, t2, "剩余 16s，大于提前刷新时长，复用缓存")

	e.clk.Advance(2 * time.Second)
	t3, err := src.Token(t.Context())
	require.NoError(t, err)
	assert.NotEqual(t, t1, t3, "剩余 14s，重新签发")
	_, err = e.verifier.VerifyPrincipalToken(t.Context(), t3)
	require.NoError(t, err)

	_, err = NewServiceTokenSource(e.issuer, "", time.Second)
	require.Error(t, err)
	_, err = NewServiceTokenSource(e.issuer, "rule", time.Minute)
	require.Error(t, err, "提前刷新时长不能大于等于有效期")
	_, err = NewServiceTokenSource(nil, "rule", time.Second)
	require.Error(t, err)
}

func TestPrincipalTokenConfigValidation(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	verifyOnly, err := NewKeySet(nil, k.Public())
	require.NoError(t, err)
	_, err = NewPrincipalTokenIssuer(PrincipalTokenConfig{}, ks, clk, idgen.V7{})
	require.Error(t, err)
	_, err = NewPrincipalTokenIssuer(DefaultPrincipalTokenConfig(), verifyOnly, clk, idgen.V7{})
	require.Error(t, err)
	_, err = NewPrincipalTokenVerifier(PrincipalTokenConfig{}, ks, clk)
	require.Error(t, err)
	_, err = NewPrincipalTokenVerifier(DefaultPrincipalTokenConfig(), nil, clk)
	require.Error(t, err)
}
