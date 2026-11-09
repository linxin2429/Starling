package authn

import (
	"fmt"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

func TestUserTokenUserVersionAndOrgLimit(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	tok, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)
	got, err := e.verifier.Verify(t.Context(), tok)
	require.NoError(t, err)
	assert.Equal(t, int64(4), got.UserVersion)

	mc := jwt.MapClaims{}
	_, _, err = jwt.NewParser().ParseUnverified(tok, mc)
	require.NoError(t, err)
	assert.InDelta(t, 4, mc["uv"], 0)

	c := sampleUser()
	c.OrgIDs = make([]string, MaxOrgIDs)
	for i := range c.OrgIDs {
		c.OrgIDs[i] = fmt.Sprintf("o%d", i)
	}
	_, _, err = e.issuer.Issue(c)
	require.NoError(t, err, "恰好 50 个部门可以签发")
	c.OrgIDs = append(c.OrgIDs, "o50")
	_, _, err = e.issuer.Issue(c)
	require.ErrorIs(t, err, errTooManyOrgs)
}

// policyEnv 模拟两个签发方：apigw（可签 USER / APP / SERVICE(apigw)）与 device（只能签自身服务主体）。
type policyEnv struct {
	clk      *clock.Fake
	apigw    *PrincipalTokenIssuer
	device   *PrincipalTokenIssuer
	rogue    *PrincipalTokenIssuer // 公钥已发布但未登记策略
	verifier *PrincipalTokenVerifier
}

func newPolicyEnv(t *testing.T) policyEnv {
	t.Helper()
	clk := clock.NewFake(testStart)
	cfg := DefaultPrincipalTokenConfig()
	issuer := func(k SigningKey) *PrincipalTokenIssuer {
		ks, err := NewKeySet(&k)
		require.NoError(t, err)
		iss, err := NewPrincipalTokenIssuer(cfg, ks, clk, idgen.V7{})
		require.NoError(t, err)
		return iss
	}
	gw, dev, rogue := mustKey(t), mustKey(t), mustKey(t)
	verifyKeys, err := NewKeySet(nil, gw.Public(), dev.Public(), rogue.Public())
	require.NoError(t, err)
	ver, err := NewPrincipalTokenVerifier(cfg, verifyKeys, clk, WithKeyPolicies(map[string]KeyPolicy{
		gw.ID:  {Service: "apigw", Types: []principal.Type{principal.TypeUser, principal.TypeApp, principal.TypeService}},
		dev.ID: {Service: "device", Types: []principal.Type{principal.TypeService}},
	}))
	require.NoError(t, err)
	return policyEnv{clk: clk, apigw: issuer(gw), device: issuer(dev), rogue: issuer(rogue), verifier: ver}
}

func TestPrincipalTokenKeyPolicies(t *testing.T) {
	t.Parallel()
	e := newPolicyEnv(t)
	user := &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: "t1"}
	padm := &principal.Principal{
		Type: principal.TypeUser, ID: "root", TenantID: "t9", HomeTenantID: "platform", PlatformAdmin: true,
	}
	tests := []struct {
		name     string
		issuer   *PrincipalTokenIssuer
		p        *principal.Principal
		issuedBy string // 为空表示应被拒绝
	}{
		{name: "apigw 签用户", issuer: e.apigw, p: user, issuedBy: "apigw"},
		{name: "apigw 签代租户主体", issuer: e.apigw, p: padm, issuedBy: "apigw"},
		{
			name: "apigw 签自身服务", issuer: e.apigw, p: &principal.Principal{Type: principal.TypeService, ID: "apigw"},
			issuedBy: "apigw",
		},
		{name: "apigw 冒充其他服务", issuer: e.apigw, p: &principal.Principal{Type: principal.TypeService, ID: "iam"}},
		{
			name: "device 签自身服务", issuer: e.device,
			p: &principal.Principal{Type: principal.TypeService, ID: "device"}, issuedBy: "device",
		},
		{name: "device 伪造用户", issuer: e.device, p: user},
		{name: "device 伪造平台管理员", issuer: e.device, p: padm},
		{
			name: "device 冒充 apigw", issuer: e.device,
			p: &principal.Principal{Type: principal.TypeService, ID: "apigw"},
		},
		{name: "未登记的 kid", issuer: e.rogue, p: &principal.Principal{Type: principal.TypeService, ID: "rogue"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tok, _, err := tt.issuer.Issue(tt.p)
			require.NoError(t, err)
			got, err := e.verifier.VerifyPrincipalToken(t.Context(), tok)
			if tt.issuedBy == "" {
				require.ErrorIs(t, err, ErrTokenInvalid)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.issuedBy, got.IssuedBy)
			assert.Equal(t, tt.p.HomeTenantID, got.HomeTenantID)
			assert.Equal(t, tt.p.TenantID, got.TenantID)
		})
	}
}

func TestNewPrincipalTokenVerifierPolicyValidation(t *testing.T) {
	t.Parallel()
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	for name, pol := range map[string]map[string]KeyPolicy{
		"空 kid": {"": {Service: "a", Types: []principal.Type{principal.TypeService}}},
		"空服务名":  {k.ID: {Types: []principal.Type{principal.TypeService}}},
		"空主体类型": {k.ID: {Service: "a"}},
	} {
		_, err := NewPrincipalTokenVerifier(DefaultPrincipalTokenConfig(), ks, clock.Real(), WithKeyPolicies(pol))
		assert.Error(t, err, name)
	}
}

func TestNewVerifierKeys(t *testing.T) {
	t.Parallel()
	gw, dev := mustKey(t), mustKey(t)
	pem := func(k SigningKey) string {
		b, err := MarshalPublicKeyPEM(k.Public().Key)
		require.NoError(t, err)
		return string(b)
	}
	priv, err := gw.MarshalPEM()
	require.NoError(t, err)

	ks, pols, err := NewVerifierKeys(map[string]VerifierKeyConfig{
		"gw-1":  {PublicKey: pem(gw), Service: "apigw", PrincipalTypes: []string{"user", "app", "service", "user"}},
		"dev-1": {PublicKey: pem(dev), Service: "device", PrincipalTypes: []string{"service"}},
	})
	require.NoError(t, err)
	assert.Empty(t, ks.SigningKeyID(), "校验方只验签")
	_, err = ks.PublicKey(t.Context(), "gw-1")
	require.NoError(t, err)
	assert.Equal(t, KeyPolicy{
		Service: "apigw", Types: []principal.Type{principal.TypeUser, principal.TypeApp, principal.TypeService},
	}, pols["gw-1"], "重复的主体类型去重")
	assert.Equal(t, KeyPolicy{Service: "device", Types: []principal.Type{principal.TypeService}}, pols["dev-1"])

	for name, cfg := range map[string]map[string]VerifierKeyConfig{
		"空配置":      {},
		"私钥":       {"k": {PublicKey: string(priv), Service: "apigw", PrincipalTypes: []string{"user"}}},
		"公钥非法":     {"k": {PublicKey: "x", Service: "apigw", PrincipalTypes: []string{"user"}}},
		"缺服务名":     {"k": {PublicKey: pem(gw), PrincipalTypes: []string{"user"}}},
		"缺主体类型":    {"k": {PublicKey: pem(gw), Service: "apigw"}},
		"未知主体类型":   {"k": {PublicKey: pem(gw), Service: "apigw", PrincipalTypes: []string{"admin"}}},
		"kid 重复公钥": {"a": {PublicKey: pem(gw), Service: "x", PrincipalTypes: []string{"service"}}, "": {}},
	} {
		_, _, err := NewVerifierKeys(cfg)
		assert.Error(t, err, name)
	}
}
