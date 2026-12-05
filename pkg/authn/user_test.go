package authn

import (
	"context"
	"crypto/ed25519"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

type userEnv struct {
	clk      *clock.Fake
	keys     *KeySet
	issuer   *UserTokenIssuer
	verifier *UserTokenVerifier
}

func newUserEnv(t *testing.T) userEnv {
	t.Helper()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	iss, err := NewUserTokenIssuer(DefaultUserTokenConfig(), ks, clk, idgen.V7{})
	require.NoError(t, err)
	ver, err := NewUserTokenVerifier(DefaultUserTokenConfig(), ks, clk)
	require.NoError(t, err)
	return userEnv{clk: clk, keys: ks, issuer: iss, verifier: ver}
}

func sampleUser() UserClaims {
	return UserClaims{
		Subject: "u1", TenantID: "t1", SessionID: "s1", Roles: []string{"admin"},
		DataScope: principal.ScopeOrgAndBelow, OrgIDs: []string{"o1"}, PermVersion: 7, UserVersion: 4,
		AMR: []string{"pwd", "otp"},
	}
}

func TestUserTokenRoundTrip(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	tok, issued, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)
	assert.NotEmpty(t, issued.ID)
	assert.Equal(t, testStart.Add(15*time.Minute), issued.ExpiresAt)

	got, err := e.verifier.Verify(t.Context(), tok)
	require.NoError(t, err)
	assert.Equal(t, issued, got)
	assert.Equal(t, "starling", got.Issuer)
	assert.Equal(t, []string{"iot-api"}, got.Audience)
	assert.Equal(t, testStart, got.IssuedAt)

	p := got.Principal()
	assert.Equal(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: "t1", Roles: []string{"admin"},
		DataScope: principal.ScopeOrgAndBelow, OrgIDs: []string{"o1"}, SessionID: "s1", PermVersion: 7,
	}, p)

	// 头部带 kid 与 typ
	parsed, _, err := jwt.NewParser().ParseUnverified(tok, jwt.MapClaims{})
	require.NoError(t, err)
	assert.Equal(t, e.keys.SigningKeyID(), parsed.Header["kid"])
	assert.Equal(t, "at+jwt", parsed.Header["typ"])
	assert.Equal(t, "EdDSA", parsed.Header["alg"])

	// 平台管理员可以不带租户
	admin := UserClaims{Subject: "root", PlatformAdmin: true}
	tok, _, err = e.issuer.Issue(admin)
	require.NoError(t, err)
	got, err = e.verifier.Verify(t.Context(), tok)
	require.NoError(t, err)
	assert.True(t, got.PlatformAdmin)

	_, _, err = e.issuer.Issue(UserClaims{Subject: "u1"})
	require.Error(t, err, "普通用户必须带租户")
}

func TestUserTokenExpiryAndLeeway(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	tok, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)

	e.clk.Advance(15*time.Minute + 29*time.Second)
	_, err = e.verifier.Verify(t.Context(), tok)
	require.NoError(t, err, "在 leeway 内")

	e.clk.Advance(2 * time.Second)
	_, err = e.verifier.Verify(t.Context(), tok)
	require.ErrorIs(t, err, ErrTokenExpired)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestUserTokenRejects(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	good, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)

	otherKey := mustKey(t)
	otherKS, err := NewKeySet(&otherKey)
	require.NoError(t, err)
	foreign, err := NewUserTokenIssuer(DefaultUserTokenConfig(), otherKS, e.clk, idgen.V7{})
	require.NoError(t, err)
	foreignTok, _, err := foreign.Issue(sampleUser())
	require.NoError(t, err)

	cfg := DefaultUserTokenConfig()
	cfg.Audience = "other"
	wrongAud, err := NewUserTokenIssuer(cfg, e.keys, e.clk, idgen.V7{})
	require.NoError(t, err)
	wrongAudTok, _, err := wrongAud.Issue(sampleUser())
	require.NoError(t, err)

	cfg = DefaultUserTokenConfig()
	cfg.Issuer = "evil"
	wrongIss, err := NewUserTokenIssuer(cfg, e.keys, e.clk, idgen.V7{})
	require.NoError(t, err)
	wrongIssTok, _, err := wrongIss.Issue(sampleUser())
	require.NoError(t, err)

	pti, err := NewPrincipalTokenIssuer(DefaultPrincipalTokenConfig(), e.keys, e.clk, idgen.V7{})
	require.NoError(t, err)
	u := sampleUser()
	principalTok, _, err := pti.Issue(u.Principal())
	require.NoError(t, err)

	k, err := e.keys.signingKey()
	require.NoError(t, err)
	tests := []struct {
		name  string
		token string
	}{
		{name: "empty", token: ""},
		{name: "garbage", token: "a.b.c"},
		{name: "too_long", token: strings.Repeat("a", maxTokenBytes+1)},
		{name: "tampered", token: tamper(good, len(good)-10)},
		{name: "unknown_kid", token: foreignTok},
		{name: "wrong_audience", token: wrongAudTok},
		{name: "wrong_issuer", token: wrongIssTok},
		{name: "principal_token", token: principalTok},
		{name: "alg_none", token: signWith(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType,
			map[string]any{"kid": k.ID, "typ": "at+jwt"}, validUserMap())},
		{name: "hs256", token: signWith(t, jwt.SigningMethodHS256, []byte(k.Public().Key),
			map[string]any{"kid": k.ID, "typ": "at+jwt"}, validUserMap())},
		{name: "no_kid", token: signWith(t, jwt.SigningMethodEdDSA, k.PrivateKey,
			map[string]any{"typ": "at+jwt"}, validUserMap())},
		{name: "no_exp", token: signWith(t, jwt.SigningMethodEdDSA, k.PrivateKey,
			map[string]any{"kid": k.ID, "typ": "at+jwt"}, without(validUserMap(), "exp"))},
		{name: "no_tenant", token: signWith(t, jwt.SigningMethodEdDSA, k.PrivateKey,
			map[string]any{"kid": k.ID, "typ": "at+jwt"}, without(validUserMap(), "tid"))},
		{name: "future_iat", token: signWith(t, jwt.SigningMethodEdDSA, k.PrivateKey,
			map[string]any{"kid": k.ID, "typ": "at+jwt"},
			with(validUserMap(), "iat", testStart.Add(time.Hour).Unix()))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := e.verifier.Verify(t.Context(), tt.token)
			assert.ErrorIs(t, err, ErrTokenInvalid)
		})
	}
}

// TestUserTokenLifetime 校验令牌寿命：exp − iat 不得超过校验方的 TTL，缺 iat 视为无效。
func TestUserTokenLifetime(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	k, err := e.keys.signingKey()
	require.NoError(t, err)
	ttl := DefaultUserTokenConfig().TTL
	header := map[string]any{"kid": k.ID, "typ": "at+jwt"}
	tests := []struct {
		name    string
		claims  jwt.MapClaims
		wantErr error
	}{
		{name: "寿命等于 TTL", claims: with(validUserMap(), "exp", testStart.Add(ttl).Unix())},
		{
			name: "寿命为 TTL + 1s", claims: with(validUserMap(), "exp", testStart.Add(ttl+time.Second).Unix()),
			wantErr: ErrTokenInvalid,
		},
		{name: "缺 iat", claims: without(validUserMap(), "iat"), wantErr: ErrTokenInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := e.verifier.Verify(t.Context(), signWith(t, jwt.SigningMethodEdDSA, k.PrivateKey, header, tt.claims))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, ttl, got.ExpiresAt.Sub(got.IssuedAt))
		})
	}
}

func TestUserTokenLifetimeOfIssuedToken(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	// 签发方把 iat 与 exp 截断到整秒：非整秒时刻签发的令牌寿命仍恰为 TTL，校验通过。
	e.clk.Set(testStart.Add(1500 * time.Millisecond))
	tok, claims, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)
	assert.Equal(t, DefaultUserTokenConfig().TTL, claims.ExpiresAt.Sub(claims.IssuedAt))
	_, err = e.verifier.Verify(t.Context(), tok)
	require.NoError(t, err)
}

func validUserMap() jwt.MapClaims {
	return jwt.MapClaims{
		"iss": "starling", "aud": "iot-api", "sub": "u1", "tid": "t1",
		"iat": testStart.Unix(), "exp": testStart.Add(time.Minute).Unix(),
	}
}

func without(m jwt.MapClaims, key string) jwt.MapClaims {
	delete(m, key)
	return m
}

func with(m jwt.MapClaims, key string, v any) jwt.MapClaims {
	m[key] = v
	return m
}

func signWith(t *testing.T, method jwt.SigningMethod, key any, header map[string]any, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	for k, v := range header {
		tok.Header[k] = v
	}
	s, err := tok.SignedString(key)
	require.NoError(t, err)
	return s
}

func TestUserTokenKeyRotation(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	oldKID := e.keys.SigningKeyID()
	oldTok, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)

	require.NoError(t, e.keys.Rotate(mustKey(t)))
	newTok, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)
	for _, tok := range []string{oldTok, newTok} {
		_, err := e.verifier.Verify(t.Context(), tok)
		require.NoError(t, err)
	}
	require.NoError(t, e.keys.Retire(oldKID))
	_, err = e.verifier.Verify(t.Context(), oldTok)
	require.ErrorIs(t, err, ErrTokenInvalid, "退役密钥签发的令牌失效")
	_, err = e.verifier.Verify(t.Context(), newTok)
	require.NoError(t, err)
}

func TestUserTokenWithRemoteJWKS(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	srv := &jwksServer{}
	srv.set(e.keys, 200, nil)
	remote := newRemote(t, srv, e.clk)
	v, err := NewUserTokenVerifier(DefaultUserTokenConfig(), remote, e.clk)
	require.NoError(t, err)
	tok, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)
	_, err = v.Verify(t.Context(), tok)
	require.NoError(t, err)

	// JWKS 不可用：返回基础设施错误而不是令牌无效
	srv2 := &jwksServer{}
	srv2.set(nil, 503, nil)
	v2, err := NewUserTokenVerifier(DefaultUserTokenConfig(), newRemote(t, srv2, e.clk), e.clk)
	require.NoError(t, err)
	_, err = v2.Verify(t.Context(), tok)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "err=%v", err)
}

// resolverFunc 让测试自定义 KeyResolver 的返回。
type resolverFunc func(ctx context.Context, kid string) (ed25519.PublicKey, error)

func (f resolverFunc) PublicKey(ctx context.Context, kid string) (ed25519.PublicKey, error) {
	return f(ctx, kid)
}

func TestUserTokenResolverErrorClassification(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	tok, _, err := e.issuer.Issue(sampleUser())
	require.NoError(t, err)
	tests := []struct {
		name    string
		err     error
		wantErr func(t *testing.T, err error)
	}{
		{name: "plain_error_unavailable", err: errors.New("boom"), wantErr: func(t *testing.T, err error) {
			t.Helper()
			assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "err=%v", err)
		}},
		{
			name: "errorx_passthrough", err: errorx.PermissionDenied(errorx.ReasonPermissionDenied, "x"),
			wantErr: func(t *testing.T, err error) {
				t.Helper()
				assert.True(t, errorx.IsCode(err, errorx.CodePermissionDenied), "err=%v", err)
			},
		},
		{name: "context_passthrough", err: context.DeadlineExceeded, wantErr: func(t *testing.T, err error) {
			t.Helper()
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}},
		{name: "not_found_invalid", err: ErrKeyNotFound, wantErr: func(t *testing.T, err error) {
			t.Helper()
			require.ErrorIs(t, err, ErrTokenInvalid)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			v, err := NewUserTokenVerifier(DefaultUserTokenConfig(),
				resolverFunc(func(context.Context, string) (ed25519.PublicKey, error) { return nil, tt.err }), e.clk)
			require.NoError(t, err)
			_, err = v.Verify(t.Context(), tok)
			tt.wantErr(t, err)
		})
	}
}

func TestUserTokenConfigValidation(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	k := mustKey(t)
	ks, err := NewKeySet(&k)
	require.NoError(t, err)
	verifyOnly, err := NewKeySet(nil, k.Public())
	require.NoError(t, err)

	_, err = NewUserTokenIssuer(UserTokenConfig{}, ks, clk, idgen.V7{})
	require.Error(t, err)
	_, err = NewUserTokenIssuer(DefaultUserTokenConfig(), verifyOnly, clk, idgen.V7{})
	require.Error(t, err)
	_, err = NewUserTokenVerifier(UserTokenConfig{}, ks, clk)
	require.Error(t, err)
	_, err = NewUserTokenVerifier(DefaultUserTokenConfig(), nil, clk)
	require.Error(t, err)
}

func jwtEdDSA() jwt.SigningMethod { return jwt.SigningMethodEdDSA }

// tamper 替换 token 中第 i 个字符（选择与原字符不同的 base64url 字符）。
func tamper(token string, i int) string {
	c := byte('A')
	if token[i] == 'A' {
		c = 'B'
	}
	return token[:i] + string(c) + token[i+1:]
}
