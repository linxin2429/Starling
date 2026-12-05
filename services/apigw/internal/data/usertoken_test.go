package data_test

import (
	"context"
	"crypto/ed25519"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

var errJWKSDown = errors.New("jwks down")

// downKeys 是不可用的 JWKS：一律返回普通错误（authn 归类为 UNAVAILABLE）。
type downKeys struct{}

func (downKeys) PublicKey(context.Context, string) (ed25519.PublicKey, error) {
	return nil, errJWKSDown
}

func TestUserTokens(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	keys, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	clk := clock.NewFake(time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC))
	cfg := authn.DefaultUserTokenConfig()
	issuer, err := authn.NewUserTokenIssuer(cfg, keys, clk, idgen.V7{})
	require.NoError(t, err)
	tok, claims, err := issuer.Issue(authn.UserClaims{
		Subject: "u1", TenantID: "t1", SessionID: "s1", Roles: []string{"admin"}, DataScope: principal.ScopeAll,
		OrgIDs: []string{"d1"}, PermVersion: 4, UserVersion: 2, PlatformAdmin: true,
	})
	require.NoError(t, err)

	v, err := data.NewUserTokens(cfg, keys, clk)
	require.NoError(t, err)
	got, err := v.Verify(ctx, tok)
	require.NoError(t, err)
	assert.Equal(t, biz.UserToken{
		Subject: "u1", TenantID: "t1", SessionID: "s1", Roles: []string{"admin"}, DataScope: principal.ScopeAll,
		OrgIDs: []string{"d1"}, PermVersion: 4, UserVersion: 2, PlatformAdmin: true,
		IssuedAt: claims.IssuedAt, ExpiresAt: claims.ExpiresAt,
	}, got)

	_, err = v.Verify(ctx, "not-a-jwt")
	require.ErrorIs(t, err, biz.ErrTokenInvalid, "authn 的错误与 biz 哨兵按 reason 相等")

	clk.Advance(cfg.TTL + cfg.Leeway + time.Second)
	_, err = v.Verify(ctx, tok)
	require.ErrorIs(t, err, biz.ErrTokenExpired)

	// 校验方的 ttl 小于令牌寿命：按 TOKEN_INVALID 拒绝（设计第 5.1 节）
	short := cfg
	short.TTL = time.Minute
	vs, err := data.NewUserTokens(short, keys, clk)
	require.NoError(t, err)
	tok2, _, err := issuer.Issue(authn.UserClaims{Subject: "u1", TenantID: "t1"})
	require.NoError(t, err)
	_, err = vs.Verify(ctx, tok2)
	require.ErrorIs(t, err, biz.ErrTokenInvalid)

	// JWKS 不可用：UNAVAILABLE，并带 Retry-After 建议值（设计第 8.4 节）
	vd, err := data.NewUserTokens(cfg, downKeys{}, clk)
	require.NoError(t, err)
	_, err = vd.Verify(ctx, tok2)
	require.Error(t, err)
	assert.Equal(t, errorx.ReasonUnavailable, errorx.ReasonOf(err))
	assert.Equal(t, "1", errorx.From(err).Metadata()[biz.MetadataRetryAfterSeconds])
	assert.ErrorIs(t, err, errJWKSDown, "保留原始原因")

	_, err = data.NewUserTokens(cfg, nil, clk)
	require.Error(t, err)
	_, err = data.NewUserTokens(authn.UserTokenConfig{}, keys, clk)
	require.Error(t, err)
}
