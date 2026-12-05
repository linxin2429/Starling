package server

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/conf"
)

// TestOpenInfraShortPrincipalTTL 验证 principal_token.ttl ≤ 15s（配置允许的 (0, 60s]）时装配成功：iam_internal 连接复用
// openTokens 建立的令牌源（提前刷新取 min(15s, ttl/4)），不再另建固定提前 15s 的令牌源。openInfra 只建客户端、不连通依赖。
func TestOpenInfraShortPrincipalTTL(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	cfg := conf.DefaultConfig()
	cfg.JWKS.URL = "http://127.0.0.1:1/.well-known/jwks.json"
	cfg.NATS.Servers = []string{"nats://127.0.0.1:1"}
	cfg.PrincipalToken.Keys = map[string]conf.SigningKeyConfig{"apigwdev1": {PrivateKey: string(pem)}}
	cfg.PrincipalToken.TTL = 10 * time.Second
	require.NoError(t, cfg.Validate())

	a, err := app.New(ctx, cfg.App, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, a.Close(ctx)) })
	in, err := openInfra(a, &cfg)
	require.NoError(t, err)
	require.NotNil(t, in.iamInternal)

	tok, err := in.serviceTokens[authn.AudienceInternalIAM].Token(ctx)
	require.NoError(t, err)
	vc := authn.DefaultPrincipalTokenConfig()
	vc.Audience = authn.AudienceInternalIAM
	v, err := authn.NewPrincipalTokenVerifier(vc, in.keys, a.Clock())
	require.NoError(t, err)
	p, err := v.VerifyPrincipalToken(ctx, tok)
	require.NoError(t, err, "令牌受众须为 iot-internal-iam")
	assert.Equal(t, principal.TypeService, p.Type)
	assert.Equal(t, conf.Name, p.ID)
}
