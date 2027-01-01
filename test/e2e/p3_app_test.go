//go:build e2e

package e2e

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"net/url"
	"os"
	"testing"
	"uuid"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/internal/subscriptionclient"
)

// 仅对当前场景在独立环境创建的资源注册清理。测试结束时 t.Context 已取消。
func (p tenantAPI) p3Cleanup(t *testing.T, method, resource string, in proto.Message) {
	t.Helper()
	ctx, done := context.WithTimeout(context.WithoutCancel(t.Context()), probeTimeout)
	defer done()
	headers := p.auth
	if p.cleanupSession != nil {
		headers = p.cleanupSession.auth()
	}
	reply, err := p.g.tryCall(ctx, method, "/api/v1/"+resource, in, headers)
	// 删除角色会递增租户权限版本。只对明确拒绝的清理请求刷新一次，后续回调沿用新令牌。
	if err == nil && p.cleanupSession != nil && reply.status == http.StatusUnauthorized &&
		reply.body.Reason == authn.ErrTokenRefreshRequired.Reason() {
		response, refreshErr := p.g.tryCall(ctx, http.MethodPost, "/api/v1/auth:refreshToken",
			&iamv1.RefreshTokenRequest{RefreshToken: p.cleanupSession.refresh}, nil)
		require.NoError(t, refreshErr)
		var refreshed iamv1.RefreshTokenResponse
		response.decodePrivate(t, &refreshed)
		tokens := refreshed.GetTokens()
		require.NotEmpty(t, tokens.GetAccessToken())
		require.NotEmpty(t, tokens.GetRefreshToken())
		*p.cleanupSession = userSession{access: tokens.GetAccessToken(), refresh: tokens.GetRefreshToken()}
		reply, err = p.g.tryCall(ctx, method, "/api/v1/"+resource, in, p.cleanupSession.auth())
	}
	if assert.NoError(t, err) {
		assert.Equal(t, 2, reply.status/100, "回收 %s 失败，HTTP %d %s", resource, reply.status, reply.body.Reason)
	}
}

// p3App 在当前租户创建受限应用，通过环境专用 CA 连接 HTTPS 和 WSS。密钥绝不写到磁盘。
func (p tenantAPI) p3App(t *testing.T, permissions ...string) (*iamv1.App, *subscriptionclient.Client) {
	t.Helper()
	env := requireEnv(t, "RULE_HTTPS_URL", "RULE_WS_URL", "RULE_CA_CERT")
	pem, err := os.ReadFile(env["RULE_CA_CERT"])
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(pem))
	code := "e2e_" + uuid.NewV4().String()[:8]
	var role iamv1.Role
	p.p3Post(t, "roles", &iamv1.Role{Code: code, DisplayName: "验收角色 " + code, DataScope: iamv1.DataScope_DATA_SCOPE_ALL, Permissions: permissions}, &role)
	t.Cleanup(func() {
		p.p3Cleanup(t, http.MethodDelete, role.GetName()+"?etag="+url.QueryEscape(role.GetEtag()), nil)
	})
	var app iamv1.App
	p.p3Post(t, "apps", &iamv1.App{DisplayName: "验收应用 " + code, Roles: []string{role.GetName()}}, &app)
	// force 回收该临时应用生成的 AK。应用可能在验证撤权时更新到新修订。
	t.Cleanup(func() {
		p.p3Cleanup(t, http.MethodDelete, app.GetName()+"?force=true&etag="+url.QueryEscape(app.GetEtag()), nil)
	})
	var key iamv1.AccessKey
	p.p3Post(t, app.GetName()+"/accessKeys", &iamv1.AccessKey{}, &key)
	signer, err := authn.NewAKSKSigner(key.GetAccessKeyId(), []byte(key.GetSecretAccessKey()), clock.Real())
	require.NoError(t, err)
	c, err := subscriptionclient.New(env["RULE_HTTPS_URL"], env["RULE_WS_URL"], roots, signer)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return &app, c
}

func p3AppDenied(t *testing.T, err error, code int, reason string) {
	t.Helper()
	failure, ok := errors.AsType[*subscriptionclient.Failure](err)
	require.True(t, ok, "应用请求应被拒绝，得到 %v", err)
	require.Equal(t, code, failure.Code)
	require.Equal(t, reason, failure.Reason)
}
