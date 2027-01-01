//go:build e2e

package e2e

import (
	"net"
	"net/http"
	"net/url"
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/protocol/tsl"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// 本地 SUB 流按明确租户白名单授权。校验种子身份后才允许增加本次用到的资源，不能回退到普通演示租户。
func (g *gateway) p3Subscriber(t *testing.T) tenantAPI {
	t.Helper()
	env := requireEnv(t, "RULE_SUB_TENANT_CODE", "RULE_SUB_TENANT_ID", "IAM_SEED_PASSWORD")
	require.Equal(t, "p3subscriber", env["RULE_SUB_TENANT_CODE"])
	require.Equal(t, "019ba570-0000-7000-8000-000000000001", env["RULE_SUB_TENANT_ID"])
	var login iamv1.LoginResponse
	g.login(t, env["RULE_SUB_TENANT_CODE"], "admin", env["IAM_SEED_PASSWORD"], nil).decodePrivate(t, &login)
	session := &userSession{access: login.GetTokens().GetAccessToken(), refresh: login.GetTokens().GetRefreshToken()}
	sub := tenantAPI{g: g, auth: session.auth(), cleanupSession: session}
	var account iamv1.Account
	sub.call(t, http.MethodGet, "/api/v1/account", nil).decodePrivate(t, &account)
	require.Equal(t, env["RULE_SUB_TENANT_CODE"], account.GetTenantCode())
	require.Equal(t, "tenants/"+env["RULE_SUB_TENANT_ID"], account.GetTenant())
	return sub
}

// 已发布产品不可删除。按规范物模型摘要复用专用产品，重跑不会逐次消耗产品配额。
// 复用只读取发布快照，不替换产品的访问策略、物模型、脚本或既有设备。
// 订阅用例要按报文日志核对每条成功上报，产品须开启调试（ADR-0054）。
func (p tenantAPI) p3SeedProduct(t *testing.T, kind, source string) *sdkTestProduct {
	t.Helper()
	model, err := tsl.Parse([]byte(source))
	require.NoError(t, err)
	canonical, err := model.Marshal()
	require.NoError(t, err)
	digest := tsl.Digest(canonical)
	label := "p3-e2e-debug-" + kind + "-" + digest[:12]
	query := url.Values{"filter": {"display_name = \"" + label + "\""}}
	var products productv1.ListProductsResponse
	p.call(t, http.MethodGet, "/api/v1/products?"+query.Encode(), nil).decodePrivate(t, &products)
	if len(products.GetProducts()) == 0 {
		return sdkCustomProduct(t, p, label, []byte(source), false, &productv1.RuntimeConfig{DebugEnabled: true})
	}
	require.Len(t, products.GetProducts(), 1)
	product := products.GetProducts()[0]
	require.Equal(t, label, product.GetDisplayName())
	require.Equal(t, productv1.Product_STATE_PUBLISHED, product.GetState())
	require.True(t, product.GetRuntime().GetDebugEnabled())
	require.Equal(t, productv1.DataFormat_DATA_FORMAT_ALINK_JSON, product.GetDataFormat())
	require.EqualValues(t, 1, product.GetThingModelVersion())
	require.Zero(t, product.GetScriptVersion())
	var versions productv1.ListThingModelVersionsResponse
	p.call(t, http.MethodGet, "/api/v1/"+product.GetName()+"/thingModelVersions", nil).decodePrivate(t, &versions)
	require.Len(t, versions.GetThingModelVersions(), 1)
	require.Equal(t, digest, versions.GetThingModelVersions()[0].GetContentSha256())
	validator, err := tsl.Compile(model)
	require.NoError(t, err)
	env := requireEnv(t, "HOST", "CONNECTOR1_MQTT_PORT")
	return &sdkTestProduct{owner: p, product: product, validator: validator, endpoint: "tcp://" + net.JoinHostPort(env["HOST"], env["CONNECTOR1_MQTT_PORT"])}
}

// 每次建立独立设备。清理顺序由后进先出保证，先停止 SDK，后回收设备。
func (s *sdkTestProduct) p3SeedDevice(t *testing.T) (*devicev1.Device, *device.Client) {
	t.Helper()
	d, cfg := s.device(t, "p3-"+uuid.NewV4().String()[:8])
	t.Cleanup(func() {
		s.owner.p3Cleanup(t, http.MethodPost, d.GetName()+":disable", &devicev1.DisableDeviceRequest{})
		s.owner.p3Cleanup(t, http.MethodDelete, d.GetName(), nil)
	})
	c, err := device.New(cfg)
	require.NoError(t, err)
	return d, c
}
