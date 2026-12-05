//go:build e2e

package security

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

// 经 apigw 的越权与伪造头黑盒用例（apigw 设计第 16 节「安全用例（黑盒，T6）」，P1 越权矩阵验收的一部分）。已登录用户取
// make seed 写入的 demo 租户管理员 admin（口令 IOT_E2E_IAM_SEED_PASSWORD）；用例只读或执行幂等的无害写入（解锁 viewer），
// 不改变 demo 数据。

const (
	// demoTenant 与 demoAdmin、demoViewer 是 iam seed demo 写入的租户与用户（iam 设计第 5 节）。
	demoTenant = "demo"
	demoAdmin  = "admin"
	demoViewer = "viewer"
	// requestTimeout 是单次请求的超时。
	requestTimeout = 15 * time.Second
	// forgedPrincipal 是伪造的内部主体令牌（格式像 JWT，签名无效）。
	forgedPrincipal = "eyJhbGciOiJFZERTQSIsImtpZCI6ImFwaWd3ZGV2MSJ9.eyJzdWIiOiJyb290IiwicGFkbSI6dHJ1ZX0.Zm9yZ2Vk"
)

// client 是经 apigw 的 REST 客户端。
type client struct{ base string }

// reply 是一次北向调用的结果；4xx / 5xx 时 body 为统一错误体。
type reply struct {
	status int
	raw    string
	body   struct {
		Reason string `json:"reason"`
	}
}

// requireEnv 读取 IOT_E2E_ 前缀的环境变量，缺失时跳过（TEST-46）。
func requireEnv(t *testing.T, names ...string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(names))
	for _, n := range names {
		v := os.Getenv("IOT_E2E_" + n)
		if v == "" {
			t.Skipf("未设置 IOT_E2E_%s，跳过（请先 make up 与 make seed，再用 make e2e 运行）", n)
		}
		out[n] = v
	}
	return out
}

// do 发送请求；body 非空时 contentType 为其类型。
func (c client) do(t *testing.T, method, path, contentType, body string, headers map[string]string) reply {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	var payload io.Reader = http.NoBody
	if body != "" {
		payload = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, payload)
	require.NoError(t, err)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	require.NoError(t, err)
	r := reply{status: resp.StatusCode, raw: string(raw)}
	if resp.StatusCode >= 400 {
		require.NoError(t, json.Unmarshal(raw, &r.body), r.raw)
	}
	return r
}

// decode 把 2xx 响应体解析为 m。
func (r reply) decode(t *testing.T, m proto.Message) {
	t.Helper()
	require.Equal(t, 2, r.status/100, r.raw)
	require.NoError(t, protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal([]byte(r.raw), m), r.raw)
}

// login 以 demo 租户管理员登录，返回 Authorization 头。
func (c client) login(t *testing.T, password string) map[string]string {
	t.Helper()
	raw, err := protojson.Marshal(&iamv1.LoginRequest{Tenant: demoTenant, Username: demoAdmin, Password: password})
	require.NoError(t, err)
	r := c.do(t, http.MethodPost, "/api/v1/auth:login", "application/json", string(raw), nil)
	require.Equal(t, http.StatusOK, r.status, "demo 租户管理员登录失败（是否已执行 make seed？）：%s", r.raw)
	var resp iamv1.LoginResponse
	r.decode(t, &resp)
	return map[string]string{"Authorization": "Bearer " + resp.GetTokens().GetAccessToken()}
}

// merge 返回 a 加上 b 的新请求头。
func merge(a, b map[string]string) map[string]string {
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// TestGatewaySecurity 是经 apigw 的黑盒安全用例：内部方法不可达、伪造主体与 x-iot-* 头无效、方法不可改写、form POST
// 到只读路由 405、客户端 Grpc-Timeout 不影响截止时间。
func TestGatewaySecurity(t *testing.T) {
	e := requireEnv(t, "APIGW_URL", "IAM_SEED_PASSWORD")
	c := client{base: e["APIGW_URL"]}
	auth := c.login(t, e["IAM_SEED_PASSWORD"])

	var self iamv1.Account
	c.do(t, http.MethodGet, "/api/v1/account", "", "", auth).decode(t, &self)
	require.Equal(t, demoAdmin, self.GetUser().GetUsername())

	t.Run("内部方法与未登记服务的路径不存在", func(t *testing.T) {
		for _, p := range []struct{ method, path string }{
			{http.MethodPost, "/iot.iam.v1.InternalService/ResolveAccessKey"},
			{http.MethodPost, "/iot.iam.v1.InternalService/ListTenantStates"},
			{http.MethodPost, "/api/v1/accessKeys:resolve"},
			{http.MethodGet, "/api/v1/tenantStates"},
			{http.MethodPost, "/api/v1/testing/echo"},
			{http.MethodGet, "/api/v1/testing/public-echo/x"},
		} {
			r := c.do(t, p.method, p.path, "application/json", "{}", auth)
			assert.Equal(t, http.StatusNotFound, r.status, "%s %s：%s", p.method, p.path, r.raw)
			assert.Equal(t, "ROUTE_NOT_FOUND", r.body.Reason, "%s %s", p.method, p.path)
		}
	})

	t.Run("未登录时伪造主体头仍为 401", func(t *testing.T) {
		for _, h := range []string{"Grpc-Metadata-X-Iot-Principal", "X-Iot-Principal"} {
			r := c.do(t, http.MethodGet, "/api/v1/account", "", "", map[string]string{h: forgedPrincipal})
			assert.Equal(t, http.StatusUnauthorized, r.status, "%s：%s", h, r.raw)
		}
	})

	t.Run("已登录用户伪造主体与 x-iot 头时身份不变", func(t *testing.T) {
		forged := merge(auth, map[string]string{
			"Grpc-Metadata-X-Iot-Principal": forgedPrincipal,
			"X-Iot-Principal":               forgedPrincipal,
			"Grpc-Metadata-X-Iot-Client-Ip": "10.0.0.1",
			"X-Iot-Client-Ip":               "10.0.0.1",
			"X-Iot-Tenant-Id":               "00000000-0000-7000-8000-000000000001",
			"Grpc-Metadata-X-Iot-Tenant-Id": "00000000-0000-7000-8000-000000000001",
		})
		var got iamv1.Account
		c.do(t, http.MethodGet, "/api/v1/account", "", "", forged).decode(t, &got)
		assert.Equal(t, self.GetUser().GetName(), got.GetUser().GetName())
		assert.Equal(t, self.GetTenant(), got.GetTenant())
		assert.Equal(t, self.GetRoleCodes(), got.GetRoleCodes())
	})

	t.Run("方法覆盖头不改变路由到的方法", func(t *testing.T) {
		var users iamv1.ListUsersResponse
		c.do(t, http.MethodGet, "/api/v1/users?pageSize=100", "", "", auth).decode(t, &users)
		var viewer string
		for _, u := range users.GetUsers() {
			if u.GetUsername() == demoViewer {
				viewer = u.GetName()
			}
		}
		require.NotEmpty(t, viewer, "demo 租户应有 viewer（make seed）")
		override := map[string]string{
			"X-HTTP-Method-Override": http.MethodDelete, "X-HTTP-Method": http.MethodDelete,
			"X-Method-Override": http.MethodDelete,
		}
		var u iamv1.User
		c.do(t, http.MethodGet, "/api/v1/"+viewer, "", "", merge(auth, override)).decode(t, &u)
		assert.Equal(t, demoViewer, u.GetUsername(), "GET 仍为 GetUser")
		r := c.do(t, http.MethodPost, "/api/v1/"+viewer+":unlock", "application/json", "{}", merge(auth, override))
		assert.Equal(t, http.StatusOK, r.status, "POST 仍为 UnlockUser：%s", r.raw)
		c.do(t, http.MethodGet, "/api/v1/"+viewer, "", "", auth).decode(t, &u)
		assert.Equal(t, demoViewer, u.GetUsername(), "viewer 未被删除")
	})

	t.Run("form POST 到只有 GET 的路由返回 405", func(t *testing.T) {
		r := c.do(t, http.MethodPost, "/api/v1/users:batchGet", "application/x-www-form-urlencoded",
			"names=users%2F00000000-0000-7000-8000-000000000001", auth)
		assert.Equal(t, http.StatusMethodNotAllowed, r.status, r.raw)
		assert.Equal(t, "METHOD_NOT_ALLOWED", r.body.Reason)
	})

	t.Run("客户端 Grpc-Timeout 不影响截止时间", func(t *testing.T) {
		for _, v := range []string{"1n", "1H"} {
			r := c.do(t, http.MethodGet, "/api/v1/account", "", "", merge(auth, map[string]string{"Grpc-Timeout": v}))
			assert.Equal(t, http.StatusOK, r.status, "Grpc-Timeout: %s：%s", v, r.raw)
		}
	})
}
