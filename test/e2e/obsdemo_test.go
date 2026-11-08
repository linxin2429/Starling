//go:build e2e

package e2e

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestObsDemoREST 经 REST 调用 compose demo profile 中的示例服务 obsdemo（改动记录 0019）：
// grpc-gateway 转码、演示认证签发主体令牌、grpcx 方法注解鉴权、protovalidate 校验、统一错误体与请求头白名单。
func TestObsDemoREST(t *testing.T) {
	e := requireEnv(t, "DEMO_URL", "DEMO_TOKEN")
	bearer := map[string]string{"Authorization": "Bearer " + e["DEMO_TOKEN"]}
	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		headers    map[string]string
		wantStatus int
		want       map[string]string
	}{
		{
			"匿名回显", http.MethodGet, "/api/v1/testing/public-echo/e2e", "", nil, http.StatusOK,
			map[string]string{"message": "e2e", "principalId": ""},
		},
		{
			"带令牌回显", http.MethodPost, "/api/v1/testing/echo", `{"message":"e2e"}`, bearer, http.StatusOK,
			map[string]string{"message": "e2e", "principalId": "obsdemo-user"},
		},
		{
			"缺少令牌", http.MethodPost, "/api/v1/testing/echo", `{"message":"e2e"}`, nil, http.StatusUnauthorized,
			map[string]string{"reason": "UNAUTHENTICATED"},
		},
		{
			"令牌错误", http.MethodPost, "/api/v1/testing/echo", `{"message":"e2e"}`,
			map[string]string{"Authorization": "Bearer wrong"},
			http.StatusUnauthorized,
			map[string]string{"reason": "UNAUTHENTICATED"},
		},
		{
			"参数校验失败", http.MethodPost, "/api/v1/testing/echo", `{"message":""}`, bearer, http.StatusBadRequest,
			map[string]string{"reason": "INVALID_ARGUMENT"},
		},
		{
			"错误映射", http.MethodPost, "/api/v1/testing/fail", `{"code":5,"reason":"DEVICE_NOT_FOUND"}`, nil,
			http.StatusNotFound,
			map[string]string{"reason": "DEVICE_NOT_FOUND"},
		},
		{
			"伪造主体头不被转发", http.MethodGet, "/api/v1/testing/public-echo/x", "",
			map[string]string{"Grpc-Metadata-X-Iot-Principal": "forged"},
			http.StatusOK,
			map[string]string{"principalId": ""},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req, err := http.NewRequestWithContext(probeCtx(t), tt.method, e["DEMO_URL"]+tt.path,
				strings.NewReader(tt.body))
			require.NoError(t, err)
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			require.NoError(t, err)
			require.Equal(t, tt.wantStatus, resp.StatusCode, string(raw))
			assert.NotEmpty(t, resp.Header.Get("X-Request-Id"), "响应带请求 ID")
			var body map[string]any
			require.NoError(t, json.Unmarshal(raw, &body), string(raw))
			for k, v := range tt.want {
				assert.Equal(t, v, body[k], k)
			}
		})
	}
}
