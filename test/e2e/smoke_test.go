//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// probeTimeout 是单项探测的超时。
const probeTimeout = 15 * time.Second

// TestSmokeDependencies 检查 compose 全栈中的依赖全部可用（P0 验收：compose 中的依赖全部 healthy）：
// 每个服务库可用 <svc>_app 账号登录；Valkey、NATS JetStream、TDengine（iot_reader 账号）可用；
// S3、ZLMediaKit 与可观测性组件的就绪端点正常。
func TestSmokeDependencies(t *testing.T) {
	requireEnv(t, "HOST")
	t.Run("postgres", testPostgres)
	t.Run("valkey", testValkey)
	t.Run("nats", testNATS)
	t.Run("tdengine", testTDengine)
	t.Run("zlmediakit", testZLM)
	t.Run("http", testHTTP)
}

func probeCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
	t.Cleanup(cancel)
	return ctx
}

func testPostgres(t *testing.T) {
	t.Parallel()
	e := requireEnv(t, "HOST", "PG_PORT", "PG_APP_PASSWORD", "PG_SERVICES")
	for _, svc := range splitList(e["PG_SERVICES"]) {
		t.Run(svc, func(t *testing.T) {
			t.Parallel()
			ctx := probeCtx(t)
			user := svc + "_app"
			cfg := db.DefaultConfig("iot-e2e")
			cfg.DSN = (&url.URL{
				Scheme: "postgres", User: url.User(user), Host: net.JoinHostPort(e["HOST"], e["PG_PORT"]),
				Path: "iot_" + svc, RawQuery: "sslmode=disable",
			}).String()
			cfg.Password = e["PG_APP_PASSWORD"]
			d, err := db.Open(ctx, cfg, db.WithName("iot_"+svc))
			require.NoError(t, err)
			defer d.Close()
			var current string
			require.NoError(t, d.Conn(ctx).Raw("SELECT current_user").Row().Scan(&current))
			assert.Equal(t, user, current)
		})
	}
}

func testValkey(t *testing.T) {
	t.Parallel()
	require.NoError(t, valkeyClient(t).Checker().Check(probeCtx(t)))
}

func valkeyClient(t *testing.T) *cache.Client {
	t.Helper()
	e := requireEnv(t, "HOST", "VALKEY_PORT", "VALKEY_PASSWORD")
	cfg := cache.DefaultConfig("iot-e2e")
	cfg.Addrs = []string{net.JoinHostPort(e["HOST"], e["VALKEY_PORT"])}
	cfg.Password = e["VALKEY_PASSWORD"]
	c, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })
	return c
}

func testNATS(t *testing.T) {
	t.Parallel()
	e := requireEnv(t, "HOST", "NATS_PORT", "NATS_USER", "NATS_PASSWORD")
	cfg := mq.DefaultConfig()
	cfg.Name = "iot-e2e"
	cfg.Servers = []string{"nats://" + net.JoinHostPort(e["HOST"], e["NATS_PORT"])}
	cfg.User, cfg.Password = e["NATS_USER"], e["NATS_PASSWORD"]
	ctx := probeCtx(t)
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	require.NoError(t, conn.Checker().Check(ctx), "JetStream 可用")
}

func testTDengine(t *testing.T) {
	t.Parallel()
	e := requireEnv(t, "HOST", "TDENGINE_PORT", "TDENGINE_USER", "TDENGINE_PASSWORD")
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{net.JoinHostPort(e["HOST"], e["TDENGINE_PORT"])}
	cfg.User, cfg.Password = e["TDENGINE_USER"], e["TDENGINE_PASSWORD"]
	ctx := probeCtx(t)
	c, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	require.NoError(t, c.Checker().Check(ctx))
}

func testZLM(t *testing.T) {
	t.Parallel()
	e := requireEnv(t, "HOST", "ZLM_PORT", "ZLM_SECRET")
	u := url.URL{
		Scheme: "http", Host: net.JoinHostPort(e["HOST"], e["ZLM_PORT"]), Path: "/index/api/getServerConfig",
		RawQuery: url.Values{"secret": {e["ZLM_SECRET"]}}.Encode(),
	}
	body := get(t, u.String())
	var resp struct {
		Code int `json:"code"`
	}
	require.NoError(t, json.Unmarshal(body, &resp))
	assert.Zero(t, resp.Code, "ZLMediaKit API 返回码")
}

// testHTTP 检查 IOT_E2E_HTTP_CHECKS 中的就绪端点（name=url，逗号分隔），响应须为 2xx。
func testHTTP(t *testing.T) {
	t.Parallel()
	e := requireEnv(t, "HTTP_CHECKS")
	for _, item := range splitList(e["HTTP_CHECKS"]) {
		name, target, ok := strings.Cut(item, "=")
		require.True(t, ok, "IOT_E2E_HTTP_CHECKS 项应为 name=url：%q", item)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			get(t, target)
		})
	}
}

// get 请求 url 并要求 2xx，返回响应体。
func get(t *testing.T, target string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(probeCtx(t), http.MethodGet, target, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	require.NoError(t, err)
	require.Equal(t, 2, resp.StatusCode/100, fmt.Sprintf("%s 返回 HTTP %d：%s", redact(target), resp.StatusCode, body))
	return body
}

// redact 去掉 URL 中的查询参数（可能含 secret），用于失败信息。
func redact(target string) string {
	u, err := url.Parse(target)
	if err != nil {
		return "<非法 URL>"
	}
	u.RawQuery = ""
	return u.String()
}
