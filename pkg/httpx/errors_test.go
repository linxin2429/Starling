package httpx_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
)

func TestErrorWriterFixedStatus(t *testing.T) {
	t.Parallel()
	ew := httpx.ErrorWriter{Domain: "apigw.iot"}
	tests := []struct {
		name   string
		err    error
		status int
	}{
		{"方法不允许", errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "x"), http.StatusMethodNotAllowed},
		{"请求体过大", errorx.InvalidArgument(errorx.ReasonRequestBodyTooLarge, "x"), http.StatusRequestEntityTooLarge},
		{"本入口域", errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "x").WithDomain("apigw.iot"), http.StatusMethodNotAllowed},
		{"后端返回的同名 reason 按类别", errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "x").WithDomain("iam.iot"), http.StatusNotImplemented},
		{"未标注的 reason 按类别", errorx.NotFound(errorx.ReasonRouteNotFound, "x"), http.StatusNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ew.Write(w, r, tt.err) })
			rec := do(t, h, http.MethodGet, "/", "", nil)
			assert.Equal(t, tt.status, rec.Code)
			assert.Equal(t, tt.status, decodeError(t, rec).Code)
		})
	}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ew.WriteStatus(w, r, http.StatusTeapot, errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "x"))
	})
	assert.Equal(t, http.StatusTeapot, do(t, h, http.MethodGet, "/", "", nil).Code, "显式状态码优先")
}

func TestErrorWriterRetryAfter(t *testing.T) {
	t.Parallel()
	ew := httpx.ErrorWriter{}
	limited := errorx.ResourceExhausted(errorx.ReasonRateLimited, "x")
	unavailable := errorx.Unavailable(errorx.ReasonUnavailable, "x")
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"毫秒向上取整", limited.WithMetadata(httpx.MetadataRetryAfterMs, "1200"), "2"},
		{"毫秒不足 1 秒取 1", limited.WithMetadata(httpx.MetadataRetryAfterMs, "0"), "1"},
		{"秒", unavailable.WithMetadata(httpx.MetadataRetryAfterSeconds, "3"), "3"},
		{"毫秒非法时取秒", unavailable.WithMetadata(httpx.MetadataRetryAfterMs, "x", httpx.MetadataRetryAfterSeconds, "4"), "4"},
		{"非法值不输出", unavailable.WithMetadata(httpx.MetadataRetryAfterSeconds, "-1"), ""},
		{"没有 metadata 不输出", unavailable, ""},
		{"其他类别不输出", errorx.FailedPrecondition("ACCOUNT_LOCKED", "x").WithMetadata(httpx.MetadataRetryAfterSeconds, "5"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ew.Write(w, r, tt.err) })
			assert.Equal(t, tt.want, do(t, h, http.MethodGet, "/", "", nil).Header().Get("Retry-After"))
		})
	}
}

func TestErrorWriterSourceDomain(t *testing.T) {
	t.Parallel()
	catalog := errorx.NewCatalog()
	catalog.Register(errorx.LangEnUS, map[string]string{
		"TENANT_DISABLED": "Tenant is disabled", errorx.ReasonInternal: "Internal error",
	})
	ew := httpx.ErrorWriter{Catalog: catalog, Domain: "apigw.iot"}
	write := func(err error) httpx.ErrorBody {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ew.Write(w, r, err) })
		return decodeError(t, do(t, h, http.MethodGet, "/", "", map[string]string{"Accept-Language": "en"}))
	}
	domainOf := func(b httpx.ErrorBody) any {
		info, ok := b.Details[0].(map[string]any)
		require.True(t, ok)
		return info["domain"]
	}

	local := write(errorx.FailedPrecondition("TENANT_DISABLED", "租户已停用"))
	assert.Equal(t, "Tenant is disabled", local.Message, "本入口产生的错误按语言本地化")
	assert.Equal(t, "apigw.iot", domainOf(local))

	backend := write(errorx.FailedPrecondition("TENANT_DISABLED", "Tenant t1 is disabled").WithDomain("iam.iot"))
	assert.Equal(t, "Tenant t1 is disabled", backend.Message, "带来源域的错误保留后端已本地化的消息")
	assert.Equal(t, "iam.iot", domainOf(backend), "保留后端的 ErrorInfo.domain")

	internal := write(errorx.Internal("DB_DOWN", "连接 10.0.0.1 失败").WithDomain("iam.iot"))
	assert.Equal(t, "Internal error", internal.Message, "内部错误统一替换并本地化")
	assert.Equal(t, "DB_DOWN", internal.Reason)
	assert.Equal(t, "iam.iot", domainOf(internal))
}

func TestAccessLogLevelsAndAttrs(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ew := httpx.ErrorWriter{}
	h := httpx.AccessLog(logger, slog.LevelDebug)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.AddLogAttrs(r.Context(), slog.String("client_ip", "203.0.113.9"))
		httpx.AddLogAttrs(r.Context())
		switch r.URL.Path {
		case "/unauth":
			ew.Write(w, r, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "x"))
		case "/forbidden":
			ew.Write(w, r, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "x"))
		case "/bad":
			ew.Write(w, r, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "x"))
		case "/fail":
			ew.Write(w, r, errorx.Unavailable(errorx.ReasonUnavailable, "x"))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	httpx.AddLogAttrs(t.Context(), slog.String("ignored", "x")) // 不在 AccessLog 之内时忽略

	tests := []struct {
		path, level, msg, reason string
	}{
		{"/ok", "DEBUG", "HTTP 请求", ""},
		{"/bad", "INFO", "HTTP 请求被拒绝", errorx.ReasonInvalidArgument},
		{"/unauth", "WARN", "HTTP 请求被拒绝", errorx.ReasonUnauthenticated},
		{"/forbidden", "WARN", "HTTP 请求被拒绝", errorx.ReasonPermissionDenied},
		{"/fail", "ERROR", "HTTP 请求失败", errorx.ReasonUnavailable},
	}
	for _, tt := range tests {
		logs.Reset()
		do(t, h, http.MethodGet, tt.path, "", nil)
		var line map[string]any
		require.NoError(t, json.Unmarshal(logs.Bytes(), &line), logs.String())
		assert.Equal(t, tt.level, line["level"], tt.path)
		assert.Equal(t, tt.msg, line["msg"], tt.path)
		assert.Equal(t, "203.0.113.9", line["client_ip"], "内层追加的字段")
		if tt.reason == "" {
			assert.NotContains(t, line, httpx.LogKeyErrorReason)
		} else {
			assert.Equal(t, tt.reason, line[httpx.LogKeyErrorReason], tt.path)
		}
	}
}
