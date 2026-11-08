package healthcheck_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/healthcheck"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/health"
)

// closedAddr 是没有进程监听的本地地址：连接立即被拒绝。
const closedAddr = "127.0.0.1:1"

func TestValidate(t *testing.T) {
	t.Parallel()
	ok := healthcheck.DefaultConfig()
	ok.Services = []healthcheck.HTTPTarget{{Name: "device", URL: "http://x/readyz"}}
	ok.HTTP = []healthcheck.HTTPTarget{{Name: "device", URL: "http://x"}}
	require.NoError(t, ok.Validate(), "不同类别可以同名")
	assert.Equal(t, 2, ok.Count())

	tests := map[string]healthcheck.Config{
		"超时为 0":   {},
		"缺少 name": {Timeout: time.Second, Postgres: []healthcheck.PostgresTarget{{DSN: "x"}}},
		"重复": {
			Timeout: time.Second, Valkey: []healthcheck.ValkeyTarget{{Name: "a"}, {Name: "a"}},
			NATS: []healthcheck.NATSTarget{{Name: "n"}}, TDengine: []healthcheck.TDengineTarget{{Name: "t"}},
		},
	}
	for name, cfg := range tests {
		require.Error(t, cfg.Validate(), name)
	}
}

func TestCheckers(t *testing.T) {
	t.Parallel()
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"UP"}`))
	}))
	defer okSrv.Close()
	downSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Redirect(w, &http.Request{}, "/elsewhere", http.StatusFound)
	}))
	defer downSrv.Close()

	cfg := healthcheck.Config{
		Timeout:  10 * time.Second,
		Services: []healthcheck.HTTPTarget{{Name: "ok", URL: okSrv.URL}, {Name: "redirect", URL: downSrv.URL}},
		HTTP:     []healthcheck.HTTPTarget{{Name: "refused", URL: "http://" + closedAddr}, {Name: "bad", URL: "::"}},
		Postgres: []healthcheck.PostgresTarget{
			{Name: "refused", DSN: "postgres://u@" + closedAddr + "/db?sslmode=disable&connect_timeout=2", Password: "p"},
			{Name: "invalid"},
		},
		Valkey:   []healthcheck.ValkeyTarget{{Name: "refused", Addrs: []string{closedAddr}, Password: "p"}, {Name: "invalid"}},
		NATS:     []healthcheck.NATSTarget{{Name: "refused", Servers: []string{"nats://" + closedAddr}}},
		TDengine: []healthcheck.TDengineTarget{{Name: "invalid"}},
	}
	require.NoError(t, cfg.Validate())
	checkers := healthcheck.Checkers(cfg, healthcheck.NewHTTPClient(cfg.Timeout))
	require.Len(t, checkers, cfg.Count())
	res, err := healthcheck.Run(t.Context(), checkers, cfg.Timeout, 0, time.Second, clock.Real())
	require.NoError(t, err)
	assert.False(t, res.Report.Up())
	assert.Equal(t, 1, res.Attempts)
	names := healthcheck.SortedNames(res.Report)
	assert.Len(t, names, cfg.Count())
	for _, n := range names {
		want := health.StatusDown
		if n == "service:ok" {
			want = health.StatusUp
		}
		assert.Equal(t, want, res.Report.Checks[n].Status, "%s: %s", n, res.Report.Checks[n].Error)
	}
}

func TestTDengineRefused(t *testing.T) {
	t.Parallel()
	cfg := healthcheck.Config{
		Timeout:  10 * time.Second,
		TDengine: []healthcheck.TDengineTarget{{Name: "refused", Endpoints: []string{closedAddr}, User: "root"}},
	}
	res, err := healthcheck.Run(t.Context(), healthcheck.Checkers(cfg, nil), cfg.Timeout, 0, time.Second, clock.Real())
	require.NoError(t, err)
	assert.False(t, res.Report.Up())
}

func TestRunWait(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	var calls atomic.Int32
	flaky := health.Func("flaky", func(context.Context) error {
		if calls.Add(1) < 3 {
			return errors.New("尚未就绪")
		}
		return nil
	})
	done := make(chan healthcheck.Result, 1)
	go func() {
		res, _ := healthcheck.Run(context.Background(), []health.Checker{flaky}, time.Second, time.Minute,
			5*time.Second, clk)
		done <- res
	}()
	for range 2 {
		require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, time.Millisecond)
		clk.Advance(5 * time.Second)
	}
	res := <-done
	assert.True(t, res.Report.Up())
	assert.Equal(t, 3, res.Attempts)
}

func TestRunWaitTimeoutAndCancel(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	down := health.Func("down", func(context.Context) error { return errors.New("down") })

	done := make(chan healthcheck.Result, 1)
	go func() {
		res, _ := healthcheck.Run(context.Background(), []health.Checker{down}, time.Second, 10*time.Second,
			10*time.Second, clk)
		done <- res
	}()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	clk.Advance(10 * time.Second)
	res := <-done
	assert.False(t, res.Report.Up())
	assert.Equal(t, 2, res.Attempts, "超过等待时间后返回最后一次结果")

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() {
		_, err := healthcheck.Run(ctx, []health.Checker{down}, time.Second, time.Hour, time.Second, clk)
		errCh <- err
	}()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 5*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)

	_, err := healthcheck.Run(t.Context(), nil, time.Second, 0, time.Second, clk)
	require.Error(t, err, "没有检查项")
}

// TestHTTPErrorRedaction 探测失败时错误信息不回显 URL 中的 userinfo 与查询串（可能携带口令或 secret）。
func TestHTTPErrorRedaction(t *testing.T) {
	t.Parallel()
	const secret = "s3cr3t-value"
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	withSecrets := func(base string) string {
		return strings.Replace(base, "http://", "http://admin:"+secret+"@", 1) + "/index/api/getServerConfig?secret=" +
			secret + "#" + secret
	}
	cfg := healthcheck.Config{
		Timeout: 10 * time.Second,
		HTTP: []healthcheck.HTTPTarget{
			{Name: "status", URL: withSecrets(unavailable.URL)},
			{Name: "refused", URL: withSecrets("http://" + closedAddr)},
			{Name: "unparsable", URL: "http://admin:" + secret + "@[::1"},
		},
	}
	res, err := healthcheck.Run(t.Context(), healthcheck.Checkers(cfg, healthcheck.NewHTTPClient(cfg.Timeout)),
		cfg.Timeout, 0, time.Second, clock.Real())
	require.NoError(t, err)
	for name, r := range res.Report.Checks {
		assert.Equal(t, health.StatusDown, r.Status, name)
		assert.NotEmpty(t, r.Error, name)
		assert.NotContains(t, r.Error, secret, name)
		assert.NotContains(t, r.Error, "admin", name)
	}
	assert.Contains(t, res.Report.Checks["http:status"].Error, unavailable.URL+"/index/api/getServerConfig 返回 HTTP 503")

	tests := []struct{ in, want string }{
		{"http://u:p@host:9090/readyz?token=x#frag", "http://host:9090/readyz"},
		{"https://host/readyz?", "https://host/readyz"},
		{"http://host/readyz", "http://host/readyz"},
		{"http://[::1", "<无法解析的 URL>"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, healthcheck.RedactURL(tt.in), tt.in)
	}
}
