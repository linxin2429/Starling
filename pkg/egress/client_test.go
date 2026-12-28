package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
)

// loopbackConfig 返回只放行 127.0.0.1 的配置（测试服务端监听在回环地址上）。
func loopbackConfig() Config {
	cfg := DefaultConfig()
	cfg.Policy.AllowCIDRs = []string{"127.0.0.1/32"}
	return cfg
}

// testServer 启动回环 HTTP 服务端，返回其端口。
func testServer(t *testing.T, h http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return u.Port()
}

func TestDialerBlocks(t *testing.T) {
	t.Parallel()
	res := newResolver(map[string][]string{
		"internal.test": {"10.0.0.1", "192.168.0.1"},
		"v6only.test":   {"2606:4700::1111"},
	})
	d := NewDialer(nil, WithResolver(res))
	tests := []struct {
		name    string
		network string
		addr    string
		reason  BlockReason
	}{
		{name: "udp", network: "udp", addr: "8.8.8.8:53", reason: ReasonNetwork},
		{name: "unix", network: "unix", addr: "/var/run/docker.sock", reason: ReasonNetwork},
		{name: "loopback", network: "tcp", addr: "127.0.0.1:6379", reason: ReasonAddress},
		{name: "metadata", network: "tcp4", addr: "169.254.169.254:80", reason: ReasonAddress},
		{name: "mapped", network: "tcp6", addr: "[::ffff:127.0.0.1]:80", reason: ReasonAddress},
		{name: "unspecified", network: "tcp", addr: "0.0.0.0:5432", reason: ReasonAddress},
		{name: "dns_private", network: "tcp", addr: "internal.test:9092", reason: ReasonAddress},
		{name: "localhost", network: "tcp", addr: "localhost:1883", reason: ReasonHost},
		{name: "decimal", network: "tcp", addr: "2130706433:80", reason: ReasonAmbiguousIP},
		{name: "port_zero", network: "tcp", addr: "8.8.8.8:0", reason: ReasonPort},
		{name: "port_text", network: "tcp", addr: "8.8.8.8:http", reason: ReasonPort},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			conn, err := d.DialContext(t.Context(), tt.network, tt.addr)
			require.ErrorIs(t, err, ErrBlocked)
			assert.Nil(t, conn)
			assert.Equal(t, tt.reason, ReasonOf(err))
		})
	}

	_, err := d.DialContext(t.Context(), "tcp", "missing-port")
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrBlocked)
	_, err = d.DialContext(t.Context(), "tcp", "nxdomain.test:80")
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrBlocked)
	_, err = d.DialContext(t.Context(), "tcp4", "v6only.test:80")
	require.ErrorContains(t, err, "没有可用地址", "tcp4 只使用 IPv4 结果")
}

func TestDialerConnectsOnlyAllowedAddresses(t *testing.T) {
	t.Parallel()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan struct{}, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			_ = c.Close()
			accepted <- struct{}{}
		}
	}()
	port := ln.Addr().(*net.TCPAddr).Port

	// 解析结果同时含被禁止与被允许的地址时，只连接被允许的地址。
	res := newResolver(map[string][]string{"svc.test": {"10.0.0.1", "127.0.0.1"}})
	p, err := NewPolicy(PolicyConfig{AllowCIDRs: []string{"127.0.0.1"}})
	require.NoError(t, err)
	d := NewDialer(p, WithResolver(res), WithDialTimeout(time.Second))
	conn, err := d.DialContext(t.Context(), "tcp", fmt.Sprintf("svc.test:%d", port))
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprintf("127.0.0.1:%d", port), conn.RemoteAddr().String())
	_ = conn.Close()
	<-accepted
}

// TestDialerControlChecksActualAddress 验证 Control 按实际连接的地址校验：
// 即使预检查放行，连接时实际地址被禁止也会失败（DNS rebinding 的最后一道关口）。
func TestDialerControlChecksActualAddress(t *testing.T) {
	t.Parallel()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	permissive, err := NewPolicy(PolicyConfig{AllowCIDRs: []string{"127.0.0.0/8"}})
	require.NoError(t, err)
	d := NewDialer(permissive)
	strict := NewDialer(nil)
	d.net.ControlContext = strict.control // 预检查宽松、连接时严格

	_, err = d.DialContext(t.Context(), "tcp", ln.Addr().String())
	require.ErrorIs(t, err, ErrBlocked)
	assert.Equal(t, ReasonAddress, ReasonOf(err))

	tests := []struct {
		network, addr string
		ok            bool
	}{
		{"tcp4", "8.8.8.8:53", true},
		{"tcp6", "[2606:4700::1111]:443", true},
		{"tcp4", "127.0.0.1:80", false},
		{"tcp6", "[::ffff:10.0.0.1]:80", false},
		{"udp4", "8.8.8.8:53", false},
		{"tcp4", "garbage", false},
		{"tcp4", "8.8.8.8:0", false},
	}
	for _, tt := range tests {
		err := DefaultPolicy().checkDialAddress(tt.network, tt.addr)
		assert.Equal(t, tt.ok, err == nil, "%s %s", tt.network, tt.addr)
	}
}

// TestDNSRebinding：配置期解析为公网地址、发请求时解析为回环地址，必须在连接时被拦截。
func TestDNSRebinding(t *testing.T) {
	t.Parallel()
	res := newResolver(nil)
	res.add("rebind.test", "93.184.216.34") // 第一次（配置期）
	res.add("rebind.test", "127.0.0.1")     // 之后（发请求时）
	c, err := NewClient(DefaultConfig(), WithResolver(res))
	require.NoError(t, err)

	_, err = c.ValidateURL(t.Context(), "http://rebind.test/hook")
	require.NoError(t, err, "配置期解析到公网地址，校验通过")

	_, err = c.Send(t.Context(), Request{URL: "http://rebind.test/hook", Body: []byte("{}")})
	require.ErrorIs(t, err, ErrBlocked)
	assert.Equal(t, ReasonAddress, ReasonOf(err))
	assert.Equal(t, 2, res.callCount("rebind.test"), "发请求时重新解析并按实际地址校验")
}

// redirectServer 的 /to?u=<url> 重定向到给定地址，/loop 重定向到自身，/ok 返回 200。
func redirectServer(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/to", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, r.URL.Query().Get("u"), http.StatusFound)
	})
	mux.HandleFunc("/loop", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/loop", http.StatusFound)
	})
	mux.HandleFunc("/ok", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	return testServer(t, mux)
}

func TestRedirects(t *testing.T) {
	t.Parallel()
	port := redirectServer(t)
	res := newResolver(map[string][]string{
		"public.test":   {"127.0.0.1"},
		"internal.test": {"127.0.0.2"},
		"meta.test":     {"169.254.169.254"},
	})
	c, err := NewClient(loopbackConfig(), WithResolver(res))
	require.NoError(t, err)
	base := "http://public.test:" + port

	tests := []struct {
		name   string
		target string
		reason BlockReason
	}{
		{name: "to_public", target: base + "/ok"},
		{name: "to_metadata_ip", target: "http://169.254.169.254/latest/meta-data/", reason: ReasonAddress},
		{name: "to_metadata_dns", target: "http://meta.test/latest/meta-data/", reason: ReasonAddress},
		{name: "to_internal_dns", target: "http://internal.test:" + port + "/ok", reason: ReasonAddress},
		{name: "to_localhost", target: "http://localhost:" + port + "/ok", reason: ReasonHost},
		{name: "to_decimal_ip", target: "http://2130706433:" + port + "/ok", reason: ReasonAmbiguousIP},
		{name: "to_mapped_ipv6", target: "http://[::ffff:7f00:2]:" + port + "/ok", reason: ReasonAddress},
		{name: "to_file", target: "file:///etc/passwd", reason: ReasonScheme},
		{name: "to_gopher", target: "gopher://127.0.0.1:6379/_FLUSHALL", reason: ReasonScheme},
		{name: "to_credentials", target: "http://u:p@public.test:" + port + "/ok", reason: ReasonCredentials},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			u := base + "/to?u=" + url.QueryEscape(tt.target)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, u, http.NoBody)
			require.NoError(t, err)
			resp, err := c.Do(req)
			if tt.reason == "" {
				require.NoError(t, err)
				defer resp.Body.Close()
				assert.Equal(t, http.StatusOK, resp.StatusCode)
				return
			}
			require.ErrorIs(t, err, ErrBlocked)
			assert.Equal(t, tt.reason, ReasonOf(err))
		})
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/loop", http.NoBody)
	require.NoError(t, err)
	resp, err := c.Do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.ErrorIs(t, err, ErrBlocked)
	assert.Equal(t, ReasonRedirectLimit, ReasonOf(err))

	cfg := loopbackConfig()
	cfg.MaxRedirects = 0
	nc, err := NewClient(cfg, WithResolver(res))
	require.NoError(t, err)
	sent, err := nc.Send(t.Context(), Request{Method: http.MethodGet, URL: base + "/loop"})
	require.NoError(t, err)
	assert.Equal(t, http.StatusFound, sent.StatusCode, "不跟随重定向时返回 3xx")
}

func TestSendSignsAndStripsHeaders(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC))
	secret := []byte("webhook-secret-for-test")
	type seen struct {
		method, msgID, ua, sig, ct string
		internal                   []string
		body                       []byte
	}
	got := make(chan seen, 1)
	port := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- seen{
			method: r.Method, msgID: r.Header.Get(HeaderMessageID), ua: r.Header.Get("User-Agent"),
			sig: r.Header.Get(HeaderSignature), ct: r.Header.Get("Content-Type"), body: body,
			internal: []string{
				r.Header.Get("Baggage"), r.Header.Get("X-Iot-Principal"), r.Header.Get("Traceparent"),
			},
		}
		w.Header().Set("X-Reply", "1")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "accepted")
	}))
	c, err := NewClient(loopbackConfig(), WithClock(clk))
	require.NoError(t, err)
	assert.NotNil(t, c.HTTPClient())
	assert.NotNil(t, c.Dialer())
	assert.NotNil(t, c.Policy())

	body := []byte(`{"temp":21.5}`)
	resp, err := c.Send(t.Context(), Request{
		URL:       "http://127.0.0.1:" + port + "/hook",
		Body:      body,
		MessageID: "mid-1",
		Secret:    secret,
		Header: http.Header{
			"Content-Type":    {"application/json"},
			"Baggage":         {"tenant=t1"},
			"X-Iot-Principal": {"internal-token"},
			"Traceparent":     {"00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	assert.Equal(t, "accepted", string(resp.Body))
	assert.Equal(t, "1", resp.Header.Get("X-Reply"))

	s := <-got
	assert.Equal(t, http.MethodPost, s.method, "默认 POST")
	assert.Equal(t, "mid-1", s.msgID)
	assert.Equal(t, "application/json", s.ct)
	assert.Equal(t, DefaultConfig().UserAgent, s.ua)
	assert.Equal(t, []string{"", "", ""}, s.internal, "内部头与追踪传播头不得外发")
	assert.Equal(t, body, s.body)
	require.NoError(t, VerifySignature(s.sig, secret, s.body, clk.Now(), 0))
	assert.True(t, strings.HasPrefix(s.sig, fmt.Sprintf("t=%d,v1=", clk.Now().Unix())))
}

func TestResponseLimit(t *testing.T) {
	t.Parallel()
	mux := http.NewServeMux()
	mux.HandleFunc("/fixed", func(w http.ResponseWriter, r *http.Request) {
		n := r.URL.Query().Get("n")
		var size int
		_, _ = fmt.Sscan(n, &size)
		w.Header().Set("Content-Length", n)
		_, _ = w.Write([]byte(strings.Repeat("x", size)))
	})
	mux.HandleFunc("/chunked", func(w http.ResponseWriter, _ *http.Request) {
		for range 4 {
			_, _ = w.Write([]byte(strings.Repeat("y", 512)))
			w.(http.Flusher).Flush()
		}
	})
	port := testServer(t, mux)
	cfg := loopbackConfig()
	cfg.MaxResponseBytes = 1024
	c, err := NewClient(cfg)
	require.NoError(t, err)
	base := "http://127.0.0.1:" + port

	resp, err := c.Send(t.Context(), Request{Method: http.MethodGet, URL: base + "/fixed?n=1024"})
	require.NoError(t, err, "恰好等于上限")
	assert.Len(t, resp.Body, 1024)

	_, err = c.Send(t.Context(), Request{Method: http.MethodGet, URL: base + "/fixed?n=1025"})
	require.ErrorIs(t, err, ErrResponseTooLarge, "Content-Length 超限直接拒绝")

	_, err = c.Send(t.Context(), Request{Method: http.MethodGet, URL: base + "/chunked"})
	require.ErrorIs(t, err, ErrResponseTooLarge, "分块响应读取超限报错而非截断")
}

func TestTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	port := testServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(release) })
	cfg := loopbackConfig()
	cfg.ResponseHeaderTimeout = 50 * time.Millisecond
	c, err := NewClient(cfg)
	require.NoError(t, err)
	_, err = c.Send(t.Context(), Request{Method: http.MethodGet, URL: "http://127.0.0.1:" + port + "/slow"})
	require.Error(t, err)
	var ne net.Error
	require.ErrorAs(t, err, &ne)
	assert.True(t, ne.Timeout())
}

func TestProxy(t *testing.T) {
	t.Parallel()
	seen := make(chan string, 4)
	proxyPort := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.URL.String() // 正向代理收到的是绝对 URL
		_, _ = io.WriteString(w, "via-proxy")
	}))
	res := newResolver(map[string][]string{
		"example.test":  {"93.184.216.34"},
		"internal.test": {"10.0.0.1"},
	})
	cfg := DefaultConfig() // 不放行回环：连接代理本身视为可信
	cfg.ProxyURL = "http://127.0.0.1:" + proxyPort
	c, err := NewClient(cfg, WithResolver(res))
	require.NoError(t, err)

	resp, err := c.Send(t.Context(), Request{Method: http.MethodGet, URL: "http://example.test/x?y=1"})
	require.NoError(t, err)
	assert.Equal(t, "via-proxy", string(resp.Body))
	assert.Equal(t, "http://example.test/x?y=1", <-seen)

	for _, target := range []string{"http://internal.test/", "http://10.0.0.1/", "http://nxdomain.test/"} {
		_, err = c.Send(t.Context(), Request{Method: http.MethodGet, URL: target})
		require.Error(t, err, target)
	}
	assert.Empty(t, seen, "被拒绝的目标不会发往代理")
	_, err = c.Send(t.Context(), Request{Method: http.MethodGet, URL: "http://internal.test/"})
	assert.Equal(t, ReasonAddress, ReasonOf(err), "经代理时按 DNS 解析结果预检查")
}

// chainText 拼接错误链上每个错误的文本（日志可能逐层输出 cause）。
func chainText(err error) string {
	var b strings.Builder
	for e := err; e != nil; e = errors.Unwrap(e) {
		b.WriteString(e.Error())
		b.WriteByte('\n')
	}
	return b.String()
}

func TestErrorDoesNotLeakSecrets(t *testing.T) {
	t.Parallel()
	rport := redirectServer(t)
	c, err := NewClient(loopbackConfig())
	require.NoError(t, err)
	tests := []struct {
		name string
		url  string
	}{
		{name: "blocked_query", url: "http://10.0.0.1/hook?token=top-secret"},
		{name: "blocked_path", url: "http://10.0.0.1/services/top-secret/x"},
		{name: "bad_escape_query", url: "http://127.0.0.1%2e/?token=top-secret"},
		{name: "bad_host_query", url: "http://exa mple.com/?access_token=top-secret"},
		{name: "bad_escape_path", url: "http://example.com/top-secret/%zz"},
		{name: "control_char", url: "http://example.com/top-secret\x7f"},
		{name: "transport_error", url: "http://127.0.0.1:1/top-secret?token=top-secret"},
		{
			name: "redirect_blocked",
			url:  "http://127.0.0.1:" + rport + "/to?u=" + url.QueryEscape("http://10.0.0.1/top-secret?k=top-secret"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := c.Send(t.Context(), Request{URL: tt.url})
			require.Error(t, err)
			assert.NotContains(t, chainText(err), "top-secret", "Send")
			_, err = c.ValidateURL(t.Context(), tt.url)
			if err != nil {
				assert.NotContains(t, chainText(err), "top-secret", "ValidateURL")
			}
		})
	}
	_, err = c.Send(t.Context(), Request{URL: "http://exa mple.com/"})
	require.ErrorIs(t, err, ErrInvalidURL)
	_, _, err = parseProxy("http://user:top-secret@[::1")
	require.Error(t, err)
	assert.NotContains(t, chainText(err), "top-secret")
	assert.Equal(t, "https://example.com:8443", redactURL(&url.URL{
		Scheme: "https", Host: "example.com:8443", Path: "/hooks/top-secret", RawQuery: "token=top-secret",
		User: url.UserPassword("u", "top-secret"),
	}))
}

func TestConfigValidation(t *testing.T) {
	t.Parallel()
	mutate := []func(*Config){
		func(c *Config) { c.Timeout = 0 },
		func(c *Config) { c.DialTimeout = 0 },
		func(c *Config) { c.MaxRedirects = -1 },
		func(c *Config) { c.MaxResponseBytes = 0 },
		func(c *Config) { c.Policy.AllowCIDRs = []string{"x"} },
		func(c *Config) { c.ProxyURL = "ftp://proxy:21" },
		func(c *Config) { c.ProxyURL = "http://" },
		func(c *Config) { c.ProxyURL = "http://[::1" },
	}
	for i, m := range mutate {
		cfg := DefaultConfig()
		m(&cfg)
		_, err := NewClient(cfg)
		assert.Error(t, err, "case %d", i)
	}
	for _, raw := range []string{"http://p", "https://p", "socks5://p", "socks5h://p:9050"} {
		_, addr, err := parseProxy(raw)
		require.NoError(t, err, raw)
		assert.Contains(t, addr, "p:")
	}
	assert.Empty(t, redactURL(nil))
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	require.Equal(t, 8, testutil.CollectAndCount(m.blocked), "初始应同时暴露所有拒绝原因的零值")
	require.Zero(t, testutil.ToFloat64(m.blocked.WithLabelValues("address")))
	_, err = NewMetrics(reg)
	require.Error(t, err)

	port := testServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	res := newResolver(map[string][]string{"internal.test": {"10.0.0.1"}})
	c, err := NewClient(loopbackConfig(), WithMetrics(m), WithResolver(res))
	require.NoError(t, err)
	ctx := t.Context()
	_, err = c.Send(ctx, Request{URL: "http://127.0.0.1:" + port})
	require.NoError(t, err)
	_, err = c.Send(ctx, Request{URL: "http://10.0.0.1/"}) // 请求前拦截
	require.Error(t, err)
	_, err = c.Send(ctx, Request{URL: "http://internal.test/"}) // 拨号时拦截
	require.Error(t, err)
	_, err = c.Send(ctx, Request{URL: "http://nxdomain.test/"}) // 普通错误
	require.Error(t, err)

	assert.InDelta(t, 1, testutil.ToFloat64(m.requests.WithLabelValues("success")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.requests.WithLabelValues("blocked")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.requests.WithLabelValues("error")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.blocked.WithLabelValues("address")), 0, "每次拦截只计一次")
}

func TestDialContextCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	d := NewDialer(nil)
	_, err := d.DialContext(ctx, "tcp", "93.184.216.34:443")
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
}

// TestSpansDoNotLeakURL 验证每一跳的客户端 span 只含 scheme / host / port / method / 状态码，
// 不含路径与查询参数中的令牌（LOG-50、SEC-121）。
func TestSpansDoNotLeakURL(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	port := redirectServer(t)
	c, err := NewClient(loopbackConfig(), WithTracerProvider(tp))
	require.NoError(t, err)
	base := "http://127.0.0.1:" + port

	okURL := base + "/ok?access_token=top-secret"
	sent, err := c.Send(t.Context(), Request{
		Method: http.MethodGet, URL: base + "/to?u=" + url.QueryEscape(okURL) + "&token=top-secret",
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, sent.StatusCode)
	_, err = c.Send(t.Context(), Request{URL: "http://10.0.0.1/hooks/top-secret?sign=top-secret"})
	require.ErrorIs(t, err, ErrBlocked)

	spans := rec.Ended()
	require.Len(t, spans, 3, "两跳重定向 + 一次被拒绝的请求")
	for _, s := range spans {
		assert.Equal(t, trace.SpanKindClient, s.SpanKind())
		assert.NotContains(t, s.Name(), "top-secret")
		assert.NotContains(t, s.Status().Description, "top-secret")
		for _, kv := range s.Attributes() {
			assert.NotContains(t, kv.Value.String(), "top-secret", string(kv.Key))
			assert.NotContains(t, []string{"url.full", "url.path", "url.query"}, string(kv.Key))
		}
	}
	attrs := func(i int) map[string]string {
		m := map[string]string{}
		for _, kv := range spans[i].Attributes() {
			m[string(kv.Key)] = kv.Value.String()
		}
		return m
	}
	first := attrs(0)
	assert.Equal(t, "GET", first["http.request.method"])
	assert.Equal(t, "127.0.0.1", first["server.address"])
	assert.Equal(t, port, first["server.port"])
	assert.Equal(t, "302", first["http.response.status_code"])
	assert.Equal(t, "200", attrs(1)["http.response.status_code"])
	blockedSpan := attrs(2)
	assert.Equal(t, "10.0.0.1", blockedSpan["server.address"])
	assert.Equal(t, "egress_blocked_address", blockedSpan["error.type"])
	assert.Equal(t, codes.Error, spans[2].Status().Code)
}

func TestErrorType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		err  error
		want string
	}{
		{blocked(ReasonPort, "1"), "egress_blocked_port"},
		{ErrResponseTooLarge, "response_too_large"},
		{fmt.Errorf("x: %w", context.Canceled), "canceled"},
		{context.DeadlineExceeded, "timeout"},
		{&net.OpError{Op: "dial", Err: timeoutErr{}}, "timeout"},
		{errors.New("boom"), "transport"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, errorType(tt.err), tt.err.Error())
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }
