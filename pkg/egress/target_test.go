package egress

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func fixedTargets() Config {
	cfg := DefaultConfig()
	cfg.MaxRedirects = 0
	cfg.Policy.Targets = []Target{
		{Host: "primary.example.org", Port: 443, CIDRs: []string{"64.1.2.3", "2606:4700::/32"}},
		{Host: "second.example.org", Port: 465, CIDRs: []string{"64.4.5.0/24"}},
	}
	cfg.Policy.DenyCIDRs = []string{"64.4.5.7"}
	return cfg
}

func TestFixedTargetConfig(t *testing.T) {
	t.Parallel()
	for _, host := range []string{
		"", "abc", "1.1.1.1", "0177.1", "0x7f.0x1", "HOST.example", "host.example.", "x.example:443",
		"*.example.org", "x..test", ".example", "foo.测试", "127.0.0.1.example/", "foo\x00.example", "-a.test", "x.b-",
		"foo.%41", "x@a.test", strings.Repeat("x", 64) + ".test", strings.Repeat("xyz.", 64) + "example.org",
	} {
		require.ErrorIs(t, CheckFQDN(host), ErrBlocked, host)
	}
	for _, host := range []string{"a.example", "x-1.example.org", "xn--zckza.jp"} {
		require.NoError(t, CheckFQDN(host))
	}
	for _, mutate := range []func(*Config){
		func(c *Config) { c.Policy.AllowCIDRs = []string{"127.0.0.1"} },
		func(c *Config) { c.Policy.Targets[0].CIDRs = nil },
		func(c *Config) { c.Policy.Targets[0].CIDRs = []string{"0.0.0.0/0"} },
		func(c *Config) { c.Policy.Targets[0].CIDRs = []string{"bad"} },
		func(c *Config) { c.Policy.Targets[0].Port = 65536 },
		func(c *Config) { c.Policy.Targets[0].Host = "localhost" },
		func(c *Config) { c.Policy.Targets[0].Host = "fake.localhost" },
		func(c *Config) { c.Policy.Targets[1] = c.Policy.Targets[0] },
		func(c *Config) { c.ProxyURL = "https://proxy.example.org" },
		func(c *Config) { c.MaxRedirects = 1 },
		func(c *Config) { c.MaxResponseHeaderBytes = -1 },
		func(c *Config) { c.MaxResponseHeaderBytes = strictHeaderLimit + 1 },
	} {
		cfg := fixedTargets()
		mutate(&cfg)
		_, err := NewClient(cfg)
		require.Error(t, err)
	}
}

func TestFixedTargetResolution(t *testing.T) {
	t.Parallel()
	const host = "primary.example.org"
	const secondary = "second.example.org"
	cfg := fixedTargets()
	p, err := NewPolicy(cfg.Policy)
	require.NoError(t, err)
	require.NoError(t, p.CheckTarget(host, 443))
	require.NoError(t, p.CheckTarget(secondary, 465))
	require.NoError(t, p.CheckHost(secondary))
	require.ErrorIs(t, p.CheckHost("other.example.org"), ErrBlocked)
	require.ErrorIs(t, p.CheckTarget(secondary, 443), ErrBlocked)
	require.ErrorIs(t, p.CheckTarget(host, 465), ErrBlocked)
	require.ErrorIs(t, p.CheckTarget("64.1.2.3", 443), ErrBlocked)
	require.ErrorIs(t, p.CheckTarget(host, -1), ErrBlocked)
	valid := newResolver(map[string][]string{host: {"::ffff:64.1.2.3", "2606:4700::10"}})
	ctx := t.Context()
	_, err = p.ValidateURL(ctx, "https://"+host, valid)
	require.NoError(t, err)
	_, err = p.ValidateURL(ctx, "http://"+host+":443", valid)
	require.ErrorIs(t, err, ErrBlocked)
	_, err = p.ValidateURL(ctx, "https://"+secondary+":465", newResolver(map[string][]string{secondary: {"64.4.5.7"}}))
	require.ErrorIs(t, err, ErrBlocked)

	for _, other := range []string{"64.4.5.9", "2001:db8::1", "::ffff:169.254.169.254", "10.0.0.1", "2606:4700::1%zone"} {
		dns := newResolver(map[string][]string{host: {"64.1.2.3", other}})
		_, err = p.ValidateURL(ctx, "https://"+host, dns)
		require.ErrorIs(t, err, ErrBlocked)
		for _, nt := range []string{"tcp", "tcp4", "tcp6"} {
			// 任何候选不合法，甚至不能到套接字创建回调。
			d := NewDialer(p, WithResolver(dns))
			_, err = d.DialContext(WithPermit(ctx, func() error { t.Fatal("未拒绝混合解析"); return nil }, nil), nt, host+":443")
			require.ErrorIs(t, err, ErrBlocked)
		}
	}

	// 配置期结果合规，建连时同域名切换到不合规地址。
	valid.add(host, "127.0.0.1")
	c, err := NewClient(cfg, WithResolver(valid))
	require.NoError(t, err)
	_, err = c.Send(WithPermit(ctx, okPermit, okPermit), Request{URL: "https://" + host})
	require.ErrorIs(t, err, ErrBlocked)
}

func TestFixedTargetControl(t *testing.T) {
	t.Parallel()
	p, err := NewPolicy(fixedTargets().Policy)
	require.NoError(t, err)
	check := NewDialer(p).controlTarget("primary.example.org", 443)
	ctx := t.Context()
	for _, addr := range []string{"64.1.2.3:465", "64.4.5.8:443", "127.0.0.1:443", "unparseable"} {
		require.ErrorIs(t, check(ctx, "tcp", addr, nil), ErrBlocked)
	}
	require.ErrorIs(t, check(ctx, "tcp", "64.1.2.3:443", nil), ErrNoPermit)
	require.ErrorIs(t, check(WithPermit(ctx, nil, nil), "tcp", "64.1.2.3:443", nil), ErrNoPermit)
	denied := errors.New("已失效")
	require.ErrorIs(t, check(WithPermit(ctx, func() error { return denied }, nil), "tcp", "64.1.2.3:443", nil), denied)
	child, cancel := context.WithCancel(ctx)
	permit := WithPermit(child, okPermit, nil)
	cancel()
	require.ErrorIs(t, check(permit, "tcp", "64.1.2.3:443", nil), context.Canceled)
	require.NoError(t, check(WithPermit(ctx, okPermit, nil), "tcp", "64.1.2.3:443", nil))
}

func okPermit() error { return nil }

func TestGuardWrites(t *testing.T) {
	t.Parallel()
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	c := GuardWrites(conn, nil)
	_, err := c.Write([]byte("blocked"))
	require.ErrorIs(t, err, ErrNoPermit)
	n := 0
	w := GuardWrites(conn, func() error { n++; return context.Canceled })
	_, err = w.Write(nil)
	require.NoError(t, err)
	for range 2 {
		_, err = w.Write([]byte("blocked"))
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Equal(t, 1, n)
	open := GuardWrites(conn, nil)
	_, err = secureHTTP(t.Context(), conn, "invalid", nil)
	require.Error(t, err)
	// 连接已关闭：写入被拒过的一方读到拒绝原因，其余一方仍读到原始错误。
	_, err = w.Read(make([]byte, 1))
	require.ErrorIs(t, err, context.Canceled)
	_, err = open.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.NotErrorIs(t, err, ErrNoPermit)
}

func TestStrictTransport(t *testing.T) {
	t.Parallel()
	var received atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Baggage") != "" || r.Header.Get("X-Iot-Principal") != "" || r.Header.Get("Idempotency-Key") != "" {
			t.Error("内部头被发送")
		}
		received.Add(1)
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/unexpected", http.StatusTemporaryRedirect)
		case "/oversize":
			w.Header().Set("Padding", strings.Repeat("a", 32<<10))
		}
	}))
	t.Cleanup(server.Close)
	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)
	const host = "example.com"
	u.Host = net.JoinHostPort(host, u.Port())
	cfg := fixedTargets()
	cfg.Policy.Targets = []Target{{Host: host, Port: port, CIDRs: []string{"127.0.0.1"}}}
	res := newResolver(map[string][]string{host: {"127.0.0.1"}})
	c, err := NewClient(cfg, WithResolver(res))
	require.NoError(t, err)
	defer c.CloseIdleConnections()
	ctx := t.Context()
	_, err = c.Send(ctx, Request{URL: u.String()})
	require.ErrorIs(t, err, ErrNoPermit)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), http.NoBody)
	require.NoError(t, err)
	req.Host = "evil.example"
	raw, err := c.Do(req)
	if raw != nil {
		require.NoError(t, raw.Body.Close())
	}
	require.ErrorIs(t, err, ErrBlocked)

	// 即便在清单中明写回环，生产构造也不放行。
	_, err = c.Send(WithPermit(ctx, okPermit, okPermit), Request{URL: u.String()})
	require.ErrorIs(t, err, ErrBlocked)
	// 仅本包白盒测试改内存策略，验证回环上的 TLS、真实写出、重定向与连接隔离。无对外选项放宽严格模式。
	c.policy.allow = mustPrefixes("127.0.0.1")
	tr := c.http.Transport.(*guardTransport).next.(*http.Transport)
	require.Equal(t, int64(strictHeaderLimit), tr.MaxResponseHeaderBytes)
	require.True(t, tr.DisableKeepAlives)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	tr.TLSClientConfig.RootCAs = roots
	var calls atomic.Int64
	permit := WithPermit(ctx, okPermit, func() error { calls.Add(1); return context.DeadlineExceeded })
	_, err = c.Send(permit, Request{URL: u.String()})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, int64(0), received.Load())
	require.Equal(t, int64(1), calls.Load())
	h := http.Header{"Baggage": {"sensitive"}, "X-Iot-Principal": {"secret"}, "Idempotency-Key": {"token"}}
	for _, test := range []struct {
		path string
		code int
	}{{"/redirect", 307}, {"/ok", 200}, {"/oversize", 0}} {
		u.Path = test.path
		permit = WithPermit(ctx, okPermit, func() error { calls.Add(1); return nil })
		resp, err := c.Send(permit, Request{URL: u.String(), Header: h, Body: []byte("one")})
		if test.code == 0 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, test.code, resp.StatusCode)
		}
	}
	require.Equal(t, int64(4), calls.Load())
	require.Equal(t, int64(3), received.Load())
}

func TestStrictHandshakeError(t *testing.T) {
	t.Parallel()
	s, peer := net.Pipe()
	require.NoError(t, peer.Close())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := secureHTTP(ctx, s, "wrong.test:443", &tls.Config{MinVersion: tls.VersionTLS12})
	require.Error(t, err)
}
