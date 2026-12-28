package httpx

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/grpcx"
)

func mustProxies(t testing.TB, cidrs ...string) TrustedProxies {
	t.Helper()
	p, err := ParseTrustedProxies(cidrs)
	require.NoError(t, err)
	return p
}

func TestResolveClientIP(t *testing.T) {
	t.Parallel()
	trusted := mustProxies(t, "10.0.0.0/8", "fd00::/8")
	many := make([]string, 25)
	for i := range many {
		many[i] = "10.0.0." + string(rune('1'+i%9))
	}
	cases := []struct {
		name   string
		remote string
		xff    []string
		want   string
	}{
		{"对端不可信时忽略 XFF", "203.0.113.7:5000", []string{"1.1.1.1"}, "203.0.113.7"},
		{"对端可信、没有 XFF", "10.1.1.1:443", nil, "10.1.1.1"},
		{"取最右的不可信地址", "10.1.1.1:443", []string{"198.51.100.1, 203.0.113.9, 10.2.2.2"}, "203.0.113.9"},
		{"多个 XFF 头按顺序拼接", "10.1.1.1:443", []string{"198.51.100.1", "203.0.113.9, 10.2.2.2"}, "203.0.113.9"},
		{"伪造的左侧条目不被采信", "10.1.1.1:443", []string{"6.6.6.6, 203.0.113.9"}, "203.0.113.9"},
		{"无法解析时取最近的可信地址", "10.1.1.1:443", []string{"203.0.113.9, garbage, 10.2.2.2"}, "10.2.2.2"},
		{"紧邻对端的条目无法解析时取对端", "10.1.1.1:443", []string{"203.0.113.9, garbage"}, "10.1.1.1"},
		{"全部可信时取最左一项", "10.1.1.1:443", []string{"10.3.3.3, 10.2.2.2"}, "10.3.3.3"},
		{"带端口与方括号", "10.1.1.1:443", []string{"[2001:db8::1]:8443, 203.0.113.9:80"}, "203.0.113.9"},
		{"IPv6 方括号无端口", "10.1.1.1:443", []string{"[2001:db8::1]"}, "2001:db8::1"},
		{"丢弃 zone", "10.1.1.1:443", []string{"fe80::1%eth0"}, "fe80::1"},
		{"IPv4 映射地址还原", "[::ffff:10.1.1.1]:443", []string{"::ffff:203.0.113.9"}, "203.0.113.9"},
		{"IPv6 可信代理", "[fd00::1]:443", []string{"2001:db8::7"}, "2001:db8::7"},
		{"最多检查 20 项", "10.1.1.1:443", append([]string{"203.0.113.9"}, many...), "10.0.0.6"},
		{"空条目", "10.1.1.1:443", []string{""}, "10.1.1.1"},
	}
	for _, c := range cases {
		got := ResolveClientIP(c.remote, c.xff, trusted)
		assert.Equal(t, c.want, got.String(), c.name)
	}
	assert.False(t, ResolveClientIP("bufconn", nil, trusted).IsValid(), "对端无法解析")
}

func TestParseTrustedProxies(t *testing.T) {
	t.Parallel()
	p := mustProxies(t, " 10.1.2.3/8 ")
	assert.Equal(t, netip.MustParsePrefix("10.0.0.0/8"), p[0], "按掩码规范化")
	_, err := ParseTrustedProxies([]string{"10.0.0.1"})
	assert.Error(t, err, "缺少前缀长度")
}

func TestClientHTTPS(t *testing.T) {
	t.Parallel()
	const trustedPeer, direct = "10.1.1.1:443", "192.0.2.1:1234"
	proxies := mustProxies(t, "10.0.0.0/8")
	for _, tc := range []struct {
		name, peer, scheme string
		proto              []string
		want               bool
	}{
		{"直连 TLS", direct, "https", nil, true},
		{"直连明文", direct, "http", nil, false},
		{"忽略客户端伪造", direct, "http", []string{"https"}, false},
		{"无法识别的对端", "bufconn", "http", []string{"https"}, false},
		{"可信代理终止 TLS", trustedPeer, "http", []string{"https"}, true},
		{"可信代理缺少外部协议", trustedPeer, "https", nil, false},
		{"拒绝代理间 TLS 冒充", trustedPeer, "https", []string{"http"}, false},
		{"拒绝拼接值", trustedPeer, "http", []string{"https,http"}, false},
		{"拒绝重复头", trustedPeer, "https", []string{"https", "http"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.scheme+"://test/", http.NoBody)
			r.RemoteAddr = tc.peer
			for _, proto := range tc.proto {
				r.Header.Add("X-Forwarded-Proto", proto)
			}
			assert.Equal(t, tc.want, IsHTTPS(r, proxies))
			assert.False(t, ClientHTTPSFrom(r.Context()))
			h := ClientIP(proxies)(http.HandlerFunc(func(_ http.ResponseWriter, got *http.Request) {
				assert.Equal(t, tc.want, ClientHTTPSFrom(got.Context()))
				assert.Empty(t, got.Header.Values("X-Forwarded-Proto"))
			}))
			h.ServeHTTP(httptest.NewRecorder(), r)
		})
	}
}

func TestSanitizeUserAgent(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "curl/8.0", sanitizeUserAgent("curl/8.0"))
	assert.Equal(t, "ab", sanitizeUserAgent("a\x00\nb"))
	assert.Equal(t, "Mozilla ", sanitizeUserAgent("Mozilla 浏览器"))
	assert.Len(t, sanitizeUserAgent(strings.Repeat("x", 300)), maxUserAgentLen)
}

func TestClientIPMiddleware(t *testing.T) {
	t.Parallel()
	var got *http.Request
	h := ClientIP(mustProxies(t, "10.0.0.0/8"))(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = r
	}))
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/users", http.NoBody)
	r.RemoteAddr = "10.9.9.9:1234"
	for _, k := range forwardingHeaders {
		r.Header.Set(k, "203.0.113.9")
	}
	r.Header.Set("User-Agent", "agent/1.0")
	h.ServeHTTP(httptest.NewRecorder(), r)
	require.NotNil(t, got)
	for _, k := range forwardingHeaders {
		assert.Empty(t, got.Header.Get(k), "转发类请求头 %s 应被删除", k)
	}
	assert.Equal(t, "203.0.113.9", r.Header.Get("X-Forwarded-For"), "不修改调用方的请求头")
	assert.Equal(t, grpcx.ClientInfo{IP: "203.0.113.9", UserAgent: "agent/1.0", Trusted: true},
		grpcx.ClientInfoFrom(got.Context()))
	assert.Equal(t, netip.MustParseAddr("203.0.113.9"), ClientAddrFrom(got.Context()))

	r = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody)
	r.RemoteAddr = "pipe"
	h.ServeHTTP(httptest.NewRecorder(), r)
	assert.Empty(t, grpcx.ClientInfoFrom(got.Context()).IP, "对端无法解析时不设置 IP")
}

// FuzzClientIP：任意 XFF 不 panic；结果只可能是对端或 XFF 中的地址；对端不可信时恒为对端。
func FuzzClientIP(f *testing.F) {
	f.Add("10.1.1.1:443", "198.51.100.1, 203.0.113.9, 10.2.2.2", true)
	f.Add("203.0.113.7:5000", "1.1.1.1", true)
	f.Add("[fd00::1]:443", "[2001:db8::1]:80, fe80::1%eth0", false)
	f.Add("10.1.1.1:443", ",,,", true)
	trusted := mustProxies(f, "10.0.0.0/8", "fd00::/8")
	f.Fuzz(func(t *testing.T, remote, xff string, peerTrusted bool) {
		tp := trusted
		if !peerTrusted {
			tp = nil
		}
		got := ResolveClientIP(remote, []string{xff}, tp)
		peer := peerAddr(remote)
		if !peer.IsValid() || !tp.contains(peer) {
			if got != peer {
				t.Fatalf("对端不可信时结果须为对端：remote=%q got=%v", remote, got)
			}
			return
		}
		if got == peer {
			return
		}
		for e := range strings.SplitSeq(xff, ",") {
			if a, ok := parseAddr(e); ok && a == got {
				return
			}
		}
		t.Fatalf("结果 %v 既不是对端也不在 XFF 中：remote=%q xff=%q", got, remote, xff)
	})
}
