package egress

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// fakeResolver 按主机名依次返回预设结果（最后一个结果重复），用于模拟 DNS rebinding。
type fakeResolver struct {
	mu      sync.Mutex
	answers map[string][][]netip.Addr
	calls   map[string]int
}

func newResolver(kv map[string][]string) *fakeResolver {
	r := &fakeResolver{answers: map[string][][]netip.Addr{}, calls: map[string]int{}}
	for host, ips := range kv {
		r.add(host, ips...)
	}
	return r
}

// add 为 host 追加一轮解析结果。
func (r *fakeResolver) add(host string, ips ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	addrs := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		addrs = append(addrs, netip.MustParseAddr(ip))
	}
	r.answers[host] = append(r.answers[host], addrs)
}

func (r *fakeResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rounds, ok := r.answers[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	i := min(r.calls[host], len(rounds)-1)
	r.calls[host]++
	return rounds[i], nil
}

func (r *fakeResolver) callCount(host string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[host]
}

func TestCheckAddrDefaults(t *testing.T) {
	t.Parallel()
	blockedAddrs := []string{
		"0.0.0.0", "0.1.2.3", "10.1.2.3", "100.64.0.1", "100.100.100.200", "127.0.0.1", "127.255.255.254",
		"169.254.169.254", "169.254.0.23", "169.254.170.2", "172.16.0.1", "172.31.255.255", "192.0.0.192",
		"192.0.2.1", "192.88.99.1", "192.168.1.1", "198.18.0.1", "198.51.100.1", "203.0.113.1", "224.0.0.1",
		"239.255.255.250", "240.0.0.1", "255.255.255.255", "168.63.129.16",
		"::", "::1", "::127.0.0.1", "::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254",
		"64:ff9b::7f00:1", "64:ff9b:1::1", "100::1", "2001::1", "2001:db8::1", "2002:7f00:1::1", "3fff::1",
		"5f00::1", "fc00::1", "fd00:ec2::254", "fe80::1", "fe80::1%eth0", "fec0::1", "ff02::1",
		// IPv4-translated（SIIT）与 2000::/3 以外的其他保留空间
		"::ffff:0:7f00:1", "::ffff:0:a9fe:a9fe", "::2", "::1:0:0:1", "1::1", "100:1::1", "4000::1", "e000::1",
	}
	for _, s := range blockedAddrs {
		err := DefaultPolicy().CheckAddr(netip.MustParseAddr(s))
		require.ErrorIs(t, err, ErrBlocked, s)
		assert.Equal(t, ReasonAddress, ReasonOf(err), s)
	}
	allowed := []string{
		"8.8.8.8", "93.184.216.34", "172.32.0.1", "100.128.0.1", "11.0.0.1", "2606:4700::1111",
		"2400:3200::1", "::ffff:8.8.8.8",
	}
	for _, s := range allowed {
		assert.NoError(t, DefaultPolicy().CheckAddr(netip.MustParseAddr(s)), s)
	}
	assert.ErrorIs(t, DefaultPolicy().CheckAddr(netip.Addr{}), ErrBlocked, "零值地址")
}

func TestPolicyLists(t *testing.T) {
	t.Parallel()
	p, err := NewPolicy(PolicyConfig{
		AllowCIDRs:   []string{"10.0.0.0/8", "::ffff:192.168.1.0/120", "fd12::1"},
		DenyCIDRs:    []string{"10.1.0.0/16", "8.8.8.8"},
		AllowHosts:   []string{"*.example.com", "api.partner.io", "93.184.216.34"},
		DenyHosts:    []string{"bad.example.com"},
		AllowedPorts: []int{443, 8443},
	})
	require.NoError(t, err)

	tests := []struct {
		addr string
		ok   bool
	}{
		{"10.2.3.4", true},
		{"10.1.3.4", false},
		{"8.8.8.8", false},
		{"192.168.1.5", true},
		{"192.168.2.5", false},
		{"fd12::1", true},
		{"fd12::2", false},
		{"1.1.1.1", true},
	}
	for _, tt := range tests {
		err := p.CheckAddr(netip.MustParseAddr(tt.addr))
		assert.Equal(t, tt.ok, err == nil, tt.addr)
	}

	hosts := []struct {
		host string
		ok   bool
	}{
		{"a.example.com", true},
		{"A.B.Example.COM.", true},
		{"example.com", false},
		{"bad.example.com", false},
		{"api.partner.io", true},
		{"partner.io", false},
		{"evil.com", false},
		{"93.184.216.34", true},
		{"1.1.1.1", false},
	}
	for _, tt := range hosts {
		err := p.CheckHost(tt.host)
		assert.Equal(t, tt.ok, err == nil, tt.host)
		if err != nil {
			assert.Equal(t, ReasonHost, ReasonOf(err), tt.host)
		}
	}
	require.NoError(t, p.CheckPort(443))
	assert.Equal(t, ReasonPort, ReasonOf(p.CheckPort(80)))
	assert.Equal(t, ReasonPort, ReasonOf(DefaultPolicy().CheckPort(0)))
	assert.Equal(t, ReasonPort, ReasonOf(DefaultPolicy().CheckPort(70000)))
	assert.Equal(t, ReasonHost, ReasonOf(DefaultPolicy().CheckHost("")))
}

// TestHardBlockedCannotBeAllowed 验证云元数据地址不能被 AllowCIDRs 放行，只能被 DenyCIDRs 追加禁止。
func TestHardBlockedCannotBeAllowed(t *testing.T) {
	t.Parallel()
	p, err := NewPolicy(PolicyConfig{
		AllowCIDRs: []string{"169.254.0.0/16", "100.64.0.0/10", "192.0.0.0/24", "168.63.0.0/16", "fd00::/8"},
		DenyCIDRs:  []string{"169.254.1.2"},
	})
	require.NoError(t, err)
	tests := []struct {
		addr string
		ok   bool
	}{
		{"169.254.1.1", true},
		{"169.254.1.2", false},
		{"100.64.0.1", true},
		{"fd00:ec2::1", true},
		{"169.254.169.254", false},
		{"::ffff:169.254.169.254", false},
		{"169.254.170.2", false},
		{"169.254.0.23", false},
		{"100.100.100.200", false},
		{"192.0.0.192", false},
		{"168.63.129.16", false},
		{"fd00:ec2::254", false},
	}
	for _, tt := range tests {
		err := p.CheckAddr(netip.MustParseAddr(tt.addr))
		assert.Equal(t, tt.ok, err == nil, tt.addr)
	}
}

func TestNewPolicyErrors(t *testing.T) {
	t.Parallel()
	for _, cfg := range []PolicyConfig{
		{AllowCIDRs: []string{"0.0.0.0/0"}},
		{AllowCIDRs: []string{"::/0"}},
		{AllowCIDRs: []string{"10.0.0.0/33"}},
		{DenyCIDRs: []string{"not-an-ip"}},
		{AllowHosts: []string{"*"}},
		{DenyHosts: []string{"a b.com"}},
		{AllowHosts: []string{"http://x.com"}},
		{AllowedPorts: []int{0}},
		{AllowedPorts: []int{65536}},
	} {
		_, err := NewPolicy(cfg)
		assert.Error(t, err, "%+v", cfg)
	}
}

func TestBlockedError(t *testing.T) {
	t.Parallel()
	err := blocked(ReasonAddress, "127.0.0.1")
	assert.Contains(t, err.Error(), "address")
	assert.Contains(t, err.Error(), "127.0.0.1")
	wrapped := errors.Join(errors.New("x"), err)
	assert.ErrorIs(t, wrapped, ErrBlocked)
	assert.Equal(t, ReasonAddress, ReasonOf(wrapped))
	assert.Empty(t, ReasonOf(errors.New("other")))
	assert.NotErrorIs(t, errors.New("other"), ErrBlocked)
}

// TestValidateURLBypasses 覆盖常见的 SSRF 绕过写法（TEST-50）。
func TestValidateURLBypasses(t *testing.T) {
	t.Parallel()
	res := newResolver(map[string][]string{
		"example.com":   {"93.184.216.34"},
		"internal.test": {"10.0.0.1"},
		"mixed.test":    {"93.184.216.34", "127.0.0.1"},
		"meta.test":     {"169.254.169.254"},
		"mapped.test":   {"::ffff:127.0.0.1"},
	})
	tests := []struct {
		name    string
		url     string
		reason  BlockReason // 为空且 invalid=false 表示应通过
		invalid bool
	}{
		{name: "ok_https", url: "https://example.com/hook?x=1"},
		{name: "ok_ip_port", url: "http://93.184.216.34:8080/x"},
		{name: "ok_ipv6", url: "https://[2606:4700::1111]/"},
		{name: "loopback", url: "http://127.0.0.1/", reason: ReasonAddress},
		{name: "decimal_ip", url: "http://2130706433/", reason: ReasonAmbiguousIP},
		{name: "octal_ip", url: "http://0177.0.0.1/", reason: ReasonAmbiguousIP},
		{name: "hex_ip", url: "http://0x7f.0.0.1/", reason: ReasonAmbiguousIP},
		{name: "hex_whole", url: "http://0x7f000001/", reason: ReasonAmbiguousIP},
		{name: "short_ip", url: "http://127.1/", reason: ReasonAmbiguousIP},
		{name: "zero_short", url: "http://0/", reason: ReasonAmbiguousIP},
		{name: "leading_zero", url: "http://010.0.0.1/", reason: ReasonAmbiguousIP},
		{name: "trailing_dot_ip", url: "http://127.0.0.1./", reason: ReasonAmbiguousIP},
		{name: "zero_addr", url: "http://0.0.0.0:8080/", reason: ReasonAddress},
		{name: "ipv6_unspecified", url: "http://[::]/", reason: ReasonAddress},
		{name: "ipv6_loopback", url: "http://[::1]:8080/", reason: ReasonAddress},
		{name: "ipv4_mapped", url: "http://[::ffff:127.0.0.1]/", reason: ReasonAddress},
		{name: "ipv4_mapped_hex", url: "http://[::ffff:7f00:1]/", reason: ReasonAddress},
		{name: "ipv4_mapped_metadata", url: "http://[0:0:0:0:0:ffff:a9fe:a9fe]/", reason: ReasonAddress},
		{name: "ipv6_zone", url: "http://[fe80::1%25eth0]/", reason: ReasonAddress},
		{name: "nat64", url: "http://[64:ff9b::a9fe:a9fe]/", reason: ReasonAddress},
		{name: "ipv4_translated", url: "http://[::ffff:0:7f00:1]/", reason: ReasonAddress},
		{name: "ipv4_translated_metadata", url: "http://[::ffff:0:a9fe:a9fe]/", reason: ReasonAddress},
		{name: "ipv6_reserved", url: "http://[1::1]/", reason: ReasonAddress},
		{name: "metadata", url: "http://169.254.169.254/latest/meta-data/", reason: ReasonAddress},
		{name: "aliyun_metadata", url: "http://100.100.100.200/latest/meta-data/", reason: ReasonAddress},
		{name: "credentials", url: "http://user:pass@example.com/", reason: ReasonCredentials},
		{name: "userinfo_confusion", url: "http://example.com@127.0.0.1/", reason: ReasonCredentials},
		{name: "fragment_confusion", url: "http://127.0.0.1#@example.com/", reason: ReasonAddress},
		{name: "localhost", url: "http://localhost:8080/", reason: ReasonHost},
		{name: "localhost_upper_dot", url: "http://LOCALHOST./", reason: ReasonHost},
		{name: "sub_localhost", url: "http://a.localhost/", reason: ReasonHost},
		{name: "dns_private", url: "http://internal.test/", reason: ReasonAddress},
		{name: "dns_mixed", url: "http://mixed.test/", reason: ReasonAddress},
		{name: "dns_metadata", url: "http://meta.test/", reason: ReasonAddress},
		{name: "dns_mapped", url: "http://mapped.test/", reason: ReasonAddress},
		{name: "file_scheme", url: "file:///etc/passwd", reason: ReasonScheme},
		{name: "gopher_scheme", url: "gopher://example.com:70/_x", reason: ReasonScheme},
		{name: "ftp_scheme", url: "ftp://example.com/", reason: ReasonScheme},
		{name: "dict_scheme", url: "dict://example.com:11211/stat", reason: ReasonScheme},
		{name: "ws_scheme", url: "ws://example.com/", reason: ReasonScheme},
		{name: "no_scheme", url: "//example.com/", reason: ReasonScheme},
		{name: "port_zero", url: "http://example.com:0/", reason: ReasonPort},
		{name: "port_too_big", url: "http://example.com:99999/", reason: ReasonPort},
		{name: "opaque", url: "http:example.com", invalid: true},
		{name: "no_host", url: "http:///path", invalid: true},
		{name: "empty", url: "", invalid: true},
		{name: "bad_escape", url: "http://exa%zzmple.com/", invalid: true},
		{name: "nxdomain", url: "http://nxdomain.test/", invalid: true},
	}
	p := DefaultPolicy()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			u, err := p.ValidateURL(t.Context(), tt.url, res)
			if tt.reason == "" && !tt.invalid {
				require.NoError(t, err)
				assert.NotNil(t, u)
				return
			}
			require.Error(t, err)
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			if tt.reason != "" {
				require.ErrorIs(t, err, ErrBlocked)
				assert.Equal(t, tt.reason, ReasonOf(err))
				assert.Equal(t, string(tt.reason), errorx.From(err).Metadata()["egress_reason"])
			} else {
				assert.NotErrorIs(t, err, ErrBlocked)
			}
		})
	}
}

func TestPackageValidateURL(t *testing.T) {
	t.Parallel()
	_, err := ValidateURL(t.Context(), "http://127.0.0.1/")
	require.ErrorIs(t, err, ErrBlocked)
	u, err := ValidateURL(t.Context(), "https://8.8.8.8/dns-query")
	require.NoError(t, err)
	assert.Equal(t, "8.8.8.8", u.Hostname())
	assert.ErrorIs(t, DefaultPolicy().CheckURL(nil), ErrInvalidURL)
}

func FuzzValidateURL(f *testing.F) {
	for _, s := range []string{
		"https://example.com/", "http://127.0.0.1/", "http://2130706433/", "http://[::ffff:127.0.0.1]/",
		"http://user@example.com/", "file:///etc/passwd", "http://0x7f.1/", "http://[fe80::1%25eth0]/",
		"http://example.com:65535/", "http://a.localhost/",
	} {
		f.Add(s)
	}
	res := &staticResolver{addr: netip.MustParseAddr("93.184.216.34")}
	p := DefaultPolicy()
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := p.validateURL(context.Background(), raw, res)
		if err != nil {
			return
		}
		// 通过校验的 URL 必须满足全部不变式。
		if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
			t.Fatalf("接受了非 HTTP 协议: %q", raw)
		}
		if u.User != nil {
			t.Fatalf("接受了带凭据的 URL: %q", raw)
		}
		host := u.Hostname()
		if a, err := netip.ParseAddr(host); err == nil {
			if containsAddr(defaultBlocked, a.Unmap().WithZone("")) {
				t.Fatalf("接受了被禁止的地址: %q", raw)
			}
		} else if endsInNumber(normalizeHost(host)) {
			t.Fatalf("接受了非规范 IP 写法: %q", raw)
		}
	})
}

// staticResolver 对任何主机返回同一个地址。
type staticResolver struct{ addr netip.Addr }

func (s *staticResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return []netip.Addr{s.addr}, nil
}
