package listener

import (
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/pires/go-proxyproto"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
)

func proxyMode() conf.ProxyProtocol {
	return conf.ProxyProtocol{Mode: "require", TrustedCIDRs: []string{"127.0.0.0/8"}}
}

func proxyPayload(t *testing.T, version byte, addr string) []byte {
	t.Helper()
	src := net.TCPAddrFromAddrPort(netip.MustParseAddrPort(addr))
	dst := net.TCPAddrFromAddrPort(netip.MustParseAddrPort("192.0.2.10:1883"))
	if src.AddrPort().Addr().Is6() {
		dst = net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[2001:db8::2]:1883"))
	}
	b, err := proxyproto.HeaderProxyFromAddrs(version, src, dst).Format()
	require.NoError(t, err)
	return b
}

func TestProxyProtocol(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	cfg := config()
	cfg.MQTT.ProxyProtocol = proxyMode()
	cfg.MQTT.TLSAddr = localhost
	cfg.MQTT.TLS = f.deploy(t)
	// 每个真实 IP 只能接入一次，同一代理的其他来源可继续接入。
	cfg.Admission.IP = ratelimit.Limit{Rate: 1, Burst: 1, Period: time.Minute}
	calls := make(chan session, 4)
	s := newServer(cfg, clock.Real(), echo(calls))
	start(t, s)
	for _, tc := range []struct {
		source, transport string
		version           byte
	}{
		{"192.0.2.20:6501", "tcp", 1},
		{"[2001:db8::3]:4321", "tcp", 2},
		{"192.0.2.21:7654", "tls", 2},
	} {
		wire := tcpDial(t, s.Addr(tc.transport))
		header := proxyPayload(t, tc.version, tc.source)
		if tc.transport == "tcp" {
			// MQTT 首包与头在同一次写入中抵达，不能在解析头时丢弃后续字节。
			_, err := wire.Write(append(header, 0xc0, 0))
			require.NoError(t, err)
			var response [2]byte
			_, err = io.ReadFull(wire, response[:])
			require.NoError(t, err)
			require.Equal(t, [2]byte{0xc0, 0}, response)
		} else {
			_, err := wire.Write(header)
			require.NoError(t, err)
			secure := tls.Client(wire, f.settings(true))
			require.NoError(t, secure.HandshakeContext(t.Context()))
			roundtrip(t, secure)
		}
		msg := receive(t, calls)
		require.Equal(t, tc.transport, msg.transport)
		require.Equal(t, tc.source, msg.conn.RemoteAddr().String())
		require.Equal(t, wire.RemoteAddr(), msg.conn.LocalAddr())
	}
	retry := tcpDial(t, s.Addr("tcp"))
	_, err := retry.Write(proxyPayload(t, 2, "192.0.2.20:6502"))
	require.NoError(t, err)
	assertClosed(t, retry)
	require.Empty(t, calls)
}

func TestRejectInvalidProxySources(t *testing.T) {
	t.Parallel()
	cfg := config()
	cfg.MQTT.ProxyProtocol = proxyMode()
	calls := make(chan session, 2)
	s := newServer(cfg, clock.Real(), echo(calls))
	start(t, s)
	for _, header := range [][]byte{
		{0x10, 0},
		[]byte("PROXY UNKNOWN\r\n"),
		[]byte("PROXY TCP4 0.0.0.0 192.0.2.10 9 1883\r\n"),
		[]byte("PROXY TCP4 192.0.2.20 192.0.2.10 0 1883\r\n"),
		[]byte("PROXY TCP4 junk 192.0.2.10 22 1883\r\n"),
		append(bytes.Clone(proxyproto.SIGV2), byte(proxyproto.LOCAL), 0, 0, 0),
	} {
		conn := tcpDial(t, s.Addr("tcp"))
		_, err := conn.Write(header)
		require.NoError(t, err)
		assertClosed(t, conn)
	}
	require.Empty(t, calls)
	cfg.MQTT.ProxyProtocol.TrustedCIDRs = []string{"192.0.2.0/24"}
	untrusted := newServer(cfg, clock.Real(), echo(calls))
	start(t, untrusted)
	assertClosed(t, tcpDial(t, untrusted.Addr("tcp")))
	require.Empty(t, calls)
}

// 仅为喂入任意字节的协议模糊测试提供固定 TCP 对端。
type proxyInput struct {
	net.Conn
	r *bytes.Reader
}

func (c *proxyInput) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *proxyInput) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5000}
}

func FuzzProxyHeader(f *testing.F) {
	f.Add([]byte("PROXY TCP4 192.0.2.1 192.0.2.2 65000 1883\r\n\x10\x00"))
	f.Add(append(bytes.Clone(proxyproto.SIGV2), 0x21, 0x11, 0, 12, 192, 0, 2, 1, 192, 0, 2, 2, 0, 88, 7, 91))
	f.Add([]byte("PROXY UNKNOWN\r\n"))
	s := &Server{trusted: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}
	f.Fuzz(func(t *testing.T, data []byte) {
		raw := &proxyInput{r: bytes.NewReader(data)}
		conn, err := s.source(raw)
		if err != nil {
			return
		}
		require.NotSame(t, raw, conn)
		require.IsType(t, &net.TCPAddr{}, conn.RemoteAddr())
		left, err := io.ReadAll(conn)
		require.NoError(t, err)
		require.True(t, bytes.HasSuffix(data, left))
	})
}
