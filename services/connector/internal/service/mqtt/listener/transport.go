package listener

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	proxyproto "github.com/pires/go-proxyproto"

	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
)

// 在进入长期读循环前归还准入和传输握手的临时栈空间。
func (s *Server) handshake(ctx context.Context, raw net.Conn, transport string,
	started time.Time,
) (net.Conn, []*x509.Certificate, error) {
	deadline := started.Add(s.cfg.ConnectTimeout)
	if err := raw.SetDeadline(deadline); err != nil {
		return nil, nil, fmt.Errorf("mqtt: 设置握手时限: %w", err)
	}
	conn, err := s.source(raw)
	if err != nil {
		return nil, nil, err
	}
	ip, ok := peerIP(conn.RemoteAddr())
	if !ok {
		return nil, nil, errors.New("mqtt: 无效对端地址")
	}
	result, err := ratelimit.Allow(ctx, s.ipRate, ip.String(), s.limits.IP)
	if err != nil {
		return nil, nil, fmt.Errorf("mqtt: IP 准入: %w", err)
	}
	if !result.Allowed {
		return nil, nil, errors.New("mqtt: IP 连接过于频繁")
	}

	var chain []*x509.Certificate
	if transport == "tls" || transport == "wss" {
		secured := tls.Server(conn, s.tls.current.Load())
		if err := secured.HandshakeContext(ctx); err != nil {
			return nil, nil, fmt.Errorf("mqtt: TLS 握手: %w", err)
		}
		if verified := secured.ConnectionState().VerifiedChains; len(verified) > 0 {
			chain = verified[0]
		}
		conn = secured
	}
	if transport == "ws" || transport == "wss" {
		conn, err = s.upgrade(conn, deadline)
		if err != nil {
			return nil, nil, err
		}
	}
	return conn, chain, nil
}

func trustedProxies(cfg conf.ProxyProtocol) ([]netip.Prefix, error) {
	switch cfg.Mode {
	case "off":
		return nil, nil
	case "require":
		if len(cfg.TrustedCIDRs) == 0 {
			return nil, errors.New("mqtt: PROXY 缺少可信网段")
		}
	default:
		return nil, errors.New("mqtt: PROXY 模式不合法")
	}
	out := make([]netip.Prefix, 0, len(cfg.TrustedCIDRs))
	for _, cidr := range cfg.TrustedCIDRs {
		p, err := netip.ParsePrefix(cidr)
		if err != nil {
			return nil, fmt.Errorf("mqtt: 解析可信网段: %w", err)
		}
		out = append(out, p)
	}
	return out, nil
}

func peerIP(addr net.Addr) (netip.Addr, bool) {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok || tcp == nil || tcp.Port < 1 || tcp.Port > 65535 {
		return netip.Addr{}, false
	}
	ip := tcp.AddrPort().Addr().Unmap()
	return ip, ip.IsValid() && !ip.IsUnspecified() && !ip.IsMulticast()
}

func (s *Server) source(raw net.Conn) (net.Conn, error) {
	if len(s.trusted) == 0 {
		return raw, nil
	}
	ip, ok := peerIP(raw.RemoteAddr())
	if !ok || !slices.ContainsFunc(s.trusted, func(p netip.Prefix) bool { return p.Contains(ip) }) {
		return nil, errors.New("mqtt: 不受信任的 PROXY 对端")
	}
	// 先完整解析头再读取来源。缺失、LOCAL、UNKNOWN 或非 TCP 均不能回退到代理地址。
	reader := bufio.NewReaderSize(raw, 256)
	header, err := proxyproto.Read(reader)
	if err != nil {
		return nil, fmt.Errorf("mqtt: PROXY 头: %w", err)
	}
	src, _, ok := header.TCPAddrs()
	if !ok || !header.Command.IsProxy() {
		return nil, errors.New("mqtt: PROXY 缺少 TCP 来源")
	}
	return &proxied{Conn: raw, reader: reader, src: src}, nil
}

type proxied struct {
	net.Conn
	reader *bufio.Reader
	read   sync.Mutex
	src    *net.TCPAddr
}

func (c *proxied) RemoteAddr() net.Addr { return c.src }

// Read 先取回和 PROXY 头一起抵达的 TLS 或 MQTT 数据。
func (c *proxied) Read(p []byte) (int, error) {
	c.read.Lock()
	defer c.read.Unlock()
	return c.reader.Read(p)
}
