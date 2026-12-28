package httpx

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/linxin2429/Starling/pkg/grpcx"
)

// 客户端 IP 还原的协议常量（apigw 设计第 8.3、10 节）。
const (
	// maxForwardedEntries 是 X-Forwarded-For 自右向左最多检查的项数。
	maxForwardedEntries = 20
	// maxUserAgentLen 是转发给后端的 User-Agent 长度上限（字节）。
	maxUserAgentLen = 256
	// logKeyClientIP 是访问日志中还原后的客户端 IP 字段。
	logKeyClientIP = "client_ip"
)

// forwardingHeaders 是还原客户端 IP 之后一律删除的转发类请求头（SEC-67）。
var forwardingHeaders = []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto", "Forwarded", "X-Real-Ip"}

// TrustedProxies 是可信代理（Ingress / 负载均衡）的地址段。
type TrustedProxies []netip.Prefix

// ParseTrustedProxies 解析 CIDR 列表。
func ParseTrustedProxies(cidrs []string) (TrustedProxies, error) {
	out := make(TrustedProxies, 0, len(cidrs))
	for _, c := range cidrs {
		p, err := netip.ParsePrefix(strings.TrimSpace(c))
		if err != nil {
			return nil, fmt.Errorf("httpx: 可信代理 %q 不是合法的 CIDR: %w", c, err)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

func (t TrustedProxies) contains(a netip.Addr) bool {
	for _, p := range t {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// parseAddr 解析地址文本：接受带端口与方括号的写法，丢弃 IPv6 zone，IPv4 映射地址还原为 IPv4。
func parseAddr(s string) (netip.Addr, bool) {
	s = strings.TrimSpace(s)
	if ap, err := netip.ParseAddrPort(s); err == nil {
		return ap.Addr().WithZone("").Unmap(), true
	}
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	a, err := netip.ParseAddr(s)
	if err != nil {
		return netip.Addr{}, false
	}
	return a.WithZone("").Unmap(), true
}

// peerAddr 返回 TCP 对端地址（r.RemoteAddr 的主机部分）；无法解析时返回零值。
func peerAddr(remoteAddr string) netip.Addr {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	a, _ := parseAddr(host)
	return a
}

// IsHTTPS 在删除转发头前判定客户端入口是否为 HTTPS。只接受可信直连代理覆盖的单个
// X-Forwarded-Proto，避免把代理到服务的 TLS 或不可信客户端自报的协议当作外部 HTTPS。
func IsHTTPS(r *http.Request, trusted TrustedProxies) bool {
	if len(trusted) > 0 && trusted.contains(peerAddr(r.RemoteAddr)) {
		values := r.Header.Values("X-Forwarded-Proto")
		return len(values) == 1 && strings.EqualFold(values[0], "https")
	}
	return r.TLS != nil
}

// ResolveClientIP 按 SEC-67 还原客户端 IP（apigw 设计第 8.3 节）：对端不在可信代理内时取对端；否则把全部 X-Forwarded-For
// 头按出现顺序拼接后自右向左扫描：跳过可信代理地址，取第一个不可信地址；遇到无法解析的条目即停止并取最近一个已跳过的
// 可信地址；全部可信时取最左一项；最多检查 maxForwardedEntries 项。对端无法解析时返回零值。
func ResolveClientIP(remoteAddr string, forwarded []string, trusted TrustedProxies) netip.Addr {
	peer := peerAddr(remoteAddr)
	if !peer.IsValid() || !trusted.contains(peer) {
		return peer
	}
	last := peer
	remaining := maxForwardedEntries
	for i := len(forwarded) - 1; i >= 0; i-- {
		// 从右向左截取，避免长 XFF 链在检查上限之外产生额外分配。
		header := forwarded[i]
		for {
			before, entry, more := strings.CutLast(header, ",")
			if !more {
				entry = header
			}
			a, ok := parseAddr(entry)
			if !ok {
				return last
			}
			remaining--
			if !trusted.contains(a) || remaining == 0 {
				return a
			}
			last = a
			if !more {
				break
			}
			header = before
		}
	}
	return last
}

// sanitizeUserAgent 只保留可打印 ASCII（gRPC metadata 的取值约束）并截断到 maxUserAgentLen 字节。
func sanitizeUserAgent(ua string) string {
	var b strings.Builder
	for i := 0; i < len(ua) && b.Len() < maxUserAgentLen; i++ {
		if c := ua[i]; c >= 0x20 && c <= 0x7e {
			b.WriteByte(c)
		}
	}
	return b.String()
}

type (
	clientAddrKey  struct{}
	clientHTTPSKey struct{}
)

// ClientHTTPSFrom 返回 ClientIP 中间件按可信代理配置核实的入口协议，缺少核实结果时返回 false。
func ClientHTTPSFrom(ctx context.Context) bool {
	secure, _ := ctx.Value(clientHTTPSKey{}).(bool)
	return secure
}

// ClientAddrFrom 返回 ClientIP 中间件还原的客户端 IP（限流等使用）；没有经过该中间件或对端无法解析时返回零值。
func ClientAddrFrom(ctx context.Context) netip.Addr {
	a, _ := ctx.Value(clientAddrKey{}).(netip.Addr)
	return a
}

// ClientIP 还原客户端 IP（ResolveClientIP），经 grpcx.WithClientInfo 注入（Trusted，出站时写入 x-iot-client-ip 与
// x-iot-user-agent），写入访问日志 client_ip，并删除全部转发类请求头，grpc-gateway 不会再把它们转为 metadata。
func ClientIP(trusted TrustedProxies) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := ResolveClientIP(r.RemoteAddr, r.Header.Values("X-Forwarded-For"), trusted)
			ctx := context.WithValue(r.Context(), clientAddrKey{}, ip)
			ctx = context.WithValue(ctx, clientHTTPSKey{}, IsHTTPS(r, trusted))
			ci := grpcx.ClientInfo{UserAgent: sanitizeUserAgent(r.UserAgent()), Trusted: true}
			if ip.IsValid() {
				ci.IP = ip.String()
			}
			ctx = grpcx.WithClientInfo(ctx, ci)
			AddLogAttrs(ctx, slog.String(logKeyClientIP, ci.IP))
			r2 := r.WithContext(ctx)
			r2.Header = r.Header.Clone()
			for _, h := range forwardingHeaders {
				r2.Header.Del(h)
			}
			next.ServeHTTP(w, r2)
		})
	}
}
