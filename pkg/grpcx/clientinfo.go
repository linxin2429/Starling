package grpcx

import (
	"context"
	"net"
	"net/netip"
	"slices"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 客户端信息 metadata（SEC-67）：只由入口网关按可信代理规则还原后设置，内部服务不读取 X-Forwarded-For。
const (
	// HeaderClientIP 携带入口网关还原的客户端 IP。
	HeaderClientIP = "x-iot-client-ip"
	// HeaderUserAgent 携带客户端的 User-Agent。
	HeaderUserAgent = "x-iot-user-agent"
)

// DefaultTrustedClientInfoIssuers 是默认可信的客户端信息来源：只有 apigw 签发的令牌伴随的客户端信息被采信。
var DefaultTrustedClientInfoIssuers = []string{"apigw"}

// maxUserAgentLen 是采信的 User-Agent 长度上限，超出部分截断。
const maxUserAgentLen = 256

// ClientInfo 是请求来源的客户端信息。
type ClientInfo struct {
	// IP 为客户端 IP：可信时取网关设置的 x-iot-client-ip，否则为 TCP 对端地址（可能是 sidecar 或 Pod 地址）。
	IP string
	// UserAgent 为客户端 User-Agent；只在可信时有值。
	UserAgent string
	// Trusted 表示 IP 与 UserAgent 由可信网关提供。不可信的 IP 只能用于「未知来源」限流，
	// 不得参与 IP 白名单等安全判定（SEC-67）。
	Trusted bool
}

type clientInfoKey struct{}

// WithClientInfo 返回携带客户端信息的 context：
//
//   - 入口网关在转发前调用（Trusted 为 true），出站调用会附带 x-iot-client-ip / x-iot-user-agent；
//   - 服务端拦截器在认证后调用，业务代码用 ClientInfoFrom 读取。
func WithClientInfo(ctx context.Context, ci ClientInfo) context.Context {
	return context.WithValue(ctx, clientInfoKey{}, ci)
}

// ClientInfoFrom 返回 context 中的客户端信息；不存在时返回零值（不可信、无 IP）。
func ClientInfoFrom(ctx context.Context) ClientInfo {
	ci, _ := ctx.Value(clientInfoKey{}).(ClientInfo)
	return ci
}

// resolveClientInfo 按认证主体判定客户端信息是否可信：主体令牌由可信签发方（按 kid 策略登记的服务名）签发时
// 采信 metadata，否则只取 TCP 对端地址并标为不可信。
func resolveClientInfo(ctx context.Context, md metadata.MD, p *principal.Principal, trusted []string) ClientInfo {
	if p != nil && p.IssuedBy != "" && slices.Contains(trusted, p.IssuedBy) {
		if ip, ok := normalizeIP(firstValue(md, HeaderClientIP)); ok {
			ua := firstValue(md, HeaderUserAgent)
			if len(ua) > maxUserAgentLen {
				ua = ua[:maxUserAgentLen]
			}
			return ClientInfo{IP: ip, UserAgent: ua, Trusted: true}
		}
	}
	return ClientInfo{IP: peerIP(ctx)}
}

// peerIP 返回 TCP 对端地址中的 IP；无法解析时返回空字符串。
func peerIP(ctx context.Context) string {
	pr, ok := peer.FromContext(ctx)
	if !ok || pr.Addr == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(pr.Addr.String())
	if err != nil {
		host = pr.Addr.String()
	}
	ip, ok := normalizeIP(host)
	if !ok {
		return ""
	}
	return ip
}

// normalizeIP 校验并规范化 IP 文本（IPv4 映射的 IPv6 地址还原为 IPv4）。
func normalizeIP(s string) (string, bool) {
	addr, err := netip.ParseAddr(s)
	if err != nil {
		return "", false
	}
	return addr.Unmap().String(), true
}

// outgoingClientInfo 返回出站调用需要附带的客户端信息 metadata；只透传可信的客户端信息。
func outgoingClientInfo(ctx context.Context) []string {
	ci := ClientInfoFrom(ctx)
	if !ci.Trusted || ci.IP == "" {
		return nil
	}
	pairs := []string{HeaderClientIP, ci.IP}
	if ci.UserAgent != "" {
		pairs = append(pairs, HeaderUserAgent, ci.UserAgent)
	}
	return pairs
}
