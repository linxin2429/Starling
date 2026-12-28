package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// maxURLLen 是出站 URL 的长度上限。
const maxURLLen = 4096

// ErrInvalidURL 表示 URL 无法解析或缺少必要部分。
var ErrInvalidURL = errors.New("egress: URL 非法")

// Resolver 解析主机名，签名与 *net.Resolver 的 LookupNetIP 一致（测试可注入自定义实现）。
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// CheckURL 对已解析的 URL 做静态校验（不做 DNS 解析）：
// 只允许 http / https；拒绝带凭据的 URL；主机按 CheckHost 校验；端口按 CheckPort 校验（缺省为协议默认端口）。
func (p *Policy) CheckURL(u *url.URL) error {
	if u == nil {
		return fmt.Errorf("%w: 为空", ErrInvalidURL)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https":
	default:
		return blocked(ReasonScheme, u.Scheme)
	}
	if u.User != nil {
		return blocked(ReasonCredentials, u.Hostname())
	}
	if u.Opaque != "" || u.Host == "" {
		return fmt.Errorf("%w: 缺少主机", ErrInvalidURL)
	}
	if p.strict() && u.Scheme != "https" {
		return blocked(ReasonScheme, u.Scheme)
	}
	port, err := urlPort(u)
	if err != nil {
		return err
	}
	return p.CheckTarget(u.Hostname(), port)
}

// urlPort 返回 URL 的端口，缺省时按协议取 80 / 443。
func urlPort(u *url.URL) (int, error) {
	ps := u.Port()
	if ps == "" {
		if strings.EqualFold(u.Scheme, "https") {
			return 443, nil
		}
		return 80, nil
	}
	port, err := strconv.Atoi(ps)
	if err != nil {
		return 0, blocked(ReasonPort, ps)
	}
	return port, nil
}

// ValidateURL 用于配置期校验租户提供的地址（如 webhook、sink 目标）：
// 解析 URL 并做静态校验；主机为域名时用 resolver 解析，任一解析结果被禁止即拒绝。
// resolver 为 nil 时使用 net.DefaultResolver。
//
// 校验失败返回 INVALID_ARGUMENT（reason 为 INVALID_ARGUMENT，metadata 含 egress_reason），
// 底层原因仍可用 errors.Is(err, ErrBlocked) / ErrInvalidURL 判断。
//
// 配置期校验只是提前反馈；DNS 结果随时可能变化，真正的防护在发起请求时由 Dialer 按实际 IP 执行。
func (p *Policy) ValidateURL(ctx context.Context, raw string, resolver Resolver) (*url.URL, error) {
	u, err := p.validateURL(ctx, raw, resolver)
	if err != nil {
		ex := errorx.InvalidArgument(errorx.ReasonInvalidArgument, "目标地址不合法或不允许访问").WithCause(err)
		if r := ReasonOf(err); r != "" {
			ex = ex.WithMetadata("egress_reason", string(r))
		}
		return nil, ex
	}
	return u, nil
}

func (p *Policy) validateURL(ctx context.Context, raw string, resolver Resolver) (*url.URL, error) {
	if raw == "" || len(raw) > maxURLLen {
		return nil, fmt.Errorf("%w: 长度须在 1～%d 之间", ErrInvalidURL, maxURLLen)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidURL, stripURLError(err))
	}
	if err := p.CheckURL(u); err != nil {
		return nil, err
	}
	host := u.Hostname()
	if _, err := netip.ParseAddr(host); err == nil {
		return u, nil
	}
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	port, err := urlPort(u)
	if err != nil {
		return nil, err
	}
	if err := p.checkResolved(ctx, resolver, host, port); err != nil {
		return nil, err
	}
	return u, nil
}

// checkResolved 解析主机名并要求全部结果都被允许（用于无法在拨号时校验的场景：配置期、经代理访问）。
func (p *Policy) checkResolved(ctx context.Context, resolver Resolver, host string, port int) error {
	addrs, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return fmt.Errorf("egress: 解析 %s: %w", host, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("egress: 解析 %s: 没有可用地址", host)
	}
	for _, a := range addrs {
		if err := p.checkCandidate(host, port, a); err != nil {
			return err
		}
	}
	return nil
}

// stripURLError 去掉 *url.Error 中的完整 URL（其文本形如 parse "<原始 URL>": …，查询参数或路径中的令牌会被带进
// 错误与日志），只保留底层原因。
func stripURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// redactURL 返回只含 scheme 与主机的 URL，用于错误信息与追踪：查询参数（钉钉 ?access_token=）和
// 路径（Slack、飞书 webhook 的令牌在路径中）都可能携带凭据，一律不输出。
func redactURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	r := url.URL{Scheme: u.Scheme, Host: u.Host}
	return r.String()
}

// ValidateURL 使用默认策略与系统解析器执行 Policy.ValidateURL。
func ValidateURL(ctx context.Context, raw string) (*url.URL, error) {
	return DefaultPolicy().ValidateURL(ctx, raw, nil)
}
