package egress

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// 拨号默认参数。
const (
	DefaultDialTimeout = 5 * time.Second
	DefaultKeepAlive   = 30 * time.Second
)

// Option 定制 Dialer 与 Client。
type Option func(*options)

type options struct {
	resolver    Resolver
	metrics     *Metrics
	clk         clock.Clock
	dialTimeout time.Duration
	localAddr   netip.Addr
	tp          trace.TracerProvider
}

// tracerProvider 返回注入的 TracerProvider，未注入时使用全局 TracerProvider（由 pkg/otelx 设置）。
func (o options) tracerProvider() trace.TracerProvider {
	if o.tp != nil {
		return o.tp
	}
	return otel.GetTracerProvider()
}

func buildOptions(opts []Option) options {
	o := options{resolver: net.DefaultResolver, clk: clock.Real(), dialTimeout: DefaultDialTimeout}
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// WithResolver 注入域名解析器（默认 net.DefaultResolver）。
func WithResolver(r Resolver) Option { return func(o *options) { o.resolver = r } }

// WithMetrics 注入出站指标。
func WithMetrics(m *Metrics) Option { return func(o *options) { o.metrics = m } }

// WithTracerProvider 注入 Client 使用的 TracerProvider（默认使用全局 TracerProvider）。
func WithTracerProvider(tp trace.TracerProvider) Option { return func(o *options) { o.tp = tp } }

// WithClock 注入时钟（用于签名时间戳）。
func WithClock(c clock.Clock) Option { return func(o *options) { o.clk = c } }

// WithDialTimeout 设置单个 IP 的连接超时（默认 DefaultDialTimeout）；Client 以 Config.DialTimeout 为准。
func WithDialTimeout(d time.Duration) Option { return func(o *options) { o.dialTimeout = d } }

// WithLocalAddr 指定 TCP 连接的本地源 IP。端口始终由系统分配，零值沿用系统选址。
// 仅改变本地绑定地址，目标解析、端口与地址策略仍按每次拨号检查。
func WithLocalAddr(addr netip.Addr) Option { return func(o *options) { o.localAddr = addr } }

// Dialer 是受出站策略约束的 TCP 拨号器，可并发使用。
//
// 拨号过程：校验网络类型与端口 → 主机为 IP 字面量时直接校验，为域名时先校验名单再解析 →
// 只连接被允许的 IP → 在 net.Dialer.ControlContext 中按实际连接的地址再校验一次。
type Dialer struct {
	policy   *Policy
	resolver Resolver
	metrics  *Metrics
	net      net.Dialer
}

// NewDialer 创建拨号器；policy 为 nil 时使用 DefaultPolicy。
func NewDialer(policy *Policy, opts ...Option) *Dialer {
	o := buildOptions(opts)
	if policy == nil {
		policy = DefaultPolicy()
	}
	d := &Dialer{policy: policy, resolver: o.resolver, metrics: o.metrics}
	d.net = net.Dialer{Timeout: o.dialTimeout, KeepAlive: DefaultKeepAlive, ControlContext: d.control}
	if o.localAddr.IsValid() {
		d.net.LocalAddr = net.TCPAddrFromAddrPort(netip.AddrPortFrom(o.localAddr.Unmap(), 0))
	}
	return d
}

// DialContext 建立 TCP 连接，签名与 net.Dialer.DialContext 一致，可直接用于各类客户端的自定义拨号。
func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.dial(ctx, network, address)
	if err != nil {
		d.metrics.blockedErr(err)
		return nil, err
	}
	return conn, nil
}

func (d *Dialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	ipNetwork, ok := ipNetworks[network]
	if !ok {
		return nil, blocked(ReasonNetwork, network)
	}
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("egress: 地址 %q 非法: %w", address, err)
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, blocked(ReasonPort, portStr)
	}
	if err := d.policy.CheckTarget(host, int(port)); err != nil {
		return nil, err
	}
	addrs, err := d.resolve(ctx, ipNetwork, host, int(port))
	if err != nil {
		return nil, err
	}
	dialer := d.net
	if d.policy.strict() {
		dialer.ControlContext = d.controlTarget(host, int(port))
	}
	var errs []error
	for _, a := range addrs {
		conn, err := dialer.DialContext(ctx, network, netip.AddrPortFrom(a, uint16(port)).String())
		if err == nil {
			return conn, nil
		}
		errs = append(errs, err)
		if ctx.Err() != nil {
			break
		}
	}
	return nil, errors.Join(errs...)
}

var ipNetworks = map[string]string{"tcp": "ip", "tcp4": "ip4", "tcp6": "ip6"}

// resolve 返回允许连接的地址；全部被禁止时返回第一个拒绝错误。
func (d *Dialer) resolve(ctx context.Context, network, host string, port int) ([]netip.Addr, error) {
	if a, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{a.Unmap()}, nil // CheckHost 已校验
	}
	query := network
	if d.policy.strict() {
		query = "ip" // 不能只看当前连接的地址族而漏掉另一族的禁止地址。
	}
	addrs, err := d.resolver.LookupNetIP(ctx, query, host)
	if err != nil {
		return nil, fmt.Errorf("egress: 解析 %s: %w", host, err)
	}
	allowed := make([]netip.Addr, 0, len(addrs))
	var firstErr error
	for _, a := range addrs {
		if err := d.policy.checkCandidate(host, port, a); err != nil {
			if d.policy.strict() {
				return nil, err
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		a = a.Unmap()
		if network == "ip4" && !a.Is4() || network == "ip6" && !a.Is6() {
			continue
		}
		allowed = append(allowed, a)
	}
	if len(allowed) > 0 {
		return allowed, nil
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return nil, fmt.Errorf("egress: 解析 %s: 没有可用地址", host)
}

// controlTarget 把解析时选定的域名、端口带到套接字创建点，按实际地址复核许可。
func (d *Dialer) controlTarget(host string, port int) func(context.Context, string, string, syscall.RawConn) error {
	return func(ctx context.Context, network, address string, raw syscall.RawConn) error {
		if err := d.control(ctx, network, address, raw); err != nil {
			return err
		}
		ap, err := netip.ParseAddrPort(address)
		if err != nil || int(ap.Port()) != port {
			return blocked(ReasonPort, address)
		}
		if err := d.policy.checkCandidate(host, port, ap.Addr()); err != nil {
			return err
		}
		return permitOf(ctx).dial()
	}
}

// control 在套接字连接前按实际地址校验（防 DNS rebinding 的最后一道关口）。
func (d *Dialer) control(_ context.Context, network, address string, _ syscall.RawConn) error {
	return d.policy.checkDialAddress(network, address)
}

// checkDialAddress 校验实际连接的 ip:port。
func (p *Policy) checkDialAddress(network, address string) error {
	if _, ok := ipNetworks[network]; !ok {
		return blocked(ReasonNetwork, network)
	}
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return blocked(ReasonAddress, address)
	}
	if err := p.CheckAddr(ap.Addr()); err != nil {
		return err
	}
	return p.CheckPort(int(ap.Port()))
}

// Metrics 是出站指标；同一个 Registerer 只应创建一次，多个 Dialer / Client 可共用。
type Metrics struct {
	requests *prometheus.CounterVec
	blocked  *prometheus.CounterVec
}

// NewMetrics 创建并注册出站指标（observability.md）：
// iot_egress_requests_total{result}（success / error / blocked）、iot_egress_blocked_total{reason}。
func NewMetrics(reg prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "egress", Name: "requests_total",
			Help: "出站 HTTP 请求次数（每一跳计一次），result 为 success / error / blocked。",
		}, []string{"result"}),
		blocked: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Subsystem: "egress", Name: "blocked_total",
			Help: "被出站策略拒绝的次数，按拒绝原因统计。",
		}, []string{"reason"}),
	}
	// 首次拦截前就暴露零基线，便于基于 increase 的告警捕捉首次变化。
	for _, reason := range []BlockReason{
		ReasonScheme, ReasonCredentials, ReasonAmbiguousIP, ReasonHost, ReasonPort, ReasonAddress,
		ReasonNetwork, ReasonRedirectLimit,
	} {
		m.blocked.WithLabelValues(string(reason))
	}
	for _, c := range []prometheus.Collector{m.requests, m.blocked} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("egress: 注册指标: %w", err)
		}
	}
	return m, nil
}

// blockedErr 在错误为策略拒绝时计数。
func (m *Metrics) blockedErr(err error) {
	if m == nil {
		return
	}
	if r := ReasonOf(err); r != "" {
		m.blocked.WithLabelValues(string(r)).Inc()
	}
}

func (m *Metrics) request(err error) {
	if m == nil {
		return
	}
	result := "success"
	switch {
	case err == nil:
	case errors.Is(err, ErrBlocked):
		result = "blocked"
	default:
		result = "error"
	}
	m.requests.WithLabelValues(result).Inc()
}
