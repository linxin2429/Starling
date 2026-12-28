package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
)

// 出站请求头。
const (
	// HeaderSignature 为 webhook 签名头，格式见 Sign。
	HeaderSignature = "X-Iot-Signature"
	// HeaderMessageID 为消息 ID 头，便于接收方去重。
	HeaderMessageID = "X-Iot-Message-Id"
)

// strippedHeaders 是任何出站请求都不得携带的内部头（OBS-33、SEC-70）。
var strippedHeaders = []string{"Baggage", "X-Iot-Principal", "Traceparent", "Tracestate"}

// ErrResponseTooLarge 表示响应体超过 Config.MaxResponseBytes。
var ErrResponseTooLarge = errors.New("egress: 响应体超过大小上限")

// Config 是出站 HTTP 客户端配置。
type Config struct {
	// Timeout 为单次调用（含重定向与读取响应体）的总超时，默认 30s。
	Timeout time.Duration `koanf:"timeout"`
	// DialTimeout 为单个 IP 的连接超时，默认 5s。
	DialTimeout time.Duration `koanf:"dial_timeout"`
	// TLSHandshakeTimeout 为 TLS 握手超时，默认 5s。
	TLSHandshakeTimeout time.Duration `koanf:"tls_handshake_timeout"`
	// ResponseHeaderTimeout 为等待响应头的超时，默认 15s。
	ResponseHeaderTimeout time.Duration `koanf:"response_header_timeout"`
	// IdleConnTimeout 为空闲连接保留时间，默认 90s。
	IdleConnTimeout time.Duration `koanf:"idle_conn_timeout"`
	// MaxIdleConnsPerHost 为每个目标保留的空闲连接数，默认 8。
	MaxIdleConnsPerHost int `koanf:"max_idle_conns_per_host"`
	// MaxRedirects 为最多跟随的重定向次数，默认 5；0 表示不跟随（直接返回 3xx 响应）。
	MaxRedirects int `koanf:"max_redirects"`
	// MaxResponseHeaderBytes 为响应头上限。严格模式为 16 KiB，可进一步收紧，其他模式零值沿用标准库。
	MaxResponseHeaderBytes int64 `koanf:"max_response_header_bytes"`
	// MaxResponseBytes 为响应体大小上限，默认 10 MiB；超过时读取返回 ErrResponseTooLarge。
	MaxResponseBytes int64 `koanf:"max_response_bytes"`
	// ProxyURL 为可选的出站代理（http / https / socks5）。代理由平台配置、视为可信。
	//
	// 注意：经代理访问时，本客户端只能在发送前用本地解析器预解析并校验目标，真正的连接由代理再解析一次，
	// SEC-70「按实际连接 IP 校验」在这条路径上退化为「按预解析结果校验」，DNS rebinding 仍有 TOCTOU 窗口。
	// 因此启用代理时，代理自身必须配置等价的出站 ACL（禁止内网、元数据等地址），或由 NetworkPolicy /
	// 出口防火墙兜底（SEC-71）。
	//
	// 代理 URL 可内嵌认证口令（http://user:pass@proxy:3128），生产环境对内嵌口令执行密钥检查（CFG-53）。
	ProxyURL string `koanf:"proxy_url" secret:"dsn"`
	// UserAgent 为默认 User-Agent。
	UserAgent string `koanf:"user_agent"`
	// Policy 为出站目标策略。
	Policy PolicyConfig `koanf:"policy"`
}

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	return Config{
		Timeout:               30 * time.Second,
		DialTimeout:           DefaultDialTimeout,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConnsPerHost:   8,
		MaxRedirects:          5,
		MaxResponseBytes:      10 << 20,
		UserAgent:             "starling-egress/1",
	}
}

// Validate 校验配置。
func (c Config) Validate() error {
	switch {
	case c.Timeout <= 0, c.DialTimeout <= 0, c.TLSHandshakeTimeout <= 0, c.ResponseHeaderTimeout <= 0:
		return errors.New("egress: 超时参数必须大于 0")
	case c.MaxRedirects < 0:
		return errors.New("egress: max_redirects 不能为负数")
	case c.MaxResponseHeaderBytes < 0:
		return errors.New("egress: 响应头上限不能为负")
	case len(c.Policy.Targets) > 0 &&
		(c.ProxyURL != "" || c.MaxRedirects != 0 || c.MaxResponseHeaderBytes > strictHeaderLimit):
		return errors.New("egress: 固定目标禁用代理与重定向，响应头上限不能超过 16 KiB")
	case c.MaxResponseBytes <= 0:
		return errors.New("egress: max_response_bytes 必须大于 0")
	}
	return nil
}

// Client 是受出站策略约束的 HTTP 客户端，可并发使用。
type Client struct {
	cfg       Config
	policy    *Policy
	dialer    *Dialer
	resolver  Resolver
	metrics   *Metrics
	clk       clock.Clock
	tracer    trace.Tracer
	proxyAddr string
	http      *http.Client
}

// NewClient 创建出站 HTTP 客户端。
func NewClient(cfg Config, opts ...Option) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	policy, err := NewPolicy(cfg.Policy)
	if err != nil {
		return nil, err
	}
	o := buildOptions(append(opts, WithDialTimeout(cfg.DialTimeout)))
	c := &Client{
		cfg: cfg, policy: policy, resolver: o.resolver, metrics: o.metrics, clk: o.clk,
		tracer: o.tracerProvider().Tracer(tracerName),
		dialer: NewDialer(policy, append(opts, WithDialTimeout(cfg.DialTimeout))...),
	}
	tr := &http.Transport{
		DialContext:            c.dialContext,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:    cfg.TLSHandshakeTimeout,
		ResponseHeaderTimeout:  cfg.ResponseHeaderTimeout,
		IdleConnTimeout:        cfg.IdleConnTimeout,
		MaxIdleConnsPerHost:    cfg.MaxIdleConnsPerHost,
		ForceAttemptHTTP2:      true,
		MaxResponseHeaderBytes: cfg.MaxResponseHeaderBytes,
	}
	if policy.strict() {
		c.restrictTransport(tr)
	}
	if cfg.ProxyURL != "" {
		pu, addr, err := parseProxy(cfg.ProxyURL)
		if err != nil {
			return nil, err
		}
		tr.Proxy = http.ProxyURL(pu)
		c.proxyAddr = addr
	}
	c.http = &http.Client{
		Transport:     &guardTransport{c: c, next: tr},
		Timeout:       cfg.Timeout,
		CheckRedirect: c.checkRedirect,
	}
	return c, nil
}

// parseProxy 解析代理 URL，返回传输层拨号代理时使用的 host:port。
func parseProxy(raw string) (*url.URL, string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, "", fmt.Errorf("egress: 代理地址非法: %w", stripURLError(err)) // 代理 URL 可能带口令
	}
	port := u.Port()
	switch u.Scheme {
	case "http":
		port = cmpOr(port, "80")
	case "https":
		port = cmpOr(port, "443")
	case "socks5", "socks5h":
		port = cmpOr(port, "1080")
	default:
		return nil, "", fmt.Errorf("egress: 不支持的代理协议 %q", u.Scheme)
	}
	if u.Hostname() == "" {
		return nil, "", errors.New("egress: 代理地址缺少主机")
	}
	return u, net.JoinHostPort(u.Hostname(), port), nil
}

func cmpOr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// HTTPClient 返回底层 *http.Client，供需要标准客户端的 SDK 使用；策略、重定向、超时与响应体上限同样生效。
func (c *Client) HTTPClient() *http.Client { return c.http }

// CloseIdleConnections 立即淘汰所有空闲连接，供轮密及策略收紧时调用。
func (c *Client) CloseIdleConnections() { c.http.CloseIdleConnections() }

// Dialer 返回客户端使用的拨号器（同一策略），供 TCP 类 sink 复用。
func (c *Client) Dialer() *Dialer { return c.dialer }

// Policy 返回客户端使用的策略（用于配置期 ValidateURL）。
func (c *Client) Policy() *Policy { return c.policy }

// ValidateURL 按客户端策略与解析器校验租户提供的地址（见 Policy.ValidateURL）。
func (c *Client) ValidateURL(ctx context.Context, raw string) (*url.URL, error) {
	return c.policy.ValidateURL(ctx, raw, c.resolver)
}

// Do 发送请求。调用方负责关闭响应体；响应体读取超过上限时返回 ErrResponseTooLarge。
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		// url.Error 的文本含完整 URL（查询参数、路径中可能带令牌），只保留底层原因与 scheme://host。
		return nil, fmt.Errorf("egress: %s %s: %w", req.Method, redactURL(req.URL), stripURLError(err))
	}
	return resp, nil
}

// Request 是 Send 的请求参数。
type Request struct {
	// Method 为 HTTP 方法，默认 POST。
	Method string
	// URL 为目标地址。
	URL string
	// Header 为附加请求头。
	Header http.Header
	// Body 为请求体。
	Body []byte
	// MessageID 非空时写入 X-Iot-Message-Id，便于接收方去重。
	MessageID string
	// Secret 非空时按 Sign 生成 X-Iot-Signature。
	Secret []byte
}

// Response 是 Send 的响应，响应体已完整读取。
type Response struct {
	// StatusCode 为 HTTP 状态码。
	StatusCode int
	// Header 为响应头。
	Header http.Header
	// Body 为响应体（不超过 MaxResponseBytes）。
	Body []byte
}

// Send 发送一次带签名的请求并读取完整响应（webhook 等场景）。非 2xx 不视为错误，由调用方按 StatusCode 判断。
func (c *Client) Send(ctx context.Context, r Request) (*Response, error) {
	method := r.Method
	if method == "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, r.URL, bytes.NewReader(r.Body))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidURL, stripURLError(err))
	}
	for k, vs := range r.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if r.MessageID != "" {
		req.Header.Set(HeaderMessageID, r.MessageID)
	}
	if len(r.Secret) > 0 {
		req.Header.Set(HeaderSignature, Sign(r.Secret, c.clk.Now(), r.Body))
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("egress: 读取响应: %w", err)
	}
	return &Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: body}, nil
}

// checkRedirect 限制重定向次数；每一跳的目标由 guardTransport 重新校验。
func (c *Client) checkRedirect(_ *http.Request, via []*http.Request) error {
	if c.cfg.MaxRedirects == 0 {
		return http.ErrUseLastResponse
	}
	if len(via) > c.cfg.MaxRedirects {
		err := blocked(ReasonRedirectLimit, fmt.Sprint(len(via)))
		c.metrics.blockedErr(err)
		return err
	}
	return nil
}

// dialContext 连接代理时视为可信，其余一律经策略拨号器。
func (c *Client) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if c.proxyAddr != "" && addr == c.proxyAddr {
		d := net.Dialer{Timeout: c.cfg.DialTimeout, KeepAlive: DefaultKeepAlive}
		return d.DialContext(ctx, network, addr)
	}
	return c.dialer.DialContext(ctx, network, addr)
}

// tracerName 是出站客户端 span 的 instrumentation scope。
const tracerName = "github.com/linxin2429/Starling/pkg/egress"

// guardTransport 在每一跳请求发出前校验目标，清理内部头，并为响应体加上大小上限。
type guardTransport struct {
	c    *Client
	next http.RoundTripper
}

// CloseIdleConnections 将标准库客户端的关闭请求传递给被包装的传输层。
func (g *guardTransport) CloseIdleConnections() {
	if closer, ok := g.next.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

// RoundTrip 实现 http.RoundTripper：每一跳生成一个客户端 span。
//
// 不使用 otelhttp：它会把含查询参数与路径的完整 URL 写入 url.full，而 webhook / 通知渠道的令牌常在其中
// （LOG-50、SEC-121）。这里只记录 method、scheme、server.address、server.port、状态码与低基数的 error.type，
// 也不向外部注入任何传播头（trace、baggage）。
func (g *guardTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, span := g.c.tracer.Start(req.Context(), req.Method,
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(requestAttrs(req)...))
	defer span.End()
	resp, err := g.roundTrip(req.WithContext(ctx))
	g.c.metrics.request(err)
	if err != nil {
		et := errorType(err)
		span.SetAttributes(semconv.ErrorTypeKey.String(et))
		span.SetStatus(codes.Error, et)
		return nil, err
	}
	span.SetAttributes(semconv.HTTPResponseStatusCode(resp.StatusCode))
	if resp.StatusCode >= http.StatusBadRequest {
		span.SetAttributes(semconv.ErrorTypeKey.String(strconv.Itoa(resp.StatusCode)))
		span.SetStatus(codes.Error, "")
	}
	return resp, nil
}

// requestAttrs 返回不含路径、查询参数与凭据的请求属性。
func requestAttrs(req *http.Request) []attribute.KeyValue {
	attrs := []attribute.KeyValue{semconv.HTTPRequestMethodKey.String(req.Method)}
	if req.URL == nil {
		return attrs
	}
	attrs = append(attrs, semconv.URLScheme(req.URL.Scheme), semconv.ServerAddress(req.URL.Hostname()))
	if port, err := urlPort(req.URL); err == nil {
		attrs = append(attrs, semconv.ServerPort(port))
	}
	return attrs
}

// errorType 把出站错误归为低基数的 error.type。
func errorType(err error) string {
	switch {
	case errors.Is(err, ErrBlocked):
		return "egress_blocked_" + string(ReasonOf(err))
	case errors.Is(err, ErrResponseTooLarge):
		return "response_too_large"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return "timeout"
		}
		return "transport"
	}
}

func (g *guardTransport) roundTrip(req *http.Request) (*http.Response, error) {
	if err := g.c.checkTarget(req.Context(), req.URL); err != nil {
		closeBody(req)
		return nil, err
	}
	req = req.Clone(req.Context()) // RoundTripper 不得修改调用方的请求
	if g.c.policy.strict() {
		if err := prepareStrict(req); err != nil {
			closeBody(req)
			return nil, err
		}
	}
	for _, h := range strippedHeaders {
		req.Header.Del(h)
	}
	if req.Header.Get("User-Agent") == "" && g.c.cfg.UserAgent != "" {
		req.Header.Set("User-Agent", g.c.cfg.UserAgent)
	}
	resp, err := g.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	limit := g.c.cfg.MaxResponseBytes
	if resp.ContentLength > limit {
		_ = resp.Body.Close()
		return nil, ErrResponseTooLarge
	}
	resp.Body = &limitedBody{rc: resp.Body, remaining: limit}
	return resp, nil
}

func closeBody(req *http.Request) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
}

// checkTarget 静态校验 URL；经代理访问时还要校验 DNS 解析结果（此时拨号器只连接代理，无法按实际 IP 校验）。
func (c *Client) checkTarget(ctx context.Context, u *url.URL) error {
	err := c.policy.CheckURL(u)
	if err == nil && c.proxyAddr != "" {
		if host := u.Hostname(); !isIPLiteral(host) {
			err = c.policy.checkResolved(ctx, c.resolver, host, 0)
		}
	}
	if err != nil {
		c.metrics.blockedErr(err)
	}
	return err
}

func isIPLiteral(host string) bool {
	_, err := netip.ParseAddr(host)
	return err == nil
}

// limitedBody 读取超过上限时返回 ErrResponseTooLarge，而不是静默截断。
type limitedBody struct {
	rc        io.ReadCloser
	remaining int64
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		var one [1]byte
		n, err := b.rc.Read(one[:])
		if n > 0 {
			return 0, ErrResponseTooLarge
		}
		return 0, err
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.rc.Read(p)
	b.remaining -= int64(n)
	return n, err
}

func (b *limitedBody) Close() error { return b.rc.Close() }
