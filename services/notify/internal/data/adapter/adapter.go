// Package adapter 实现通知的八类受控外部协议。一次 Execute 只执行一份尝试，禁止 SDK 重发和地址回退。
package adapter

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/rollout"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	"github.com/linxin2429/Starling/services/notify/conf"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Adapter 持有独立单元的受控拨号器。没有准许的协议时不创建请求客户端。
type Adapter struct {
	gate                  rollout.Gate
	cfg                   conf.EgressConfig
	clk                   clock.Clock
	wire                  network
	client, webhookClient *egress.Client
}

// New 仅接受已经通过严格校验的运维配置。
func New(cfg conf.EgressConfig, clk clock.Clock, metrics *egress.Metrics, gate rollout.Gate) (*Adapter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.EnabledChannels = slices.Clone(cfg.EnabledChannels)
	a := &Adapter{cfg: cfg, clk: clk, gate: gate}
	if len(cfg.EnabledChannels) == 0 {
		return a, nil
	}
	client, err := egress.NewClient(cfg.ClientConfig(), egress.WithClock(clk), egress.WithMetrics(metrics))
	if err != nil {
		return nil, fmt.Errorf("notify: 构造受控出站客户端: %w", err)
	}
	a.client = client
	if slices.Contains(cfg.EnabledChannels, string(biz.Webhook)) {
		httpConfig := cfg.ClientConfig()
		httpConfig.MaxResponseBytes = min(httpConfig.MaxResponseBytes, maxReceipt)
		a.webhookClient, err = egress.NewClient(httpConfig, egress.WithClock(clk), egress.WithMetrics(metrics))
		if err != nil {
			a.Close()
			return nil, fmt.Errorf("notify: 构造签收客户端: %w", err)
		}
	}
	a.wire = &outbound{client: client, webhookClient: a.webhookClient, clk: clk, tlsTimeout: cfg.TLSHandshakeTimeout}
	return a, nil
}

// Close 废弃旧策略的空闲会话。不持有任何可重用的用户密钥。
func (a *Adapter) Close() {
	if a.client != nil {
		a.client.CloseIdleConnections()
	}
	if a.webhookClient != nil {
		a.webhookClient.CloseIdleConnections()
	}
}

// attempt 在一个执行槽内持有短时授权，不存储上下文。HTTP 写请求可由传输层协程发起。
type attempt struct {
	gate rollout.Gate
	biz.Material
	clk   clock.Clock
	first atomic.Pointer[time.Time]
}

func (a *attempt) check() error {
	if !a.clk.Now().Before(a.StartBefore) || !a.Operation.AllowedBy(a.gate, a.TenantID) {
		return egress.ErrNoPermit
	}
	return nil
}

func (a *attempt) begin() error {
	now := a.clk.Now()
	if !now.Before(a.StartBefore) || !a.Operation.AllowedBy(a.gate, a.TenantID) {
		return egress.ErrNoPermit
	}
	if !a.first.CompareAndSwap(nil, &now) && a.Operation != biz.Query {
		return egress.ErrNoPermit
	}
	return nil
}

func (a *attempt) finish(out biz.Observation) biz.Observation {
	out.ObservedAt = a.clk.Now()
	out.Evidence.TargetKey = a.TargetKey
	if t := a.first.Load(); t != nil {
		out.StartedAt = *t
	}
	return out
}

// Execute 在受控截止内执行唯一协议操作。错误仅返回有限分类，不输出上游文本、地址或回执原文。
func (a *Adapter) Execute(ctx context.Context, m biz.Material) biz.Observation {
	op := &attempt{Material: m, clk: a.clk, gate: a.gate}
	now := a.clk.Now()
	if !now.Before(m.StartBefore) {
		return op.finish(problem(biz.NotSent, "EXPIRED"))
	}
	if m.Check(now) != nil {
		return op.finish(problem(biz.NotSent, "INVALID_MATERIAL"))
	}
	if a.wire == nil || !m.Operation.AllowedBy(a.gate, m.TenantID) || m.PolicyRevision != a.cfg.PolicyRevision ||
		!slices.Contains(a.cfg.EnabledChannels, string(m.Channel)) {
		return op.finish(problem(biz.NotSent, "POLICY"))
	}
	timeout := a.cfg.Timeout
	if m.Operation != biz.Send {
		timeout = min(timeout, a.clk.Until(m.Deadline))
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ctx = egress.WithPermit(ctx, op.check, op.begin)
	if m.Operation == biz.Probe || m.Channel == biz.SMTP {
		return op.finish(a.connect(ctx, op))
	}
	return op.finish(a.exchange(ctx, op))
}

func (a *Adapter) connect(ctx context.Context, op *attempt) biz.Observation {
	conn, err := a.wire.open(ctx, op)
	if err != nil {
		return op.failure(err)
	}
	defer func() { _ = conn.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if op.Channel == biz.SMTP {
		return mailSession(op, conn)
	}
	return success(biz.Connected, "TLS", "")
}

func (a *Adapter) exchange(ctx context.Context, op *attempt) biz.Observation {
	switch op.Channel {
	case biz.DingTalk, biz.Feishu, biz.WeCom:
		return a.robot(ctx, op)
	case biz.AliSMS, biz.AliVoice:
		return a.aliyun(ctx, op)
	case biz.TencentSMS:
		return a.tencent(ctx, op)
	case biz.Webhook:
		return a.webhook(ctx, op)
	default:
		return problem(biz.NotSent, "INVALID_MATERIAL")
	}
}

func success(result biz.Result, kind, ref string) biz.Observation {
	return biz.Observation{Result: result, Evidence: biz.Evidence{Kind: kind, ProviderRef: ref}}
}

func problem(result biz.Result, reason string) biz.Observation {
	return biz.Observation{Result: result, Evidence: biz.Evidence{Reason: reason}}
}

func (a *attempt) failure(err error) biz.Observation {
	result := biz.NotSent
	if a.first.Load() != nil {
		result = biz.Unknown
	}
	if a.Operation == biz.Query {
		result = biz.Pending
	}
	return problem(result, classify(err))
}

func classify(err error) string {
	_, invalidTLS := errors.AsType[*tls.CertificateVerificationError](err)
	_, badHost := errors.AsType[x509.HostnameError](err)
	switch {
	case invalidTLS, badHost:
		return "IDENTITY"
	case errors.Is(err, egress.ErrBlocked):
		return "POLICY"
	case errors.Is(err, egress.ErrNoPermit), errors.Is(err, context.Canceled):
		return "EXPIRED"
	case errors.Is(err, egress.ErrResponseTooLarge):
		return "PROTOCOL"
	default:
		return "TRANSPORT"
	}
}

type network interface {
	send(ctx context.Context, op *attempt, r egress.Request) (*egress.Response, error)
	open(ctx context.Context, op *attempt) (net.Conn, error)
}

type outbound struct {
	client, webhookClient *egress.Client
	clk                   clock.Clock
	tlsTimeout            time.Duration
}

func (n *outbound) send(ctx context.Context, op *attempt, r egress.Request) (*egress.Response, error) {
	if err := op.check(); err != nil {
		return nil, err
	}
	client := n.client
	if op.Channel == biz.Webhook {
		client = n.webhookClient
	}
	if _, err := client.ValidateURL(ctx, r.URL); err != nil {
		return nil, fmt.Errorf("notify: 目标预检查: %w", err)
	}
	return client.Send(ctx, r)
}

func (n *outbound) open(ctx context.Context, op *attempt) (net.Conn, error) {
	if err := op.check(); err != nil {
		return nil, err
	}
	addr := net.JoinHostPort(op.Host, strconv.Itoa(op.Port))
	raw, err := n.client.Dialer().DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("notify: 受控连接: %w", err)
	}
	deadline, _ := ctx.Deadline()
	if err := raw.SetDeadline(deadline); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("notify: 设置读写截止: %w", err)
	}
	c := tls.Client(raw, &tls.Config{ServerName: op.Host, MinVersion: tls.VersionTLS12, Time: n.clk.Now})
	ctx, cancel := context.WithTimeout(ctx, n.tlsTimeout)
	defer cancel()
	if err := c.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("notify: TLS 握手: %w", err)
	}
	return c, nil
}

// MaxLookupRequests 在一次只读许可签发前预扣最坏请求次数，避免日期补查和分页二分突破账号限流。
func MaxLookupRequests(m biz.Material) int {
	switch m.Channel {
	case biz.AliSMS, biz.AliVoice:
		return len(occurrenceDays(m.Lookup.StartedAt))
	case biz.TencentSMS:
		return 5
	default:
		return 1
	}
}
