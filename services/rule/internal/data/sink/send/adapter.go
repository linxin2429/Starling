// Package send 实现单次授权下的外部协议。每次操作独享连接，不共享认证、不发现外部节点、不自动重试。
package send

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Adapter 以当前部署清单重新核实签发材料，不接受调用者的任意地址或传输参数。
type Adapter struct {
	Registry biz.Registry
	Clock    clock.Clock
	Metrics  *egress.Metrics
	// Resolver 可注入受控 DNS。所有返回地址仍逐一通过相同策略，缺省使用系统解析。
	Resolver egress.Resolver
	Observe  biz.Observer
	External func(string) bool
}

type attempt struct {
	m       *biz.Material
	client  *egress.Client
	clock   clock.Clock
	start   func(context.Context) error
	started atomic.Bool
	allowed func(string) bool
	phases  phases
}

const (
	policy = iota
	dns
	tcp
	tlsHandshake
	auth
	resource
)

type phases struct {
	mu      sync.Mutex
	started time.Time
	at      time.Time
	next    int
	items   [6]biz.Phase
}

func (p *phases) pass(now time.Time, index int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.next <= index {
		p.items[p.next] = biz.Phase{State: "PASSED", Duration: max(0, now.Sub(p.at))}
		p.next++
		p.at = now
	}
}

func (p *phases) finish(now time.Time, o *biz.Outcome) {
	if o.Kind == biz.Confirmed {
		p.pass(now, resource)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.next < len(p.items) {
		p.items[p.next] = biz.Phase{State: "FAILED", Duration: max(0, now.Sub(p.at)), Reason: o.Reason}
	}
	for i, name := range [...]string{"POLICY", "DNS", "TCP", "TLS", "AUTH", "RESOURCE"} {
		item := p.items[i]
		item.Name = name
		if item.State == "" {
			item.State = "NOT_RUN"
		}
		o.Phases = append(o.Phases, item)
	}
}

func (a *attempt) pass(index int) { a.phases.pass(a.clock.Now(), index) }

func (a *attempt) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !biz.Allowed(a.allowed, a.m.TenantID, a.m.Purpose) || !a.clock.Now().Before(a.m.PermitUntil) {
		return egress.ErrNoPermit
	}
	return nil
}

// begin 只放行首次业务写出。前置协议握手需另在每个秘密写入处执行 check。
func (a *attempt) begin(ctx context.Context) error {
	if err := a.check(ctx); err != nil {
		return err
	}
	if err := a.start(ctx); err != nil {
		return egress.ErrNoPermit
	}
	if err := a.check(ctx); err != nil {
		return err
	}
	if !a.started.CompareAndSwap(false, true) {
		return egress.ErrNoPermit
	}
	a.phases.mu.Lock()
	a.phases.started = a.clock.Now()
	a.phases.mu.Unlock()
	return nil
}

func (a *attempt) guard(ctx context.Context) context.Context {
	trace := &httptrace.ClientTrace{ConnectDone: func(_, _ string, err error) {
		if err == nil {
			a.pass(tcp)
		}
	}}
	traced := httptrace.WithClientTrace(ctx, trace)
	return egress.WithPermit(traced, func() error {
		a.pass(dns)
		return a.check(ctx)
	}, func() error {
		a.pass(tlsHandshake)
		return a.begin(ctx)
	})
}

func (s *Adapter) client(m *biz.Material) (*egress.Client, error) {
	r := s.Registry[m.TenantID]
	endpoints, err := r.Match(&m.Config, false)
	if err != nil || r.PolicyRevision != m.Policy || len(endpoints) == 0 {
		return nil, biz.ErrDenied
	}
	cfg := egress.DefaultConfig()
	cfg.MaxRedirects, cfg.ProxyURL = 0, ""
	cfg.DialTimeout, cfg.TLSHandshakeTimeout = 2*time.Second, 2*time.Second
	cfg.Timeout, cfg.ResponseHeaderTimeout = m.Config.RequestTimeout, m.Config.RequestTimeout
	cfg.MaxResponseHeaderBytes, cfg.MaxResponseBytes = 16<<10, 256<<10
	cfg.Policy = egress.PolicyConfig{AllowedPorts: []int{m.Config.Port}, DenyCIDRs: r.DenyCIDRs}
	for i := range endpoints {
		ep := &endpoints[i]
		cfg.Policy.Targets = append(cfg.Policy.Targets, egress.Target{Host: ep.Host, Port: ep.Port, CIDRs: ep.CIDRs})
	}
	opts := []egress.Option{egress.WithClock(s.Clock), egress.WithMetrics(s.Metrics)}
	if s.Resolver != nil {
		opts = append(opts, egress.WithResolver(s.Resolver))
	}
	return egress.NewClient(cfg, opts...)
}

// Do 一次只处理一个业务键，协议内只允许不可避免的握手、身份核验和同键只读确认。
func (s *Adapter) Do(ctx context.Context, m *biz.Material, start func(context.Context) error) biz.Outcome {
	a := &attempt{m: m, clock: s.Clock, start: start, allowed: s.External, phases: phases{at: s.Clock.Now()}}
	client, err := s.client(m)
	var o biz.Outcome
	if err != nil || !m.Credential.TransportFor(&m.Config) {
		o = outcome(biz.PolicyBlocked, "POLICY")
	} else {
		defer client.CloseIdleConnections()
		a.client = client
		a.pass(policy)
		o = a.run(a.guard(ctx))
	}
	now := s.Clock.Now()
	if m.Purpose == biz.ProbeOnly {
		a.phases.finish(now, &o)
	}
	if s.Observe != nil {
		a.observe(ctx, s.Observe, now)
	}
	return o
}

func (a *attempt) observe(ctx context.Context, stats biz.Observer, now time.Time) {
	p := &a.phases
	p.mu.Lock()
	d := p.items[dns].Duration + p.items[tcp].Duration + p.items[tlsHandshake].Duration
	started, connected := p.started, p.next > tlsHandshake
	p.mu.Unlock()
	protocol := a.m.Config.MetricProtocol()
	if connected {
		stats.SinkDuration(ctx, protocol, "connect", d)
	}
	if !started.IsZero() && a.m.Purpose == biz.Send {
		stats.SinkDuration(ctx, protocol, "confirm", max(0, now.Sub(started)))
	}
}

func (a *attempt) run(ctx context.Context) biz.Outcome {
	if err := a.check(ctx); err != nil {
		return a.failure(err)
	}
	switch a.m.Config.Protocol {
	case biz.Webhook, biz.S3, biz.Elastic, biz.ClickHouse, biz.TDengine, biz.Influx:
		return a.http(ctx)
	case biz.Postgres:
		return a.postgres(ctx)
	case biz.MySQL:
		return a.mysql(ctx)
	case biz.Kafka:
		return a.kafka(ctx)
	default:
		return a.stream(ctx)
	}
}

func outcome(kind, reason string) biz.Outcome { return biz.Outcome{Kind: kind, Reason: reason} }

func (a *attempt) failure(err error) biz.Outcome {
	switch {
	case a.started.Load() && a.m.Purpose == biz.Send:
		return biz.Outcome{Kind: biz.Ambiguous, Reason: "RESPONSE_UNCONFIRMED", Fault: true}
	case errors.Is(err, egress.ErrNoPermit) || errors.Is(err, context.Canceled):
		return outcome(biz.Deferred, "PERMIT_EXPIRED")
	case errors.Is(err, egress.ErrBlocked) || certificateError(err):
		return outcome(biz.PolicyBlocked, "TLS_OR_POLICY")
	default:
		return biz.Outcome{Kind: biz.Retryable, Reason: "CONNECTION_FAILED", Fault: true}
	}
}

func certificateError(err error) bool {
	_, cert := errors.AsType[*tls.CertificateVerificationError](err)
	_, host := errors.AsType[x509.HostnameError](err)
	_, chain := errors.AsType[x509.UnknownAuthorityError](err)
	return cert || host || chain
}
