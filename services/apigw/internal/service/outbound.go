package service

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// PrincipalIssuer 把调用主体签为内部主体令牌（authn.PrincipalTokenIssuer 实现，受众固定）。
type PrincipalIssuer interface {
	Issue(p *principal.Principal) (string, time.Time, error)
}

// TokenMetrics 记录出站令牌签发（data.Metrics 实现）。
type TokenMetrics interface {
	PrincipalTokenIssued(audience, typ string, ok bool)
	OutboundTokenMissing()
}

// BackendTokens 是一个后端连接的 grpcx.TokenSource（D3）：按 context 中的认证结果签发该后端受众的令牌。
//
//   - 已认证主体 → 签发内部主体令牌（60 秒）；
//   - 匿名标记 → 该受众的 apigw 服务令牌（sub = apigw）；
//   - 两者都没有（认证中间件漏挂，实现缺陷）→ INTERNAL，不发出任何 x-iot-principal，计数并写 ERROR 日志。
//
// 不读取 principal.From(ctx)，避免把 mq.Consumer 等注入的系统主体误签给后端。可并发使用。
type BackendTokens struct {
	audience string
	issuer   PrincipalIssuer
	service  grpcx.TokenSource
	metrics  TokenMetrics
	logger   *slog.Logger
}

var _ grpcx.TokenSource = (*BackendTokens)(nil)

// NewBackendTokens 创建后端令牌源；audience 为指标标签（iam / internal），issuer 与 service 须使用同一受众。
func NewBackendTokens(audience string, issuer PrincipalIssuer, service grpcx.TokenSource, metrics TokenMetrics,
	logger *slog.Logger,
) (*BackendTokens, error) {
	if audience == "" || issuer == nil || service == nil || metrics == nil || logger == nil {
		return nil, errors.New("apigw: 后端令牌源缺少受众、签发器、服务令牌、指标或日志")
	}
	return &BackendTokens{audience: audience, issuer: issuer, service: service, metrics: metrics, logger: logger}, nil
}

// Token 实现 grpcx.TokenSource。
func (b *BackendTokens) Token(ctx context.Context) (string, error) {
	res, ok := AuthResultFrom(ctx)
	if !ok {
		b.metrics.OutboundTokenMissing()
		b.logger.ErrorContext(ctx, "出站调用缺少认证结果，拒绝签发内部令牌（认证中间件漏挂）", "audience", b.audience)
		return "", biz.ErrNoAuthResult
	}
	if res.Anonymous() {
		tok, err := b.service.Token(ctx)
		b.metrics.PrincipalTokenIssued(b.audience, principal.TypeService.String(), err == nil)
		return tok, err
	}
	tok, _, err := b.issuer.Issue(res.Principal)
	b.metrics.PrincipalTokenIssued(b.audience, res.Principal.Type.String(), err == nil)
	if err != nil {
		return "", err
	}
	return tok, nil
}

// 出站 metadata 白名单（设计第 8.3 节）：apigw 设置的键只保留最后一个值（grpcx 追加在 grpc-gateway 的 metadata 之后），
// 透传的客户端请求头保留全部值。其余一律删除，包括 grpc-gateway 追加的 authorization、x-forwarded-for、x-forwarded-host。
var (
	gatewaySetKeys = []string{
		grpcx.HeaderPrincipal, grpcx.HeaderRequestID, grpcx.HeaderClientIP, grpcx.HeaderUserAgent,
	}
	passthroughKeys = []string{grpcx.HeaderAcceptLanguage, "if-match"}
)

// OutboundMetadata 是挂在 grpcx 拦截器之后（最内层）的一元客户端拦截器：按 metadata.FromOutgoingContext 的合并结果
// 只重建白名单内的键。traceparent 由 otelgrpc 的 stats handler 在拦截器之后注入，不受影响。
func OutboundMetadata(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
) error {
	return invoker(metadata.NewOutgoingContext(ctx, filterOutgoing(ctx)), method, req, reply, cc, opts...)
}

func filterOutgoing(ctx context.Context) metadata.MD {
	md, _ := metadata.FromOutgoingContext(ctx)
	out := metadata.MD{}
	for _, k := range gatewaySetKeys {
		if v := md.Get(k); len(v) > 0 {
			out.Set(k, v[len(v)-1])
		}
	}
	for _, k := range passthroughKeys {
		if v := md.Get(k); len(v) > 0 {
			out.Set(k, v...)
		}
	}
	return out
}

// Probe 记录一次后端调用的事实（D10，供 T4 的幂等结果分类）：请求是否已写到连接上（*stats.OutPayload）、后端是否已发出
// 响应头（*stats.InHeader）、状态是否由后端给出（*stats.InTrailer），以及调用结束时的最终状态码（*stats.End；同为 409 的
// ABORTED 与 ALREADY_EXISTS 只能按状态码区分）。并发安全。
type Probe struct {
	sent    atomic.Bool
	header  atomic.Bool
	trailer atomic.Bool
	ended   atomic.Bool
	code    atomic.Uint32
}

// RequestSent 表示请求消息已写出。
func (p *Probe) RequestSent() bool { return p.sent.Load() }

// ResponseHeaderReceived 表示后端已发出响应头。后端返回错误状态时只发 trailer（trailers-only），因此收到了响应头而最终
// 状态码不是 OK，说明失败发生在后端响应之后的本地（如响应超过客户端接收上限）。
func (p *Probe) ResponseHeaderReceived() bool { return p.header.Load() }

// StatusFromBackend 表示收到了后端的 trailer（状态由后端给出，而不是本地超时或传输中断）。
func (p *Probe) StatusFromBackend() bool { return p.trailer.Load() }

// Status 返回调用结束时的最终状态码；没有发出调用或调用尚未结束时 ok 为 false。
func (p *Probe) Status() (code codes.Code, ok bool) {
	if !p.ended.Load() {
		return codes.OK, false
	}
	return codes.Code(p.code.Load()), true
}

type probeKey struct{}

// WithProbe 返回携带新探针的 context：此后经该 context 发出的后端调用由 ProbeHandler 记录到探针。
func WithProbe(ctx context.Context) (context.Context, *Probe) {
	p := &Probe{}
	return context.WithValue(ctx, probeKey{}, p), p
}

// ProbeHandler 是挂在每个后端连接上的 stats.Handler：把 OutPayload / InHeader / InTrailer / End 记录到 context 中的探针
// （没有探针时忽略）。
type ProbeHandler struct{}

var _ stats.Handler = ProbeHandler{}

// TagRPC 实现 stats.Handler。
func (ProbeHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

// HandleRPC 实现 stats.Handler。
func (ProbeHandler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	p, ok := ctx.Value(probeKey{}).(*Probe)
	if !ok {
		return
	}
	switch s := s.(type) {
	case *stats.OutPayload:
		p.sent.Store(true)
	case *stats.InHeader:
		p.header.Store(true)
	case *stats.InTrailer:
		p.trailer.Store(true)
	case *stats.End:
		p.code.Store(uint32(status.Code(s.Error)))
		p.ended.Store(true)
	default:
	}
}

// TagConn 实现 stats.Handler。
func (ProbeHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

// HandleConn 实现 stats.Handler。
func (ProbeHandler) HandleConn(context.Context, stats.ConnStats) {}
