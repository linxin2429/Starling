package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// DelegationAudit 是代租户审计中间件（设计第 4 节管线第 14 步、第 5.4 节，ADR-0032）：代租户请求且 AuthRule.audit = false 时
// 缓冲后端响应，同步发布审计并收到 PubAck 后才写回；发布失败丢弃后端响应，返回 503（fail closed）。其余请求直接放行。
type DelegationAudit struct {
	auditor        *biz.DelegationAuditor
	errors         httpx.ErrorWriter
	publishTimeout time.Duration
	logger         *slog.Logger
}

// NewDelegationAudit 创建代租户审计中间件；publishTimeout 为 nats.publish_timeout（与请求剩余截止时间取较小者）。
func NewDelegationAudit(auditor *biz.DelegationAuditor, ew httpx.ErrorWriter, publishTimeout time.Duration,
	logger *slog.Logger,
) (*DelegationAudit, error) {
	if auditor == nil || publishTimeout <= 0 || logger == nil {
		return nil, errors.New("apigw: 代租户审计中间件需要审计用例、发布超时与日志")
	}
	return &DelegationAudit{auditor: auditor, errors: ew, publishTimeout: publishTimeout, logger: logger}, nil
}

// Middleware 实现 runtime.Middleware。
func (d *DelegationAudit) Middleware(next runtime.HandlerFunc) runtime.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request, params map[string]string) {
		res, ok := AuthResultFrom(r.Context())
		if !ok || !biz.NeedsDelegationAudit(res.Principal, res.Route) {
			next(w, r, params)
			return
		}
		buf := newResponseBuffer()
		next(buf, r, params)
		ctx := r.Context()
		pctx, cancel := publishContext(ctx, d.publishTimeout)
		defer cancel()
		err := d.auditor.Audit(pctx, biz.DelegatedAccess{
			Principal: res.Principal, Route: res.Route, PathParams: params,
			Status: buf.status, ErrorReason: buf.errorReason(),
			RequestID: httpx.RequestIDFrom(ctx), TraceID: traceID(ctx), ClientIP: grpcx.ClientInfoFrom(ctx).IP,
		})
		if err != nil {
			d.logger.ErrorContext(ctx, "代租户审计发布失败，丢弃后端响应", "rpc", res.Route.RPC, log.Err(err))
			d.errors.Write(w, r, err)
			return
		}
		buf.writeTo(w)
	}
}

// publishContext 返回审计发布的 context：不随客户端断开取消（后端已返回，读操作已发生，仍须记录），截止时间取请求
// 剩余截止时间与 publishTimeout 的较小者。
func publishContext(ctx context.Context, publishTimeout time.Duration) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(ctx)
	if dl, ok := ctx.Deadline(); ok {
		var cancelDL context.CancelFunc
		base, cancelDL = context.WithDeadline(base, dl)
		pctx, cancel := context.WithTimeout(base, publishTimeout)
		return pctx, func() { cancel(); cancelDL() }
	}
	return context.WithTimeout(base, publishTimeout)
}

// traceID 返回当前 span 的追踪 ID；没有时为空。
func traceID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return ""
}

// responseBuffer 缓冲完整的响应（状态码、响应头、响应体），审计发布成功后才写回客户端。
type responseBuffer struct {
	header http.Header
	status int
	wrote  bool
	body   bytes.Buffer
}

func newResponseBuffer() *responseBuffer {
	return &responseBuffer{header: http.Header{}, status: http.StatusOK}
}

// Header 实现 http.ResponseWriter。
func (b *responseBuffer) Header() http.Header { return b.header }

// WriteHeader 实现 http.ResponseWriter（与 net/http 相同，只有第一次生效）。
func (b *responseBuffer) WriteHeader(code int) {
	if !b.wrote {
		b.status, b.wrote = code, true
	}
}

// Write 实现 http.ResponseWriter（未调用 WriteHeader 时状态码为 200）。
func (b *responseBuffer) Write(p []byte) (int, error) {
	b.wrote = true
	return b.body.Write(p)
}

// errorReason 返回错误响应（统一错误体）中的 reason；成功响应或无法解析时为空。
func (b *responseBuffer) errorReason() string {
	if b.status < http.StatusBadRequest {
		return ""
	}
	var body struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(b.body.Bytes(), &body); err != nil {
		return ""
	}
	return body.Reason
}

// writeTo 把缓冲的响应写回客户端。
func (b *responseBuffer) writeTo(w http.ResponseWriter) {
	maps.Copy(w.Header(), b.header)
	w.WriteHeader(b.status)
	_, _ = w.Write(b.body.Bytes()) // 客户端断开时写回失败，审计已记录（ADR-0032 负面影响中的安全方向偏差）
}
