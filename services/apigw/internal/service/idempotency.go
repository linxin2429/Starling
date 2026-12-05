package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 幂等相关的响应头与访问日志字段（设计第 8.3、14 节）。
const (
	// HeaderIdempotentReplayed 标记回放的响应。
	HeaderIdempotentReplayed = "Idempotent-Replayed"
	headerRetryAfter         = "Retry-After"
	headerContentType        = "Content-Type"
	logKeyIdempotency        = "idempotency"
)

// IdempotencyUseCase 是幂等用例（biz.Idempotency 实现）。返回的 result 为本次计入 idempotency_requests 的结果，写入访问
// 日志的 idempotency 字段（为空时不写）。
type IdempotencyUseCase interface {
	Begin(ctx context.Context, req biz.IdempotencyRequest,
	) (ticket *biz.IdempotencyTicket, replay *biz.StoredResponse, result string, err error)
	Finish(ctx context.Context, t *biz.IdempotencyTicket, o biz.IdempotencyOutcome) (result string, err error)
}

// Idempotency 是幂等中间件（设计第 4 节管线第 13 步、第 5.5 节）：对已认证、非 GET、带 Idempotency-Key 的请求，读完请求体
// 计算摘要后占位；回放首次响应或返回冲突；已占位的请求以 context.WithoutCancel 加原截止时间转发（客户端断开不取消后端），
// 缓冲响应，按出站 stats 探针分类写入记录后再写回客户端。GET、匿名路由与不带该头的请求直接放行。
type Idempotency struct {
	uc     IdempotencyUseCase
	errors httpx.ErrorWriter
	logger *slog.Logger
}

// NewIdempotency 创建幂等中间件。
func NewIdempotency(uc IdempotencyUseCase, ew httpx.ErrorWriter, logger *slog.Logger) (*Idempotency, error) {
	if uc == nil || logger == nil {
		return nil, errors.New("apigw: 幂等中间件需要幂等用例与日志")
	}
	return &Idempotency{uc: uc, errors: ew, logger: logger}, nil
}

// Middleware 实现 runtime.Middleware。
func (m *Idempotency) Middleware(next runtime.HandlerFunc) runtime.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request, params map[string]string) {
		keys := r.Header.Values(HeaderIdempotencyKey)
		res, ok := AuthResultFrom(r.Context())
		if r.Method == http.MethodGet || len(keys) == 0 || !ok || res.Anonymous() {
			next(w, r, params)
			return
		}
		ctx := r.Context()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			// 超过 gateway.max_body_bytes 时 ErrorWriter 按 BodyLimit 的记录改写为 413
			m.errors.Write(w, r, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "读取请求体失败").WithCause(err))
			return
		}
		key := keys[0]
		if len(keys) > 1 {
			key = "" // 多个 Idempotency-Key 头按格式非法处理
		}
		deadline, _ := ctx.Deadline()
		ticket, replay, result, err := m.uc.Begin(ctx, biz.IdempotencyRequest{
			Principal: res.Principal, Route: res.Route, Key: key, Path: r.URL.Path, RawQuery: r.URL.RawQuery,
			ContentType: r.Header.Get(headerContentType), Body: body, Deadline: deadline,
		})
		switch {
		case err != nil:
			if result != "" {
				httpx.AddLogAttrs(ctx, slog.String(logKeyIdempotency, result))
			}
			m.writeError(w, r, err)
		case replay != nil:
			httpx.AddLogAttrs(ctx, slog.String(logKeyIdempotency, result))
			writeReplay(w, replay)
		default:
			m.forward(w, r, params, next, ticket, result, body)
		}
	}
}

// forward 以与客户端解耦的 context 转发已占位的请求，写入记录后再写回响应（客户端已断开时写回失败，记录不受影响）。
// 访问日志的 idempotency 字段取 Finish 最后计入的结果，可回放的正常完成取 Begin 的结果 begin（acquired）。
func (m *Idempotency) forward(w http.ResponseWriter, r *http.Request, params map[string]string,
	next runtime.HandlerFunc, ticket *biz.IdempotencyTicket, begin string, body []byte,
) {
	ctx := r.Context()
	fctx, cancel := detach(ctx)
	defer cancel()
	fctx, probe := WithProbe(fctx)
	r2 := r.WithContext(fctx)
	r2.Body = io.NopCloser(bytes.NewReader(body))
	buf := newResponseBuffer()
	next(buf, r2, params)

	code, ended := probe.Status()
	outcome := biz.IdempotencyOutcome{
		Sent: probe.RequestSent(), HeaderReceived: probe.ResponseHeaderReceived(),
		FromBackend: probe.StatusFromBackend(), Ended: ended, Code: grpcx.FromGRPCCode(code),
		Response: biz.StoredResponse{
			Status: buf.status, ContentType: buf.header.Get(headerContentType), Body: buf.body.Bytes(),
		},
	}
	// 写入记录不受请求截止时间约束（后端超时的请求同样要记为结果未知），每次 Valkey 调用由 data 层限定耗时
	final, err := m.uc.Finish(context.WithoutCancel(ctx), ticket, outcome)
	if err != nil {
		res, _ := AuthResultFrom(ctx)
		m.logger.ErrorContext(ctx, "幂等记录写入失败，占位将在租期后消失", "rpc", res.Route.RPC, log.Err(err))
	}
	if final == "" {
		final = begin
	}
	httpx.AddLogAttrs(ctx, slog.String(logKeyIdempotency, final))
	buf.writeTo(w)
}

// detach 返回不随客户端断开取消、但保留原截止时间的 context。
func detach(ctx context.Context) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(ctx)
	if dl, ok := ctx.Deadline(); ok {
		return context.WithDeadline(base, dl)
	}
	return context.WithCancel(base)
}

// writeError 写出幂等判定错误；处理中的冲突（ABORTED）带 retry_after_seconds 时另行输出 Retry-After（ErrorWriter 只为
// RESOURCE_EXHAUSTED 与 UNAVAILABLE 输出）。
func (m *Idempotency) writeError(w http.ResponseWriter, r *http.Request, err error) {
	if e := errorx.From(err); e != nil && e.Code() == errorx.CodeAborted {
		if s, ok := e.Metadata()[biz.MetadataRetryAfterSeconds]; ok {
			w.Header().Set(headerRetryAfter, s)
		}
	}
	m.errors.Write(w, r, err)
}

// writeReplay 回放首次请求的原始响应：只回放 Content-Type，另带 Idempotent-Replayed: true。
func writeReplay(w http.ResponseWriter, resp *biz.StoredResponse) {
	if resp.ContentType != "" {
		w.Header().Set(headerContentType, resp.ContentType)
	}
	w.Header().Set(HeaderIdempotentReplayed, "true")
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body) // 客户端断开时写回失败无需处理
}
