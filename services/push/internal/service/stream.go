package service

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// SSE 的 span 只覆盖打开流到第一个事件写完，握手失败时随错误响应结束。
func (e *Edge) stream(w http.ResponseWriter, r *http.Request) {
	ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	ctx, span := e.Tracer.Start(ctx, "POST "+SSEPath, trace.WithSpanKind(trace.SpanKindServer))
	tr := &eventStream{writer: w, controller: http.NewResponseController(w), span: span}
	defer tr.endHandshake()
	r = r.WithContext(ctx)
	s := e.open(w, r, true)
	if s == nil {
		return
	}
	var err error
	defer func() { s.Release(err) }()
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err = e.prepare(r, s)
		if err != nil {
			e.Errors.Write(w, r, err)
			return
		}
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		s.WriteLoop(r.Context(), tr)
	})
	httpx.BodyLimit(int64(e.Limits.FrameBytes))(h).ServeHTTP(w, r)
}

func (e *Edge) prepare(r *http.Request, s *biz.Session) error {
	raw, err := io.ReadAll(r.Body)
	if _, large := httpx.BodyTooLarge(r.Context()); large {
		return tooLarge(e.Limits.FrameBytes)
	}
	if err != nil {
		return errorx.InvalidField("_", "读取请求体失败")
	}
	subs, err := decodeStreamRequest(raw, e.Limits.FrameBytes)
	if err != nil {
		return err
	}
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 {
		return biz.ErrUnauthorized
	}
	kind, token, ok := strings.Cut(auth[0], " ")
	if !ok || !strings.EqualFold(kind, "Bearer") || token == "" {
		return biz.ErrUnauthorized
	}
	if len(token) > 8192 {
		return biz.ErrTokenInvalid
	}
	return s.PrepareSSE(r.Context(), token, subs)
}

type eventStream struct {
	writer     http.ResponseWriter
	controller *http.ResponseController
	span       trace.Span
}

func (s *eventStream) endHandshake() {
	if s.span != nil {
		s.span.End()
		s.span = nil
	}
}

// Write 每个事件单独设置截止时间。调用方在吊销后取消阻塞中的写入时立即缩短截止时间。
func (s *eventStream) Write(ctx context.Context, frame biz.Frame) error {
	defer s.endHandshake()
	deadline, _ := ctx.Deadline()
	if err := s.controller.SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(finished)
		// 已经断开的连接无需再次中断。
		_ = s.controller.SetWriteDeadline(time.Unix(1, 0))
	})
	err := s.write(frame)
	if !stop() {
		<-finished
	}
	if err != nil {
		if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
			return context.DeadlineExceeded
		}
		return err
	}
	if err = s.controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

func (s *eventStream) write(f biz.Frame) error {
	if f.Event == "heartbeat" {
		if _, err := io.WriteString(s.writer, ": heartbeat\n\n"); err != nil {
			return err
		}
	} else {
		if _, err := io.WriteString(s.writer, "event: "+f.Event+"\ndata: "); err != nil {
			return err
		}
		if _, err := s.writer.Write(f.Data); err != nil {
			return err
		}
		if _, err := io.WriteString(s.writer, "\n\n"); err != nil {
			return err
		}
	}
	return s.controller.Flush()
}

// Ping 对 SSE 不发送协议控制帧，空闲保活由 Write 输出注释。
func (*eventStream) Ping(context.Context) error { return nil }

// Close 由 HTTP handler 返回结束流。
func (*eventStream) Close(int, string) {}
