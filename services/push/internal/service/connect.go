package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"

	"github.com/coder/websocket"
	"golang.org/x/sync/errgroup"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

type socket struct {
	conn   *websocket.Conn
	logger *slog.Logger
}

func (e *Edge) connect(w http.ResponseWriter, r *http.Request) {
	s := e.open(w, r, false)
	if s == nil {
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// 两个端点已统一在 open 中按部署来源列表和请求主机校验 Origin。
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionDisabled,
		OnPingReceived:     func(context.Context, []byte) bool { s.Received(); return true },
		OnPongReceived:     func(context.Context, []byte) { s.Received() },
	})
	if err != nil {
		s.Release(biz.ErrInternal)
		e.Logger.Warn("实时连接升级失败", "connection_id", s.ID())
		return
	}
	// 由读循环限制字节数，超长时先返回标准错误帧，再以 1009 结束连接。
	conn.SetReadLimit(int64(e.Limits.FrameBytes) + 1)
	tr := socket{conn, e.Logger.With("connection_id", s.ID())}
	s.StartWebSocket(r.Context(), tr, func(ctx context.Context, group *errgroup.Group) { e.read(ctx, s, conn, group) })
}

// Write 同一连接只有写协程调用。
func (w socket) Write(ctx context.Context, frame biz.Frame) error {
	return w.conn.Write(ctx, websocket.MessageText, frame.Data)
}

// Ping 由心跳协程独立发送，pong 在读协程单独计时。
func (w socket) Ping(ctx context.Context) error { return w.conn.Ping(ctx) }

// Close 以 1006 指示直接断开，其他原因尝试发送标准 WebSocket 关闭帧。
func (w socket) Close(code int, reason string) {
	var err error
	if code == 1006 {
		err = w.conn.CloseNow()
	} else {
		err = w.conn.Close(websocket.StatusCode(code), reason)
	}
	if err != nil && !errors.Is(err, net.ErrClosed) {
		w.logger.Debug("实时连接关闭时对端未响应", "close_code", code)
	}
}

func (e *Edge) read(ctx context.Context, s *biz.Session, ws *websocket.Conn, g *errgroup.Group) {
	defer s.Disconnected()
	limiter := ratelimit.NewLocal(1, ratelimit.WithClock(e.Clock))
	for {
		kind, reader, err := ws.Reader(ctx)
		if err != nil {
			return
		}
		if kind != websocket.MessageText {
			s.ProtocolError("", 1003, errorx.InvalidField("frame", "只接受文本帧"))
			return
		}
		raw, err := io.ReadAll(io.LimitReader(reader, int64(e.Limits.FrameBytes)+1))
		if err != nil {
			return
		}
		s.Received()
		frame, code, err := decodeClientFrame(raw, e.Limits.FrameBytes)
		if code != 0 {
			s.ProtocolError(frame.GetId(), code, err)
			return
		}
		result, limitErr := ratelimit.Allow(ctx, limiter, "requests", e.Limits.RequestsPerConnection)
		switch {
		case limitErr != nil:
			s.ProtocolError(frame.GetId(), 1011, biz.ErrInternal)
			return
		case !result.Allowed:
			s.Reject(frame.GetId(), result.Err())
		case err != nil:
			s.Reject(frame.GetId(), err)
		default:
			dispatchFrame(ctx, s, g, frame)
		}
		select {
		case <-s.Done():
			return
		default:
		}
	}
}

func dispatchFrame(ctx context.Context, s *biz.Session, g *errgroup.Group, frame *pushv1.ClientFrame) {
	id := frame.GetId()
	switch q := frame.GetRequest().(type) {
	case *pushv1.ClientFrame_Authenticate:
		s.Authenticate(ctx, g, id, q.Authenticate.GetAccessToken())
	case *pushv1.ClientFrame_Subscribe:
		sub, err := subscription(q.Subscribe)
		if err != nil {
			s.Reject(id, err)
			return
		}
		s.Subscribe(id, sub)
	case *pushv1.ClientFrame_Unsubscribe:
		s.Unsubscribe(id, q.Unsubscribe.GetSubscriptionId())
	}
}
