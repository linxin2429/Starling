package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/internal/biz"
	"github.com/linxin2429/Starling/services/push/internal/service"
)

func newHTTPServer(a *app.App, cfg *conf.Config, hub *biz.Hub, m biz.Metrics) (*httpx.Server, error) {
	trusted, err := httpx.ParseTrustedProxies(cfg.HTTPEdge.TrustedProxies)
	if err != nil {
		return nil, err
	}
	ip, err := ratelimit.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	local := ratelimit.NewLocal(ratelimit.DefaultLocalCapacity, ratelimit.WithClock(a.Clock()))
	edge := service.Edge{
		Hub: hub, Limits: cfg.Limits, Origins: cfg.HTTPEdge.CORS.AllowedOrigins, Clock: a.Clock(),
		Handshakes: ratelimit.Instrument(local, ip, "push_ip"), Metrics: m, Errors: service.ErrorWriter(),
		Logger: a.Logger(), Tracer: otel.Tracer(conf.Name),
	}
	metricsMW, err := httpx.Metrics(a.Metrics(), "realtime")
	if err != nil {
		return nil, err
	}
	handler := httpx.Chain(edge.Handler(),
		httpx.RequestID(),
		httpx.Tracing(conf.Name, otelhttp.WithPropagators(propagation.TraceContext{}),
			otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != service.SSEPath })),
		metricsMW, httpx.AccessLog(a.AccessLogger(), slog.LevelInfo),
		httpx.Recover(a.Logger(), edge.Errors), httpx.SecurityHeaders(),
		httpx.CORS(cfg.HTTPEdge.CORS), httpx.ClientIP(trusted),
	)
	return httpx.NewServer("realtime", cfg.HTTP, handler, a.Logger()), nil
}

type sendBufferListener struct {
	net.Listener
	size int
}

func listen(ctx context.Context, addr string, size int) (net.Listener, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("push: 监听 %s: %w", addr, err)
	}
	return sendBufferListener{ln, size}, nil
}

// Accept 让慢连接的积压留在可计量、可丢弃的应用队列里。
func (l sendBufferListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcp, ok := c.(*net.TCPConn); ok {
		if err = tcp.SetWriteBuffer(l.size); err != nil {
			return nil, fmt.Errorf("push: 设置 TCP 发送缓冲: %w", errors.Join(err, c.Close()))
		}
	}
	return c, nil
}
