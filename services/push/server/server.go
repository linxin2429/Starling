// Package server 是 push 的装配与运行入口，供命令和 allinone 复用。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/internal/biz"
	"github.com/linxin2429/Starling/services/push/internal/data"
)

// Handle 提供已装配的推送服务及监听地址。
type Handle struct {
	app      *app.App
	listener net.Listener
}

// Serve 读取服务配置并运行到进程信号、调用方取消或组件异常。
func Serve(ctx context.Context, configFile string) error {
	cfg, err := conf.LoadConfig(configFile)
	if err != nil {
		return err
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 创建进程，装配失败时逆序释放已登记资源。
func New(ctx context.Context, cfg *conf.Config, opts ...app.Option) (*Handle, error) {
	a, err := app.New(ctx, cfg.App, opts...)
	if err != nil {
		return nil, err
	}
	h, err := Register(ctx, a, cfg)
	if err != nil {
		return nil, errors.Join(err, a.Close(context.WithoutCancel(ctx)))
	}
	return h, nil
}

// Register 把推送服务加入已有进程。调用者负责在装配失败时调用 app.Close。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	return register(ctx, a, cfg, clientOptions{})
}

type clientOptions struct {
	iam, device []grpc.DialOption
}

func register(ctx context.Context, a *app.App, cfg *conf.Config, opts clientOptions) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	in, err := openInfra(ctx, a, cfg, opts)
	if err != nil {
		return nil, err
	}
	rt := data.Realtime{Conn: in.nats, Clock: a.Clock(), Metrics: in.metrics, Options: cfg.Realtime}
	hub := biz.NewHub(biz.Options{
		Capacity: cfg.Limits.Capacity, Session: cfg.Session, Queue: cfg.Queue, Visibility: cfg.Visibility,
		Revocation: cfg.Revocation, Realtime: cfg.Realtime, NoticesPerSecond: cfg.Notice.PerSecond,
	}, biz.Dependencies{
		Clock: a.Clock(), IDs: idgen.V7{}, Tokens: data.TokenVerifier{Verifier: in.verifier, Clock: a.Clock()},
		Permissions: data.Permissions{Authorizer: in.az, Provider: in.iam},
		Devices:     data.DeviceDirectory{Client: in.device}, Realtime: rt,
		Metrics: in.metrics, Logger: a.Logger(), Access: a.AccessLogger(), Tracer: otel.Tracer(conf.Name),
	})
	handlers := data.Handlers(in.az, cfg.Broadcast.MaxVersionJump, hub, a.Clock(), in.metrics)
	broadcast, err := iamclient.NewBroadcast(in.nats, a.Logger(), handlers, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, fmt.Errorf("push: 创建 iam 广播: %w", err)
	}
	httpServer, err := newHTTPServer(a, cfg, hub, in.metrics)
	if err != nil {
		return nil, err
	}
	ln, err := listen(ctx, cfg.HTTP.Addr, cfg.Session.SendBuffer)
	if err != nil {
		return nil, err
	}
	a.OnStop("http-listener", func(context.Context) error {
		if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	})
	readiness(a, in, hub)
	a.Add(app.ComponentFunc("jwks", in.jwks.Run),
		app.ComponentFunc("http", func(ctx context.Context) error { return httpServer.Serve(ctx, ln) }),
		app.ComponentFunc("realtime", func(ctx context.Context) error {
			unwatch := rt.Watch(hub)
			defer unwatch()
			return run(ctx, hub, broadcast.Ready(), broadcast)
		}))
	return &Handle{app: a, listener: ln}, nil
}

// Run 启动各组件，阻塞至关闭完成。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// HTTPAddr 返回实际的 WebSocket 和 SSE 监听地址。
func (h *Handle) HTTPAddr() string { return h.listener.Addr().String() }

// AdminAddr 返回管理端口地址，Run 启动后可用。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
