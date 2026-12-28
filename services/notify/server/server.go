package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/notify/conf"
)

// Handle 是控制面完成装配的实例，复用 app 的就绪、排空和关闭逻辑。
type Handle struct {
	app      *app.App
	listener net.Listener
}

// Serve 从配置选取控制面或完全隔离的外发单元运行。
func Serve(ctx context.Context, configFile string) error {
	cfg, err := conf.LoadConfig(configFile)
	if err != nil {
		return err
	}
	if cfg.Units == "egress" {
		return runEgress(ctx, &cfg)
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 创建控制面实例。任何装配错误都会按登记的相反顺序释放已建立的资源。
func New(ctx context.Context, cfg *conf.Config, opts ...app.Option) (*Handle, error) {
	if cfg == nil || cfg.Units != "api" {
		return nil, errors.New("notify: 控制面只接受 api 角色")
	}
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

// Register 将控制面注册到独立或共享的 app，绝不在此进程建立外发适配器。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	if cfg == nil || cfg.Units != "api" {
		return nil, errors.New("notify: 控制面只接受 api 角色")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	infra, err := openInfra(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	gs, err := infra.wire(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("notify: 监听 gRPC: %w", err)
	}
	a.Add(app.ComponentFunc("notify.grpc", func(ctx context.Context) error { return gs.Serve(ctx, ln) }))
	return &Handle{app: a, listener: ln}, nil
}

// Run 启动控制面并等待排空。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回实际分配的 gRPC 地址。
func (h *Handle) GRPCAddr() string { return h.listener.Addr().String() }

// AdminAddr 返回管理端口。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
