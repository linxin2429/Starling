package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/services/connector/conf"
)

// Handle 在管理端口绑定后提供实际地址。设备端口在完成节点登记和全部订阅后才监听。
type Handle struct {
	app    *app.App
	grpcLn net.Listener
	node   *node
}

// Serve 加载配置并运行接入服务。
func Serve(ctx context.Context, file string) error {
	cfg, err := conf.LoadConfig(file)
	if err != nil {
		return err
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 创建独立的接入服务，在任何装配错误发生时回收已建立的连接。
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

// Register 在现有 app 上装配独立的节点和管理服务，供 allinone 复用。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	in, err := openInfra(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	n, err := newNode(ctx, a, cfg, in)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("connector: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	a.Health().Register(health.Func(n.Name(), n.check))
	a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error { return in.grpc.Serve(ctx, ln) }), n)
	return &Handle{app: a, node: n, grpcLn: ln}, nil
}

// Run 运行接入服务，等待停止信号或异常退出。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回管理 RPC 实际监听地址。
func (h *Handle) GRPCAddr() string { return h.grpcLn.Addr().String() }

// AdminAddr 返回管理 HTTP 实际监听地址。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }

// MQTTAddr 返回指定传输的设备监听地址。尚未监听时返回空字符串。
func (h *Handle) MQTTAddr(transport string) string { return h.node.listeners.Addr(transport) }

// NodeID 返回本次启动的完整节点标识。
func (h *Handle) NodeID() string { return h.node.in.id }
