package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/processor/conf"
)

// Handle 是装配完成、尚未运行的 processor 服务（监听已建立，便于测试与 allinone 取得实际地址）。
type Handle struct {
	app    *app.App
	grpcLn net.Listener
}

// Serve 加载配置并运行 processor，阻塞直到收到退出信号（cli.Spec.Serve）。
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

// New 创建 app 并装配 processor；装配失败时释放 app.New 创建的资源与已登记的清理（LAY-32）。opts 透传给 app.New。
func New(ctx context.Context, cfg *conf.Config, opts ...app.Option) (_ *Handle, err error) {
	a, err := app.New(ctx, cfg.App, opts...)
	if err != nil {
		return nil, err
	}
	h, err := Register(ctx, a, cfg)
	if err != nil {
		if cerr := a.Close(context.WithoutCancel(ctx)); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return nil, err
	}
	return h, nil
}

// Register 在给定应用注册上行处理和管理组件。资源由应用在关闭时统一释放。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	w, err := wire(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	gs, err := w.adminServer(ctx)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("processor: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error { return gs.Serve(ctx, ln) }))
	return &Handle{app: a, grpcLn: ln}, nil
}

// Run 运行 processor，阻塞直到收到退出信号、ctx 取消或某个组件异常。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回 gRPC 实际监听地址。
func (h *Handle) GRPCAddr() string { return h.grpcLn.Addr().String() }

// AdminAddr 返回管理端口实际监听地址（Run 启动后有效）。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
