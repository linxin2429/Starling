package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/conf"
)

// Handle 表示已装配的部署单元。只有 api 提供业务端口。
type Handle struct {
	app    *app.App
	grpcLn net.Listener
}

// Serve 加载配置，按 units 运行 data。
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

// New 创建服务，装配失败时逆序释放已经创建的资源。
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

// Register 将选定的单元登记到 a。合并运行时也分别创建只读和写入连接。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("data: 配置无效: %w", err)
	}
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	if err != nil {
		return nil, fmt.Errorf("data: 租户清单无效: %w", err)
	}
	w := &wiring{app: a, cfg: cfg, rollout: gate, identity: cfg.App.InstanceID + "-" + idgen.NewString()}
	if err := w.open(ctx); err != nil {
		return nil, err
	}
	if cfg.Has(conf.UnitWriter) {
		u, err := newWriterUnit(w)
		if err != nil {
			return nil, err
		}
		w.write = u
	}
	if err := w.openClients(); err != nil {
		return nil, err
	}
	h := &Handle{app: a}
	if cfg.Has(conf.UnitWriter) {
		if err := w.registerWriter(ctx); err != nil {
			return nil, err
		}
	}
	if cfg.Has(conf.UnitAPI) {
		if err := w.registerAPI(ctx); err != nil {
			return nil, err
		}
		var lc net.ListenConfig
		ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
		if err != nil {
			return nil, fmt.Errorf("data: 监听 gRPC: %w", err)
		}
		h.grpcLn = ln
		a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error { return w.grpc.Serve(ctx, ln) }))
	}
	return h, nil
}

// Run 运行所选单元直至上下文取消、收到退出信号或组件异常。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回实际 gRPC 监听地址。独立 writer 返回空字符串。
func (h *Handle) GRPCAddr() string {
	if h.grpcLn == nil {
		return ""
	}
	return h.grpcLn.Addr().String()
}

// AdminAddr 返回管理端口实际监听地址，Run 启动后有效。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
