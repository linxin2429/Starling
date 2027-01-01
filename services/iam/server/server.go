// Package server 是 iam 服务的组合根（LAY-30）：cmd/iam 通过 Serve / Migrate / Commands 启动，apps/allinone 通过
// Register 复用装配逻辑。装配顺序：基础设施 → data → biz → service → 注册 gRPC / HTTP 与后台组件。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/iam/conf"
)

// Handle 是装配完成、尚未运行的 iam 服务（监听已建立，便于测试与 allinone 取得实际地址）。
type Handle struct {
	app    *app.App
	grpcLn net.Listener
	httpLn net.Listener
}

// Serve 加载配置并运行 iam，阻塞直到收到退出信号（cli.Spec.Serve）。
func Serve(ctx context.Context, configFile string) error {
	unit, err := conf.ServeUnit(configFile)
	if err != nil {
		return err
	}
	if unit == "egress" {
		cfg, err := conf.LoadEgress(configFile)
		if err != nil {
			return err
		}
		h, err := newEgress(ctx, cfg)
		if err != nil {
			return err
		}
		return h.Run(ctx)
	}
	cfg, err := conf.LoadConfig(configFile)
	if err != nil {
		return err
	}
	if cfg.ExternalIdentity == nil || cfg.OSS == nil {
		return errors.New("iam: serve 需要调用方签名密钥与对象存储身份")
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 创建 app 并装配 iam；装配失败时释放 app.New 创建的资源与已登记的清理（LAY-32）。opts 透传给 app.New。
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

// Register 在 a 上装配 iam 服务：建立连接、完成公共装配与各子领域钩子，并把 gRPC、HTTP 与后台组件加入 a。
// 监听端口在此建立（端口冲突时立即失败），由组件运行时接管。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (_ *Handle, err error) {
	h := &Handle{app: a}
	defer func() {
		if err != nil {
			h.closeListeners()
		}
	}()
	in, err := openInfra(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	w, hooked, err := wire(ctx, a, cfg, in)
	if err != nil {
		return nil, err
	}
	comps, err := components(w)
	if err != nil {
		return nil, err
	}
	hs, err := newHTTPServer(cfg, a, in.userKeys)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	if h.grpcLn, err = lc.Listen(ctx, "tcp", cfg.GRPC.Addr); err != nil {
		return nil, fmt.Errorf("iam: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	if h.httpLn, err = lc.Listen(ctx, "tcp", cfg.HTTP.Addr); err != nil {
		return nil, fmt.Errorf("iam: 监听 HTTP %s: %w", cfg.HTTP.Addr, err)
	}
	grpcLn, httpLn, gs := h.grpcLn, h.httpLn, w.grpc
	a.Add(
		app.ComponentFunc("grpc", func(ctx context.Context) error { return gs.Serve(ctx, grpcLn) }),
		app.ComponentFunc("http", func(ctx context.Context) error { return hs.Serve(ctx, httpLn) }),
	)
	a.Add(comps...)
	a.Add(hooked...)
	return h, nil
}

// Run 运行 iam，阻塞直到收到退出信号、ctx 取消或某个组件异常。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回 gRPC 实际监听地址。
func (h *Handle) GRPCAddr() string { return h.grpcLn.Addr().String() }

// HTTPAddr 返回 HTTP 实际监听地址。
func (h *Handle) HTTPAddr() string { return h.httpLn.Addr().String() }

// AdminAddr 返回管理端口实际监听地址（Run 启动后有效）。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }

func (h *Handle) closeListeners() {
	for _, ln := range []net.Listener{h.grpcLn, h.httpLn} {
		if ln != nil {
			_ = ln.Close()
		}
	}
}
