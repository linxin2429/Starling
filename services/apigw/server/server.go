// Package server 是 apigw 服务的组合根（LAY-30）：cmd/apigw 通过 Serve / Commands 启动，apps/allinone 通过 Register
// 复用装配逻辑。装配顺序：基础设施 → 路由表 → 各阶段钩子 → grpc-gateway 与后端连接 → 北向 HTTP 与后台组件。
// apigw 没有数据库，不注册 migrate。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/apigw/conf"
)

// Handle 是装配完成、尚未运行的 apigw 服务（监听已建立，便于测试与 allinone 取得实际地址）。
type Handle struct {
	app    *app.App
	httpLn net.Listener
}

// Serve 加载配置并运行 apigw，阻塞直到收到退出信号（cli.Spec.Serve）。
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

// New 创建 app 并装配 apigw；装配失败时释放 app.New 创建的资源与已登记的清理（LAY-32）。opts 透传给 app.New。
func New(ctx context.Context, cfg *conf.Config, opts ...app.Option) (*Handle, error) {
	return newWith(ctx, cfg, registerOptions{}, opts...)
}

func newWith(ctx context.Context, cfg *conf.Config, ro registerOptions, opts ...app.Option) (_ *Handle, err error) {
	a, err := app.New(ctx, cfg.App, opts...)
	if err != nil {
		return nil, err
	}
	h, err := registerWith(ctx, a, cfg, ro)
	if err != nil {
		if cerr := a.Close(context.WithoutCancel(ctx)); cerr != nil {
			err = errors.Join(err, cerr)
		}
		return nil, err
	}
	return h, nil
}

// Register 在 a 上装配 apigw：建立连接、构建路由表、执行各阶段钩子，并把北向 HTTP 与后台组件加入 a。
// 监听端口在此建立（端口冲突时立即失败），由组件运行时接管。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	return registerWith(ctx, a, cfg, registerOptions{})
}

func registerWith(ctx context.Context, a *app.App, cfg *conf.Config, ro registerOptions) (_ *Handle, err error) {
	h := &Handle{app: a}
	defer func() {
		if err != nil && h.httpLn != nil {
			_ = h.httpLn.Close()
		}
	}()
	in, err := openInfra(a, cfg)
	if err != nil {
		return nil, err
	}
	w, hooked, err := wire(ctx, a, cfg, in, ro)
	if err != nil {
		return nil, err
	}
	hs, err := newHTTPServer(w)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	if h.httpLn, err = lc.Listen(ctx, "tcp", cfg.HTTP.Addr); err != nil {
		return nil, fmt.Errorf("apigw: 监听 HTTP %s: %w", cfg.HTTP.Addr, err)
	}
	httpLn := h.httpLn
	a.Add(app.ComponentFunc("http", func(ctx context.Context) error { return hs.Serve(ctx, httpLn) }))
	a.Add(components(w)...)
	a.Add(hooked...)
	return h, nil
}

// Run 运行 apigw，阻塞直到收到退出信号、ctx 取消或某个组件异常。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// HTTPAddr 返回北向 HTTP 实际监听地址。
func (h *Handle) HTTPAddr() string { return h.httpLn.Addr().String() }

// AdminAddr 返回管理端口实际监听地址（Run 启动后有效）。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
