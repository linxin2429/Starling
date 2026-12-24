// Package server 是 command 服务的组合根（LAY-30）：cmd/command 通过 Serve / Migrate 启动，apps/allinone 通过 Register
// 复用装配逻辑。装配顺序：基础设施 → data → biz → service → 注册 gRPC 与后台组件（设计第 16 节）。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/services/command/conf"
)

// Handle 是装配完成、尚未运行的 command 服务（监听已建立，便于测试与 allinone 取得实际地址）。
type Handle struct {
	app    *app.App
	grpcLn net.Listener
}

// Serve 加载配置并运行 command，阻塞直到收到退出信号（cli.Spec.Serve）。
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

// New 创建 app 并装配 command；装配失败时释放 app.New 创建的资源与已登记的清理（LAY-32）。opts 透传给 app.New。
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

// Register 在 a 上装配 command 服务：建立连接、完成公共装配与后台任务，并把 gRPC 与后台组件加入 a。
// 监听端口在此建立（端口冲突时立即失败），由组件运行时接管。command 没有业务 HTTP 端口（管理端口由 app 提供）。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (_ *Handle, err error) {
	h := &Handle{app: a}
	in, err := openInfra(ctx, a, cfg)
	if err != nil {
		return nil, err
	}
	w, err := wire(a, cfg, in)
	if err != nil {
		return nil, err
	}
	comps, err := w.components(ctx)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	if h.grpcLn, err = lc.Listen(ctx, "tcp", cfg.GRPC.Addr); err != nil {
		return nil, fmt.Errorf("command: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	// 请求在首次订阅就绪之前进入，可能错过缓存失效或设备的同步应答。
	// 此处只加强原有的 NATS 就绪检查。Valkey 与下游 RPC 故障不影响查询等降级路径。
	ready := make(chan struct{})
	a.Health().Register(subscriptionCheck(in.nats.Checker(), ready))
	a.Add(withReplies(w.rpcComponent(h.grpcLn, ready), w.replies))
	a.Add(comps...)
	return h, nil
}

func (w *wiring) rpcComponent(ln net.Listener, ready chan<- struct{}) app.Component {
	return app.ComponentFunc("grpc", func(ctx context.Context) error {
		for _, started := range w.subscriptions {
			select {
			case <-ctx.Done():
				return ln.Close()
			case <-started:
			}
		}
		if ctx.Err() != nil {
			return ln.Close()
		}
		close(ready)
		return w.grpc.Serve(ctx, ln)
	})
}

// Run 运行 command，阻塞直到收到退出信号、ctx 取消或某个组件异常。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回 gRPC 实际监听地址。
func (h *Handle) GRPCAddr() string { return h.grpcLn.Addr().String() }

// AdminAddr 返回管理端口实际监听地址（Run 启动后有效）。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }

func subscriptionCheck(nats health.Checker, ready <-chan struct{}) health.Checker {
	return health.Func(nats.Name(), func(ctx context.Context) error {
		select {
		case <-ready:
			return nats.Check(ctx)
		default:
			return errors.New("command: 等待 NATS 广播和分区消费者启动")
		}
	})
}
