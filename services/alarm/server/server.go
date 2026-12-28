// Package server 装配告警管理、内部接收、持久待办、通知与导出。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/services/alarm/conf"
)

// Handle 保存装配后的应用与已绑定的受信入口。
type Handle struct {
	app      *app.App
	listener net.Listener
}

// Serve 从文件与环境变量加载配置，运行至取消或组件退出。
func Serve(ctx context.Context, path string) error {
	cfg, err := conf.LoadConfig(path)
	if err != nil {
		return err
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 为独立告警进程创建应用。启动失败时回收已打开的资源。
func New(ctx context.Context, c *conf.Config, opts ...app.Option) (*Handle, error) {
	a, err := app.New(ctx, c.App, opts...)
	if err != nil {
		return nil, err
	}
	h, err := Register(ctx, a, c)
	if err != nil {
		return nil, errors.Join(err, a.Close(context.WithoutCancel(ctx)))
	}
	return h, nil
}

// Register 为集成入口复用同一装配。外部调用在权限订阅和消费者就绪后开始。
func Register(ctx context.Context, a *app.App, c *conf.Config) (*Handle, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	in, err := open(ctx, a, c)
	if err != nil {
		return nil, err
	}
	w, err := wire(a, c, in)
	if err != nil {
		return nil, err
	}
	if err := w.register(ctx); err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", c.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("alarm: 监听 gRPC: %w", err)
	}
	ready := make(chan struct{})
	a.Health().Register(subscriptionCheck(in.bus.Checker(), ready))
	a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error {
		for _, started := range w.starts {
			select {
			case <-ctx.Done():
				return ln.Close()
			case <-started:
			}
		}
		close(ready)
		return w.grpc.Serve(ctx, ln)
	}))
	return &Handle{app: a, listener: ln}, nil
}

func subscriptionCheck(bus health.Checker, ready <-chan struct{}) health.Checker {
	return health.Func(bus.Name(), func(ctx context.Context) error {
		select {
		case <-ready:
			return bus.Check(ctx)
		default:
			return errors.New("alarm: 等待消息订阅就绪")
		}
	})
}

// Run 阻塞至应用关闭。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回实际绑定的服务监听地址。
func (h *Handle) GRPCAddr() string { return h.listener.Addr().String() }

// AdminAddr 返回管理入口监听地址。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
