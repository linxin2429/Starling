package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// Handle 持有已经装配好的单个运行单元，外发单元不监听业务端口。
type Handle struct {
	app      *app.App
	listener net.Listener
}

// Serve 从本地文件和当前进程环境加载配置后运行服务。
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

// New 创建独立进程使用的应用。装配失败时回收已建立的连接。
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

// Register 根据运行身份装配 eval 或 sink，两个角色不会共用连接、权限与密钥。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	if err != nil {
		return nil, err
	}
	h := &Handle{app: a}
	w := &wiring{app: a, cfg: cfg, identity: idgen.NewString(), gate: gate, metrics: observe.New(a.Metrics())}
	if err := w.connect(ctx); err != nil {
		return nil, err
	}
	if cfg.Units == "sink" {
		if err := wireSink(ctx, w); err != nil {
			return nil, err
		}
		return h, nil
	}
	if err := w.assemble(ctx); err != nil {
		return nil, err
	}
	checks, err := w.components(ctx)
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	h.listener, err = lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("rule: 监听执行单元 gRPC: %w", err)
	}
	h.serve(w, checks)
	return h, nil
}

func (h *Handle) serve(w *wiring, checks []<-chan struct{}) {
	ready := make(chan struct{})
	h.app.Health().Register(health.Func("rule-directory", func(context.Context) error {
		select {
		case <-ready:
			return nil
		default:
			return errors.New("rule: 目录与订阅尚未就绪")
		}
	}))
	h.app.OnStop("grpc-listener", func(context.Context) error {
		err := h.listener.Close()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		return err
	})
	h.app.Add(app.ComponentFunc("grpc", func(ctx context.Context) error {
		for _, ch := range checks {
			select {
			case <-ctx.Done():
				return nil
			case <-ch:
			}
		}
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		close(ready)
		return w.grpc.Serve(ctx, h.listener)
	}))
}

// Run 运行服务直到上下文取消或某个组件退出。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回实际监听地址；受限外发单元没有 gRPC 入口。
func (h *Handle) GRPCAddr() string {
	if h.listener == nil {
		return ""
	}
	return h.listener.Addr().String()
}

// AdminAddr 返回运行中应用的管理地址。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }
