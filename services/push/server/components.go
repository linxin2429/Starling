package server

import (
	"context"
	"errors"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// 广播异步出错时主动退出。正常关闭时，广播一直运行到最后一个会话退出。
func run(ctx context.Context, hub *biz.Hub, ready <-chan struct{}, broadcast app.Component) error {
	lifetime, stop := context.WithCancel(ctx)
	defer stop()
	work, stopBroadcast := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBroadcast()
	var group errgroup.Group
	group.Go(func() error {
		defer stop()
		return broadcast.Run(work)
	})
	var err error
	select {
	case <-lifetime.Done():
	case <-ready:
		err = hub.Run(lifetime)
	}
	stopBroadcast()
	return errors.Join(err, group.Wait())
}

func readiness(a *app.App, in *infra, hub *biz.Hub) {
	var ready atomic.Bool
	a.Health().Register(
		// 业务只依赖 core，使用服务器往返检查，不依赖任何持久化流。
		health.Func("nats", in.nats.Flush),
		health.Func("jwks", func(ctx context.Context) error {
			if ready.Load() {
				return nil
			}
			if _, err := in.jwks.JWKS(ctx); err != nil {
				return err
			}
			ready.Store(true)
			return nil
		}),
		health.Func("realtime", func(context.Context) error {
			if !hub.Ready() {
				return biz.ErrUnavailable
			}
			return nil
		}),
	)
}
