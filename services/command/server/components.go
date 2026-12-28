package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/command/conf"
)

func requiredStreams(partitions int) []jetstream.StreamConfig {
	opts := mq.StreamOptions{}
	streams := make([]jetstream.StreamConfig, 0, 3+partitions)
	streams = append(streams, mq.AuditStream(opts), mq.DLQStream(opts), mq.TimerStream(opts))
	for p := range partitions {
		streams = append(streams, mq.EventsStream(p, opts))
	}
	return streams
}

func (w *wiring) components(ctx context.Context) ([]app.Component, error) {
	a, cfg, in := w.app, w.cfg, w.infra
	if err := mq.VerifyStreams(ctx, in.nats.JetStream(), requiredStreams(cfg.Partitions())...); err != nil {
		return nil, fmt.Errorf("command: 检查 EVENTS、AUDIT、TIMERS 和 DLQ: %w", err)
	}
	election, err := in.elector(ctx, a, cfg.Leader, "outbox.command")
	if err != nil {
		return nil, err
	}
	relay, err := outbox.NewRelay(in.db.Gorm(), w.publisher, election, conf.Name, cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(in.nats.Metrics()))
	if err != nil {
		return nil, err
	}
	handlers := []iamclient.Handler{
		iamclient.NewPermissionHandler(w.devices, nil, iamclient.DefaultMaxVersionJump),
	}
	for _, handler := range w.leases.Handlers() {
		if handler.Subject() != iamclient.SubjectAppChanged {
			handlers = append(handlers, handler)
		}
	}
	permissions, err := iamclient.NewBroadcast(in.nats, a.Logger(), handlers, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	products, err := productclient.NewBroadcast(in.nats, a.Logger(), in.products,
		productclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	components := []app.Component{relay, permissions, in.products, products}
	w.subscriptions = []<-chan struct{}{permissions.Ready(), products.Ready()}
	specs := w.consumers.Specs(cfg.Partitions())
	for i := range specs {
		spec := &specs[i]
		consumer, e := mq.NewConsumer(in.nats, *spec)
		if e != nil {
			return nil, fmt.Errorf("command: 创建消费者 %s: %w", spec.Durable, e)
		}
		w.subscriptions = append(w.subscriptions, consumer.Ready())
		if spec.Durable == conf.Name+"-"+mq.EventTypeReply {
			w.replies = consumer
		} else {
			components = append(components, consumer)
		}
	}
	if w.replies == nil {
		return nil, errors.New("command: 未注册应答消费者")
	}
	for _, task := range []string{finalize, rebuild} {
		e, err := in.elector(ctx, a, cfg.Leader, task)
		if err != nil {
			return nil, err
		}
		components = append(components, app.ComponentFunc(task, func(ctx context.Context) error {
			return e.Run(ctx, func(ctx context.Context) error { return w.lead(ctx, task, e) })
		}))
	}
	return components, nil
}

// withReplies 让应答消费与同步 RPC 共享生命周期。入口先停接新请求，等 grpcx 的
// GracefulStop 完成或达到 GracefulTimeout 就停止拉取，已开始处理的消息仍由 mq 限时收尾。
func withReplies(rpc, replies app.Component) app.Component {
	return app.ComponentFunc(rpc.Name(), func(ctx context.Context) error {
		serveCtx, stopServing := context.WithCancel(ctx)
		defer stopServing()
		replyCtx, stopReplies := context.WithCancel(context.WithoutCancel(ctx))
		defer stopReplies()
		var group errgroup.Group
		group.Go(func() error {
			// 启动失败也要唤醒正在等 Ready 的入口，防止它永远等不到订阅就绪。
			defer stopServing()
			if err := replies.Run(replyCtx); err != nil {
				return fmt.Errorf("command: 应答消费者: %w", err)
			}
			if replyCtx.Err() == nil {
				return errors.New("command: 应答消费者提前退出")
			}
			return nil
		})
		err := rpc.Run(serveCtx)
		stopReplies()
		return errors.Join(err, group.Wait())
	})
}
