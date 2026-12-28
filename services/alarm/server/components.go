package server

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/service"
)

func requiredStreams() []jetstream.StreamConfig {
	o := mq.StreamOptions{}
	return []jetstream.StreamConfig{
		mq.DomainStream(o), mq.NotifyStream(o), mq.TasksStream(o),
		mq.TimerStream(o), mq.AuditStream(o), mq.DLQStream(o),
	}
}

func (w *wiring) register(ctx context.Context) error {
	a, in, c := w.app, w.in, w.cfg
	if err := mq.VerifyStreams(ctx, in.bus.JetStream(), requiredStreams()...); err != nil {
		return fmt.Errorf("alarm: 检查事件流: %w", err)
	}
	election, err := in.elector(ctx, a, c.Leader, "outbox.alarm")
	if err != nil {
		return err
	}
	relay, err := outbox.NewRelay(in.db.Gorm(), w.publisher, election, conf.Name, c.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(in.bus.Metrics()))
	if err != nil {
		return err
	}
	handlers := in.clients.Grants.Handlers()
	handlers = append(handlers, iamclient.NewPermissionHandler(w.auth, nil, iamclient.DefaultMaxVersionJump))
	broadcast, err := iamclient.NewBroadcast(in.bus, a.Logger(), handlers, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return err
	}
	w.starts = append(w.starts, broadcast.Ready())
	a.OnStop("alarm-platform-scan-audit", w.store.CloseScanAudit)
	a.Add(relay, broadcast)
	if err := w.tasks(ctx); err != nil {
		return err
	}
	if err := w.events(); err != nil {
		return err
	}
	if len(c.Repairs) > 0 {
		a.Add(app.ComponentFunc("alarm-repair", w.approvals))
	}
	a.Add(app.ComponentFunc("alarm-work", w.work), app.ComponentFunc("alarm-observe", w.observe),
		app.ComponentFunc("alarm-maintenance", w.maintenance))
	return nil
}

func (w *wiring) tasks(ctx context.Context) error {
	in, a, e := w.in, w.app, w.exports
	tx := lro.NewTransactor(in.db)
	runner, err := lro.NewRunner(in.bus, e.Store, tx, lro.RunnerOptions{
		Kind: "export", SettleTimeout: 10 * time.Second, Steps: func(*lro.Task) (lro.Step, error) { return e, nil },
		Consumer: mq.ConsumerSpec{
			AckWait: 3 * time.Minute, HandlerTimeout: 90 * time.Second, MaxDeliver: 5,
			Concurrency: 2, MaxAckPending: 32, BatchSize: 1,
		},
	})
	if err != nil {
		return err
	}
	election, err := in.elector(ctx, a, w.cfg.Leader, "task-cleanup.alarm")
	if err != nil {
		return err
	}
	cleanup, err := lro.NewCleaner(e.Store, lro.NewPlatformLister(in.platform), tx, lro.CleanerOptions{
		Elector: election, Logger: a.Logger(), OnDeleteExpired: e.OnDeleteExpired, Audit: e.AuditCleanup,
	})
	if err != nil {
		return err
	}
	a.Add(runner, cleanup)
	return nil
}

func (w *wiring) events() error {
	handlers := service.Consumers{Inbox: w.store, Engine: w.engine, Metrics: w.metrics}
	budget := make(chan struct{}, 4)
	specs := handlers.Specs()
	for idx := range specs {
		spec := specs[idx]
		handle := spec.Handler
		spec.Handler = func(ctx context.Context, d *mq.Delivery) error {
			select {
			case budget <- struct{}{}:
				defer func() { <-budget }()
			case <-ctx.Done():
				return ctx.Err()
			}
			return handle(ctx, d)
		}
		c, err := mq.NewConsumer(w.in.bus, spec)
		if err != nil {
			return fmt.Errorf("alarm: 订阅 %s: %w", spec.Durable, err)
		}
		w.starts = append(w.starts, c.Ready())
		w.app.Add(c)
	}
	return nil
}
