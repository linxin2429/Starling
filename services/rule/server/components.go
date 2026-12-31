package server

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/internal/data"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
)

func requiredStreams(partitions int) []jetstream.StreamConfig {
	opts := mq.StreamOptions{}
	streams := make([]jetstream.StreamConfig, 0, 8+partitions)
	streams = append(streams,
		mq.DomainStream(opts), mq.AuditStream(opts), mq.DLQStream(opts), mq.TimerStream(opts),
		mq.TasksStream(opts), mq.SubStream(opts), mq.NotifyStream(opts), mq.RuleExecStream(opts),
	)
	for p := range partitions {
		streams = append(streams, mq.EventsStream(p, opts))
	}
	return streams
}

func (w *wiring) components(ctx context.Context) ([]<-chan struct{}, error) {
	parts := cmp.Or(w.cfg.NATS.Partitions, mq.DefaultPartitions)
	if err := mq.VerifyStreams(ctx, w.nats.JetStream(), requiredStreams(parts)...); err != nil {
		return nil, fmt.Errorf("rule: 检查执行、订阅与任务事件流: %w", err)
	}
	if err := w.leaders(ctx); err != nil {
		return nil, err
	}
	starts, err := w.broadcasts()
	if err != nil {
		return nil, err
	}
	ready := make(chan struct{})
	w.app.Add(app.ComponentFunc("rule-directory", func(ctx context.Context) error { return w.refresh(ctx, ready) }))
	return append(starts, ready), nil
}

func (w *wiring) broadcasts() ([]<-chan struct{}, error) {
	a := w.app
	handlers := append(
		w.leases.Handlers(),
		iamclient.NewPermissionHandler(w.auth, nil, iamclient.DefaultMaxVersionJump),
		w.quotas,
	)
	iam, err := iamclient.NewBroadcast(w.nats, a.Logger(), handlers, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	products, err := productclient.NewBroadcast(
		w.nats,
		a.Logger(),
		w.products,
		productclient.WithRegisterer(a.Metrics()),
	)
	if err != nil {
		return nil, err
	}
	device, err := broadcast.New(w.nats, a.Logger(), broadcast.Config{
		Name: "rule-scope-broadcast", Subsystem: "rule_scope", Description: "规则设备范围失效广播",
	}, deviceclient.ScopeHandlers(w.catalog.Wake, w.catalog.Reset), broadcast.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	a.Add(iam, w.products, products, device)
	return []<-chan struct{}{iam.Ready(), products.Ready(), device.Ready()}, nil
}

func (w *wiring) leaders(ctx context.Context) error {
	a := w.app
	metric := leader.NewMetrics(a.Metrics())
	election := func(key string) (*leader.Elector, error) {
		return leader.New(ctx, w.nats.JetStream(), w.cfg.Leader, key, w.identity, leader.WithLogger(a.Logger()),
			leader.WithClock(a.Clock()), leader.WithMetrics(metric))
	}
	e, err := election("outbox.rule")
	if err != nil {
		return err
	}
	relay, err := outbox.NewRelay(w.db.Gorm(), w.publisher, e, conf.Name, w.cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(w.nats.Metrics()),
		outbox.WithRuleArchivePositions(w.cfg.ArchiveOutbox, wd.ArchiveGuard, wd.ArchiveEpoch(w.nats)))
	if err != nil {
		return err
	}
	tx := lro.NewTransactor(w.db)
	runner, err := lro.NewRunner(w.nats, w.tasks, tx, lro.RunnerOptions{
		Kind:  "publish",
		Steps: func(*lro.Task) (lro.Step, error) { return data.PublishStep{Catalog: w.catalog}, nil },
		Consumer: mq.ConsumerSpec{
			BatchSize:      8,
			Concurrency:    2,
			AckWait:        30 * time.Second,
			HandlerTimeout: 10 * time.Second,
			MaxDeliver:     5,
			MaxAckPending:  512,
		},
	})
	if err != nil {
		return err
	}
	e, err = election("task-cleanup.rule")
	if err != nil {
		return err
	}
	cleaner, err := lro.NewCleaner(w.tasks, lro.NewPlatformLister(w.platform), tx, lro.CleanerOptions{
		Elector: e, Audit: w.cleanupAudit, Logger: a.Logger(),
	})
	if err != nil {
		return err
	}
	a.Add(relay, runner, cleaner)
	return nil
}

func (w *wiring) cleanupAudit(ctx context.Context, deleted, failed int) error {
	return w.store.InTx(ctx, audit.PlatformTenantID, func(ctx context.Context) error {
		actor := audit.SystemActor(conf.Name)
		counts, err := structpb.NewStruct(map[string]any{"deleted": deleted, "failed": failed})
		if err != nil {
			return err
		}
		return w.store.Records.Record(ctx, w.db.Conn(ctx), audit.Entry{
			TenantID: audit.PlatformTenantID, Entity: "rule_task", Action: "cleaned",
			ResourceType: "rule.iot/RulePublishTask", ResourceName: "rulePublishTasks",
			Actor: &actor, Method: "CleanupRuleTasks", New: counts,
		})
	})
}
