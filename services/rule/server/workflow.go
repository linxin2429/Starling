package server

import (
	"cmp"
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
	ws "github.com/linxin2429/Starling/services/rule/internal/service/workflow"
)

func wireWorkflow(ctx context.Context, w *wiring) error {
	clk := w.app.Clock()
	cfg := w.cfg.Workflow
	recorder, err := audit.NewRecorder("rule", w.outbox, audit.WithClock(clk))
	if err != nil {
		return err
	}
	store := wd.NewStore(wd.Options{
		DB: w.db, Env: w.env, Cache: w.cache, Clock: clk, Metrics: w.metrics,
		WorkTenants: &w.tenantSources.Workflow, ArchiveTenants: &w.tenantSources.Archive,
		WorkGuard: w.catalog.WorkGuard,
		Writer:    w.outbox, Audit: recorder, Tasks: w.tasks, Targets: w.cfg.RuleCommandTargets,
		ReplayPolicy: cfg.ArchiveReplayPolicy, ArchiveBatch: cfg.ArchiveBatch,
		ArchiveRPCPerSecond: cfg.ArchiveRPCPerSecond, ArchiveReservedBytes: cfg.ArchiveReservedBytes,
	})
	remote := &wd.Remote{
		Clock: clk, Device: w.devices, Alarm: w.alarm, Command: w.command, Notify: w.notify, Data: w.dataAPI,
		Script: w.script, Bus: w.nats, Publisher: w.publisher,
	}
	partitions := cmp.Or(w.cfg.NATS.Partitions, mq.DefaultPartitions)
	sources := &wd.Sources{Store: store, Bus: w.nats, Partitions: partitions}
	if err := w.openTelemetry(ctx, sources); err != nil {
		return err
	}
	w.workflow = wf.New(wf.Dependencies{
		Coverage: sources,
		Internal: w.internal, External: w.external,
		Clock: clk, Store: store, Catalog: w.catalog, Metrics: w.metrics, Latest: wd.Projection{Reader: w.latest},
		Remote: remote, Scheduler: wd.Scheduler{Client: w.scheduler}, Changes: remote, Archive: remote,
		Aggregates: remote,
	})
	w.recomputeTerminal = store.RecomputeTerminal
	runner, err := lro.NewRunner(w.nats, w.tasks, lro.NewTransactor(w.db), lro.RunnerOptions{
		Kind: "recompute",
		Steps: func(*lro.Task) (lro.Step, error) {
			return wd.RecomputeStep{Store: store, Engine: w.workflow}, nil
		},
		Consumer: mq.ConsumerSpec{
			BatchSize: 8, Concurrency: 2, AckWait: 30 * time.Second, HandlerTimeout: 10 * time.Second,
			MaxDeliver: 5, MaxAckPending: 512,
		},
	})
	if err != nil {
		return err
	}
	w.app.Add(runner)
	intake := &ws.Intake{
		Clock: clk, Journal: sources, Capacity: store.CheckArchiveIntake, Logger: w.app.Logger(), Metrics: w.metrics,
	}
	ingress := &ws.Ingress{Engine: w.workflow, Partitions: partitions, Metrics: w.metrics, Intake: intake}
	specs := ingress.Specs()
	for i := range specs {
		spec := specs[i]
		consumer, createErr := mq.NewConsumer(w.nats, spec)
		if createErr != nil {
			return createErr
		}
		intake.Bind(spec, consumer)
		w.app.Add(consumer)
	}
	w.app.Add(intake)
	if err := w.wireTelemetry(sources, ingress); err != nil {
		return err
	}
	w.app.Add(&ws.Workers{Engine: w.workflow, Queue: store, Clock: clk, Logger: w.app.Logger(), Config: cfg})
	return nil
}
