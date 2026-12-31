package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/valkey"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

type checkpointLoop struct {
	writer                       *latest.Writer
	expected                     [32]byte
	invalid                      bool
	app                          *app.App
	unit                         *writerUnit
	journal                      *pg.Journal
	analytics                    *analyticsMetrics
	inspector                    *ingress.Inspector
	retire                       *pg.Retirer
	evidence                     pg.Evidence
	logs                         *logUnit
	start, lastRepair, lastError time.Time
	cursor                       uuid.UUID
}

func (w *wiring) openIngest(ctx context.Context, store *valkey.Store) (*service.Progress, error) {
	cfg := w.cfg.Writer.Ingest
	if cfg.SourceEpoch == "" {
		return nil, nil
	}
	b, err := proof.ReadBaseline(cfg.BaselinePath)
	if err != nil {
		return nil, fmt.Errorf("data: 读取接入激活清单: %w", err)
	}
	if b.Epoch != cfg.SourceEpoch || b.BlockSize != cfg.BlockSize || len(b.Uplink) != w.cfg.NATS.Partitions {
		return nil, coverage.ErrIdentity
	}
	epoch, err := idgen.Parse(cfg.SourceEpoch)
	if err != nil {
		return nil, err
	}
	signing, err := idgen.Parse(w.cfg.Latest.ProofEpoch)
	if err != nil {
		return nil, err
	}
	store.Writer, err = latest.NewProofWriter(w.cache, signing, w.app.Clock())
	if err != nil {
		return nil, err
	}
	worker, err := w.checkpointWorker(ctx, &b, epoch)
	if err != nil {
		return nil, err
	}
	if err = worker.journal.Activate(ctx, &b, cfg.ScriptPools); err != nil {
		return nil, fmt.Errorf("data: 登记接入证据: %w", err)
	}
	if err := worker.bind(ctx, store.Writer); err != nil {
		return nil, err
	}
	if err := w.openLogs(ctx, worker); err != nil {
		return nil, err
	}
	w.app.Health().Register(health.Func("ingest-identity", worker.journal.Probe))
	w.app.Add(app.ComponentFunc("ingest-checkpoint", worker.run))
	return &service.Progress{
		Clock: w.app.Clock(), Epoch: epoch,
		UplinkBase: baseSequence(b.Uplink), EventsBase: baseSequence(b.Events), RetryBase: b.ScriptRetry.LastSeq,
		Receipts: proof.ReceiptConfig{
			Epoch: cfg.SourceEpoch, Partitions: w.cfg.NATS.Partitions,
			ScriptPools: cfg.ScriptPools,
		},
		Journal: worker.journal, Evidence: w.evidence, Metrics: w.write.metrics, Pause: func() { worker.pause(true) },
	}, nil
}

func (w *wiring) checkpointWorker(ctx context.Context, b *proof.Baseline, epoch uuid.UUID) (*checkpointLoop, error) {
	cfg := w.cfg.Writer.Ingest
	maintainer, err := mq.Connect(ctx, cfg.PlanMaintainerNATS, mq.WithClock(w.app.Clock()),
		mq.WithLogger(w.app.Logger()))
	if err != nil {
		return nil, fmt.Errorf("data: 建立专用计划维护连接: %w", err)
	}
	w.app.OnStop("ingest-plan-maintainer", maintainer.Close)
	w.app.Health().Register(health.Func("plan-maintainer", maintainer.Checker().Check))
	replicas := cfg.Replicas
	if replicas == 0 {
		replicas = 1
		if w.cfg.IsProd() {
			replicas = 3
		}
	}
	inspector := &ingress.Inspector{
		Conn: w.mq, Maintainer: maintainer, Clock: w.app.Clock(), Baseline: b,
		Pools: cfg.ScriptPools, Replicas: replicas, State: telemetry.NewState(w.mq, epoch),
	}
	if err = inspector.VerifyMaintenance(ctx); err != nil {
		return nil, fmt.Errorf("data: 校验计划存储: %w", err)
	}
	j := &pg.Journal{
		DB: w.db, Clock: w.app.Clock(), Epoch: epoch, Partitions: w.cfg.NATS.Partitions,
		Owner: idgen.New(),
	}
	if w.am == nil {
		w.am = newAnalyticsMetrics(w.app.Metrics())
	}
	w.evidence.StatusUpdated = w.am.StatusInvalid
	loop := &checkpointLoop{
		analytics: w.am,
		app:       w.app, unit: w.write, journal: j, inspector: inspector,
		evidence: w.evidence, start: w.app.Clock().Now(),
	}
	loop.retire = &pg.Retirer{Journal: j, Store: proof.NewStore(maintainer), Audit: loop.audit}
	if cfg.GuardRecoveryPath != "" {
		recovered, err := proof.ReadGuardRecovery(cfg.GuardRecoveryPath, *b)
		if err != nil {
			return nil, fmt.Errorf("data: 读取控制流恢复凭证: %w", err)
		}
		loop.retire.Recovery = &recovered
	}
	return loop, nil
}

func (l *checkpointLoop) audit(ctx context.Context, event pg.Retirement) {
	l.app.Logger().InfoContext(ctx, "规范化计划维护审计",
		slog.String("actor", "ingest-plan-maintainer"), slog.String("action", event.Action),
		slog.String("epoch", event.Guard.Epoch), slog.Int("partition", event.Guard.Partition),
		slog.Int64("guard_seq", event.Guard.GuardSeq), slog.Int64("lease", event.Lease),
		slog.Int64("first", event.First), slog.Int64("last", event.Last),
		slog.String("filter", event.Filter), slog.Uint64("count", event.Count))
}

func (l *checkpointLoop) pause(paused bool) {
	l.unit.device.Set("ingest_pg", paused)
	l.unit.receipt.Set("ingest_pg", paused)
}

func (l *checkpointLoop) run(ctx context.Context) error {
	timer := l.app.Clock().NewTicker(time.Second)
	defer timer.Stop()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := l.journal.Release(cleanup); err != nil {
			l.app.Logger().WarnContext(cleanup, "释放检查点租约失败", slog.Any("error", err))
		}
	}()
	for {
		if err := l.step(ctx); err != nil && ctx.Err() == nil && l.app.Clock().Since(l.lastError) >= 10*time.Second {
			l.app.Logger().WarnContext(ctx, "接入检查点或计划维护尚未完成", slog.Any("error", err))
			l.lastError = l.app.Clock().Now()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-l.unit.interrupted:
		case <-timer.C():
		}
	}
}

func (l *checkpointLoop) step(ctx context.Context) error {
	task, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := l.probe(task); err != nil {
		l.pause(true)
		l.unit.metrics.Checkpoint(false, l.app.Clock().Since(l.start))
		return err
	}
	l.pause(false)
	if l.unit.td.IsOpen() {
		l.unit.metrics.Checkpoint(false, l.app.Clock().Since(l.start))
		if l.logs != nil {
			l.logs.signal.Take() // 中断之前的写入不能证明已经恢复。
		}
		return l.journal.Outage(task)
	}
	if err := l.confirmWrites(task); err != nil {
		return err
	}
	r, err := l.journal.Round(task, l.inspector)
	if err != nil {
		l.unit.metrics.Checkpoint(false, l.app.Clock().Since(l.start))
		if errors.Is(err, coverage.ErrIdentity) || errors.Is(err, biz.ErrCoverageIncomplete) {
			return l.freeze(task, err)
		}
		if r.Lease != 0 {
			return errors.Join(err, l.journal.Block(task, false))
		}
		return err
	}
	l.metrics(&r)
	if r.Lease == 0 {
		return nil
	}
	if err := l.journal.Resume(task, r.Lease); err != nil {
		return err
	}
	return errors.Join(l.retire.RunOnce(task, r.Lease), l.recover(task, r.Lease), l.inspect(task, r.Lease),
		l.registerLogs(task, r.Lease))
}

// confirmWrites 登记遥测读者的真实写入。EVENTS 的写入随序号确认登记，读者没有这一步。
func (l *checkpointLoop) confirmWrites(ctx context.Context) error {
	if l.logs == nil || !l.logs.signal.Take() {
		return nil
	}
	if err := l.journal.MarkWritten(ctx); err != nil {
		l.logs.signal.Set()
		return fmt.Errorf("登记恢复后的写入: %w", err)
	}
	return nil
}

func (l *checkpointLoop) registerLogs(ctx context.Context, lease int64) error {
	if l.logs == nil {
		return nil
	}
	return l.logs.register(ctx, lease)
}

func (l *checkpointLoop) metrics(r *coverage.Round) {
	m := l.unit.metrics
	from := r.Latest
	if from.IsZero() {
		from = r.First
	}
	l.start = from
	m.Checkpoint(!r.Blocked && !r.Latest.IsZero(), max(0, l.app.Clock().Since(from)))
	m.Missing("uplink", r.UplinkMissing)
	m.Missing("script_retry", r.RetryMissing)
	m.Missing("events", r.EventsMissing)
}

func (l *checkpointLoop) recover(ctx context.Context, lease int64) error {
	if l.cursor == uuid.Nil && l.app.Clock().Since(l.lastRepair) < 5*time.Second {
		return nil
	}
	l.lastRepair = l.app.Clock().Now()
	tenants, err := l.journal.RepairTenants(ctx, lease, l.cursor)
	if err != nil {
		return err
	}
	var failed []error
	l.cursor = uuid.Nil
	for _, tenant := range tenants {
		if err := l.evidence.Recover(ctx, tenant); err != nil {
			failed = append(failed, err)
			if ctx.Err() != nil {
				break
			}
		}
		l.cursor = tenant
	}
	return errors.Join(failed...)
}

func (l *checkpointLoop) inspect(ctx context.Context, lease int64) error {
	n, err := l.journal.Inspect(ctx, lease)
	if err != nil {
		return err
	}
	if n > 0 {
		l.analytics.Orphan(ctx, "ingest", n)
		l.app.Logger().WarnContext(ctx, "接入平台巡检发现未匹配引用", slog.Int64("findings", n))
	}
	return nil
}
