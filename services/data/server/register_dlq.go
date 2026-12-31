package server

import (
	"context"
	"fmt"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	dlqdata "github.com/linxin2429/Starling/services/data/internal/data/dlq"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// replayOptions 组装死信重放的校验规则，写入侧的解码规则在这里复用。
func (w *wiring) replayOptions() (dlqdata.ReplayOptions, error) {
	validator, err := protovalidate.New()
	if err != nil {
		return dlqdata.ReplayOptions{}, fmt.Errorf("data: 创建死信校验器: %w", err)
	}
	decoder := service.Decoder{Partitions: w.cfg.NATS.Partitions, Validator: validator}
	return dlqdata.ReplayOptions{
		Partitions:     w.cfg.NATS.Partitions,
		ScriptPools:    w.cfg.Writer.Ingest.ScriptPools,
		Activation:     pg.Evidence{DB: w.db}.Activation,
		Fence:          dlqdata.ReplayGuard{Conn: w.mq, Evidence: pg.Evidence{DB: w.db, Clock: w.app.Clock()}},
		ValidateDevice: decoder.ValidateDLQEvent,
		ValidateRecord: decoder.ValidateDLQRecord,
		BuildRetry:     w.buildRetry,
		AllowLegacy:    !w.cfg.IsProd() && w.cfg.Writer.Ingest.SourceEpoch == "" && w.cfg.Latest.ProofEpoch == "",
	}, nil
}

// buildRetry 按死信所属的来源代构造写回原读者的消息。
func (w *wiring) buildRetry(ctx context.Context, epoch uuid.UUID, at telemetry.Record, replay int,
	items []*eventv1.TelemetryRetryItem,
) (*nats.Msg, error) {
	records, err := telemetry.NewLog(w.mq, conf.Name, "", epoch, w.cfg.NATS.Partitions)
	if err != nil {
		return nil, err
	}
	return records.BuildRetry(ctx, at.Reader, at.Partition, at.Frame, replay, items)
}

// registerDLQ 仅在 api 单元调用。步骤和审计均通过 writer 单元的 outbox relay 发布。
func registerDLQ(ctx context.Context, w *wiring) error {
	counters, err := dlqdata.NewMetrics(w.app.Metrics())
	if err != nil {
		return err
	}
	quota := &dlqdata.Quota{Max: w.cfg.DLQ.MaxActiveTasks, Clock: w.app.Clock(), IDs: idgen.V7{}}
	ex := w.exports()
	store, err := w.taskStore(quota.OnTerminal, ex)
	if err != nil {
		return fmt.Errorf("data: 创建共享任务存储: %w", err)
	}
	tx := lro.NewTransactor(w.db)
	repo := dlqdata.NewRepository(tx, store, quota, w.audit, service.DLQTaskResource)
	rules, err := w.replayOptions()
	if err != nil {
		return err
	}
	stream := dlqdata.NewStream(w.mq, w.publisher, rules)
	uc := dlq.New(audit.PlatformTenantID, stream, repo, counters, repo, w.cfg.DLQ.ReplayStepSize)
	svc, err := service.NewDLQService(uc, w.cfg.Pagination.Key, w.cfg.Pagination.PreviousKey)
	if err != nil {
		return fmt.Errorf("data: 创建死信服务: %w", err)
	}
	steps := dlqdata.NewSteps(repo, uc, otel.Tracer("data.dlq"))
	runner, err := lro.NewRunner(w.mq, store, tx, lro.RunnerOptions{
		Kind: dlq.TaskKind, Steps: steps.Next, Finalizer: steps.Finalizer(),
		Consumer: mq.ConsumerSpec{
			MaxDeliver: 5, AckWait: 60 * time.Second, HandlerTimeout: 30 * time.Second,
			MaxAckPending: 16, BatchSize: 1, Concurrency: 1,
		},
	})
	if err != nil {
		return fmt.Errorf("data: 创建重放任务执行者: %w", err)
	}
	elector, err := w.elector(ctx, "task-cleanup.data")
	if err != nil {
		return err
	}
	cleanup := repo.AuditCleanup
	if ex != nil {
		if err := w.registerExports(ex, store, tx); err != nil {
			return err
		}
		cleanup = ex.AuditCleanup
	}
	cleaner, err := lro.NewCleaner(store, lro.NewPlatformLister(w.platform), tx, lro.CleanerOptions{
		Elector: elector, Audit: cleanup, OnDeleteExpired: pg.DeleteExportSpecs, Logger: w.app.Logger(),
	})
	if err != nil {
		return fmt.Errorf("data: 创建共享任务清理者: %w", err)
	}
	datav1.RegisterDlqMessageServiceServer(w.grpc.GRPC(), svc)
	datav1.RegisterDlqReplayTaskServiceServer(w.grpc.GRPC(), svc)
	w.app.Add(runner, cleaner)
	return nil
}
