package server

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
	"github.com/linxin2429/Starling/services/data/internal/data/migrations"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/stage"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (w *wiring) exports() *pg.Exports {
	if w.control == nil || w.analytics == nil {
		return nil
	}
	files := stage.Exports{}
	if w.bucket != nil {
		files.Bucket = w.bucket
	}
	cfg := w.cfg.Export
	ex := &pg.Exports{
		Control: w.control, MaxActive: cfg.MaxActiveTasks, MaxDaily: cfg.MaxDailyTasks,
		Observe: w.am.Export,
	}
	ex.Service = &export.Service{
		Clock: w.app.Clock(), Repo: ex, Access: w.access, Files: files,
		Source:  export.Reader{Query: w.analytics.Query, Analytics: w.analytics, Rollups: w.rollups},
		Enabled: w.rollout.Internal, DownloadTTL: cfg.DownloadTTL, Observe: w.am.StageBytes,
	}
	return ex
}

// 同一张任务表只能装配一个清理器、Store 和指标集合。按 kind 分派两种互不相干的终态配额。
func (w *wiring) taskStore(dlqTerminal lro.OnTerminal, ex *pg.Exports) (*lro.Store, error) {
	opts := lro.StoreOptions{
		Service: "data", Clock: w.app.Clock(), IDs: idgen.V7{},
		Metrics: lro.NewMetrics(w.app.Metrics()), Logger: w.app.Logger(), Publisher: w.publisher,
		Collections: map[string]string{dlq.TaskKind: dlq.TaskCollection, export.Kind: export.Collection},
		OnTerminal: func(ctx context.Context, tx *gorm.DB, t *lro.Task, to lro.State) error {
			if t.Kind == dlq.TaskKind {
				return dlqTerminal(ctx, tx, t, to)
			}
			if t.Kind == export.Kind && ex != nil {
				return ex.OnTerminal(ctx, tx, t, to)
			}
			return lro.ErrInvalidTask
		},
	}
	if ex != nil {
		opts.AfterTerminal = ex.AfterTerminal
	}
	return lro.NewStore(migrations.TaskTable, w.writer, opts)
}

func (w *wiring) registerExports(ex *pg.Exports, store *lro.Store, tx lro.Transactor) error {
	ex.Tasks = store
	runner, err := lro.NewRunner(w.mq, store, tx, lro.RunnerOptions{
		Kind: export.Kind, Steps: ex.Next, SettleTimeout: 10 * time.Second,
		Consumer: mq.ConsumerSpec{
			MaxDeliver: 5, AckWait: 180 * time.Second, HandlerTimeout: 90 * time.Second,
			MaxAckPending: 32, BatchSize: 1, Concurrency: w.cfg.Export.Concurrency,
		},
	})
	if err != nil {
		return fmt.Errorf("data: 创建导出任务执行器: %w", err)
	}
	pager, err := pagination.NewPager(w.cfg.Pagination.Key, w.cfg.Pagination.PreviousKey)
	if err != nil {
		return err
	}
	datav1.RegisterDataExportTaskServiceServer(w.grpc.GRPC(), &service.ExportService{
		Tasks: ex.Service,
		Pager: pager,
	})
	w.app.Add(runner)
	return nil
}
