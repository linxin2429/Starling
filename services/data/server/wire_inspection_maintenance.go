package server

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/stage"
)

type tenantPage func(context.Context, uuid.UUID, int) ([]uuid.UUID, error)

// 单租户失败不阻断其他租户，分页顺序固定，避免把所有租户同时留在内存。
func maintenanceRound(ctx context.Context, scan tenantPage, fn tenantWork,
	page func(int64, error),
) (audit.RoundStats, error) {
	var stats audit.RoundStats
	var first error
	var cursor uuid.UUID
	for {
		ids, err := scan(ctx, cursor, 100)
		page(int64(len(ids)), err)
		if err != nil {
			return stats, errors.Join(first, err)
		}
		for _, id := range ids {
			if err = ctx.Err(); err != nil {
				return stats, errors.Join(first, err)
			}
			if err = recordTenant(&stats, fn(ctx, id)); err != nil && first == nil {
				first = err
			}
			cursor = id
		}
		if len(ids) < 100 {
			return stats, first
		}
	}
}

func (w *wiring) prefixMaintenance() func(context.Context) error {
	svc := inspection.Maintenance{
		Store: w.control, Devices: client.Devices{RPC: w.device}, Samples: w.analytics.Store,
		Executor: w.analytics.Query.Executor, Invalid: w.am.StatusInvalid,
	}
	var next time.Time
	var queue []uuid.UUID
	return func(ctx context.Context) error {
		now := w.app.Clock().Now().UTC()
		step := func(ctx context.Context, id uuid.UUID) error {
			more, err := svc.Step(ctx, id, w.app.Clock().Now().UTC())
			if err != nil {
				return err
			}
			if more {
				queue = append(queue, id)
			}
			return nil
		}
		if !next.After(now) {
			next = now.Add(time.Minute)
			epoch, _, err := w.evidence.Activation(ctx)
			if err != nil || epoch == uuid.Nil {
				return err
			}
			queue = nil
			return w.prefixScan.RunStats(ctx, func(ctx context.Context, page func(int64, error)) (
				audit.RoundStats, error,
			) {
				return maintenanceRound(ctx, w.control.InspectionTenants, step, page)
			})
		}
		if len(queue) == 0 {
			return nil
		}
		id := queue[0]
		queue = queue[1:]
		return step(ctx, id)
	}
}

func (w *wiring) cleanupInspection(ctx context.Context) error {
	prune := func(ctx context.Context, id uuid.UUID) error {
		var objects error
		if w.bucket != nil {
			objects = errors.Join(
				w.control.CleanupObjects(ctx, id, stage.Rollups{Bucket: w.bucket}),
				w.control.CleanupAggregates(ctx, id, stage.Aggregates{Bucket: w.bucket}.Delete),
			)
		}
		return errors.Join(objects, w.control.PruneAnalytics(ctx, id))
	}
	return w.cleanupScan.RunStats(ctx, func(ctx context.Context, page func(int64, error)) (audit.RoundStats, error) {
		err := w.control.PruneInspections(ctx)
		stats, scanErr := maintenanceRound(ctx, w.control.InspectionTenants, prune, page)
		return stats, errors.Join(err, scanErr)
	})
}
