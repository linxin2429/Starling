package biz

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/log"
)

func (d *Dispatcher) stats(ctx context.Context, shard int) {
	tick := d.opts.Clock.NewTicker(time.Minute)
	defer tick.Stop()
	for ctx.Err() == nil {
		n, err := d.opts.Due.CountPending(ctx, shard)
		if err == nil {
			d.opts.Metrics.Pending(shard, n)
		} else if ctx.Err() == nil {
			d.opts.Logger.WarnContext(ctx, "统计待投递定时器失败", slog.Int("shard", shard), log.Err(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C():
		}
	}
}

func (d *Dispatcher) cleanup(ctx context.Context, shard int) int64 {
	tick := d.opts.Clock.NewTicker(10 * time.Second)
	defer tick.Stop()
	var total int64
	for {
		select {
		case <-ctx.Done():
			return total
		case <-tick.C():
			n, err := d.purge(ctx, shard, d.opts.Clock.Now().Add(-Retention))
			total += n
			if err != nil && ctx.Err() == nil {
				d.opts.Logger.WarnContext(ctx, "清理已结束定时器失败", slog.Int("shard", shard), log.Err(err))
			}
		}
	}
}

func (d *Dispatcher) purge(ctx context.Context, shard int, before time.Time) (int64, error) {
	const pageSize = 1000
	var purged int64
	for page := range 10 {
		rows, err := d.opts.Due.ListEnded(ctx, shard, before, pageSize)
		if err != nil {
			return purged, err
		}
		if len(rows) == 0 {
			d.opts.Metrics.PurgeLag(shard, 0)
			return purged, nil
		}
		d.opts.Metrics.PurgeLag(shard, before.Sub(rows[0].EndedAt))
		n, err := d.deleteTenants(ctx, before, rows)
		purged += n
		if err != nil {
			return purged, err
		}
		if int(n) == len(rows) && len(rows) < pageSize {
			d.opts.Metrics.PurgeLag(shard, 0)
			return purged, nil
		}
		if n == 0 || page == 9 || len(rows) < pageSize {
			break
		}
	}
	// 仍有锁定的行，或本次已经达到上限。只读最早一行计算剩余清理滞后。
	left, err := d.opts.Due.ListEnded(ctx, shard, before, 1)
	if err != nil {
		return purged, err
	}
	var lag time.Duration
	if len(left) > 0 {
		lag = before.Sub(left[0].EndedAt)
	}
	d.opts.Metrics.PurgeLag(shard, lag)
	return purged, nil
}

func (d *Dispatcher) deleteTenants(ctx context.Context, before time.Time, rows []EndedRef) (int64, error) {
	groups := make(map[uuid.UUID][]uuid.UUID)
	for _, row := range rows {
		groups[row.TenantID] = append(groups[row.TenantID], row.ID)
	}
	var total int64
	for tenant, ids := range groups {
		var n int64
		err := d.opts.Tx.InTx(ctx, tenant, func(ctx context.Context) error {
			var err error
			n, err = d.opts.Repo.DeleteEnded(ctx, tenant, ids, before)
			return err
		})
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}
