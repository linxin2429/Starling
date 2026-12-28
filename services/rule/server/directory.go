package server

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/log"
)

// refresh 首次遍历目录成功后再开放入口。单个租户有缺口时，该租户独立拒绝求值。
func (w *wiring) refresh(ctx context.Context, ready chan<- struct{}) error {
	clk := w.app.Clock()
	tick := clk.NewTicker(time.Second)
	defer tick.Stop()
	cleanup := clk.Now().Add(time.Minute)
	for {
		due := !clk.Now().Before(cleanup)
		err := w.scan(ctx, due)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			w.app.Logger().WarnContext(ctx, "规则目录扫描失败", log.Err(err))
		} else {
			if ready != nil {
				close(ready)
				ready = nil
			}
			if due {
				cleanup = clk.Now().Add(time.Hour)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C():
		}
	}
}

func (w *wiring) scan(ctx context.Context, cleanup bool) error {
	var after string
	for {
		page, err := w.catalog.Tenants(ctx, after, 128)
		if err != nil {
			return err
		}
		var jobs errgroup.Group
		jobs.SetLimit(6)
		for _, tenant := range page {
			jobs.Go(func() error {
				w.refreshTenant(ctx, tenant, cleanup)
				return ctx.Err()
			})
		}
		if err := jobs.Wait(); err != nil {
			return err
		}
		if len(page) < 128 {
			return nil
		}
		after = page[len(page)-1]
	}
}

func (w *wiring) refreshTenant(ctx context.Context, tenant string, cleanup bool) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := w.catalog.Refresh(ctx, tenant); err != nil && ctx.Err() == nil {
		w.app.Logger().WarnContext(ctx, "租户规则快照暂不可用", "tenant_id", tenant, log.Err(err))
	}
	if cleanup {
		if err := w.store.Clean(ctx, tenant, w.app.Clock().Now()); err != nil {
			w.app.Logger().WarnContext(ctx, "清理过期规则材料失败", "tenant_id", tenant, log.Err(err))
		}
	}
}
