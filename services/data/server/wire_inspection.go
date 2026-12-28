package server

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

func (w *wiring) countPublished(ctx context.Context, win inspection.Published) (int64, error) {
	ctx = query.WithWorkload(ctx, query.ArchiveCheck)
	reader := w.queries()
	var n int64
	run := func(ctx context.Context, _ int, pending query.Pending) error {
		var err error
		n, err = reader.PublishedCount(ctx, win, pending)
		return err
	}
	errs := w.analytics.Query.Executor.Run(ctx, win.TenantID, 1, run)
	return n, errs[0]
}

func (w *wiring) addInspection() error {
	if w.control == nil || w.analytics == nil || w.analytics.Query == nil || w.analytics.Query.Executor == nil {
		return biz.ErrUnavailable
	}
	var err error
	if w.prefixScan, err = w.newDataScan("status_prefix", 0); err != nil {
		return err
	}
	if w.cleanupScan, err = w.newDataScan("analytics_cleanup", 0); err != nil {
		return err
	}
	svc := inspection.Service{Ledger: w.control, Count: w.countPublished}
	w.app.Add(
		w.inspectionLoop("inspection-register", time.Hour, func(ctx context.Context) error {
			return w.control.RegisterInspection(ctx, inspection.Due(w.app.Clock().Now()))
		}),
		w.inspectionLoop("inspection-audit", time.Second, func(ctx context.Context) error {
			return inspectPages(ctx, svc, w.am)
		}),
		w.inspectionLoop("inspection-overview", time.Minute, w.reportOverview),
		w.inspectionLoop("inspection-prefix", time.Second, w.prefixMaintenance()),
		w.inspectionLoop("inspection-cleanup", 5*time.Minute, w.cleanupInspection),
	)
	return nil
}

// 业务监控和巡检分开推进。时序不可用时只保留原巡检页，不影响其他租户的汇总存量统计。
func (w *wiring) inspectionLoop(name string, period time.Duration, fn func(context.Context) error) app.Component {
	return app.ComponentFunc(name, func(ctx context.Context) error {
		ticker := w.app.Clock().NewTicker(period)
		defer ticker.Stop()
		for ctx.Err() == nil {
			work, span := otel.Tracer("data.inspection").Start(ctx, "data."+name)
			err := fn(work)
			if err != nil && !errors.Is(err, context.Canceled) {
				span.RecordError(err)
				w.app.Logger().WarnContext(work, "数据后台巡检未完成", slog.String("component", name), slog.Any("error", err))
			}
			span.End()
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C():
			}
		}
		return nil
	})
}

func inspectPages(ctx context.Context, svc inspection.Service, m *analyticsMetrics) error {
	for range 16 {
		page, cancel := context.WithTimeout(ctx, 75*time.Second)
		findings, worked, err := svc.Step(page)
		cancel()
		if err != nil || !worked {
			return err
		}
		for kind, count := range findings {
			m.Orphan(ctx, kind, count)
		}
	}
	return nil
}

func (w *wiring) reportOverview(ctx context.Context) error {
	latest, err := w.control.LastInspection(ctx)
	if err != nil {
		return err
	}
	w.am.LastInspection(latest)
	scan, err := w.control.ScanOverview(ctx)
	if err != nil {
		return err
	}
	w.am.RollupScanned("hour", scan.Hour, scan.CompletedAt)
	w.am.RollupScanned("day", scan.Day, scan.CompletedAt)
	w.am.StatusPrefixAtRisk(scan.AtRisk)
	return nil
}
