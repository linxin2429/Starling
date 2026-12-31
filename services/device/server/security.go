package server

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/codes"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

func newSecurityWorker(w *wireCtx) (*biz.SecurityUsecase, app.Component, error) {
	e, err := w.elector("security-sample." + data.ServiceName)
	if err != nil {
		return nil, nil, err
	}
	service.RegisterSecurityAudit(w.auditCodec)
	repo := data.NewSecurityRepo(w.data, w.writer, w.platform)
	u := biz.NewSecurityUsecase(biz.SecurityDeps{
		Tx: w.tx, Clock: w.clock, Repo: repo, Candidates: repo, Auditor: w.auditor, Metrics: w.metrics,
		Limits: data.NewDeviceLimits(w.infra.iam), ScopeRetention: w.cfg.Scope.ChangeRetention,
	})
	worker := app.ComponentFunc("security-sample", func(ctx context.Context) error {
		return e.Run(ctx, func(ctx context.Context) error {
			return securityLoop(ctx, w, u.RunOnce)
		})
	})
	return u, worker, nil
}

// 每分钟第 30 秒处理刚封口窗口。选主成功时先重入最近的一轮，依靠窗口唯一键幂等收敛。
func securityLoop(ctx context.Context, w *wireCtx, run func(context.Context) error) error {
	for ctx.Err() == nil {
		now := w.clock.Now().UTC()
		next := now.Add(-biz.SecurityDelay).Truncate(time.Minute).Add(time.Minute + biz.SecurityDelay)
		round, cancel := context.WithTimeout(ctx, 45*time.Second)
		round, span := w.tracing.tracer.Start(round, "device.CollectSecurity")
		if err := run(round); err != nil && ctx.Err() == nil {
			span.SetStatus(codes.Error, "security_collection_failed")
			w.app.Logger().WarnContext(round, "设备安全窗口采样或清理失败", log.Err(err))
		}
		span.End()
		cancel()
		timer := w.clock.NewTimer(max(time.Millisecond, w.clock.Until(next)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C():
		}
	}
	return nil
}
