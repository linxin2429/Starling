package server

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

// 各入口在完成装配后复用独立的计数器。停机时先停止领取，再结算剩余轮次，最后关应用池。
func (w *wiring) newDataScan(scope string, period time.Duration) (*audit.Round, error) {
	scan, err := audit.NewRound(audit.RoundOptions{
		App: w.control.DB, Recorder: w.control.Audit, Instance: w.identity, Scope: scope, Period: period,
	})
	if err != nil {
		return nil, err
	}
	w.app.OnStop(scope+"-audit", scan.Close)
	return scan, nil
}

// 仅在所有分支都明确要求等待上行或新一代时算作暂缓。并行清理或对账失败仍要结算为失败。
func pendingOnly(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, part := range joined.Unwrap() {
			if !pendingOnly(part) {
				return false
			}
		}
		return true
	}
	return errors.Is(err, biz.ErrIngestPending)
}

// recordTenant 计数单位为本次候选处理。租约拒绝与等待水位分开记录，不保存租户标识。
func recordTenant(stats *audit.RoundStats, err error) error {
	switch {
	case err == nil:
		stats.Processed++
	case errors.Is(err, pg.ErrScanLeaseLost):
		stats.Lost++
		stats.Failed++
	case pendingOnly(err):
		stats.Skipped++
		return nil
	default:
		stats.Failed++
	}
	return err
}

type tenantWork func(context.Context, uuid.UUID) error
