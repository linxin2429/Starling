package data

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

type scanLog map[string]*audit.Round

// EnableScanAudit 在装配时为本副本每个实际的平台查询入口配置独立的审计轮次。
func (r *Repository) EnableScanAudit(instance string) error {
	if r.scans != nil || r.Platform == nil {
		return biz.ErrInvalid
	}
	rounds := scanLog{}
	for _, scope := range []string{"due", "tenants", "pending", "partitions"} {
		round, err := audit.NewRound(audit.RoundOptions{
			App: r.App, Recorder: r.Audit, Clock: r.Clock, Instance: instance,
			Scope: scope, Period: 15 * time.Second,
		})
		if err != nil {
			return err
		}
		rounds[scope] = round
	}
	r.scans = rounds
	return nil
}

// FlushScanAudit 每个观察周期写入各入口累计结果，空查询也计一页。
func (r *Repository) FlushScanAudit(ctx context.Context) error {
	var result error
	for _, round := range r.scans {
		result = errors.Join(result, round.Flush(ctx))
	}
	return result
}

// CloseScanAudit 在所有后台任务退出后、关闭连接池前结算余量。
func (r *Repository) CloseScanAudit(ctx context.Context) error {
	var result error
	for _, round := range r.scans {
		result = errors.Join(result, round.Close(ctx))
	}
	return result
}

func (r *Repository) scan(ctx context.Context, scope string, rows any, query string, args ...any) error {
	round := r.scans[scope]
	if round == nil {
		return biz.ErrUnavailable
	}
	if _, ok := r.App.Tx(ctx); ok {
		return db.ErrInvalidTenant
	}
	return round.Run(ctx, func(ctx context.Context) (int64, error) {
		var matched int64
		err := r.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			q := r.Platform.Conn(ctx).Raw(query, args...).Scan(rows)
			matched = q.RowsAffected
			return q.Error
		}, db.ReadOnly())
		return matched, db.MapError(err)
	})
}
