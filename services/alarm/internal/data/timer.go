package data

import (
	"context"
	"crypto/sha256"
	"database/sql"

	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

const timerCols = "id,tenant_id,kind,timer_key,version,fire_at,coalesce(fire_id::text,''),state,next_check_at"

func scanTimer(row scanner) (biz.Timer, error) {
	var t biz.Timer
	var next sql.NullTime
	err := row.Scan(&t.ID, &t.TenantID, &t.Kind, &t.Key, &t.Version, &t.FireAt, &t.FireID, &t.State, &next)
	t.NextCheck = next.Time
	return t, missing(err)
}

// Timer 查找任务引用的定时意图。
func (r *Repository) Timer(ctx context.Context, id string, mode biz.Lock) (biz.Timer, error) {
	q := "SELECT " + timerCols + " FROM alarm_timer WHERE tenant_id=? AND id=?" + lock(mode)
	return scanTimer(r.tx(ctx).Raw(q, tenantID(ctx), id).Row())
}

// FindTimer 通过业务键与原始代次匹配到期提示。
func (r *Repository) FindTimer(ctx context.Context, kind, key string, rev int64, mode biz.Lock) (biz.Timer, error) {
	q := "SELECT " + timerCols +
		" FROM alarm_timer WHERE tenant_id=? AND kind=? AND timer_key=? AND version=?" + lock(mode)
	return scanTimer(r.tx(ctx).Raw(q, tenantID(ctx), kind, key, rev).Row())
}

// SaveTimer 计划时刻和载荷摘要在登记后不可变，取消仅改变进度。
func (r *Repository) SaveTimer(ctx context.Context, t biz.Timer, create bool) error {
	fields := map[string]any{"state": t.State, "fire_id": optional(t.FireID), "next_check_at": stamp(t.NextCheck)}
	if create {
		digest := sha256.Sum256(nil)
		fields["kind"], fields["timer_key"], fields["version"] = t.Kind, t.Key, t.Version
		fields["fire_at"], fields["payload_digest"] = t.FireAt, digest[:]
	}
	if kind, result := timerMetric(t.Kind, t.State); result != "" {
		afterCommit(ctx, func(ctx context.Context) { r.Metrics.Timer(ctx, kind, result) })
	}
	return r.store(ctx, "alarm_timer", t.ID, system, fields, create)
}

// TimerSnapshots 按单一租户批量读取已领取的登记意图，回写时仍逐项加锁复核代次。
func (r *Repository) TimerSnapshots(ctx context.Context, ids []string) (map[string]biz.Timer, error) {
	q := "SELECT " + timerCols + " FROM alarm_timer WHERE tenant_id=? AND id IN ?"
	rows, err := collect(r.tx(ctx).Raw(q, tenantID(ctx), ids), scanTimer)
	if err != nil {
		return nil, err
	}
	out := make(map[string]biz.Timer, len(rows))
	for i := range rows {
		out[rows[i].ID] = rows[i]
	}
	return out, nil
}
