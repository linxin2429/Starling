package data

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

const (
	windowRetention = 7 * 24 * time.Hour
	sampleRetention = 30 * 24 * time.Hour
)

// Candidates 用平台只读连接枚举需要本轮处理的租户键，归属、时间和计数均在单租户事务内重新核验。
func (r *SecurityRepo) Candidates(ctx context.Context, s biz.SecurityScan, after uuid.UUID, limit int) (
	[]biz.SecurityCandidate, error,
) {
	var rows []biz.SecurityCandidate
	err := r.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return r.platform.Conn(ctx).Raw(`SELECT tenant_id,
			bool_or(kind='mqtt') AS mqtt,bool_or(kind='quota') AS quota,
			bool_or(kind='samples') AS purge_samples,bool_or(kind='scope') AS purge_scope
		FROM (
			SELECT DISTINCT tenant_id,'mqtt' AS kind FROM device_security_window
				WHERE tenant_id>? AND window_end=?
 UNION ALL SELECT DISTINCT tenant_id,'mqtt' FROM device_security_source WHERE tenant_id>? AND last_end<=?
			UNION ALL SELECT tenant_id,'quota' FROM device_tenant_usage WHERE tenant_id>? AND ?
			UNION ALL SELECT DISTINCT tenant_id,'scope' FROM device_scope_change WHERE tenant_id>? AND changed_at<?
			UNION ALL SELECT DISTINCT tenant_id,'samples' FROM device_security_window WHERE tenant_id>? AND window_end<?
			UNION ALL SELECT DISTINCT tenant_id,'samples' FROM security_sample WHERE tenant_id>? AND window_end<?
		) candidates GROUP BY tenant_id ORDER BY tenant_id LIMIT ?`,
			after, s.End, after, s.End, after, s.Quota, after, s.ScopeBefore,
			after, s.End.Add(-windowRetention),
			after, s.End.Add(-sampleRetention), limit).Scan(&rows).Error
	}, db.ReadOnly())
	return rows, wrap("枚举设备采样与范围清理候选", err)
}

// PurgeSamples 分批清理原始窗口和最终事实，保留时间分别为至少 7 天和 30 天。
func (r *SecurityRepo) PurgeSamples(ctx context.Context, tenant uuid.UUID, end time.Time) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	if now := r.d.now(); end.After(now) {
		end = now
	}
	w := tx.Exec(`DELETE FROM device_security_window WHERE tenant_id=? AND id IN (
		SELECT id FROM device_security_window WHERE tenant_id=? AND window_end<? ORDER BY window_end LIMIT 1000
	)`, tenant, tenant, end.Add(-windowRetention))
	if w.Error != nil {
		return 0, wrap("清理安全窗口", w.Error)
	}
	s := tx.Exec(`DELETE FROM security_sample WHERE tenant_id=? AND id IN (
		SELECT id FROM security_sample WHERE tenant_id=? AND window_end<? ORDER BY window_end LIMIT 1000
	)`, tenant, tenant, end.Add(-sampleRetention))
	return w.RowsAffected + s.RowsAffected, wrap("清理安全样本", s.Error)
}

type scopePartition struct {
	Seq, Count, First, Last, MinParts, MaxParts int64
	Newest                                      time.Time
}

// PurgeScope 在租户时钟锁下核对整段连续性，最多删除 500 个完整事务，随后原子推进保留水位。
func (r *SecurityRepo) PurgeScope(ctx context.Context, tenant uuid.UUID, before time.Time) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	if maxBefore := r.d.now().Add(-7 * 24 * time.Hour); before.After(maxBefore) {
		before = maxBefore
	}
	var w biz.ScopeWatermark
	err = tx.Raw("SELECT head_seq,floor_seq FROM device_scope_clock WHERE tenant_id=? FOR UPDATE", tenant).
		Scan(&w).Error
	if err != nil {
		return 0, wrap("锁定范围保留水位", err)
	}
	if w.HeadSeq == w.FloorSeq {
		return 0, nil
	}
	var parts []scopePartition
	err = tx.Raw(`SELECT scope_seq AS seq,count(*) AS count,min(ordinal) AS first,max(ordinal) AS last,
			min(part_count) AS min_parts,max(part_count) AS max_parts,max(changed_at) AS newest
		FROM device_scope_change WHERE tenant_id=? AND scope_seq>? AND scope_seq<=?
		GROUP BY scope_seq ORDER BY scope_seq`, tenant, w.FloorSeq, min(w.HeadSeq, w.FloorSeq+500)).Scan(&parts).Error
	if err != nil {
		return 0, wrap("核对待清理范围事务", err)
	}
	if int64(len(parts)) != min(500, w.HeadSeq-w.FloorSeq) {
		return 0, biz.ErrRuleScopeGap
	}
	floor, n := w.FloorSeq, int64(0)
	for _, p := range parts {
		if !p.complete(floor + 1) {
			return 0, biz.ErrRuleScopeGap
		}
		if !p.Newest.Before(before) {
			break
		}
		floor, n = p.Seq, n+p.Count
	}
	if n == 0 {
		return 0, nil
	}
	res := tx.Exec("DELETE FROM device_scope_change WHERE tenant_id=? AND scope_seq>? AND scope_seq<=?",
		tenant, w.FloorSeq, floor)
	if res.Error != nil {
		return 0, wrap("清理范围变化", res.Error)
	}
	if res.RowsAffected != n {
		return 0, biz.ErrRuleScopeGap
	}
	res = tx.Exec(`UPDATE device_scope_clock SET floor_seq=?,updated_at=?,updated_by=?
		WHERE tenant_id=? AND floor_seq=? AND head_seq=?`, floor, r.d.now(), biz.CreatedBy(ctx),
		tenant, w.FloorSeq, w.HeadSeq)
	if res.Error != nil {
		return 0, wrap("更新范围保留水位", res.Error)
	}
	if res.RowsAffected != 1 {
		return 0, biz.ErrRuleScopeGap
	}
	return n, nil
}

func (p scopePartition) complete(seq int64) bool {
	return p.Seq == seq && p.First == 0 && p.Last == p.Count-1 && p.Count == p.MinParts && p.Count == p.MaxParts
}
