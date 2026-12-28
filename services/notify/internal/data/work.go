package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

func (s *Store) register(tx *gorm.DB, t uuid.UUID) error {
	now := s.now()
	return tx.Exec(`INSERT INTO notify_due(id,tenant_id,shard,turn,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,0,?,?,?,?) ON CONFLICT(tenant_id) DO NOTHING`,
		s.ids.New(), t, int64(t[15]&31), now, now, system, system).Error
}

func (s *Store) schedule(tx *gorm.DB, t uuid.UUID, kind string, id uuid.UUID, due time.Time) error {
	now := s.now()
	trace := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(tx.Statement.Context, trace)
	err := changed(tx.Exec(`INSERT INTO notify_work
 (id,tenant_id,kind,object_id,due_at,trace_parent,generation,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,0,?,?,?,?) ON CONFLICT(tenant_id,kind,object_id) DO UPDATE SET
 due_at=LEAST(notify_work.due_at,EXCLUDED.due_at),updated_at=EXCLUDED.updated_at
 WHERE notify_work.finished_at IS NULL`, s.ids.New(), t, kind, id, due,
		nullable(trace["traceparent"]), now, now, system, system))
	if err != nil {
		return err
	}
	return s.notifyEarlier(tx, t, due)
}

func (s *Store) notifyEarlier(tx *gorm.DB, t uuid.UUID, due time.Time) error {
	now := s.now()
	return tx.Exec(`INSERT INTO notify_due
 (id,tenant_id,shard,due_at,turn,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,0,?,?,?,?) ON CONFLICT(tenant_id) DO UPDATE SET
 due_at=LEAST(notify_due.due_at,EXCLUDED.due_at),updated_at=EXCLUDED.updated_at`,
		s.ids.New(), t, int64(t[15]&31), due, now, now, system, system).Error
}

func (s *Store) refresh(tx *gorm.DB, t uuid.UUID, advance bool) error {
	return s.refreshAfter(tx, t, advance, false)
}

func (s *Store) refreshAfter(tx *gorm.DB, t uuid.UUID, advance, probe bool) error {
	// 两条语句确保在等待同行锁之后，READ COMMITTED 重新看到其他事务新增的待办。
	var turn int64
	if err := one(tx.Raw("SELECT turn FROM notify_due WHERE tenant_id=? FOR UPDATE", t), &turn); err != nil {
		return err
	}
	if advance {
		// 以最近领取时刻轮转。历史高频租户不必等新租户追平全部累计次数。
		turn = max(turn+1, s.now().UnixMicro())
	}
	if probe {
		if err := s.ensureProbe(tx, t); err != nil {
			return err
		}
	}
	return changed(tx.Exec(`UPDATE notify_due SET turn=?,shard=(shard & 31),updated_at=?,due_at=(
 SELECT min(greatest(least(due_at,probe_at),lease_until)) FROM notify_work WHERE tenant_id=? AND finished_at IS NULL)
 WHERE tenant_id=?`, turn, s.now(), t, t))
}

type candidate struct{ TenantID uuid.UUID }

func (s *Store) candidates(ctx context.Context, after uuid.UUID, active bool, limit int) ([]candidate, error) {
	var rows []candidate
	err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		q := s.platform.Conn(ctx).Table("notify_due").Select("tenant_id")
		if active {
			q = q.Where("due_at<=?", s.now()).Order("turn,due_at,shard,tenant_id")
		} else {
			q = q.Where("tenant_id>?", after).Order("tenant_id")
		}
		return q.Limit(limit).Scan(&rows).Error
	}, db.ReadOnly())
	return rows, db.MapError(err)
}

// Claim 先只读候选租户，再切回业务池按租户独立领取，平台连接没有工作表访问权。
func (s *Store) Claim(ctx context.Context, limit int) ([]biz.Work, error) {
	if s.platform == nil {
		return nil, db.ErrPlatformNotAllowed
	}
	var rows []candidate
	err := s.scans.work.Run(ctx, func(ctx context.Context) (int64, error) {
		var err error
		rows, err = s.candidates(ctx, uuid.Nil, true, limit)
		return int64(len(rows)), err
	})
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	out := make([]biz.Work, 0, limit)
	per := min(16, max(1, limit/len(rows)))
	var scanErr error
	for _, row := range rows {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		items, err := s.claimTenant(ctx, row.TenantID, per)
		if err != nil {
			scanErr = errors.Join(scanErr, err)
			continue
		}
		out = append(out, items...)
	}
	return out, scanErr
}

func (s *Store) claimTenant(ctx context.Context, t uuid.UUID, limit int) ([]biz.Work, error) {
	return read(ctx, s, t, func(_ context.Context, tx *gorm.DB) ([]biz.Work, error) {
		now := s.now()
		var items []biz.Work
		err := tx.Raw(`WITH picked AS (
 SELECT id FROM notify_work WHERE tenant_id=? AND finished_at IS NULL AND (due_at<=? OR probe_at<=?)
 AND (lease_until IS NULL OR lease_until<=?) ORDER BY least(due_at,probe_at),id LIMIT ? FOR UPDATE SKIP LOCKED)
 UPDATE notify_work w SET generation=w.generation+1,lease_until=?,updated_at=?
 FROM picked p WHERE w.tenant_id=? AND w.id=p.id
 RETURNING w.id,w.tenant_id,w.kind,w.object_id,w.due_at,w.generation,w.lease_until,w.trace_parent,
 (w.probe_at IS NOT NULL) AS probe`,
			t, now, now, now, limit, now.Add(30*time.Second), now, t).Scan(&items).Error
		if err != nil {
			return nil, err
		}
		if err := s.refresh(tx, t, len(items) > 0); err != nil {
			return nil, err
		}
		return items, nil
	})
}

// Lease 核验当前持有者仍有推进资格，并锁住同代工作项至事务结束。
func (s *Store) Lease(ctx context.Context, w biz.Work) error {
	tx, err := s.tx(ctx, w.TenantID)
	if err != nil {
		return err
	}
	var row struct{ ID uuid.UUID }
	err = one(tx.Raw(`SELECT id FROM notify_work WHERE tenant_id=? AND id=? AND generation=?
 AND kind=? AND object_id=? AND lease_until>? AND finished_at IS NULL FOR UPDATE`,
		w.TenantID, w.ID, w.Generation, w.Kind, w.ObjectID, s.now()), &row)
	if errors.Is(err, biz.ErrNotFound) {
		return biz.ErrConflict
	}
	return err
}

// Finish 归还租约，非零时刻表示未做外部尝试的本地任务将重排。
func (s *Store) Finish(ctx context.Context, w biz.Work, next time.Time) error {
	tx, err := s.tx(ctx, w.TenantID)
	if err != nil {
		return err
	}
	now := s.now()
	var done *time.Time
	if next.IsZero() {
		done = &now
		next = w.DueAt
	}
	err = changed(tx.Exec(`UPDATE notify_work SET due_at=?,finished_at=?,lease_until=NULL,updated_at=?,
 blocked_by=?,probe_at=NULL WHERE tenant_id=? AND id=? AND generation=? AND lease_until>? AND finished_at IS NULL`,
		next, done, now, nullable(w.BlockedBy), w.TenantID, w.ID, w.Generation, now))
	if err != nil {
		return err
	}
	resumed, err := s.resume(tx, w.TenantID, biz.HealthyDependencies(ctx))
	if err != nil {
		return err
	}
	return s.refreshAfter(tx, w.TenantID, false, w.Probe || w.BlockedBy != "" || resumed)
}
