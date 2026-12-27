package data

import (
	"context"
	"database/sql"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func (r *Repository) insertIntent(tx *gorm.DB, t biz.Intent) error {
	op := "schedule"
	if t.Cancel {
		op = "cancel"
	}
	now := r.clock.Now()
	return tx.Exec(`INSERT INTO command_timer_intent
        (id,tenant_id,operation,kind,timer_key,version,fire_at,attempts,next_attempt_at,
        created_at,updated_at,created_by,updated_by)
        VALUES(?,?,?,?,?,?,?,0,?,?,?,?,?) ON CONFLICT (tenant_id,kind,timer_key,version,operation) DO NOTHING`,
		r.ids.New(), t.TenantID, op, t.Kind, t.Key, t.Version, nullableTime(t.FireAt),
		now, now, now, system, system).Error
}

// SaveIntent 持久化直接登记失败的补发任务。
func (r *Repository) SaveIntent(ctx context.Context, t biz.Intent) error {
	return r.tenant(ctx, t.TenantID, func(_ context.Context, tx *gorm.DB) error { return r.insertIntent(tx, t) })
}

func scanIntent(row scanner, t *biz.Intent) error {
	var fire sql.NullTime
	err := row.Scan(&t.ID, &t.TenantID, &t.Cancel, &t.Kind, &t.Key, &t.Version, &fire, &t.Attempts, &t.CreatedAt)
	t.FireAt = fire.Time
	return err
}

// DueIntents 查询已到处理时间的意图。取消操作不受租户登记配额限制。
func (r *Repository) DueIntents(ctx context.Context, f biz.IntentFilter) ([]biz.Intent, error) {
	var list []biz.Intent
	err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
		query := `SELECT id,tenant_id,operation='cancel',kind,timer_key,version,fire_at,attempts,created_at
            FROM command_timer_intent WHERE quarantined_at IS NULL AND next_attempt_at<=?`
		args := []any{f.At}
		if f.TenantID == uuid.Nil {
			query += " AND kind<>'retry'"
			if len(f.Paused) > 0 {
				query += " AND (operation='cancel' OR tenant_id NOT IN ?)"
				args = append(args, f.Paused)
			}
		} else {
			query += " AND kind='retry' AND tenant_id=?"
			args = append(args, f.TenantID)
		}
		query += " ORDER BY next_attempt_at,id LIMIT ?"
		var err error
		list, err = collect(tx.Raw(query, append(args, f.Limit)...), scanIntent)
		return err
	}, db.ReadOnly())
	return list, err
}

// RetryTenants 遍历有待重试登记的租户。
func (r *Repository) RetryTenants(ctx context.Context, now time.Time, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT DISTINCT tenant_id FROM command_timer_intent WHERE kind='retry'
            AND quarantined_at IS NULL AND tenant_id>? AND next_attempt_at<=? ORDER BY tenant_id LIMIT ?`,
			after, now, limit).Scan(&ids).Error
	}, db.ReadOnly())
	return ids, err
}

// ResolveIntents 每个事务最多处理 100 条。取消成功时删除可能还未处理的登记意图。
func (r *Repository) ResolveIntents(ctx context.Context, results []biz.Resolution) error {
	for batch := range slices.Chunk(results, 100) {
		err := r.platform(ctx, func(_ context.Context, tx *gorm.DB) error {
			return r.resolve(tx, batch)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) resolve(tx *gorm.DB, items []biz.Resolution) error {
	now := r.clock.Now()
	var ids, tenants []uuid.UUID
	var kinds, keys []string
	var versions []int64
	for i := range items {
		t := &items[i]
		switch {
		case t.Reason != "":
			var quarantine any
			if t.Quarantine {
				quarantine = now
			}
			err := tx.Exec(`UPDATE command_timer_intent SET attempts=attempts+1,
next_attempt_at=COALESCE(?,next_attempt_at),
                last_error=?,quarantined_at=?,updated_at=?,updated_by=?
                WHERE tenant_id=? AND id=? AND attempts=? AND quarantined_at IS NULL`,
				nullableTime(t.RetryAt), t.Reason, quarantine, now, system, t.TenantID, t.ID, t.Attempts).Error
			if err != nil {
				return err
			}
		case t.Cancel:
			tenants, kinds = append(tenants, t.TenantID), append(kinds, t.Kind)
			keys, versions = append(keys, t.Key), append(versions, t.Version)
		default:
			ids = append(ids, t.ID)
		}
	}
	if len(tenants) > 0 {
		err := tx.Exec(`DELETE FROM command_timer_intent AS t
            USING unnest(?::uuid[],?::text[],?::text[],?::bigint[]) AS d(tenant_id,kind,timer_key,version)
            WHERE t.tenant_id=d.tenant_id AND t.kind=d.kind AND t.timer_key=d.timer_key AND t.version<=d.version`,
			db.Array(tenants), db.Array(kinds), db.Array(keys), db.Array(versions)).Error
		if err != nil {
			return err
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return tx.Exec("DELETE FROM command_timer_intent WHERE id IN ?", ids).Error
}
