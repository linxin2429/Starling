package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// 仅按平台路由逐页枚举租户。每个租户独立使用 pkg/db 的强制租户事务。
// 最终事务再核对整份路由清单摘要，准备中断时旧代仍冻结，重入以已归档的事故号判定。
func (a *Recovery) archiveTenants(ctx context.Context, r *coverage.RecoveryRequest) error {
	var after uuid.UUID
	var processed int64
	for {
		var tenants []uuid.UUID
		err := a.DB.InTx(ctx, func(ctx context.Context) error {
			tx := a.DB.Conn(ctx)
			var offset int64
			if after == uuid.Nil {
				const saved = `SELECT archive_count FROM ingest_retired_epoch
 WHERE source_epoch=? AND next_epoch=? AND archive_digest=? AND activated_at IS NULL`
				if err := one(tx.Raw(saved, r.Epoch, r.Next, r.State).Scan(&processed)); err != nil {
					return err
				}
				offset = processed
			}
			const list = `SELECT id FROM tenant_storage WHERE id>? ORDER BY id LIMIT 64 OFFSET ?`
			return tx.Raw(list, after, offset).Scan(&tenants).Error
		}, db.TenantOptional())
		if err != nil {
			return err
		}
		for _, tenant := range tenants {
			if err := a.archiveTenant(ctx, r, tenant, processed); err != nil {
				return err
			}
			after = tenant
			processed++
		}
		if len(tenants) < 64 {
			return nil
		}
	}
}

func (a *Recovery) archiveTenant(ctx context.Context, r *coverage.RecoveryRequest,
	tenant uuid.UUID, expected int64,
) error {
	return a.DB.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		at := a.Clock.Now()
		if err := r.Validate(at); err != nil {
			return err
		}
		tx := a.DB.Conn(ctx)
		var sealed sealedTenant
		const source = `SELECT e.id,h.source_from,EXISTS(SELECT id FROM coverage_gap
 WHERE tenant_id=? AND incident_id=e.id AND cause='epoch' AND state='lost' AND range_end=?) AS done
 FROM ingest_retired_epoch e JOIN ingest_health h ON h.source_epoch=e.source_epoch AND h.source_partition=0
 WHERE e.source_epoch=? AND e.activated_at IS NULL AND e.next_epoch=? AND e.next_digest=?
 AND h.frozen AND h.hard_loss AND h.blocked
 AND left(pg_walfile_name(pg_current_wal_lsn()),8)=? FOR UPDATE OF e`
		res := tx.Raw(source, tenant, r.SourceFrom, r.Epoch, r.Next, r.Baseline, r.Timeline)
		if err := one(res.Scan(&sealed)); err != nil {
			return err
		}
		if err := saveTenantArchive(tx, r, tenant, &sealed, at); err != nil {
			return err
		}
		const advance = `UPDATE ingest_retired_epoch SET archive_count=archive_count+1,
 updated_at=?,updated_by='system:data' WHERE source_epoch=? AND next_epoch=?
 AND archive_count=? AND archive_digest=? AND activated_at IS NULL`
		return one(tx.Exec(advance, at, r.Epoch, r.Next, expected, r.State))
	})
}

type sealedTenant struct {
	ID         uuid.UUID
	SourceFrom time.Time
	Done       bool
}

func saveTenantArchive(tx *gorm.DB, r *coverage.RecoveryRequest, tenant uuid.UUID, sealed *sealedTenant,
	at time.Time,
) error {
	if sealed.Done {
		return verifyArchived(tx, r, tenant)
	}
	h := health{SourceEpoch: r.Epoch, SourceFrom: sealed.SourceFrom}
	if err := lockSources(tx, tenant, 7, &h); err != nil {
		return err
	}
	if err := archivePrefixes(tx, r, tenant, at); err != nil {
		return err
	}
	if err := recordPermanentLoss(tx, r, tenant, sealed.ID, h.SourceFrom, at); err != nil {
		return err
	}
	return verifyArchived(tx, r, tenant)
}

func archivePrefixes(tx *gorm.DB, r *coverage.RecoveryRequest, tenant uuid.UUID, at time.Time) error {
	// 两个活动表都有仅按租户或设备的唯一键，必须完整转存到同租户历史表才能建立新的静止基线。
	for _, table := range []string{"status_prefix", "data_prefix_checkpoint"} {
		q := `WITH moved AS (DELETE FROM ` + table + ` t WHERE t.tenant_id=? AND t.source_epoch=?
 RETURNING t.id,t.tenant_id,t.source_epoch,to_jsonb(t) AS snapshot)
 INSERT INTO data_retired_prefix(id,tenant_id,source_epoch,kind,snapshot,created_at,updated_at)
 SELECT id,tenant_id,source_epoch,?,snapshot,?,? FROM moved`
		if err := tx.Exec(q, tenant, r.Epoch, table, at, at).Error; err != nil {
			return err
		}
	}
	return nil
}

func recordPermanentLoss(tx *gorm.DB, r *coverage.RecoveryRequest, tenant, incident uuid.UUID,
	from, at time.Time,
) error {
	const advance = `UPDATE data_coverage SET source_epoch=?,source_from=GREATEST(source_from,?),
 loss_through=GREATEST(loss_through,?),complete_from=GREATEST(complete_from,?),
 revision=revision+1,checked_at=NULL,updated_at=?,updated_by='system:data'
 WHERE tenant_id=? AND source_epoch=?`
	res := tx.Exec(advance, r.Next, r.SourceFrom, r.SourceFrom, r.SourceFrom, at, tenant, r.Epoch)
	if err := res.Error; err != nil {
		return err
	}
	const revision = `(SELECT revision FROM data_coverage
 WHERE tenant_id=? AND source='status' AND product_id IS NULL AND property_path IS NULL)`
	const closeGaps = `UPDATE coverage_gap SET state='lost',verified_at=?,updated_at=?,updated_by='system:data',
 status_loss_revision=CASE WHEN sources&4<>0 THEN ` + revision + ` END
 WHERE tenant_id=? AND state IN ('open','repair') AND range_end<=?`
	if err := tx.Exec(closeGaps, at, at, tenant, tenant, r.SourceFrom).Error; err != nil {
		return err
	}
	const gap = `INSERT INTO coverage_gap(id,tenant_id,incident_id,sources,range_start,range_end,cause,state,
 watermarks,status_loss_revision,verified_at,created_at,updated_at)
 VALUES(?,?,?,7,?,?,'epoch','lost',jsonb_build_object('epoch',?::uuid),` + revision + `,?,?,?)`
	return one(tx.Exec(gap, idgen.New(), tenant, incident, from, r.SourceFrom, r.Epoch, tenant, at, at, at))
}

func verifyArchived(tx *gorm.DB, r *coverage.RecoveryRequest, tenant uuid.UUID) error {
	const query = `SELECT NOT EXISTS(SELECT id FROM coverage_gap WHERE tenant_id=? AND
 (state IN ('open','repair') OR (state='lost' AND range_end>?)))
 AND NOT EXISTS(SELECT id FROM status_prefix WHERE tenant_id=?)
 AND NOT EXISTS(SELECT id FROM data_prefix_checkpoint WHERE tenant_id=?)
 AND NOT EXISTS(SELECT id FROM data_coverage WHERE tenant_id=? AND (source_epoch<>?
 OR complete_from<? OR loss_through IS NULL OR loss_through<?))
 AND 3=(SELECT count(*) FROM data_coverage WHERE tenant_id=? AND product_id IS NULL AND property_path IS NULL)`
	var valid bool
	res := tx.Raw(query, tenant, r.SourceFrom, tenant, tenant, tenant, r.Next, r.SourceFrom, r.SourceFrom, tenant)
	if err := res.Scan(&valid).Error; err != nil {
		return err
	}
	if !valid {
		return coverage.ErrIdentity
	}
	return nil
}
