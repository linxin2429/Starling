package pg

import (
	"slices"
	"time"

	"gorm.io/gorm"

	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
)

func (a *Recovery) change(tx *gorm.DB, r *coverage.RecoveryRequest, s *recoveryState,
	v *ingress.RecoveryView, now time.Time,
) error {
	switch r.Action {
	case coverage.RecoverModel:
		if err := recoverModel(tx, r, now); err != nil {
			return err
		}
	case coverage.Repair:
		if err := repairPosition(tx, r, s.Partitions); err != nil {
			return err
		}
	case coverage.Seal:
		return sealEpoch(tx, r, now)
	case coverage.Activate:
		return a.installNext(tx, r, v, now)
	case coverage.Timeline:
	default:
		return coverage.ErrEvidence
	}
	// 不修改任何处理结果。接管后在同一来源上完成新的整轮检查前禁止读取。
	const update = `UPDATE ingest_health SET db_timeline=?,blocked=true,checked_at=NULL,
 revision=revision+1,lease_version=lease_version+1,lease_until=NULL,lease_owner=NULL,
 updated_at=?,updated_by='system:data' WHERE source_epoch=? AND NOT frozen AND NOT hard_loss`
	res := tx.Exec(update, s.Timeline, now, r.Epoch)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != int64(s.Partitions) {
		return coverage.ErrIdentity
	}
	return nil
}

func sealEpoch(tx *gorm.DB, r *coverage.RecoveryRequest, at time.Time) error {
	const archive = `INSERT INTO ingest_retired_epoch(id,source_epoch,sealed_at,health,created_at,updated_at)
 SELECT ?,source_epoch,?,jsonb_agg(to_jsonb(h)-'recovery_tenant' ORDER BY source_partition),?,?
 FROM ingest_health h WHERE source_epoch=? GROUP BY source_epoch`
	if err := one(tx.Exec(archive, r.ID, at, at, at, r.Epoch)); err != nil {
		return err
	}
	const block = `UPDATE ingest_health SET frozen=true,blocked=true,hard_loss=true,revision=revision+1,
 lease_until=NULL,lease_owner=NULL,lease_version=lease_version+1,updated_at=?,updated_by='system:data'
 WHERE source_epoch=?`
	const freeze = `UPDATE ingest_progress SET frozen_reason=COALESCE(frozen_reason,'loss'),
 updated_at=?,updated_by='system:data' WHERE source_epoch=?`
	const gap = `UPDATE ingest_checkpoint SET state='gap',updated_at=?,updated_by='system:data'
 WHERE source_epoch=? AND state IN ('uplink','retry','events')`
	for _, q := range []string{block, freeze, gap} {
		if err := tx.Exec(q, at, r.Epoch).Error; err != nil {
			return err
		}
	}
	return nil
}

// 新切点须晚于旧代最后可能接纳的未来采样和最大时钟偏差。永久事故不能以新授信覆盖。
func (a *Recovery) verifyNext(tx *gorm.DB, r *coverage.RecoveryRequest, s *recoveryState) error {
	b := a.Inspector.Baseline
	next := b.CapturedAt.UTC().Truncate(time.Millisecond)
	if !s.Frozen || !s.HardLoss || r.Next == r.Epoch || r.Next.String() != b.Epoch ||
		!r.SourceFrom.Equal(next) || !next.After(s.SourceFrom) || next.After(a.Clock.Now().UTC()) {
		return coverage.ErrIdentity
	}
	var ok bool
	const query = `SELECT EXISTS(SELECT id FROM ingest_retired_epoch WHERE source_epoch=? AND activated_at IS NULL
 AND sealed_at+interval '302 seconds'<? AND (next_epoch IS NULL OR (next_epoch=? AND next_digest=?)))
 AND NOT EXISTS(SELECT id FROM ingest_retired_epoch WHERE source_epoch=?)
 AND NOT EXISTS(SELECT id FROM ingest_progress WHERE source_epoch=?)
 AND NOT EXISTS(SELECT id FROM ingest_checkpoint WHERE source_epoch=?)
 AND NOT EXISTS(SELECT id FROM ingest_plan_gc WHERE source_epoch=?)
 AND NOT EXISTS(SELECT id FROM ingest_health WHERE NOT frozen OR NOT blocked OR NOT hard_loss)`
	res := tx.Raw(query, r.Epoch, next, r.Next, r.Baseline, r.Next, r.Next, r.Next, r.Next)
	if err := res.Scan(&ok).Error; err != nil {
		return err
	}
	if !ok {
		return coverage.ErrEvidence
	}
	return nil
}

func reserveNext(tx *gorm.DB, r *coverage.RecoveryRequest, now time.Time) error {
	const reserve = `UPDATE ingest_retired_epoch SET next_epoch=?,next_digest=?,
 archive_count=CASE WHEN archive_digest=? THEN archive_count ELSE 0 END,archive_digest=?,
 updated_at=?,updated_by='system:data'
 WHERE source_epoch=? AND activated_at IS NULL AND (next_epoch IS NULL OR (next_epoch=? AND next_digest=?))`
	return one(tx.Exec(reserve, r.Next, r.Baseline, r.State, r.State, now, r.Epoch, r.Next, r.Baseline))
}

// 完成逐租户永久 GAP 后才用新清单登记空的写入链。旧健康记录已逐字段归档，
// 旧进度、位图、检查点、守卫和清理意图不删除。新代仍阻断，需普通写者完成整轮核验。
func (a *Recovery) installNext(tx *gorm.DB, r *coverage.RecoveryRequest, v *ingress.RecoveryView,
	now time.Time,
) error {
	const finish = `UPDATE ingest_retired_epoch SET activated_at=?,updated_at=?,updated_by='system:data'
 WHERE source_epoch=? AND next_epoch=? AND next_digest=? AND activated_at IS NULL
 AND archive_digest=? AND archive_count=(SELECT count(*) FROM tenant_storage)`
	if err := one(tx.Exec(finish, now, now, r.Epoch, r.Next, r.Baseline, r.State)); err != nil {
		return err
	}
	const dropActive = "DELETE FROM ingest_health WHERE source_epoch=? AND frozen AND hard_loss"
	if err := tx.Exec(dropActive, r.Epoch).Error; err != nil {
		return err
	}
	b := a.Inspector.Baseline
	if err := initHealth(tx, b, r.Baseline); err != nil {
		return err
	}
	j := Journal{Epoch: r.Next, Partitions: len(b.Events)}
	for _, pos := range slices.Concat(b.Uplink, []proof.Position{b.ScriptRetry}, b.Events) {
		if err := j.initStream(tx, pos); err != nil {
			return err
		}
	}
	for p, g := range b.Guards {
		if err := initGC(tx, g, b.Plans[p].CreatedAt.UTC().Truncate(time.Microsecond)); err != nil {
			return err
		}
	}
	if err := j.verifyTracks(tx, &v.Sample); err != nil {
		return err
	}
	const bind = `UPDATE ingest_health SET writer_digest=?,updated_at=?,updated_by='system:data'
 WHERE source_epoch=? AND source_partition=0 AND blocked AND checked_at IS NULL`
	return one(tx.Exec(bind, v.WriterDigest[:], now, r.Next))
}
