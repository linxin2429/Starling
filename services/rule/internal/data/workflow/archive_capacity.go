package workflow

import (
	"context"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
)

type archivePressure struct {
	mu       sync.Mutex
	at       time.Time
	bytes    int64
	byTenant map[string]int64
}

type archiveUsage struct {
	Used, Pending, Gaps int64
	Oldest              time.Time
}

func archiveFull(total, maximum, percent int64) error {
	if total >= (maximum*percent+99)/100 {
		return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "执行归档待核销字节达到预留水位")
	}
	return nil
}

// CheckArchiveIntake 在拉取前核对全库归档容量。仅新输入受阻，核销、恢复和只读查询继续执行。
func (s *Store) CheckArchiveIntake(ctx context.Context) error {
	p := &s.pressure
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := s.measureArchive(ctx); err != nil {
		return err
	}
	return archiveFull(p.bytes, s.ArchiveReservedBytes, 95)
}

// CheckExpansion 在扩大接收范围前叠加本租户的最新写入和其他租户的用量。
func (s *Store) CheckExpansion(ctx context.Context, tenant string) error {
	if active, ok := db.TenantFrom(ctx); ok && active != tenant {
		return denied()
	}
	p := &s.pressure
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := s.measureArchive(ctx); err != nil {
		return err
	}
	return s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		u, err := usage(tx, tenant)
		if err != nil {
			return err
		}
		return archiveFull(p.bytes-p.byTenant[tenant]+u.Used, s.ArchiveReservedBytes, 85)
	})
}

func usage(tx *gorm.DB, tenant string) (archiveUsage, error) {
	var row archiveUsage
	err := tx.Raw(`WITH amount AS (SELECT used,pending_count FROM rule_quota
        WHERE tenant_id=? AND quota_type='ARCHIVE_BYTES')
        SELECT COALESCE((SELECT used FROM amount), (SELECT COALESCE(sum(record_bytes),0)
            FROM rule_archive_pending WHERE tenant_id=? AND status<>'MATCH')) AS used,
        COALESCE((SELECT pending_count FROM amount),(SELECT count(*) FROM rule_archive_pending
            WHERE tenant_id=? AND status<>'MATCH')) AS pending,
        (SELECT min(record_time) FROM rule_archive_pending WHERE tenant_id=? AND status<>'MATCH') AS oldest,
        (SELECT count(*) FROM rule_archive_gap WHERE tenant_id=? AND repaired_at IS NULL) AS gaps`,
		tenant, tenant, tenant, tenant, tenant).Scan(&row).Error
	return row, err
}

func (s *Store) measureArchive(ctx context.Context) error {
	p := &s.pressure
	now := s.now()
	if !now.Before(p.at) && now.Sub(p.at) < time.Second {
		return nil
	}
	// 只在业务事务外从目录发现租户。各租户计量在各自的 RLS 事务中读取，调用者只获得全库是否可用。
	if _, ok := s.DB.Tx(ctx); ok {
		return unavailable("归档容量快照须在业务事务外刷新")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var total archiveUsage
	byTenant := make(map[string]int64)
	after := ""
	for {
		ids, err := s.ArchiveTenants.Tenants(ctx, after, 128)
		if err != nil {
			return err
		}
		for _, tenant := range ids {
			if err := s.addUsage(db.WithTenant(ctx, tenant), tenant, &total, byTenant); err != nil {
				return err
			}
			after = tenant
		}
		if len(ids) < 128 {
			break
		}
	}
	var age time.Duration
	if !total.Oldest.IsZero() {
		age = max(0, now.Sub(total.Oldest))
	}
	s.Metrics.Archive(total.Used, s.ArchiveReservedBytes, total.Gaps)
	s.Metrics.Pending("archive", int(total.Pending), age)
	p.byTenant, p.bytes, p.at = byTenant, total.Used, now
	return nil
}

// adjustArchive 与待核销正文同事务增减，首次升级由当前事务可见的未决证据建立基线。
func (s *Store) adjustArchive(tx *gorm.DB, tenant string, bytes, records int64, at time.Time) error {
	update := func() *gorm.DB {
		return tx.Exec(`UPDATE rule_quota SET used=used+?,pending_count=pending_count+?,updated_at=?
            WHERE tenant_id=? AND quota_type='ARCHIVE_BYTES' AND used+?>=0 AND pending_count+?>=0`,
			bytes, records, at, tenant, bytes, records)
	}
	q := update()
	if q.Error != nil || q.RowsAffected == 1 {
		return q.Error
	}
	q = tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,pending_count,created_at,updated_at)
        SELECT ?,?,'ARCHIVE_BYTES',COALESCE(sum(record_bytes),0),count(*),?,?
        FROM rule_archive_pending WHERE tenant_id=? AND status<>'MATCH'
        ON CONFLICT(tenant_id,quota_type) DO NOTHING`, s.id(), tenant, at, at, tenant)
	if q.Error != nil || q.RowsAffected == 1 {
		return q.Error
	}
	return one(update())
}

func (s *Store) addUsage(ctx context.Context, tenant string, total *archiveUsage, byTenant map[string]int64) error {
	return s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		u, err := usage(tx, tenant)
		if err != nil {
			return err
		}
		total.Used += u.Used
		total.Gaps += u.Gaps
		total.Pending += u.Pending
		if !u.Oldest.IsZero() && (total.Oldest.IsZero() || u.Oldest.Before(total.Oldest)) {
			total.Oldest = u.Oldest
		}
		byTenant[tenant] = u.Used
		return nil
	})
}
