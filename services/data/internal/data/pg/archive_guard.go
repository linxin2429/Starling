package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
)

// ArchiveState 是平台租户的归档库可信状态，不持有业务租户数据。
type ArchiveState struct {
	ID, RequestID          uuid.UUID
	Revision               int64
	TrustedFrom            time.Time
	Recovering, TimelineOK bool
}

// ArchiveChange 为迁移账号执行的离线操作，恢复完成必须明确给出留存范围。
type ArchiveChange struct {
	Begin            bool
	ExpectedRevision int64
	RequestID        uuid.UUID
	TrustedFrom      time.Time
}

func readArchiveGuard(tx *gorm.DB, lock bool) (ArchiveState, error) {
	var s ArchiveState
	q := `SELECT id,revision,trusted_from,recovering,request_id,
 db_timeline=left(pg_walfile_name(pg_current_wal_lsn()),8) AS timeline_ok
 FROM data_archive_guard WHERE tenant_id=? AND archive_db='iot_ops'`
	if lock {
		q += " FOR UPDATE"
	}
	if err := tx.Raw(q, audit.PlatformTenantID).Scan(&s).Error; err != nil {
		return s, err
	}
	if s.ID.Version() != 7 || s.Revision < 1 || s.TrustedFrom.IsZero() {
		return s, biz.ErrCoverageIncomplete
	}
	s.TrustedFrom = s.TrustedFrom.UTC()
	return s, nil
}

// ArchiveStatus 直读已核准的 PostgreSQL 主库，不读取缓存或异步从库。
func (c *Control) ArchiveStatus(ctx context.Context) (ArchiveState, error) {
	var s ArchiveState
	err := c.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		var err error
		s, err = readArchiveGuard(tx, false)
		return err
	})
	return s, err
}

// ArchiveProof 只有在已确认的同一主库时间线且未处于修复期时才允许核销。
func (c *Control) ArchiveProof(ctx context.Context) (archive.Proof, error) {
	s, err := c.ArchiveStatus(ctx)
	if err != nil {
		return archive.Proof{}, err
	}
	return archive.Proof{
		Revision: s.Revision, TrustedFrom: s.TrustedFrom,
		Recovering: s.Recovering || !s.TimelineOK,
	}, nil
}

func (a ArchiveChange) valid(now time.Time) bool {
	if a.ExpectedRevision < 1 || a.RequestID.Version() != 4 || a.RequestID.Variant() != uuid.RFC4122 {
		return false
	}
	if a.Begin {
		return a.TrustedFrom.IsZero()
	}
	return !a.TrustedFrom.IsZero() && !a.TrustedFrom.After(now) && a.TrustedFrom.Nanosecond()%1e6 == 0
}

// ChangeArchive 先锁恢复状态并复核修订，修改、审计共同提交。同请求重试只返回存量结果。
func (c *Control) ChangeArchive(ctx context.Context, a ArchiveChange) (ArchiveState, error) {
	var out ArchiveState
	if !a.valid(c.Clock.Now()) {
		return out, errorx.InvalidField("archive", "修订、请求号或可信边界无效")
	}
	err := c.DB.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(ctx context.Context) error {
		tx := c.DB.Conn(ctx)
		if err := requirePrimary(tx); err != nil {
			return err
		}
		s, err := readArchiveGuard(tx, true)
		if err != nil {
			return err
		}
		if s.RequestID == a.RequestID {
			if s.Revision != a.ExpectedRevision+1 || a.Begin != s.Recovering ||
				!a.Begin && !s.TrustedFrom.Equal(a.TrustedFrom) {
				return errorx.InvalidField("request_id", "请求号已用于其他恢复操作")
			}
			out = s
			return nil
		}
		if s.Revision != a.ExpectedRevision || s.Recovering == a.Begin {
			return errorx.Aborted(errorx.ReasonConflict, "归档库恢复状态或修订已改变")
		}
		out, err = c.writeArchive(ctx, tx, s, a)
		return err
	})
	return out, err
}

func (c *Control) writeArchive(
	ctx context.Context, tx *gorm.DB, old ArchiveState, a ArchiveChange,
) (ArchiveState, error) {
	from := a.TrustedFrom
	action := "verified"
	if a.Begin {
		from, action = old.TrustedFrom, "recovering"
	}
	if from.Before(old.TrustedFrom) {
		return ArchiveState{}, errorx.InvalidField("trusted_from", "不能向过去移动可信边界")
	}
	const update = `UPDATE data_archive_guard SET recovering=?,revision=revision+1,trusted_from=?,request_id=?,
 db_timeline=left(pg_walfile_name(pg_current_wal_lsn()),8),updated_at=clock_timestamp(),updated_by='system:data'
 WHERE tenant_id=? AND id=? AND revision=?`
	result := tx.Exec(update, a.Begin, from, a.RequestID, audit.PlatformTenantID, old.ID, old.Revision)
	if err := aggregateCAS(result); err != nil {
		return ArchiveState{}, err
	}
	next, err := readArchiveGuard(tx, false)
	if err != nil {
		return ArchiveState{}, err
	}
	actor := audit.SystemActor("data")
	entry := audit.Entry{
		TenantID: audit.PlatformTenantID, Entity: "archive_guard", Action: action, Actor: &actor,
		ResourceType: "data.iot/ArchiveGuard", ResourceName: "archiveGuards/" + old.ID.String(),
		Old: old.summary(), New: next.summary(),
	}
	return next, c.Audit.Record(ctx, tx, entry)
}

func (s ArchiveState) summary() *datav1.AnalyticsAuditSummary {
	state := "verified"
	if s.Recovering || !s.TimelineOK {
		state = "recovering"
	}
	digest := sha256.Sum256([]byte(s.TrustedFrom.Format(time.RFC3339Nano)))
	return &datav1.AnalyticsAuditSummary{
		ResourceId: s.RequestID.String(), State: state, Revision: s.Revision,
		ScopeDigest: hex.EncodeToString(digest[:]),
	}
}
