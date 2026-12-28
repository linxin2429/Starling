package data

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ScopeJournal 将事务编号、受限前后像及失效广播原子写入设备业务库。
type ScopeJournal struct {
	d      *Data
	writer *outbox.Writer
}

// NewScopeJournal 绑定业务池与同服务 outbox。
func NewScopeJournal(d *Data, w *outbox.Writer) *ScopeJournal {
	return &ScopeJournal{d: d, writer: w}
}

type scopeVersion struct {
	HeadSeq   int64
	ChangedAt time.Time
}

type scopeRecord struct {
	ID, TenantID                    uuid.UUID
	ScopeSeq                        int64
	Ordinal, PartCount              int
	Kind                            string
	ObjectID                        uuid.UUID
	Image                           string
	ChangedAt, CreatedAt, UpdatedAt time.Time
	CreatedBy, UpdatedBy            string
}

// AppendScope 必须在现有用量与设备锁之后且每事务只调用一次。先编码以缩短租户锁的持有时间。
func (j *ScopeJournal) AppendScope(ctx context.Context, tenantID uuid.UUID, deltas []biz.ScopeDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	tx, err := j.d.tx(ctx)
	if err != nil {
		return err
	}
	by := biz.CreatedBy(ctx)
	rows := make([]scopeRecord, len(deltas))
	for i, delta := range deltas {
		kind, id := scopeIdentity(delta)
		if id == uuid.Nil {
			return biz.ErrRuleScopeGap
		}
		image, err := json.Marshal(delta)
		if err != nil {
			return fmt.Errorf("编码设备范围变化: %w", err)
		}
		rows[i] = scopeRecord{
			ID: j.d.ids.New(), TenantID: tenantID, Ordinal: i, PartCount: len(deltas), Kind: kind,
			ObjectID: id, Image: string(image), CreatedBy: by, UpdatedBy: by,
		}
	}
	v, err := j.next(tx, tenantID, by)
	if err != nil {
		return err
	}
	for i := range rows {
		rows[i].ScopeSeq = v.HeadSeq
		rows[i].ChangedAt, rows[i].CreatedAt, rows[i].UpdatedAt = v.ChangedAt, v.ChangedAt, v.ChangedAt
	}
	if err := tx.Table("device_scope_change").CreateInBatches(&rows, 500).Error; err != nil {
		return wrap("写入设备范围变化", err)
	}
	for _, n := range scopeNotices(v, tenantID, deltas) {
		if err := n.publish(ctx, j.d, tx, j.writer, j.d.ids.New()); err != nil {
			return err
		}
	}
	return nil
}

func (j *ScopeJournal) next(tx *gorm.DB, tenantID uuid.UUID, by string) (scopeVersion, error) {
	now := j.d.now().Truncate(time.Microsecond)
	var v scopeVersion
	err := tx.Exec(`INSERT INTO device_scope_clock
			(id,tenant_id,head_seq,floor_seq,changed_at,created_at,updated_at,created_by,updated_by)
		VALUES (?,?,0,0,?,?,?,?,?) ON CONFLICT (tenant_id) DO NOTHING`,
		j.d.ids.New(), tenantID, now.Add(-time.Microsecond), now, now, by, by).Error
	if err != nil {
		return v, wrap("初始化设备范围时钟", err)
	}
	err = tx.Raw(`UPDATE device_scope_clock
		SET head_seq=head_seq+1, changed_at=greatest(?,changed_at+interval '1 microsecond'),updated_at=?,updated_by=?
		WHERE tenant_id=? RETURNING head_seq,changed_at`, now, now, by, tenantID).Scan(&v).Error
	if err != nil {
		return v, wrap("推进设备范围时钟", err)
	}
	if v.HeadSeq <= 0 {
		return v, biz.ErrRuleScopeGap
	}
	return v, nil
}

// scopeIdentity 读写两端均校验前后像的实体类别、主键和版本。成员仅能添加或删除。
func scopeIdentity(d biz.ScopeDelta) (string, uuid.UUID) {
	old, before, oldRevision := scopeEntity(d.Before)
	next, after, revision := scopeEntity(d.After)
	switch {
	case d.Before != nil && before == uuid.Nil, d.After != nil && after == uuid.Nil:
		return "", uuid.Nil
	case d.Before == nil && d.After != nil:
		if next == "member" {
			return "member.added", after
		}
		return next + ".created", after
	case d.After == nil && d.Before != nil:
		if old == "member" {
			return "member.removed", before
		}
		return old + ".deleted", before
	case old == next && before == after && revision > oldRevision:
		return next + ".updated", after
	default:
		return "", uuid.Nil
	}
}

func scopeEntity(row *biz.ScopeRow) (string, uuid.UUID, int64) {
	switch {
	case row == nil:
		return "", uuid.Nil, 0
	case row.Device != nil && row.Group == nil && row.Member == nil && row.Device.Revision > 0:
		return "device", row.Device.ID, row.Device.Revision
	case row.Group != nil && row.Device == nil && row.Member == nil && row.Group.Revision > 0:
		return "group", row.Group.ID, row.Group.Revision
	case row.Member != nil && row.Device == nil && row.Group == nil && row.Member.DeviceID != uuid.Nil:
		return "member", row.Member.GroupID, 0
	default:
		return "", uuid.Nil, 0
	}
}
