package data

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ScopeReader 读取规则目录，所有查询均在调用者的同一主库快照内。
type ScopeReader struct{ d *Data }

// NewScopeReader 绑定设备主库查询池。
func NewScopeReader(d *Data) *ScopeReader { return &ScopeReader{d: d} }

// Watermark 读取租户的保留水位与头部。尚无变更的租户从零开始。
func (r *ScopeReader) Watermark(ctx context.Context, tenant uuid.UUID) (biz.ScopeWatermark, error) {
	var w biz.ScopeWatermark
	tx, err := r.d.tx(ctx)
	if err != nil {
		return w, err
	}
	err = tx.Raw("SELECT floor_seq,head_seq FROM device_scope_clock WHERE tenant_id=?", tenant).Scan(&w).Error
	return w, wrap("读取设备范围时钟", err)
}

type deviceProjection struct {
	ID, ProductID                       uuid.UUID
	ProductKey, Name, DisplayName, Tags string
	OrgID                               *uuid.UUID
	Disabled                            bool
	Revision                            int64
	ConnState                           *string
	Epoch                               *int64
	ChangeTime                          *time.Time
}

func (p *deviceProjection) scope(withState bool) (*biz.ScopeDevice, error) {
	tags, err := decodeTags(p.Tags)
	if err != nil {
		return nil, err
	}
	d := &biz.ScopeDevice{
		ID: p.ID, ProductID: p.ProductID, ProductKey: p.ProductKey, Name: p.Name, DisplayName: p.DisplayName,
		Tags: tags, OrgID: derefUUID(p.OrgID), Disabled: p.Disabled, Revision: p.Revision,
	}
	if withState {
		d.Connectivity, err = proofState(p.ConnState, p.Epoch, p.ChangeTime)
	}
	return d, err
}

func scopeDevices(tx *gorm.DB, tenant uuid.UUID, ids []uuid.UUID, after uuid.UUID, limit int, withState bool) (
	[]biz.ScopeRow, error,
) {
	cols := "d.id, d.product_id, d.product_key, d.name, d.display_name, d.tags, d.org_id," +
		" NOT d.enabled AS disabled, d.revision"
	q := tx.Table("device d").Where("d.tenant_id=? AND d.deleted_at IS NULL", tenant)
	if withState {
		q = q.Joins(stateJoin)
		cols += stateColumns
	}
	if len(ids) > 0 {
		q = q.Where("d.id = ANY(?)", db.Array(ids))
	} else {
		q = q.Where("d.id>?", after).Order("d.id").Limit(limit)
	}
	var rows []deviceProjection
	if err := q.Select(cols).Scan(&rows).Error; err != nil {
		return nil, wrap("读取规则设备", err)
	}
	out := make([]biz.ScopeRow, len(rows))
	for i := range rows {
		d, err := rows[i].scope(withState)
		if err != nil {
			return nil, err
		}
		out[i].Device = d
	}
	return out, nil
}

func scopeGroups(tx *gorm.DB, tenant uuid.UUID, ids []uuid.UUID, after uuid.UUID, limit int) ([]biz.ScopeRow, error) {
	q := tx.Table("device_group").Select("id,type,filter,revision").Where("tenant_id=? AND deleted_at IS NULL", tenant)
	if len(ids) > 0 {
		q = q.Where("id = ANY(?)", db.Array(ids))
	} else {
		q = q.Where("id>?", after).Order("id").Limit(limit)
	}
	var rows []groupModel
	if err := q.Scan(&rows).Error; err != nil {
		return nil, wrap("读取规则分组", err)
	}
	out := make([]biz.ScopeRow, len(rows))
	for i := range rows {
		g, err := groupFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out[i].Group = &biz.ScopeGroup{ID: g.ID, Type: g.Type, Filter: g.Filter, Revision: g.Revision}
	}
	return out, nil
}

// Rows 严格按键集取一段。删除设备和分组时，静态关系已在同一事务中删除。
func (r *ScopeReader) Rows(ctx context.Context, tenant uuid.UUID, section biz.ScopeSection, pos biz.ScopePosition,
	limit int,
) ([]biz.ScopeRow, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	switch section {
	case biz.ScopeDevices:
		return scopeDevices(tx, tenant, nil, pos.ID, limit, false)
	case biz.ScopeGroups:
		return scopeGroups(tx, tenant, nil, pos.ID, limit)
	case biz.ScopeMembers:
		var ms []biz.ScopeMember
		err = tx.Raw(`SELECT group_id,device_id FROM device_group_member
			WHERE tenant_id=? AND (group_id,device_id)>(?,?) ORDER BY group_id,device_id LIMIT ?`,
			tenant, pos.ID, pos.DeviceID, limit).Scan(&ms).Error
		if err != nil {
			return nil, wrap("读取规则成员", err)
		}
		rows := make([]biz.ScopeRow, len(ms))
		for i := range ms {
			rows[i].Member = &ms[i]
		}
		return rows, nil
	default:
		return nil, biz.ErrRuleScopeGap
	}
}

// Changes 按版本和序号读取固定上界内的日志，交由业务层验证完整性。
func (r *ScopeReader) Changes(ctx context.Context, tenant uuid.UUID, q biz.ChangeQuery) ([]biz.ScopeChange, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	rows := tx.Table("device_scope_change").Select("scope_seq,ordinal,part_count,kind,object_id,image,changed_at").
		Where("tenant_id=? AND scope_seq>? AND scope_seq<=?", tenant, q.After, q.Through)
	if pos := q.Position; pos != nil {
		rows = rows.Where("(scope_seq,ordinal)>(?,?)", pos.Seq, pos.Ordinal)
	}
	var records []scopeRecord
	if err := rows.Order("scope_seq,ordinal").Limit(q.Limit).Scan(&records).Error; err != nil {
		return nil, wrap("追赶规则目录", err)
	}
	out := make([]biz.ScopeChange, len(records))
	for i := range records {
		row := &records[i]
		item := &out[i]
		if err := json.Unmarshal([]byte(row.Image), &item.ScopeDelta); err != nil {
			return nil, biz.ErrRuleScopeGap.WithCause(err)
		}
		if k, id := scopeIdentity(item.ScopeDelta); k != row.Kind || id != row.ObjectID {
			return nil, biz.ErrRuleScopeGap
		}
		item.Seq, item.ChangedAt = row.ScopeSeq, row.ChangedAt.UTC()
		item.Ordinal = int32(row.Ordinal)     //nolint:gosec // 表约束限定 0 ≤ ordinal < part_count ≤ 2³¹−1
		item.PartCount = int32(row.PartCount) //nolint:gosec // 表约束限定 0 ≤ ordinal < part_count ≤ 2³¹−1
	}
	return out, nil
}

// Batch 分别取设备、分组和交集内的静态关系，不读取范围外其他成员。
func (r *ScopeReader) Batch(ctx context.Context, tenant uuid.UUID, q biz.ScopeSelection) (*biz.ScopeBatch, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	ds, err := scopeDevices(tx, tenant, q.Devices, uuid.Nil, 0, q.IncludeConnectivity)
	if err != nil {
		return nil, err
	}
	out := &biz.ScopeBatch{
		Devices: make([]biz.ScopeDevice, len(q.Devices)), Groups: make([]biz.ScopeGroup, len(q.Groups)),
		Membership: make([]uint32, len(q.Devices)),
	}
	devices := make(map[uuid.UUID]int, len(q.Devices))
	for i, id := range q.Devices {
		devices[id] = i
		out.Devices[i].ID = id
	}
	for _, d := range ds {
		out.Devices[devices[d.Device.ID]] = *d.Device
	}
	if len(q.Groups) == 0 {
		return out, nil
	}
	gs, err := scopeGroups(tx, tenant, q.Groups, uuid.Nil, 0)
	if err != nil {
		return nil, err
	}
	groups := make(map[uuid.UUID]int, len(q.Groups))
	for i, id := range q.Groups {
		groups[id] = i
		out.Groups[i].ID = id
	}
	for _, g := range gs {
		out.Groups[groups[g.Group.ID]] = *g.Group
	}
	var ms []biz.ScopeMember
	err = tx.Raw(`SELECT group_id,device_id FROM device_group_member
		WHERE tenant_id=? AND group_id=ANY(?) AND device_id=ANY(?)`, tenant, db.Array(q.Groups), db.Array(q.Devices)).
		Scan(&ms).Error
	if err != nil {
		return nil, wrap("复核规则成员", err)
	}
	for _, m := range ms {
		d, g := devices[m.DeviceID], groups[m.GroupID]
		if out.Devices[d].Revision > 0 && out.Groups[g].Type == biz.GroupTypeStatic {
			out.Membership[d] |= 1 << g
		}
	}
	return out, nil
}
