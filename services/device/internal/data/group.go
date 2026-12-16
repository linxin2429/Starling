package data

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 分组仓储（设计第 5.6、6.1、8.2 节）。全部查询带显式的 tenant_id 条件并排除已删除的分组（RLS 之外的第二道约束）。
// 成员增删与删除分组的加锁顺序由 biz 编排：设备行 FOR KEY SHARE → 分组行 FOR UPDATE → 成员行 → member_count。

// groupTypeStatic 是 device_group.type 中静态分组的取值（动态分组见 dslsql.go 的 groupTypeDynamic）。
const groupTypeStatic = "static"

// constraintGroupDisplayName 是分组显示名的部分唯一索引（租户内未删除的分组中唯一）。
const constraintGroupDisplayName = "uk_device_group_tenant_id_display_name"

// groupMemberDeleteBatch 是删除分组时每批物理删除的成员行数（成员至多 100000，同一事务内分批，第 5.6 节）。
const groupMemberDeleteBatch = 1000

// groupFilterColumns 是 ListDeviceGroups 的过滤字段白名单（PG-39）；device 由 GroupQuery.DeviceIDs 单独处理。
var groupFilterColumns = map[string]db.FilterColumn{
	"display_name": {Name: "display_name", Kind: db.ColText},
	"type": {Name: "type", Kind: db.ColText, Values: map[string]string{
		biz.GroupTypeStatic.String(): groupTypeStatic, biz.GroupTypeDynamic.String(): groupTypeDynamic,
	}},
}

// groupOrderColumns 是可排序字段（分组行数每租户 ≤ 1000，租户内排序）。
var groupOrderColumns = map[string]db.FilterColumn{
	"create_time":  {Name: "created_at", Kind: db.ColTime},
	"display_name": {Name: "display_name", Kind: db.ColText},
}

// defaultGroupOrder 是列表的默认排序：创建时间降序（tiebreak 为 id）。
var defaultGroupOrder = []listing.OrderField{{Field: "create_time", Desc: true}}

// sqlGroupHasDevice 是 device 过滤的条件：该设备是分组的成员（只有静态分组有成员行）。
const sqlGroupHasDevice = "EXISTS (SELECT 1 FROM device_group_member m WHERE m.tenant_id = device_group.tenant_id " +
	"AND m.group_id = device_group.id AND m.device_id = ?)"

// GroupRepo 实现 biz.GroupRepo。
type GroupRepo struct {
	d       *Data
	metrics *Metrics
}

var _ biz.GroupRepo = (*GroupRepo)(nil)

// NewGroupRepo 创建分组仓储；d 决定所用的连接池（北向为业务池，T6 的设备集合解析可绑定查询池），m 为 T1 的共享指标
// （成员上限的配额拒绝计数，可为 nil）。
func NewGroupRepo(d *Data, m *Metrics) *GroupRepo { return &GroupRepo{d: d, metrics: m} }

// GetGroup 实现 biz.GroupRepo。
func (r *GroupRepo) GetGroup(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode) (*biz.DeviceGroup, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	sql := "SELECT " + strings.Join(groupColumns, ", ") +
		" FROM device_group WHERE tenant_id = ? AND id = ? AND deleted_at IS NULL"
	switch lock {
	case biz.LockNone:
	case biz.LockUpdate:
		sql += " FOR UPDATE"
	default:
		return nil, fmt.Errorf("device: 未知的行锁模式 %d", lock)
	}
	var rows []groupModel
	if err := tx.Raw(sql, tenantID, id).Scan(&rows).Error; err != nil {
		return nil, wrap("读取分组", err)
	}
	if len(rows) == 0 {
		return nil, biz.GroupNotFound(id)
	}
	return groupFromModel(&rows[0])
}

// filtered 返回按条件约束的未删除分组查询。
func (r *GroupRepo) filtered(ctx context.Context, tenantID uuid.UUID, q biz.GroupQuery) (*gorm.DB, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	base := tx.Model(&groupModel{}).Where("tenant_id = ? AND deleted_at IS NULL", tenantID)
	for _, id := range q.DeviceIDs {
		base = base.Where(sqlGroupHasDevice, id)
	}
	return db.ApplyFilter(base, q.Filter, groupFilterColumns)
}

// ListGroups 实现 biz.GroupRepo。
func (r *GroupRepo) ListGroups(ctx context.Context, tenantID uuid.UUID, q biz.GroupQuery) ([]*biz.DeviceGroup, error) {
	base, err := r.filtered(ctx, tenantID, q)
	if err != nil {
		return nil, err
	}
	base, err = db.ApplyOrder(base.Select(groupColumns), q.OrderBy, groupOrderColumns, defaultGroupOrder, "id")
	if err != nil {
		return nil, err
	}
	var rows []groupModel
	if err := db.ApplyPage(base, q.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出分组", err)
	}
	out := make([]*biz.DeviceGroup, 0, len(rows))
	for i := range rows {
		g, err := groupFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, nil
}

// CountGroups 实现 biz.GroupRepo。
func (r *GroupRepo) CountGroups(ctx context.Context, tenantID uuid.UUID, q biz.GroupQuery) (int64, error) {
	base, err := r.filtered(ctx, tenantID, q)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := base.Count(&n).Error; err != nil {
		return 0, wrap("统计分组", err)
	}
	return n, nil
}

// InsertGroup 实现 biz.GroupRepo（同名用 ON CONFLICT … DO NOTHING 判定，重复部分唯一索引的谓词，PG-33）。
func (r *GroupRepo) InsertGroup(ctx context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	row, err := groupToModel(g)
	if err != nil {
		return nil, err
	}
	now := storedNow(r.d)
	row.CreatedAt, row.UpdatedAt, row.MemberCount = now, now, 0
	var ids []uuid.UUID
	err = tx.Raw(`INSERT INTO device_group (id, tenant_id, display_name, description, type, filter, member_count,
member_count_v2, revision, created_at, updated_at, created_by, updated_by)
VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, ?, ?)
ON CONFLICT (tenant_id, display_name) WHERE deleted_at IS NULL DO NOTHING RETURNING id`,
		row.ID, row.TenantID, row.DisplayName, row.Description, row.Type, row.Filter, row.Revision, row.CreatedAt,
		row.UpdatedAt, row.CreatedBy, row.UpdatedBy).Scan(&ids).Error
	if err != nil {
		return nil, wrap("创建分组", err)
	}
	if len(ids) == 0 {
		return nil, biz.ErrDeviceGroupNameDuplicated.WithMetadata("display_name", g.DisplayName)
	}
	return groupFromModel(&row)
}

// UpdateGroup 实现 biz.GroupRepo。
func (r *GroupRepo) UpdateGroup(ctx context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) {
	row, err := groupToModel(g)
	if err != nil {
		return nil, err
	}
	out, err := r.update(ctx, g.TenantID, g.ID, map[string]any{
		"display_name": row.DisplayName, "description": row.Description, "filter": row.Filter,
		"member_count_v2": gorm.Expr("member_count"),
	}, "更新分组")
	if db.IsUniqueViolation(err, constraintGroupDisplayName) {
		return nil, biz.ErrDeviceGroupNameDuplicated.WithMetadata("display_name", g.DisplayName)
	}
	return out, err
}

// update 更新未删除分组的列并 revision + 1、记录 updated_at / updated_by，返回更新后的分组。驱动错误原样返回（调用方据此
// 判定唯一冲突，再经 wrap 包装）。
func (r *GroupRepo) update(ctx context.Context, tenantID, id uuid.UUID, cols map[string]any, op string,
) (*biz.DeviceGroup, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	cols["revision"] = gorm.Expr("revision + 1")
	cols["updated_at"] = storedNow(r.d)
	cols["updated_by"] = biz.CreatedBy(ctx)
	var row groupModel
	res := tx.Model(&row).Clauses(returning(groupColumns...)).
		Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).Updates(cols)
	if db.IsUniqueViolation(res.Error, constraintGroupDisplayName) {
		return nil, res.Error
	}
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.GroupNotFound(id)
	}
	return groupFromModel(&row)
}

// DeleteGroup 实现 biz.GroupRepo（调用方已对分组行 FOR UPDATE）。
func (r *GroupRepo) DeleteGroup(ctx context.Context, tenantID, id uuid.UUID) (*biz.DeviceGroup, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	for {
		res := tx.Exec(`DELETE FROM device_group_member WHERE id IN (
  SELECT id FROM device_group_member WHERE tenant_id = ? AND group_id = ? LIMIT ?)`, tenantID, id,
			groupMemberDeleteBatch)
		if res.Error != nil {
			return nil, wrap("删除分组成员", res.Error)
		}
		if res.RowsAffected < groupMemberDeleteBatch {
			break
		}
	}
	return r.update(ctx, tenantID, id, map[string]any{
		"deleted_at": r.d.now(), "member_count": 0, "member_count_v2": 0,
	}, "删除分组")
}

// DeviceOwners 实现 biz.GroupRepo（加锁时按 id 排序 FOR KEY SHARE；READ COMMITTED 下等到删除设备的事务提交后按最新的行
// 复核 deleted_at IS NULL，已删除的设备不在结果中）。
func (r *GroupRepo) DeviceOwners(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, lock bool,
) (map[uuid.UUID]biz.Owner, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	sql := "SELECT id, org_id, created_by FROM device WHERE tenant_id = ? AND id = ANY(?) AND deleted_at IS NULL " +
		"ORDER BY id"
	if lock {
		sql += " FOR KEY SHARE"
	}
	var rows []struct {
		ID        uuid.UUID
		OrgID     *uuid.UUID
		CreatedBy string
	}
	if err := tx.Raw(sql, tenantID, db.Array(ids)).Scan(&rows).Error; err != nil {
		return nil, wrap("读取设备归属", err)
	}
	out := make(map[uuid.UUID]biz.Owner, len(rows))
	for _, row := range rows {
		out[row.ID] = biz.Owner{TenantID: tenantID, OrgID: derefUUID(row.OrgID), CreatedBy: row.CreatedBy}
	}
	return out, nil
}

// AddMembers 实现 biz.GroupRepo（成员行按设备 id 排序写入；member_count 在已锁定的分组行上条件更新）。
func (r *GroupRepo) AddMembers(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID, limit int,
) ([]uuid.UUID, int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, 0, err
	}
	sorted := slices.Clone(deviceIDs)
	slices.SortFunc(sorted, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	ids := make([]uuid.UUID, len(sorted))
	for i := range ids {
		ids[i] = r.d.ids.New()
	}
	now, by := storedNow(r.d), biz.CreatedBy(ctx)
	var added []uuid.UUID
	err = tx.Raw(`INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_at, updated_at,
created_by, updated_by)
SELECT u.id, ?, ?, u.device_id, ?, ?, ?, ? FROM unnest(?::uuid[], ?::uuid[]) WITH ORDINALITY AS u(id, device_id, n)
ORDER BY u.n
ON CONFLICT (tenant_id, group_id, device_id) DO NOTHING RETURNING device_id`,
		tenantID, groupID, now, now, by, by, db.Array(ids), db.Array(sorted)).Scan(&added).Error
	if err != nil {
		return nil, 0, wrap("加入分组成员", err)
	}
	if len(added) == 0 {
		count, err := r.memberCount(tx, tenantID, groupID)
		return nil, count, err
	}
	var counts []int64
	err = tx.Raw(`UPDATE device_group SET member_count = member_count + ?, member_count_v2 = member_count + ?
WHERE tenant_id = ? AND id = ? AND member_count + ? <= ? RETURNING member_count`,
		len(added), len(added), tenantID, groupID, len(added), limit).
		Scan(&counts).Error
	if err != nil {
		return nil, 0, wrap("增加分组成员数", err)
	}
	if len(counts) == 0 {
		r.metrics.QuotaRejected(biz.QuotaDevicesPerStaticGroup)
		return nil, 0, biz.QuotaExceeded(biz.QuotaDevicesPerStaticGroup)
	}
	return added, counts[0], nil
}

// RemoveMembers 实现 biz.GroupRepo。
func (r *GroupRepo) RemoveMembers(ctx context.Context, tenantID, groupID uuid.UUID, deviceIDs []uuid.UUID,
) ([]uuid.UUID, int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, 0, err
	}
	var removed []uuid.UUID
	err = tx.Raw(`DELETE FROM device_group_member WHERE tenant_id = ? AND group_id = ? AND device_id = ANY(?)
RETURNING device_id`, tenantID, groupID, db.Array(deviceIDs)).Scan(&removed).Error
	if err != nil {
		return nil, 0, wrap("移除分组成员", err)
	}
	if len(removed) == 0 {
		count, err := r.memberCount(tx, tenantID, groupID)
		return nil, count, err
	}
	var counts []int64
	err = tx.Raw(`UPDATE device_group SET member_count = member_count - ?, member_count_v2 = member_count - ?
WHERE tenant_id = ? AND id = ? AND member_count >= ? RETURNING member_count`,
		len(removed), len(removed), tenantID, groupID, len(removed)).Scan(&counts).Error
	if err != nil {
		return nil, 0, wrap("减少分组成员数", err)
	}
	if len(counts) == 0 {
		return nil, 0, errorx.Internal(errorx.ReasonInternal, "分组成员数不足，与成员表不一致").
			WithMetadata("device_group", biz.DeviceGroupResourceName(groupID))
	}
	return removed, counts[0], nil
}

// memberCount 读取分组当前的成员数（没有成员变化时的响应）。
func (r *GroupRepo) memberCount(tx *gorm.DB, tenantID, groupID uuid.UUID) (int64, error) {
	var counts []int64
	err := tx.Raw(`SELECT member_count FROM device_group WHERE tenant_id = ? AND id = ? AND deleted_at IS NULL`,
		tenantID, groupID).Scan(&counts).Error
	if err != nil {
		return 0, wrap("读取分组成员数", err)
	}
	if len(counts) == 0 {
		return 0, biz.GroupNotFound(groupID)
	}
	return counts[0], nil
}

// groupToModel 把分组转换为模型（不含时间与 deleted_at）。
func groupToModel(g *biz.DeviceGroup) (groupModel, error) {
	row := groupModel{
		ID: g.ID, TenantID: g.TenantID, DisplayName: g.DisplayName, Description: g.Description, Revision: g.Revision,
		CreatedBy: g.CreatedBy, UpdatedBy: g.UpdatedBy,
	}
	switch g.Type {
	case biz.GroupTypeStatic:
		row.Type = groupTypeStatic
	case biz.GroupTypeDynamic:
		row.Type = groupTypeDynamic
		filter := g.Filter
		row.Filter = &filter
	default:
		return groupModel{}, fmt.Errorf("device: 分组 %s 的类型 %d 非法", g.ID, g.Type)
	}
	return row, nil
}

// groupFromModel 把模型转换为分组。
func groupFromModel(row *groupModel) (*biz.DeviceGroup, error) {
	g := &biz.DeviceGroup{
		ID: row.ID, TenantID: row.TenantID, DisplayName: row.DisplayName, Description: row.Description,
		MemberCount: int64(row.MemberCount), Revision: row.Revision, CreatedAt: row.CreatedAt.UTC(),
		UpdatedAt: row.UpdatedAt.UTC(), CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy,
	}
	switch row.Type {
	case groupTypeStatic:
		g.Type = biz.GroupTypeStatic
	case groupTypeDynamic:
		g.Type, g.Filter = biz.GroupTypeDynamic, deref(row.Filter)
	default:
		return nil, fmt.Errorf("device: 分组 %s 的类型 %q 非法", row.ID, row.Type)
	}
	return g, nil
}
