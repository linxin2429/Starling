package data

import (
	"context"
	"database/sql"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备集合解析的范围查询（设计第 6.11、8.6 节）：条件 = 租户 AND 未删除 AND 数据范围 AND 目标条件。DSL 目标与动态分组
// 复用列表的条件组装（deviceWhere）与 describe-exec 执行（nativeQuery），按 (created_at, id) 升序走
// idx_device_tenant_id_created_at_id 的键集；静态分组按成员表 (group_id, device_id) 走 uk_device_group_member_… 的键集，
// 逐行以设备主键回表；ID 与名称列表每页一次批量读取。

// TargetRepo 实现 biz.TargetRepo。
type TargetRepo struct{ d *Data }

var _ biz.TargetRepo = (*TargetRepo)(nil)

// NewTargetRepo 创建设备集合仓储；d 须与调用方所用 Transactor 绑定同一个连接池（查询池）。
func NewTargetRepo(d *Data) *TargetRepo { return &TargetRepo{d: d} }

// targetColumns 是设备集合读取的列。
const targetColumns = "d.id, d.product_id, d.created_at, d.name, NOT d.enabled AS disabled"

// 额外状态只用于明确复核。连接记录缺席与状态损坏必须可区分。
const (
	stateColumns = ", c.state AS conn_state, c.epoch, c.change_time"
	stateJoin    = " LEFT JOIN device_connectivity c ON c.tenant_id = d.tenant_id AND c.device_id = d.id"
)

// targetsSQL 返回 DSL 目标与动态分组一页的 SQL（? 占位符）与参数。
func targetsSQL(tenantID uuid.UUID, filter *biz.DeviceFilter, scope authz.ScopeFilter, after *biz.DeviceCursor,
	limit int32,
) (string, []any, error) {
	where, args, err := deviceWhere(tenantID, filter, scope)
	if err != nil {
		return "", nil, err
	}
	if after != nil {
		where += " AND (d.created_at, d.id) > (?, ?)"
		args = append(args, after.CreatedAt.UTC(), after.ID)
	}
	return "SELECT " + targetColumns + " FROM device d WHERE " + where +
		" ORDER BY d.created_at, d.id LIMIT ?", append(args, limit), nil
}

// memberTargetsSQL 返回静态分组一页的 SQL 与参数：成员表按 (tenant_id, group_id, device_id) 键集，设备按主键回表后
// 排除已删除与不在范围内的设备。
func memberTargetsSQL(tenantID, groupID uuid.UUID, scope authz.ScopeFilter, after uuid.UUID, limit int32,
) (string, []any, error) {
	sc, err := scopeCondition(scope)
	if err != nil {
		return "", nil, err
	}
	query := "SELECT " + targetColumns + " FROM device_group_member m JOIN device d ON d.tenant_id = m.tenant_id" +
		" AND d.id = m.device_id WHERE m.tenant_id = ? AND m.group_id = ? AND m.device_id > ?" +
		" AND d.deleted_at IS NULL AND (" + sc.SQL + ") ORDER BY m.device_id LIMIT ?"
	args := append(append([]any{tenantID, groupID, after}, sc.Args...), limit)
	return query, args, nil
}

// idTargetsSQL 返回按设备 ID 批量读取的 SQL 与参数（设备主键）。
func idTargetsSQL(tenantID uuid.UUID, ids []uuid.UUID, scope authz.ScopeFilter) (string, []any, error) {
	sc, err := scopeCondition(scope)
	if err != nil {
		return "", nil, err
	}
	query := "SELECT " + targetColumns + " FROM device d WHERE d.tenant_id = ? AND d.id = ANY(?)" +
		" AND d.deleted_at IS NULL AND (" + sc.SQL + ")"
	return query, append([]any{tenantID, db.Array(ids)}, sc.Args...), nil
}

// nameTargetsSQL 返回按产品与设备名批量读取的 SQL 与参数（uk_device_tenant_id_product_id_name）。
func nameTargetsSQL(tenantID, productID uuid.UUID, names []string, scope authz.ScopeFilter,
) (string, []any, error) {
	sc, err := scopeCondition(scope)
	if err != nil {
		return "", nil, err
	}
	query := "SELECT " + targetColumns + " FROM device d WHERE d.tenant_id = ? AND d.product_id = ?" +
		" AND d.name = ANY(?) AND d.deleted_at IS NULL AND (" + sc.SQL + ")"
	return query, append([]any{tenantID, productID, db.Array(names)}, sc.Args...), nil
}

// ListTargets 实现 biz.TargetRepo。
func (r *TargetRepo) ListTargets(ctx context.Context, tenantID uuid.UUID, filter *biz.DeviceFilter,
	scope authz.ScopeFilter, after *biz.DeviceCursor, limit int32,
) ([]biz.DeviceTarget, error) {
	query, args, err := targetsSQL(tenantID, filter, scope, after, limit)
	if err != nil {
		return nil, err
	}
	return r.list(ctx, "解析设备集合", query, args, limit)
}

// ListGroupMembers 实现 biz.TargetRepo。
func (r *TargetRepo) ListGroupMembers(ctx context.Context, tenantID, groupID uuid.UUID, scope authz.ScopeFilter,
	after uuid.UUID, limit int32,
) ([]biz.DeviceTarget, error) {
	query, args, err := memberTargetsSQL(tenantID, groupID, scope, after, limit)
	if err != nil {
		return nil, err
	}
	return r.list(ctx, "解析静态分组的设备", query, args, limit)
}

// list 在事务连接上以 describe-exec 执行键集查询并按顺序扫描（每次按实际取值规划，与 EXPLAIN 一致）。
func (r *TargetRepo) list(ctx context.Context, op, query string, args []any, limit int32,
) ([]biz.DeviceTarget, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := nativeQuery(ctx, tx, query, args)
	if err != nil {
		return nil, wrap(op, err)
	}
	defer func() { _ = rows.Close() }()
	out := make([]biz.DeviceTarget, 0, limit)
	for rows.Next() {
		t, err := scanTarget(rows)
		if err != nil {
			return nil, wrap(op, err)
		}
		out = append(out, t)
	}
	return out, wrap(op, rows.Err())
}

// scanTarget 扫描一行 (id, product_id, created_at, name, disabled)。
func scanTarget(rows *sql.Rows) (biz.DeviceTarget, error) {
	var t biz.DeviceTarget
	err := rows.Scan(&t.DeviceID, &t.ProductID, &t.CreatedAt, &t.DeviceName, &t.Disabled)
	return t, err
}

// targetRow 是批量读取的一行。
type targetRow struct {
	ID         uuid.UUID  `gorm:"column:id"`
	ProductID  uuid.UUID  `gorm:"column:product_id"`
	CreatedAt  time.Time  `gorm:"column:created_at"`
	Name       string     `gorm:"column:name"`
	Disabled   bool       `gorm:"column:disabled"`
	ConnState  *string    `gorm:"column:conn_state"`
	Epoch      *int64     `gorm:"column:epoch"`
	ChangeTime *time.Time `gorm:"column:change_time"`
}

func (row *targetRow) target() biz.DeviceTarget {
	return biz.DeviceTarget{
		DeviceID: row.ID, ProductID: row.ProductID, DeviceName: row.Name, CreatedAt: row.CreatedAt,
		Disabled: row.Disabled,
	}
}

// batch 在事务内执行批量读取。
func (r *TargetRepo) batch(ctx context.Context, op, query string, args []any) ([]targetRow, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []targetRow
	if err := tx.Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, wrap(op, err)
	}
	return rows, nil
}

// DevicesByIDs 实现 biz.TargetRepo。
func (r *TargetRepo) DevicesByIDs(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, scope authz.ScopeFilter,
) (map[uuid.UUID]biz.DeviceTarget, error) {
	query, args, err := idTargetsSQL(tenantID, ids, scope)
	if err != nil {
		return nil, err
	}
	rows, err := r.batch(ctx, "按设备 ID 解析设备集合", query, args)
	if err != nil {
		return nil, err
	}
	out := make(map[uuid.UUID]biz.DeviceTarget, len(rows))
	for i := range rows {
		out[rows[i].ID] = rows[i].target()
	}
	return out, nil
}

// proofState 将左联的三列转换为最小状态投影，部分空值或非法状态按未知处理。
func proofState(state *string, epoch *int64, change *time.Time) (*biz.Connectivity, error) {
	if state == nil && epoch == nil && change == nil {
		return &biz.Connectivity{}, nil
	}
	if state == nil || epoch == nil || change == nil || *epoch <= 0 || change.IsZero() ||
		biz.ConnState(*state).Rank() == 0 {
		return nil, biz.ErrUnavailable.WithMetadata("cause", "connectivity_incomplete")
	}
	return &biz.Connectivity{State: biz.ConnState(*state), Epoch: *epoch, ChangeTime: change.UTC()}, nil
}

// ConnectedTargets 实现 biz.TargetRepo，并仅为可见设备提供连接证明。
func (r *TargetRepo) ConnectedTargets(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID,
	scope authz.ScopeFilter,
) (
	map[uuid.UUID]biz.DeviceTarget, error,
) {
	sc, err := scopeCondition(scope)
	if err != nil {
		return nil, err
	}
	query := "SELECT " + targetColumns + stateColumns + " FROM device d" + stateJoin +
		" WHERE d.tenant_id = ? AND d.id = ANY(?) AND d.deleted_at IS NULL AND (" + sc.SQL + ")"
	args := append([]any{tenantID, db.Array(ids)}, sc.Args...)
	rows, err := r.batch(ctx, "读取可见设备与连接状态", query, args)
	if err != nil {
		return nil, err
	}
	out := make(map[uuid.UUID]biz.DeviceTarget, len(rows))
	for i := range rows {
		row := &rows[i]
		d := row.target()
		d.Connectivity, err = proofState(row.ConnState, row.Epoch, row.ChangeTime)
		if err != nil {
			return nil, err
		}
		out[row.ID] = d
	}
	return out, nil
}

// DevicesByNames 实现 biz.TargetRepo。
func (r *TargetRepo) DevicesByNames(ctx context.Context, tenantID, productID uuid.UUID, names []string,
	scope authz.ScopeFilter,
) (map[string]biz.DeviceTarget, error) {
	query, args, err := nameTargetsSQL(tenantID, productID, names, scope)
	if err != nil {
		return nil, err
	}
	rows, err := r.batch(ctx, "按设备名解析设备集合", query, args)
	if err != nil {
		return nil, err
	}
	out := make(map[string]biz.DeviceTarget, len(rows))
	for i := range rows {
		out[rows[i].Name] = rows[i].target()
	}
	return out, nil
}
