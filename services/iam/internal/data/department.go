package data

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// constraintDepartmentName 是同级部门显示名的唯一约束。
const constraintDepartmentName = "uk_department_tenant_id_parent_id_display_name"

// departmentColumns 是读取与 RETURNING 共用的列。双写期只从原列读取排序号。
var departmentColumns = []string{
	"id", "tenant_id", "parent_id", "kind", "display_name", "sort_order", "leader_user_id", "path", "depth",
	"revision", "created_at", "updated_at", "created_by", "updated_by",
}

// departmentSelect 是 departmentColumns 的 SQL 列表（Raw 语句使用）。
const departmentSelect = "id, tenant_id, parent_id, kind, display_name, sort_order, leader_user_id, path, depth, " +
	"revision, created_at, updated_at, created_by, updated_by"

// departmentListColumns 是部门列表的过滤与排序白名单（API 字段 → 列）。parent 过滤由 parentCondition 单独处理
// （空串表示根部门，只支持 = 与 !=），不参与排序。
var departmentListColumns = map[string]db.FilterColumn{
	"display_name": {Name: "display_name", Kind: db.ColText},
	"kind": {Name: "kind", Kind: db.ColText, Values: map[string]string{
		string(biz.DepartmentKindDepartment): string(biz.DepartmentKindDepartment),
		string(biz.DepartmentKindCustomer):   string(biz.DepartmentKindCustomer),
	}},
	"depth":       {Name: "depth", Kind: db.ColInt},
	"sort_order":  {Name: "sort_order", Kind: db.ColInt},
	"create_time": {Name: "created_at", Kind: db.ColTime},
}

// departmentDefaultOrder 是部门列表的默认排序。
var departmentDefaultOrder = []listing.OrderField{{Field: "depth"}, {Field: "sort_order"}, {Field: "display_name"}}

// subtreeMaxDepthSQL 求以 path 为根的子树的最大层级。参数：租户、下界、上界。
const subtreeMaxDepthSQL = `SELECT COALESCE(max(depth), 0) AS max_depth
FROM department
WHERE tenant_id = ? AND path >= ? AND path < ?`

// moveDepartmentSQL 用一条 UPDATE 改写整棵子树的 path 前缀与 depth；parent_id、revision、updated_at / updated_by
// 只对被移动的部门自身修改。CTE 只返回自身的新值。参数依次见 MoveDepartment。
const moveDepartmentSQL = `WITH moved AS (
    UPDATE department SET
        path = ? || substr(path, ?),
        depth = depth + ?,
        parent_id = CASE WHEN id = ? THEN CAST(? AS uuid) ELSE parent_id END,
        revision = CASE WHEN id = ? THEN revision + 1 ELSE revision END,
        updated_at = CASE WHEN id = ? THEN CAST(? AS timestamptz) ELSE updated_at END,
        updated_by = CASE WHEN id = ? THEN CAST(? AS text) ELSE updated_by END
    WHERE tenant_id = ? AND path >= ? AND path < ?
    RETURNING ` + departmentSelect + `
)
SELECT ` + departmentSelect + ` FROM moved WHERE id = ?`

// deleteRoleDepartmentRefsSQL 删除引用部门的 role_department 行，同一语句对受影响角色 revision + 1（自定义部门
// 属于角色的表示，etag 随之变化）并返回其编码（升序；角色行只更新一次，编码在租户内唯一）。
// 参数：租户、部门、更新时间、操作者、租户。
const deleteRoleDepartmentRefsSQL = `WITH removed AS (
    DELETE FROM role_department WHERE tenant_id = ? AND department_id = ? RETURNING role_id
), bumped AS (
    UPDATE role SET revision = revision + 1, updated_at = ?, updated_by = ?
    WHERE tenant_id = ? AND id IN (SELECT role_id FROM removed)
    RETURNING code
)
SELECT code FROM bumped ORDER BY code`

// DepartmentRepo 实现 biz.DepartmentRepo。全部方法只在 Transactor 的事务内工作（行锁只在事务内有效）。
type DepartmentRepo struct{ d *Data }

var _ biz.DepartmentRepo = (*DepartmentRepo)(nil)

// NewDepartmentRepo 创建部门仓储。
func NewDepartmentRepo(d *Data) *DepartmentRepo { return &DepartmentRepo{d: d} }

// lockingFor 把 biz.LockMode 映射为行锁子句；LockNone 返回 nil。
func lockingFor(mode biz.LockMode) (clause.Expression, error) {
	switch mode {
	case biz.LockNone:
		return nil, nil
	case biz.LockKeyShare:
		return clause.Locking{Strength: "KEY SHARE"}, nil
	case biz.LockShare:
		return clause.Locking{Strength: clause.LockingStrengthShare}, nil
	case biz.LockUpdate:
		return clause.Locking{Strength: clause.LockingStrengthUpdate}, nil
	default:
		return nil, fmt.Errorf("未知的行锁模式 %d", mode)
	}
}

// withLock 按 mode 给查询追加行锁子句。
func withLock(q *gorm.DB, mode biz.LockMode) (*gorm.DB, error) {
	lock, err := lockingFor(mode)
	if err != nil || lock == nil {
		return q, err
	}
	return q.Clauses(lock), nil
}

func departmentFromRow(row *departmentModel) *biz.Department {
	return &biz.Department{
		ID: row.ID, TenantID: row.TenantID, ParentID: deref(row.ParentID), Kind: biz.DepartmentKind(row.Kind),
		DisplayName: row.DisplayName, SortOrder: row.SortOrder, LeaderUserID: deref(row.LeaderUserID),
		Path: row.Path, Depth: int(row.Depth), Revision: row.Revision, CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt, CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy,
	}
}

func departmentsFromRows(rows []departmentModel) []*biz.Department {
	out := make([]*biz.Department, len(rows))
	for i := range rows {
		out[i] = departmentFromRow(&rows[i])
	}
	return out
}

// departmentDepth 把层级转换为 smallint 列的值；超出范围时取边界值，由 ck_department_depth 拒绝写入
// （调用方已校验层级上限，这里只防止溢出回绕）。
func departmentDepth(v int) int16 {
	switch {
	case v > math.MaxInt16:
		return math.MaxInt16
	case v < math.MinInt16:
		return math.MinInt16
	default:
		return int16(v)
	}
}

// nullableID 把 uuid.Nil 映射为 NULL。
func nullableID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

// GetDepartment 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) GetDepartment(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode,
) (*biz.Department, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := withLock(tx.Select(departmentColumns).Where("tenant_id = ? AND id = ?", tenantID, id), lock)
	if err != nil {
		return nil, err
	}
	var row departmentModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrDepartmentNotFound.WithMetadata("department_id", id.String())
	}
	if err != nil {
		return nil, wrap("读取部门", err)
	}
	return departmentFromRow(&row), nil
}

// GetDepartments 实现 biz.DepartmentRepo：ORDER BY id 使行锁按 ID 升序获取。
func (r *DepartmentRepo) GetDepartments(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID,
	lock biz.LockMode,
) ([]*biz.Department, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := withLock(tx.Select(departmentColumns).
		Where("tenant_id = ? AND id = ANY(?)", tenantID, db.Array(ids)).Order("id"), lock)
	if err != nil {
		return nil, err
	}
	var rows []departmentModel
	if err := q.Find(&rows).Error; err != nil {
		return nil, wrap("批量读取部门", err)
	}
	return departmentsFromRows(rows), nil
}

// parentCondition 把 parent 过滤条件翻译为 SQL 条件：空串表示根部门（parent_id 为 NULL），只支持 = 与 !=；
// != 用 IS DISTINCT FROM，根部门的上级（空串）不等于任何部门 ID。
func parentCondition(c listing.FilterCondition) (string, []any, error) {
	if c.Prefix {
		return "", nil, biz.InvalidField("filter", "字段 parent 不支持通配")
	}
	if c.Op != listing.OpEq && c.Op != listing.OpNe {
		return "", nil, biz.InvalidField("filter", "字段 parent 只支持 = 与 !=")
	}
	if c.Value == "" {
		if c.Op == listing.OpEq {
			return "parent_id IS NULL", nil, nil
		}
		return "parent_id IS NOT NULL", nil, nil
	}
	id, err := uuid.Parse(c.Value)
	if err != nil {
		return "", nil, biz.InvalidField("filter", "字段 parent 的取值非法")
	}
	if c.Op == listing.OpEq {
		return "parent_id = ?", []any{id}, nil
	}
	return "parent_id IS DISTINCT FROM ?", []any{id}, nil
}

// filtered 返回带租户与过滤条件的部门查询；过滤非法时返回 INVALID_ARGUMENT。
func filtered(tx *gorm.DB, tenantID uuid.UUID, filter []listing.FilterCondition) (*gorm.DB, error) {
	q := tx.Model(&departmentModel{}).Where("tenant_id = ?", tenantID)
	var rest []listing.FilterCondition
	for _, c := range filter {
		if c.Field != "parent" {
			rest = append(rest, c)
			continue
		}
		cond, args, err := parentCondition(c)
		if err != nil {
			return nil, err
		}
		q = q.Where(cond, args...)
	}
	return db.ApplyFilter(q, rest, departmentListColumns)
}

// visible 给查询追加可见性约束；ok 为 false 表示约束不允许看到任何部门（调用方直接返回空）。
// 调用方须先完成过滤与排序的校验，使非法参数对任何数据范围的调用方都报错。
func visible(tx, q *gorm.DB, tenantID uuid.UUID, scope biz.OrgScope) (*gorm.DB, bool, error) {
	if scope.MatchesNothing() {
		return nil, false, nil
	}
	if scope.All {
		return q, true, nil
	}
	cond, err := scopeCondition(tx, tenantID, scope)
	if err != nil || cond == nil {
		return nil, false, err
	}
	return q.Where(*cond), true, nil
}

// subtreeRootPaths 读取 ids 中现存部门的 path，去掉落在其他根子树内的根（其区间已被覆盖），按 path 升序返回。
// 不存在的 ID 被忽略。
func subtreeRootPaths(tx *gorm.DB, tenantID uuid.UUID, ids []uuid.UUID) ([]string, error) {
	var paths []string
	err := tx.Model(&departmentModel{}).Where("tenant_id = ? AND id = ANY(?)", tenantID, db.Array(ids)).
		Order("path").Pluck("path", &paths).Error
	if err != nil {
		return nil, err
	}
	out := paths[:0]
	for _, p := range paths {
		// 按 path 升序时，祖先排在其子孙之前，只需与最近保留的根比较。
		if len(out) > 0 && strings.HasPrefix(p, out[len(out)-1]) {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

// subtreeCondition 返回多棵子树区间的并集条件（各自为 path >= p AND path < SubtreeUpperBound(p)，以 OR 连接，
// 整体带括号）。paths 不能为空。用字面区间而不是与根部门 JOIN：参数化的区间让规划器按实际选择率走
// idx_department_tenant_id_path（JOIN 时区间选择率无法估计，5000 个部门规模下退化为顺序扫描）。
func subtreeCondition(paths []string) (string, []any) {
	parts := make([]string, len(paths))
	vars := make([]any, 0, 2*len(paths))
	for i, p := range paths {
		parts[i] = "(path >= ? AND path < ?)"
		vars = append(vars, p, biz.SubtreeUpperBound(p))
	}
	return "(" + strings.Join(parts, " OR ") + ")", vars
}

// expandSubtreesQuery 返回展开子树的查询与参数（一条查询，结果去重、按 ID 升序，多取 1 行用于判定超限）。
func expandSubtreesQuery(tenantID uuid.UUID, paths []string, limit int) (string, []any) {
	cond, vars := subtreeCondition(paths)
	args := append([]any{tenantID}, vars...)
	return "SELECT id FROM department WHERE tenant_id = ? AND " + cond + " ORDER BY id LIMIT ?", append(args, limit+1)
}

// scopeCondition 把 OrgScope 翻译为一个带括号的 OR 条件：子树根先经主键取 path，再展开为区间条件
// （不存在的根忽略）；没有任何可见条件时返回 nil。条件整体由本函数加括号，不使用 GORM 的 Or（单个 Or 条件
// 会被以 OR 拼接到前面的租户条件上）。
func scopeCondition(tx *gorm.DB, tenantID uuid.UUID, scope biz.OrgScope) (*clause.Expr, error) {
	var (
		parts []string
		vars  []any
	)
	if len(scope.SubtreeRoots) > 0 {
		paths, err := subtreeRootPaths(tx, tenantID, scope.SubtreeRoots)
		if err != nil {
			return nil, wrap("读取数据范围根部门", err)
		}
		if len(paths) > 0 {
			cond, args := subtreeCondition(paths)
			parts, vars = append(parts, cond), append(vars, args...)
		}
	}
	if len(scope.Departments) > 0 {
		parts = append(parts, "id = ANY(?)")
		vars = append(vars, db.Array(scope.Departments))
	}
	if scope.CreatedBy != "" {
		parts = append(parts, "created_by = ?")
		vars = append(vars, scope.CreatedBy)
	}
	if len(parts) == 0 {
		return nil, nil
	}
	return &clause.Expr{SQL: "(" + strings.Join(parts, " OR ") + ")", Vars: vars}, nil
}

// ListDepartments 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) ListDepartments(ctx context.Context, tenantID uuid.UUID, lq listing.Query,
	scope biz.OrgScope,
) ([]*biz.Department, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := filtered(tx, tenantID, lq.Filter)
	if err != nil {
		return nil, err
	}
	q, err = db.ApplyOrder(q.Select(departmentColumns), lq.OrderBy, departmentListColumns, departmentDefaultOrder,
		"id")
	if err != nil {
		return nil, err
	}
	q, ok, err := visible(tx, q, tenantID, scope)
	if err != nil || !ok {
		return nil, err
	}
	var rows []departmentModel
	if err := db.ApplyPage(q, lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出部门", err)
	}
	return departmentsFromRows(rows), nil
}

// CountDepartments 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) CountDepartments(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
	scope biz.OrgScope,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	q, err := filtered(tx, tenantID, filter)
	if err != nil {
		return 0, err
	}
	q, ok, err := visible(tx, q, tenantID, scope)
	if err != nil || !ok {
		return 0, err
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计部门", err)
	}
	return n, nil
}

// CountTenantDepartments 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) CountTenantDepartments(ctx context.Context, tenantID uuid.UUID) (int, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := tx.Model(&departmentModel{}).Where("tenant_id = ?", tenantID).Count(&n).Error; err != nil {
		return 0, wrap("统计租户部门数", err)
	}
	return int(n), nil
}

// SubtreeMaxDepth 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) SubtreeMaxDepth(ctx context.Context, tenantID uuid.UUID, path string) (int, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var maxDepth int64
	err = tx.Raw(subtreeMaxDepthSQL, tenantID, path, biz.SubtreeUpperBound(path)).Scan(&maxDepth).Error
	if err != nil {
		return 0, wrap("统计部门子树", err)
	}
	return int(maxDepth), nil
}

// ExpandSubtrees 实现 biz.DepartmentExpander：先按主键取根部门的 path（同一事务、同一快照），
// 再以一条查询按各根的区间并集展开；区间互不包含，结果天然不重复。
func (r *DepartmentRepo) ExpandSubtrees(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, limit int,
) ([]uuid.UUID, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	paths, err := subtreeRootPaths(tx, tenantID, ids)
	if err != nil {
		return nil, wrap("读取展开的根部门", err)
	}
	if len(paths) == 0 {
		return nil, nil
	}
	query, args := expandSubtreesQuery(tenantID, paths, limit)
	var out []uuid.UUID
	if err := tx.Raw(query, args...).Scan(&out).Error; err != nil {
		return nil, wrap("展开部门子树", err)
	}
	if len(out) > limit {
		return nil, biz.ErrDepartmentTreeInvalid.WithMetadata("limit", fmt.Sprint(limit))
	}
	return out, nil
}

// InsertDepartment 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) InsertDepartment(ctx context.Context, d *biz.Department) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	cols := append(slices.Clip(departmentColumns), "sort_order_v2")
	err = tx.Select(cols).Create(&departmentModel{
		ID: d.ID, TenantID: d.TenantID, ParentID: nullableID(d.ParentID), Kind: string(d.Kind),
		DisplayName: d.DisplayName, SortOrder: d.SortOrder, SortOrderV2: new(int64(d.SortOrder)),
		LeaderUserID: nullableID(d.LeaderUserID), Path: d.Path,
		Depth: departmentDepth(d.Depth), Revision: d.Revision,
		CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt, CreatedBy: d.CreatedBy, UpdatedBy: d.UpdatedBy,
	}).Error
	if db.IsUniqueViolation(err, constraintDepartmentName) {
		return biz.ErrDepartmentNameDuplicated.WithMetadata("display_name", d.DisplayName)
	}
	return wrap("创建部门", err)
}

// UpdateDepartment 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) UpdateDepartment(ctx context.Context, tenantID, id uuid.UUID, patch biz.DepartmentPatch,
) (*biz.Department, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	values := map[string]any{
		"revision": gorm.Expr("revision + 1"), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
	}
	if patch.DisplayName != nil {
		values["display_name"] = *patch.DisplayName
	}
	if patch.SortOrder != nil {
		values["sort_order"] = *patch.SortOrder
		values["sort_order_v2"] = int64(*patch.SortOrder)
	}
	if patch.LeaderUserID != nil {
		values["leader_user_id"] = nullableID(*patch.LeaderUserID)
	}
	var row departmentModel
	res := tx.Model(&row).Clauses(returning(departmentColumns...)).Where("tenant_id = ? AND id = ?", tenantID, id).
		Updates(values)
	if patch.DisplayName != nil && db.IsUniqueViolation(res.Error, constraintDepartmentName) {
		return nil, biz.ErrDepartmentNameDuplicated.WithMetadata("display_name", *patch.DisplayName)
	}
	if res.Error != nil {
		return nil, wrap("更新部门", res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.ErrDepartmentNotFound.WithMetadata("department_id", id.String())
	}
	return departmentFromRow(&row), nil
}

// MoveDepartment 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) MoveDepartment(ctx context.Context, tenantID, id, newParentID uuid.UUID, oldPath,
	newPath string, depthDelta int,
) (*biz.Department, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []departmentModel
	err = tx.Raw(moveDepartmentSQL,
		newPath, len(oldPath)+1, depthDelta,
		id, nullableID(newParentID),
		id,
		id, r.d.now(),
		id, biz.CreatedBy(ctx),
		tenantID, oldPath, biz.SubtreeUpperBound(oldPath),
		id).Scan(&rows).Error
	if db.IsUniqueViolation(err, constraintDepartmentName) {
		// 只有被移动部门自身的 parent_id 改变，冲突的必是它的显示名；metadata display_name 由 biz 补充。
		return nil, biz.ErrDepartmentNameDuplicated
	}
	if err != nil {
		return nil, wrap("移动部门", err)
	}
	if len(rows) == 0 {
		return nil, biz.ErrDepartmentNotFound.WithMetadata("department_id", id.String())
	}
	return departmentFromRow(&rows[0]), nil
}

// DeleteDepartment 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) DeleteDepartment(ctx context.Context, tenantID, id uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	res := tx.Where("tenant_id = ? AND id = ?", tenantID, id).Delete(&departmentModel{})
	if res.Error != nil {
		return wrap("删除部门", res.Error)
	}
	if res.RowsAffected == 0 {
		return biz.ErrDepartmentNotFound.WithMetadata("department_id", id.String())
	}
	return nil
}

// DeleteRoleDepartmentRefs 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) DeleteRoleDepartmentRefs(ctx context.Context, tenantID, departmentID uuid.UUID,
) ([]string, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var codes []string
	err = tx.Raw(deleteRoleDepartmentRefsSQL, tenantID, departmentID, r.d.now(), biz.CreatedBy(ctx), tenantID).
		Scan(&codes).Error
	if err != nil {
		return nil, wrap("清理角色的自定义部门", err)
	}
	return codes, nil
}

// existsQuery 在 ctx 的事务内执行 SELECT EXISTS 子查询（事务外返回 errNotInTx）。op 为错误说明。
func existsQuery(ctx context.Context, d *Data, op, query string, args ...any) (bool, error) {
	tx, err := d.tx(ctx)
	if err != nil {
		return false, err
	}
	var ok bool
	if err := tx.Raw("SELECT EXISTS ("+query+")", args...).Scan(&ok).Error; err != nil {
		return false, wrap(op, err)
	}
	return ok, nil
}

// HasChildren 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) HasChildren(ctx context.Context, tenantID, id uuid.UUID) (bool, error) {
	return existsQuery(ctx, r.d, "判断下级部门", "SELECT 1 FROM department WHERE tenant_id = ? AND parent_id = ?",
		tenantID, id)
}

// HasMembers 实现 biz.DepartmentRepo。
func (r *DepartmentRepo) HasMembers(ctx context.Context, tenantID, id uuid.UUID) (bool, error) {
	return existsQuery(ctx, r.d, "判断部门成员",
		"SELECT 1 FROM iam_user WHERE tenant_id = ? AND department_id = ? AND deleted_at IS NULL", tenantID, id)
}

// ClearLeader 实现 biz.DepartmentRepo：结果按 ID 升序（RETURNING 的顺序不确定）。
func (r *DepartmentRepo) ClearLeader(ctx context.Context, tenantID, userID uuid.UUID) ([]*biz.Department, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []departmentModel
	err = tx.Model(&rows).Clauses(returning(departmentColumns...)).
		Where("tenant_id = ? AND leader_user_id = ?", tenantID, userID).
		Updates(map[string]any{
			"leader_user_id": nil, "revision": gorm.Expr("revision + 1"), "updated_at": r.d.now(),
			"updated_by": biz.CreatedBy(ctx),
		}).Error
	if err != nil {
		return nil, wrap("清空部门负责人", err)
	}
	out := departmentsFromRows(rows)
	slices.SortFunc(out, func(a, b *biz.Department) int { return compareID(a.ID, b.ID) })
	return out, nil
}
