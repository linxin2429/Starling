package data

import (
	"context"
	"fmt"
	"net/netip"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// constraintAppName 是应用显示名的唯一约束（租户内唯一）。
const constraintAppName = "uk_app_tenant_id_display_name"

// appListColumns 是 ListApps / CountApps 的过滤字段白名单（PG-39）。
var appListColumns = map[string]db.FilterColumn{
	"state": {Name: "app.state", Kind: db.ColText, Values: map[string]string{
		"STATE_ACTIVE": string(biz.AppStateActive), "STATE_DISABLED": string(biz.AppStateDisabled),
	}},
	"display_name": {Name: "app.display_name", Kind: db.ColText},
}

// appOrderColumns 是可排序字段。
var appOrderColumns = map[string]db.FilterColumn{
	"create_time":  {Name: "app.created_at", Kind: db.ColTime},
	"display_name": appListColumns["display_name"],
}

// defaultAppOrder 是列表的默认排序：创建时间倒序（tiebreak 为 id）。
var defaultAppOrder = []listing.OrderField{{Field: "create_time", Desc: true}}

// AppRepo 实现 biz.AppRepo。全部方法只在 Transactor 的事务内工作（行锁只在事务内有效，RLS 依赖事务内的租户设置）。
type AppRepo struct{ d *Data }

var _ biz.AppRepo = (*AppRepo)(nil)

// NewAppRepo 创建应用仓储。
func NewAppRepo(d *Data) *AppRepo { return &AppRepo{d: d} }

// GetApp 实现 biz.AppRepo。
func (r *AppRepo) GetApp(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode) (*biz.App, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := withLock(tx.Select(appColumns).Where("tenant_id = ? AND id = ?", tenantID, id), lock)
	if err != nil {
		return nil, err
	}
	var row appModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, appNotFound(id)
	}
	if err != nil {
		return nil, wrap("读取应用", err)
	}
	return appFromModel(&row)
}

// scopedApps 构造应用查询：租户、过滤条件与可见性约束。过滤条件先于 scope 校验，使非法输入的结果不取决于调用方的
// 数据范围；scope 不允许看到任何数据时 ok 为 false，返回的查询不含 scope 条件，调用方不得执行。
// 部门类约束按负责人（未删除用户）的所属部门判定，与 UserRepo.scopedUsers 的子树条件相同；SELF 按 app.created_by。
func (r *AppRepo) scopedApps(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
	scope biz.OrgScope,
) (q *gorm.DB, ok bool, err error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, false, err
	}
	q = tx.Model(&appModel{}).Where("app.tenant_id = ?", tenantID)
	q, err = db.ApplyFilter(q, filter, appListColumns)
	if err != nil {
		return nil, false, err
	}
	if scope.MatchesNothing() {
		return q, false, nil
	}
	if !scope.All {
		var conds []string
		var args []any
		var deptConds []string
		var deptArgs []any
		if len(scope.SubtreeRoots) > 0 {
			deptConds = append(deptConds, userSubtreeCondition)
			deptArgs = append(deptArgs, tenantID, db.Array(scope.SubtreeRoots), tenantID)
		}
		if len(scope.Departments) > 0 {
			deptConds = append(deptConds, "iam_user.department_id = ANY(?)")
			deptArgs = append(deptArgs, db.Array(scope.Departments))
		}
		if len(deptConds) > 0 {
			conds = append(conds, `app.owner_user_id IN (SELECT iam_user.id FROM iam_user
WHERE iam_user.tenant_id = ? AND iam_user.deleted_at IS NULL AND (`+strings.Join(deptConds, " OR ")+`))`)
			args = append(append(args, tenantID), deptArgs...)
		}
		if scope.CreatedBy != "" {
			conds = append(conds, "app.created_by = ?")
			args = append(args, scope.CreatedBy)
		}
		q = q.Where("("+strings.Join(conds, " OR ")+")", args...)
	}
	return q, true, nil
}

// ListApps 实现 biz.AppRepo。
func (r *AppRepo) ListApps(ctx context.Context, tenantID uuid.UUID, lq listing.Query, scope biz.OrgScope,
) ([]*biz.App, error) {
	q, ok, err := r.scopedApps(ctx, tenantID, lq.Filter, scope)
	if err != nil {
		return nil, err
	}
	// 排序字段同样先校验，再按 scope 短路。
	q, err = db.ApplyOrder(q, lq.OrderBy, appOrderColumns, defaultAppOrder, "app.id")
	if err != nil {
		return nil, err
	}
	if !ok {
		return []*biz.App{}, nil
	}
	var rows []appModel
	if err := db.ApplyPage(q.Select(appColumns), lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出应用", err)
	}
	out := make([]*biz.App, 0, len(rows))
	for i := range rows {
		a, err := appFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

// CountApps 实现 biz.AppRepo。
func (r *AppRepo) CountApps(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
	scope biz.OrgScope,
) (int64, error) {
	q, ok, err := r.scopedApps(ctx, tenantID, filter, scope)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计应用", err)
	}
	return n, nil
}

// InsertApp 实现 biz.AppRepo。
func (r *AppRepo) InsertApp(ctx context.Context, a *biz.App) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	row := appToModel(a)
	err = tx.Select(appColumns).Create(&row).Error
	if db.IsUniqueViolation(err, constraintAppName) {
		return biz.ErrAppNameDuplicated.WithMetadata("display_name", a.DisplayName)
	}
	return wrap("创建应用", err)
}

// update 更新应用的列并 revision + 1、记录 updated_at / updated_by，返回更新后的应用（RETURNING 全部列）。
// name 非 nil 表示本次修改显示名（唯一冲突时作为 metadata）。op 为错误说明。
func (r *AppRepo) update(ctx context.Context, tenantID, id uuid.UUID, cols map[string]any, name *string,
	op string,
) (*biz.App, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	cols["revision"] = gorm.Expr("revision + 1")
	cols["updated_at"] = r.d.now()
	cols["updated_by"] = biz.CreatedBy(ctx)
	var row appModel
	res := tx.Model(&row).Clauses(returning(appColumns...)).Where("tenant_id = ? AND id = ?", tenantID, id).
		Updates(cols)
	if name != nil && db.IsUniqueViolation(res.Error, constraintAppName) {
		return nil, biz.ErrAppNameDuplicated.WithMetadata("display_name", *name)
	}
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, appNotFound(id)
	}
	return appFromModel(&row)
}

// UpdateApp 实现 biz.AppRepo。
func (r *AppRepo) UpdateApp(ctx context.Context, tenantID, id uuid.UUID, patch biz.AppPatch) (*biz.App, error) {
	cols := map[string]any{}
	if patch.DisplayName != nil {
		cols["display_name"] = *patch.DisplayName
	}
	if patch.Description != nil {
		cols["description"] = *patch.Description
	}
	if patch.Scopes != nil {
		cols["scopes"] = textArray(*patch.Scopes)
	}
	if patch.IPAllowlist != nil {
		cols["ip_allowlist"] = prefixStrings(*patch.IPAllowlist)
	}
	if patch.SetRateLimit {
		cols["rate_limit_rps"], cols["rate_limit_burst"] = rateLimitColumns(patch.RateLimit)
	}
	if patch.OwnerUserID != nil {
		cols["owner_user_id"] = *patch.OwnerUserID
	}
	return r.update(ctx, tenantID, id, cols, patch.DisplayName, "更新应用")
}

// SetAppState 实现 biz.AppRepo。
func (r *AppRepo) SetAppState(ctx context.Context, tenantID, id uuid.UUID, state biz.AppState) (*biz.App, error) {
	return r.update(ctx, tenantID, id, map[string]any{"state": string(state)}, nil, "修改应用状态")
}

// DeleteApp 实现 biz.AppRepo。
func (r *AppRepo) DeleteApp(ctx context.Context, tenantID, id uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	res := tx.Where("tenant_id = ? AND id = ?", tenantID, id).Delete(&appModel{})
	if res.Error != nil {
		return wrap("删除应用", res.Error)
	}
	if res.RowsAffected == 0 {
		return appNotFound(id)
	}
	return nil
}

func appNotFound(id uuid.UUID) error {
	return biz.ErrAppNotFound.WithMetadata("app_id", id.String())
}

// prefixStrings 把白名单前缀转换为 cidr[] 的文本元素（nil 写为空数组）。
func prefixStrings(in []netip.Prefix) textArray {
	out := make(textArray, len(in))
	for i, p := range in {
		out[i] = p.String()
	}
	return out
}

// rateLimitColumns 返回限流参数的列值：nil 两列都为 NULL；Burst 为 0（与 RPS 相同）写 NULL。
func rateLimitColumns(rl *biz.AppRateLimit) (rps, burst *int32) {
	if rl == nil {
		return nil, nil
	}
	v := rl.RPS
	rps = &v
	if rl.Burst != 0 {
		b := rl.Burst
		burst = &b
	}
	return rps, burst
}

// appToModel 把领域应用转换为写入用的模型（白名单写为 prefix.String()，限流 Burst 为 0 写 NULL）。
func appToModel(a *biz.App) appModel {
	row := appModel{
		ID: a.ID, TenantID: a.TenantID, DisplayName: a.DisplayName, Description: a.Description,
		State: string(a.State), Scopes: textArray(a.Scopes), IPAllowlist: prefixStrings(a.IPAllowlist),
		OwnerUserID: a.OwnerUserID, Revision: a.Revision, CreatedAt: a.CreatedAt, UpdatedAt: a.UpdatedAt,
		CreatedBy: a.CreatedBy, UpdatedBy: a.UpdatedBy,
	}
	row.RateLimitRPS, row.RateLimitBurst = rateLimitColumns(a.RateLimit)
	return row
}

// appFromModel 把模型转换为领域应用；state 非法、白名单元素不是合法前缀或只有 burst 没有 rps 时报错（不返回半成品）。
// 空的 scopes 与白名单表示为 nil。
func appFromModel(row *appModel) (*biz.App, error) {
	state := biz.AppState(row.State)
	if state != biz.AppStateActive && state != biz.AppStateDisabled {
		return nil, fmt.Errorf("应用 %s 的状态 %q 非法", row.ID, row.State)
	}
	a := &biz.App{
		ID: row.ID, TenantID: row.TenantID, DisplayName: row.DisplayName, Description: row.Description,
		State: state, OwnerUserID: row.OwnerUserID, Revision: row.Revision, CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt, CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy,
	}
	if len(row.Scopes) > 0 {
		a.Scopes = []string(row.Scopes)
	}
	for _, s := range row.IPAllowlist {
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, fmt.Errorf("应用 %s 的 IP 白名单元素 %q 非法: %w", row.ID, s, err)
		}
		a.IPAllowlist = append(a.IPAllowlist, p)
	}
	switch {
	case row.RateLimitRPS != nil:
		a.RateLimit = &biz.AppRateLimit{RPS: *row.RateLimitRPS, Burst: deref(row.RateLimitBurst)}
	case row.RateLimitBurst != nil:
		return nil, fmt.Errorf("应用 %s 设置了 rate_limit_burst 却没有 rate_limit_rps", row.ID)
	}
	return a, nil
}
