package data

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// userColumns 是读取与 RETURNING 共用的列。双写期只从原列读取登录失败计数。
var userColumns = []string{
	"id", "tenant_id", "username", "display_name", "email_cipher", "phone_cipher", "email_hmac", "phone_hmac",
	"pii_key_version", "department_id", "state", "password_hash", "password_updated_at",
	"is_password_change_required", "locked_until", "failed_login_count", "failed_window_start", "password_history",
	"authz_version", "last_login_at", "last_login_ip", "revision", "created_at", "updated_at", "created_by",
	"updated_by", "deleted_at",
}

// userInsertColumns 是创建用户时写入的列。两列失败计数同时置零，锁定、最近登录与 deleted_at 取列默认值。
var userInsertColumns = []string{
	"id", "tenant_id", "username", "display_name", "email_cipher", "phone_cipher", "email_hmac", "phone_hmac",
	"pii_key_version", "department_id", "state", "password_hash", "password_updated_at",
	"is_password_change_required", "failed_login_count", "failed_login_count_v2", "password_history",
	"authz_version", "revision", "created_at", "updated_at",
	"created_by", "updated_by",
}

// userListColumns 是 ListUsers / CountUsers 的过滤与排序字段白名单（PG-39）。
var userListColumns = map[string]db.FilterColumn{
	"state": {Name: "iam_user.state", Kind: db.ColText, Values: map[string]string{
		"STATE_ACTIVE": string(biz.UserActive), "STATE_DISABLED": string(biz.UserDisabled),
	}},
	"department":   {Name: "iam_user.department_id", Kind: db.ColUUID},
	"username":     {Name: "iam_user.username", Kind: db.ColText},
	"display_name": {Name: "iam_user.display_name", Kind: db.ColText},
	"create_time":  {Name: "iam_user.created_at", Kind: db.ColTime},
}

// userOrderColumns 是可排序字段（只开放有索引支撑的字段）。
var userOrderColumns = map[string]db.FilterColumn{
	"create_time": userListColumns["create_time"],
	"username":    userListColumns["username"],
}

// defaultUserOrder 是列表的默认排序：创建时间倒序（tiebreak 为 id）。
var defaultUserOrder = []listing.OrderField{{Field: "create_time", Desc: true}}

// userSubtreeCondition 选出所属部门落在 SubtreeRoots 任一子树内的用户。子树为 path 区间
// [根 path, 根 path 去掉末尾「/」再接「0」)（path 为 C 排序规则，「0」紧随「/」）。区间边界先在 MATERIALIZED CTE 中
// 算出：department 启用了 RLS，含非 leakproof 函数（left、||）的条件不能作为索引条件，边界内联到连接条件时只能
// 逐行过滤；物化后两个边界都是普通列引用，走 (tenant_id, path) 索引的区间扫描（TestUserRepoSubtreeUsesPathIndex
// 以 5000 部门规模的 EXPLAIN 守护）。没有部门的用户 department_id 为 NULL，不会命中。
const userSubtreeCondition = `iam_user.department_id IN (
WITH b AS MATERIALIZED (
  SELECT path AS lo, left(path, -1) || '0' AS hi FROM department WHERE tenant_id = ? AND id = ANY(?)
)
SELECT d.id FROM b JOIN department AS d ON d.tenant_id = ? AND d.path >= b.lo AND d.path < b.hi)`

// UserRepo 实现 biz.UserRepo。全部方法只在 Transactor 的事务内工作（行锁只在事务内有效，RLS 依赖事务内的租户设置）。
type UserRepo struct{ d *Data }

var _ biz.UserRepo = (*UserRepo)(nil)

// NewUserRepo 创建用户仓储。
func NewUserRepo(d *Data) *UserRepo { return &UserRepo{d: d} }

// takeUser 读取 where 选中的一个未删除用户并按 lock 加行锁；未找到返回 notFound。op 为错误说明。
func (r *UserRepo) takeUser(ctx context.Context, lock biz.LockMode, notFound error, op, where string,
	args ...any,
) (*biz.User, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := withLock(tx.Select(userColumns).Where(where+" AND deleted_at IS NULL", args...), lock)
	if err != nil {
		return nil, err
	}
	var row userModel
	err = q.Take(&row).Error
	if isNotFound(err) {
		return nil, notFound
	}
	if err != nil {
		return nil, wrap(op, err)
	}
	return userFromRow(&row)
}

// GetUser 实现 biz.UserRepo。
func (r *UserRepo) GetUser(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode) (*biz.User, error) {
	return r.takeUser(ctx, lock, userNotFound(id), "读取用户", "tenant_id = ? AND id = ?", tenantID, id)
}

// GetUserByUsername 实现 biz.UserRepo：按原值精确比较，不做大小写折叠（规范化由 biz 负责，端口约定传入小写）。
// 未找到时返回不带 metadata 的 ErrUserNotFound（errors.proto 只登记 user_id；调用方已知登录名）。
func (r *UserRepo) GetUserByUsername(ctx context.Context, tenantID uuid.UUID, username string, lock biz.LockMode,
) (*biz.User, error) {
	return r.takeUser(ctx, lock, biz.ErrUserNotFound, "按登录名读取用户",
		"tenant_id = ? AND username = ?", tenantID, username)
}

// GetUsers 实现 biz.UserRepo。
func (r *UserRepo) GetUsers(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID) ([]*biz.User, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return []*biz.User{}, nil
	}
	var rows []userModel
	err = tx.Select(userColumns).
		Where("tenant_id = ? AND id = ANY(?) AND deleted_at IS NULL", tenantID, db.Array(ids)).Order("id").
		Find(&rows).Error
	if err != nil {
		return nil, wrap("批量读取用户", err)
	}
	return usersFromRows(rows)
}

// scopedUsers 构造未删除用户的查询：租户、过滤条件与可见性约束。过滤条件先于 scope 校验，使非法输入的结果
// 不取决于调用方的数据范围；scope 不允许看到任何数据时 ok 为 false，返回的查询不含 scope 条件，调用方不得执行。
func (r *UserRepo) scopedUsers(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
	scope biz.OrgScope,
) (q *gorm.DB, ok bool, err error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, false, err
	}
	q = tx.Model(&userModel{}).Where("iam_user.tenant_id = ? AND iam_user.deleted_at IS NULL", tenantID)
	q, err = db.ApplyFilter(q, filter, userListColumns)
	if err != nil {
		return nil, false, err
	}
	if scope.MatchesNothing() {
		return q, false, nil
	}
	if !scope.All {
		var conds []string
		var args []any
		if len(scope.SubtreeRoots) > 0 {
			conds = append(conds, userSubtreeCondition)
			args = append(args, tenantID, db.Array(scope.SubtreeRoots), tenantID)
		}
		if len(scope.Departments) > 0 {
			conds = append(conds, "iam_user.department_id = ANY(?)")
			args = append(args, db.Array(scope.Departments))
		}
		if scope.CreatedBy != "" {
			conds = append(conds, "iam_user.created_by = ?")
			args = append(args, scope.CreatedBy)
		}
		q = q.Where("("+strings.Join(conds, " OR ")+")", args...)
	}
	return q, true, nil
}

// ListUsers 实现 biz.UserRepo。
func (r *UserRepo) ListUsers(ctx context.Context, tenantID uuid.UUID, lq listing.Query, scope biz.OrgScope,
) ([]*biz.User, error) {
	q, ok, err := r.scopedUsers(ctx, tenantID, lq.Filter, scope)
	if err != nil {
		return nil, err
	}
	// 排序字段同样先校验，再按 scope 短路。
	q, err = db.ApplyOrder(q, lq.OrderBy, userOrderColumns, defaultUserOrder, "iam_user.id")
	if err != nil {
		return nil, err
	}
	if !ok {
		return []*biz.User{}, nil
	}
	var rows []userModel
	if err := db.ApplyPage(q.Select(userColumns), lq.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出用户", err)
	}
	return usersFromRows(rows)
}

// CountUsers 实现 biz.UserRepo。
func (r *UserRepo) CountUsers(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
	scope biz.OrgScope,
) (int64, error) {
	q, ok, err := r.scopedUsers(ctx, tenantID, filter, scope)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	var n int64
	if err := q.Count(&n).Error; err != nil {
		return 0, wrap("统计用户", err)
	}
	return n, nil
}

// usernameConflict 是登录名部分唯一索引（uk_iam_user_tenant_id_username）的冲突目标。
var usernameConflict = clause.OnConflict{
	Columns:     []clause.Column{{Name: "tenant_id"}, {Name: "username"}},
	TargetWhere: clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: "deleted_at IS NULL"}}},
	DoNothing:   true,
}

// InsertUsers 实现 biz.UserRepo：一条多值 INSERT（超过 1000 行时由 pkg/db 按批拆分）。
//
// 启用 RLS 的表在唯一约束冲突时不在错误详情中给出键值，无法得知批量中哪个登录名重复；因此登录名冲突以
// ON CONFLICT DO NOTHING 跳过，写入行数不足时在同一事务内找出未写入的用户，返回 ErrUsernameDuplicated
// （metadata 为其登录名）。已写入的行由调用方的事务随错误回滚。
//
// 行按登录名排序写入：多值 INSERT 逐行插入，并发的批量创建含相同登录名时，在唯一索引上等待对方提交的顺序一致，
// 不会互相等待而死锁（设计第 5.3 节）。
func (r *UserRepo) InsertUsers(ctx context.Context, users []*biz.User) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	if len(users) == 0 {
		return nil
	}
	rows := make([]userModel, len(users))
	ids := make([]uuid.UUID, len(users))
	for i, u := range users {
		rows[i], ids[i] = userToRow(u), u.ID
	}
	slices.SortFunc(rows, func(a, b userModel) int { return strings.Compare(a.Username, b.Username) })
	res := tx.Clauses(usernameConflict).Select(userInsertColumns).Create(&rows)
	if res.Error != nil {
		return wrap("创建用户", res.Error)
	}
	if res.RowsAffected == int64(len(users)) {
		return nil
	}
	var inserted []uuid.UUID
	err = tx.Model(&userModel{}).Where("tenant_id = ? AND id = ANY(?)", users[0].TenantID, db.Array(ids)).
		Pluck("id", &inserted).Error
	if err != nil {
		return wrap("核对创建的用户", err)
	}
	for _, u := range users {
		if !slices.Contains(inserted, u.ID) {
			return biz.ErrUsernameDuplicated.WithMetadata("username", u.Username)
		}
	}
	return fmt.Errorf("创建用户: 期望写入 %d 行，实际 %d 行", len(users), res.RowsAffected)
}

// update 更新未删除用户的列并返回更新后的用户（RETURNING 全部列）；adminVisible 为 true 时 revision + 1 并记录
// updated_at / updated_by。op 为错误说明。
func (r *UserRepo) update(ctx context.Context, tenantID, id uuid.UUID, cols map[string]any, adminVisible bool,
	op string,
) (*biz.User, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	if adminVisible {
		cols["revision"] = gorm.Expr("revision + 1")
		cols["updated_at"] = r.d.now()
		cols["updated_by"] = biz.CreatedBy(ctx)
	}
	var row userModel
	res := tx.Model(&row).Clauses(returning(userColumns...)).
		Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, id).Updates(cols)
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, userNotFound(id)
	}
	return userFromRow(&row)
}

// UpdateUser 实现 biz.UserRepo。
func (r *UserRepo) UpdateUser(ctx context.Context, tenantID, id uuid.UUID, patch biz.UserPatch) (*biz.User, error) {
	cols := map[string]any{}
	if patch.DisplayName != nil {
		cols["display_name"] = *patch.DisplayName
	}
	if patch.PII != nil {
		maps.Copy(cols, piiColumns(*patch.PII))
	}
	if patch.DepartmentID != nil {
		cols["department_id"] = nullableID(*patch.DepartmentID)
	}
	return r.update(ctx, tenantID, id, cols, true, "更新用户")
}

// SetUserState 实现 biz.UserRepo。
func (r *UserRepo) SetUserState(ctx context.Context, tenantID, id uuid.UUID, state biz.UserState,
) (*biz.User, error) {
	return r.update(ctx, tenantID, id, map[string]any{"state": string(state)}, true, "修改用户状态")
}

// SetPassword 实现 biz.UserRepo。
func (r *UserRepo) SetPassword(ctx context.Context, tenantID, id uuid.UUID, change biz.PasswordChange,
) (*biz.User, error) {
	return r.update(ctx, tenantID, id, map[string]any{
		"password_hash": change.Hash, "password_history": textArray(change.History),
		"password_updated_at": r.d.now(), "is_password_change_required": change.ChangeRequired,
	}, true, "修改用户口令")
}

// ClearLockout 实现 biz.UserRepo：只改认证流程维护的列，不递增 revision、不改 updated_at / updated_by
// （设计第 7.2 节，不使管理员手里的 etag 失效）。
func (r *UserRepo) ClearLockout(ctx context.Context, tenantID, id uuid.UUID) (*biz.User, error) {
	return r.update(ctx, tenantID, id, map[string]any{
		"locked_until": nil, "failed_login_count": 0, "failed_login_count_v2": 0, "failed_window_start": nil,
	}, false, "清除用户锁定")
}

// SoftDeleteUser 实现 biz.UserRepo。
func (r *UserRepo) SoftDeleteUser(ctx context.Context, tenantID, id uuid.UUID) (*biz.User, error) {
	cols := piiColumns(biz.SealedPII{})
	cols["deleted_at"] = r.d.now()
	cols["department_id"] = nil
	return r.update(ctx, tenantID, id, cols, true, "删除用户")
}

// CountActiveUsersWithTemplate 实现 biz.UserRepo。
func (r *UserRepo) CountActiveUsersWithTemplate(ctx context.Context, tenantID uuid.UUID, template string,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.Raw(`SELECT count(DISTINCT u.id) FROM iam_user AS u
JOIN role_binding AS b ON b.tenant_id = u.tenant_id AND b.subject_type = 'user' AND b.subject_id = u.id
JOIN role AS ro ON ro.tenant_id = b.tenant_id AND ro.id = b.role_id
WHERE u.tenant_id = ? AND u.state = ? AND u.deleted_at IS NULL AND ro.template_code = ?`,
		tenantID, string(biz.UserActive), template).Scan(&n).Error
	if err != nil {
		return 0, wrap("统计模板角色的有效用户", err)
	}
	return n, nil
}

func userNotFound(id uuid.UUID) error {
	return biz.ErrUserNotFound.WithMetadata("user_id", id.String())
}

// piiColumns 返回 PII 列的更新值（nil 密文写为 NULL；没有任何密文时 pii_key_version 为 NULL）。
func piiColumns(p biz.SealedPII) map[string]any {
	return map[string]any{
		"email_cipher": nullableBytes(p.EmailCipher), "phone_cipher": nullableBytes(p.PhoneCipher),
		"email_hmac": nullableBytes(p.EmailHMAC), "phone_hmac": nullableBytes(p.PhoneHMAC),
		"pii_key_version": keyVersionColumn(p.KeyVersion),
	}
}

// nullableBytes 把 nil 切片转换为 SQL NULL。
func nullableBytes(b []byte) any {
	if b == nil {
		return nil
	}
	return b
}

// keyVersionColumn 把 DEK 版本转换为列值（0 表示没有密文，写为 NULL）。
func keyVersionColumn(v uint32) *int32 {
	if v == 0 {
		return nil
	}
	kv := toInt32(int(v))
	return &kv
}

// userToRow 把领域用户转换为插入用的模型。
func userToRow(u *biz.User) userModel {
	row := userModel{
		ID: u.ID, TenantID: u.TenantID, Username: u.Username, DisplayName: u.DisplayName,
		EmailCipher: u.PII.EmailCipher, PhoneCipher: u.PII.PhoneCipher, EmailHMAC: u.PII.EmailHMAC,
		PhoneHMAC: u.PII.PhoneHMAC, PIIKeyVersion: keyVersionColumn(u.PII.KeyVersion), State: string(u.State),
		PasswordHash: u.PasswordHash, PasswordUpdatedAt: u.PasswordUpdatedAt,
		IsPasswordChangeRequired: u.PasswordChangeRequired, PasswordHistory: textArray(u.PasswordHistory),
		FailedLoginCountV2: new(int64(0)),
		AuthzVersion:       u.AuthzVersion, Revision: u.Revision, CreatedAt: u.CreatedAt, UpdatedAt: u.UpdatedAt,
		CreatedBy: u.CreatedBy, UpdatedBy: u.UpdatedBy,
	}
	if u.DepartmentID != uuid.Nil {
		dept := u.DepartmentID
		row.DepartmentID = &dept
	}
	return row
}

// userFromRow 把模型转换为领域用户；last_login_ip 不是合法地址时报错（不返回半成品）。
func userFromRow(row *userModel) (*biz.User, error) {
	u := &biz.User{
		ID: row.ID, TenantID: row.TenantID, Username: row.Username, DisplayName: row.DisplayName,
		PII: biz.SealedPII{
			EmailCipher: row.EmailCipher, PhoneCipher: row.PhoneCipher, EmailHMAC: row.EmailHMAC,
			PhoneHMAC: row.PhoneHMAC,
		},
		DepartmentID: deref(row.DepartmentID), State: biz.UserState(row.State), PasswordHash: row.PasswordHash,
		PasswordUpdatedAt: row.PasswordUpdatedAt, PasswordChangeRequired: row.IsPasswordChangeRequired,
		PasswordHistory: []string(row.PasswordHistory), LockedUntil: row.LockedUntil,
		FailedLoginCount: int(row.FailedLoginCount), FailedWindowStart: row.FailedWindowStart,
		AuthzVersion: row.AuthzVersion, LastLoginAt: row.LastLoginAt, Revision: row.Revision,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt, CreatedBy: row.CreatedBy, UpdatedBy: row.UpdatedBy,
		DeletedAt: row.DeletedAt,
	}
	if row.PIIKeyVersion != nil {
		u.PII.KeyVersion = toUint32(*row.PIIKeyVersion)
	}
	if row.LastLoginIP != nil {
		ip, err := netip.ParseAddr(*row.LastLoginIP)
		if err != nil {
			return nil, fmt.Errorf("用户 %s 的最近登录 IP 非法: %w", row.ID, err)
		}
		u.LastLoginIP = ip
	}
	return u, nil
}

func usersFromRows(rows []userModel) ([]*biz.User, error) {
	out := make([]*biz.User, 0, len(rows))
	for i := range rows {
		u, err := userFromRow(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, nil
}
