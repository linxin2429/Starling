package biz

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/log"
)

// 本文件实现用户的创建、修改与删除（设计文档第 5.3、7.2、9.4、14 节，T2）。

// UserCreate 是创建用户的输入（CreateUser 与 BatchCreateUsers 的每一项）。
type UserCreate struct {
	// Username 为登录名（统一转为小写）。
	Username    string
	DisplayName string
	Email       string
	Phone       string
	// DepartmentID 为所属部门；uuid.Nil 表示不分配部门。
	DepartmentID uuid.UUID
	// RoleIDs 为初始角色。
	RoleIDs []uuid.UUID
	// Password 为初始口令；为空时生成随机口令（不回显，须由管理员重置后告知）。
	Password string
}

// UserUpdate 是 UpdateUser 的输入：字段为 nil 表示不修改（update_mask 不含该字段）。
type UserUpdate struct {
	ID          uuid.UUID
	DisplayName *string
	// Email、Phone 指向空串表示清除。
	Email *string
	Phone *string
	// DepartmentID 指向 uuid.Nil 表示移出部门。
	DepartmentID *uuid.UUID
	// ExpectedRevision 为期望的 revision（etag）；0 表示不校验。
	ExpectedRevision int64
}

// normalizeEmail 规范化邮箱：去首尾空白、小写（盲索引按规范化后的值计算）。
func normalizeEmail(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

// Create 创建单个用户（CreateUser）。
func (uc *UserUsecase) Create(ctx context.Context, in UserCreate) (*UserView, error) {
	views, err := uc.create(ctx, []UserCreate{in}, false)
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// BatchCreate 原子地批量创建用户（BatchCreateUsers，≤ MaxBatchUsers，任一失败则全部不创建，一条多值 INSERT）。
func (uc *UserUsecase) BatchCreate(ctx context.Context, in []UserCreate) ([]*UserView, error) {
	if len(in) == 0 || len(in) > MaxBatchUsers {
		return nil, InvalidField("requests", fmt.Sprintf("须为 1～%d 个", MaxBatchUsers))
	}
	return uc.create(ctx, in, true)
}

// createField 返回创建请求中字段的路径（批量时带请求下标）。
func createField(batch bool, i int, name string) string {
	if batch {
		return fmt.Sprintf("requests[%d].user.%s", i, name)
	}
	return "user." + name
}

// normalizeCreates 校验并规范化创建输入：登录名必填、小写、格式合法且批量内不重复；角色 ≤ MaxRolesPerSubject。
func normalizeCreates(in []UserCreate, batch bool) ([]UserCreate, error) {
	out := make([]UserCreate, len(in))
	seen := make(map[string]bool, len(in))
	for i, s := range in {
		s.Username = strings.ToLower(strings.TrimSpace(s.Username))
		switch {
		case s.Username == "":
			return nil, InvalidField(createField(batch, i, "username"), "必填")
		case !usernamePattern.MatchString(s.Username):
			return nil, InvalidField(createField(batch, i, "username"), "格式非法")
		case seen[s.Username]:
			return nil, ErrUsernameDuplicated.WithMetadata("username", s.Username)
		case len(s.RoleIDs) > MaxRolesPerSubject:
			return nil, InvalidField(createField(batch, i, "roles"), fmt.Sprintf("最多 %d 个", MaxRolesPerSubject))
		}
		seen[s.Username] = true
		s.Email, s.Phone = normalizeEmail(s.Email), strings.TrimSpace(s.Phone)
		s.RoleIDs = sortedUnique(s.RoleIDs)
		out[i] = s
	}
	return out, nil
}

// create 是 Create / BatchCreate 的实现：事务外完成口令哈希与 PII 加密（行 ID 预先生成），再在一个事务内
// 锁定引用的角色与部门（FOR KEY SHARE）、判定部门可见性与角色可授予性、写入用户与角色绑定、发布 user.created 并审计。
// 新建用户不递增任何版本。
func (uc *UserUsecase) create(ctx context.Context, in []UserCreate, batch bool) ([]*UserView, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	specs, err := normalizeCreates(in, batch)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var policy PasswordPolicy
	if slices.ContainsFunc(specs, func(s UserCreate) bool { return s.Password != "" }) {
		if policy, err = uc.passwordPolicy(ctx, tid); err != nil {
			return nil, err
		}
	}
	now, actor := uc.d.Clock.Now(), CreatedBy(ctx)
	users := make([]*User, len(specs))
	for i, s := range specs {
		change, err := uc.initialPassword(ctx, policy, s)
		if err != nil {
			return nil, err
		}
		id := uc.d.IDs.New()
		sealed, err := uc.d.Sealer.Seal(ctx, tid, id, UserPII{Email: s.Email, Phone: s.Phone})
		if err != nil {
			return nil, fmt.Errorf("加密用户的个人信息: %w", err)
		}
		users[i] = &User{
			ID: id, TenantID: tid, Username: s.Username, DisplayName: s.DisplayName, PII: sealed,
			DepartmentID: s.DepartmentID, State: UserActive, PasswordHash: change.Hash, PasswordUpdatedAt: now,
			PasswordChangeRequired: true, PasswordHistory: change.History, AuthzVersion: 1, Revision: 1,
			CreatedAt: now, UpdatedAt: now, CreatedBy: actor, UpdatedBy: actor,
		}
	}
	var rows []userRow
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		rows, err = uc.insertUsers(ctx, c, users, specs, batch)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]*UserView, len(rows))
	for i, r := range rows {
		out[i] = uc.masked(r, UserPII{Email: specs[i].Email, Phone: specs[i].Phone})
	}
	return out, nil
}

// passwordPolicy 读取租户的生效口令策略（短事务；口令哈希在事务外计算）。
func (uc *UserUsecase) passwordPolicy(ctx context.Context, tid uuid.UUID) (PasswordPolicy, error) {
	var policy PasswordPolicy
	err := uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		policy, err = uc.effectivePasswordPolicy(ctx, tid)
		return err
	})
	return policy, err
}

// effectivePasswordPolicy 读取租户存储的安全策略并按平台上下限得出生效的口令策略（须在该租户的事务内调用）。
func (uc *UserUsecase) effectivePasswordPolicy(ctx context.Context, tid uuid.UUID) (PasswordPolicy, error) {
	stored, err := uc.d.Policies.GetSecurityPolicy(ctx, tid)
	if err != nil {
		return PasswordPolicy{}, err
	}
	return uc.d.Bounds.Effective(stored, tid == PlatformTenantID).Password, nil
}

// initialPassword 返回新用户的口令列值（默认需改密）：提供口令时按生效策略校验并哈希；未提供时生成 128 位随机口令
// 并哈希（不回显，任何人都不知道它，策略校验没有意义），用户须由管理员重置口令后才能登录。
func (uc *UserUsecase) initialPassword(ctx context.Context, policy PasswordPolicy, s UserCreate,
) (PasswordChange, error) {
	if s.Password != "" {
		return uc.d.Passwords.Prepare(ctx, policy, s.Username, s.Password, "", nil, true)
	}
	hash, err := uc.d.Passwords.Hasher().Hash(ctx, rand.Text())
	if err != nil {
		return PasswordChange{}, fmt.Errorf("计算随机初始口令的哈希: %w", err)
	}
	return PasswordChange{Hash: hash, History: []string{hash}, ChangeRequired: true}, nil
}

// insertUsers 在事务内写入新用户（锁顺序：角色 → 部门；新行无需加锁）。
func (uc *UserUsecase) insertUsers(ctx context.Context, c *Caller, users []*User, specs []UserCreate, batch bool,
) ([]userRow, error) {
	tid := c.TenantID()
	var roleIDs, deptIDs []uuid.UUID
	for i, s := range specs {
		roleIDs = append(roleIDs, s.RoleIDs...)
		if users[i].DepartmentID != uuid.Nil {
			deptIDs = append(deptIDs, users[i].DepartmentID)
		}
	}
	roles, err := uc.lockRoles(ctx, tid, sortedUnique(roleIDs))
	if err != nil {
		return nil, err
	}
	if err := uc.lockDepartments(ctx, c, sortedUnique(deptIDs)); err != nil {
		return nil, err
	}
	rows := make([]userRow, len(users))
	bindings := make(map[uuid.UUID][]uuid.UUID, len(users))
	for i, u := range users {
		if err := requireCreatedVisible(ctx, c, u, createField(batch, i, "department")); err != nil {
			return nil, err
		}
		own := pickRoles(roles, specs[i].RoleIDs)
		if err := uc.d.Grants.CheckAssignRoles(ctx, c, own, u.DepartmentID); err != nil {
			return nil, err
		}
		if len(own) > 0 {
			bindings[u.ID] = specs[i].RoleIDs
		}
		rows[i] = rowFromRoles(u, own)
	}
	if err := uc.d.Users.InsertUsers(ctx, users); err != nil {
		return nil, err
	}
	if err := uc.d.Roles.InsertSubjectBindings(ctx, tid, SubjectUser, bindings); err != nil {
		return nil, err
	}
	events := make([]Event, len(users))
	audits := make([]AuditEntry, len(users))
	for i, u := range users {
		events[i] = Event{
			TenantID: tid, AggregateID: u.ID.String(), AggregateVersion: u.Revision,
			Payload: UserCreated{
				UserID: u.ID, Username: u.Username, DisplayName: u.DisplayName, DepartmentID: u.DepartmentID,
			},
		}
		audits[i] = userAudit(tid, u.ID, "created", nil, uc.view(rows[i]), nil, nil)
	}
	if err := uc.d.Events.Publish(ctx, events...); err != nil {
		return nil, err
	}
	if err := uc.d.Auditor.Record(ctx, audits...); err != nil {
		return nil, err
	}
	return rows, nil
}

// requireCreatedVisible 要求新用户落在调用方的数据范围内：没有部门的用户只对 ALL（与 SELF，按创建者）可见，
// 其他调用方必须为其指定可见部门（部门本身的可见性由 lockDepartments 判定）。
func requireCreatedVisible(ctx context.Context, c *Caller, u *User, field string) error {
	if u.DepartmentID != uuid.Nil {
		return nil
	}
	ok, err := c.SeesUser(ctx, u)
	if err != nil {
		return err
	}
	if !ok {
		return InvalidField(field, "调用方的数据范围看不到未分配部门的用户，须指定部门")
	}
	return nil
}

// pickRoles 返回 roles 中 ID 属于 ids 的角色。
func pickRoles(roles []*Role, ids []uuid.UUID) []*Role {
	out := make([]*Role, 0, len(ids))
	for _, r := range roles {
		if slices.Contains(ids, r.ID) {
			out = append(out, r)
		}
	}
	return out
}

// lockRoles 对引用的角色 LockKeyShare 读取（ids 须升序去重）；任何一个不存在返回 ErrRoleNotFound（metadata role
// 为角色 ID）。
func (uc *UserUsecase) lockRoles(ctx context.Context, tid uuid.UUID, ids []uuid.UUID) ([]*Role, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	roles, err := uc.d.Roles.GetRoles(ctx, tid, ids, LockKeyShare)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if !slices.ContainsFunc(roles, func(r *Role) bool { return r.ID == id }) {
			return nil, ErrRoleNotFound.WithMetadata("role", id.String())
		}
	}
	return roles, nil
}

// lockDepartments 对引用的部门 LockKeyShare 读取（ids 须升序去重）并判定可见性（设计第 9.4 节目标可管理性第 4 条）：
// 不存在或不可见返回 ErrDepartmentNotFound（metadata department_id）。
func (uc *UserUsecase) lockDepartments(ctx context.Context, c *Caller, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	deps, err := uc.d.Departments.GetDepartments(ctx, c.TenantID(), ids, LockKeyShare)
	if err != nil {
		return err
	}
	for _, id := range ids {
		i := slices.IndexFunc(deps, func(d *Department) bool { return d.ID == id })
		if i < 0 {
			return ErrDepartmentNotFound.WithMetadata("department_id", id.String())
		}
		if err := requireDepartmentVisible(c, deps[i]); err != nil {
			return err
		}
	}
	return nil
}

// requireDepartmentVisible 判定用户的目标部门对调用方可见（与按 ID 访问部门同一语义，SELF 可见自己创建的部门）；
// 不可见返回 ErrDepartmentNotFound（metadata department_id）。
func requireDepartmentVisible(c *Caller, d *Department) error {
	if !c.SeesDepartment(d) {
		return ErrDepartmentNotFound.WithMetadata("department_id", d.ID.String())
	}
	return nil
}

// errUserStale 表示事务外读取后用户被并发修改（PII 合并基于旧值，或部门在未持有租户锁时被改动），须重新执行
// 事务外的读取与事务。
var errUserStale = errors.New("biz: 用户在事务外读取后被修改")

// piiChange 是事务外准备好的 PII 修改。
type piiChange struct {
	// base 为事务外读取时的 revision（锁内不同则重试）。
	base int64
	// sealed 为合并后整体加密的结果；nil 表示合并后与原值相同。
	sealed *SealedPII
	// fields 为发生变化的 PII 字段（email / phone）。
	fields []string
}

// Update 修改用户（UpdateUser）：显示名、邮箱、手机号、部门。目标须可全量管理；不能修改自己的部门；新部门须可见并
// FOR KEY SHARE 锁定；修改邮箱 / 手机号按 UserPatch.PII 的乐观重试协议执行；部门变化时递增用户授权版本并通知其负责的
// 应用。修改后与原值相同时为幂等无操作（不审计、不递增 revision）。
func (uc *UserUsecase) Update(ctx context.Context, in UserUpdate) (*UserView, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	if in.Email != nil {
		v := normalizeEmail(*in.Email)
		in.Email = &v
	}
	if in.Phone != nil {
		v := strings.TrimSpace(*in.Phone)
		in.Phone = &v
	}
	for attempt := 1; ; attempt++ {
		pc, err := uc.preparePII(ctx, c, in)
		if err != nil {
			return nil, err
		}
		row, err := uc.updateTx(ctx, c, in, pc)
		if errors.Is(err, errUserStale) {
			if attempt < maxUserUpdateAttempts {
				continue
			}
			return nil, ErrConflict
		}
		if err != nil {
			return nil, err
		}
		views, err := uc.present(ctx, []userRow{row})
		if err != nil {
			return nil, err
		}
		return views[0], nil
	}
}

// preparePII 在事务外读取用户（可见性前置判定）、解密原值、合并修改并整体加密；不修改 PII 时返回 nil。
func (uc *UserUsecase) preparePII(ctx context.Context, c *Caller, in UserUpdate) (*piiChange, error) {
	if in.Email == nil && in.Phone == nil {
		return nil, nil //nolint:nilnil // 不修改 PII
	}
	tid := c.TenantID()
	var u *User
	err := uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		if u, err = uc.d.Users.GetUser(ctx, tid, in.ID, LockNone); err != nil {
			return err
		}
		return requireVisible(ctx, c, u)
	})
	if err != nil {
		return nil, err
	}
	cur, err := uc.d.Sealer.Open(ctx, tid, u.ID, u.PII)
	if err != nil {
		return nil, fmt.Errorf("解密用户的个人信息: %w", err)
	}
	next := cur
	pc := &piiChange{base: u.Revision}
	if in.Email != nil && *in.Email != cur.Email {
		next.Email = *in.Email
		pc.fields = append(pc.fields, "email")
	}
	if in.Phone != nil && *in.Phone != cur.Phone {
		next.Phone = *in.Phone
		pc.fields = append(pc.fields, "phone")
	}
	if len(pc.fields) == 0 {
		return pc, nil
	}
	sealed, err := uc.d.Sealer.Seal(ctx, tid, u.ID, next)
	if err != nil {
		return nil, fmt.Errorf("加密用户的个人信息: %w", err)
	}
	pc.sealed = &sealed
	return pc, nil
}

// updateTx 是 Update 的事务部分。锁顺序：tenant_setting（仅调部门）→ 目标部门（FOR KEY SHARE）→ 目标用户（FOR UPDATE）
// → session（BumpUser 只更新 iam_user）→ app（按 ID 推进代次再通知）。先不加锁读取用户做可见性前置判定，避免对不可见
// 用户暴露部门是否存在。
func (uc *UserUsecase) updateTx(ctx context.Context, c *Caller, in UserUpdate, pc *piiChange) (userRow, error) {
	tid := c.TenantID()
	var row userRow
	err := uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		u, roles, target, err := uc.lockUpdateTarget(ctx, c, in, pc)
		if err != nil {
			return err
		}
		patch, changed, err := uc.updatePatch(ctx, c, in, u, roles, target, pc)
		if err != nil {
			return err
		}
		if len(changed) == 0 {
			row = rowFromRoles(u, roles)
			return nil
		}
		row, err = uc.applyUpdate(ctx, u, roles, patch, changed)
		return err
	})
	return row, err
}

// lockUpdateTarget 按锁顺序读取 UpdateUser 的目标：不加锁读取用户做可见性前置判定 → 调部门时 LockTenant →
// 新部门可见性判定与 FOR KEY SHARE → 用户 FOR UPDATE（复核 PII 合并时的 revision）→ 目标可管理性与 etag。
// 返回用户、其角色与新部门（未调入部门时为 nil）。
//
// 调部门在租户锁下与 UpdateRole（修改数据范围）、AssignUserRoles 串行（设计第 5.3 节）：两者各自只按对方修改前的
// 状态判定（UpdateRole 按被授予者的旧部门、调部门按用户的旧角色），不串行会同时提交出任一串行顺序都会拒绝的组合。
func (uc *UserUsecase) lockUpdateTarget(ctx context.Context, c *Caller, in UserUpdate, pc *piiChange,
) (*User, []*Role, *Department, error) {
	tid := c.TenantID()
	pre, err := uc.d.Users.GetUser(ctx, tid, in.ID, LockNone)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := requireVisible(ctx, c, pre); err != nil {
		return nil, nil, nil, err
	}
	moving := in.DepartmentID != nil && *in.DepartmentID != pre.DepartmentID
	target, err := uc.lockTargetDepartment(ctx, c, in.DepartmentID, moving)
	if err != nil {
		return nil, nil, nil, err
	}
	u, roles, err := uc.lockManagedAfter(ctx, c, in.ID, pc)
	if err != nil {
		return nil, nil, nil, err
	}
	// 未持有租户锁时部门被并发改动、本次请求会把它改回：按新的部门重新执行（届时会先取租户锁）。
	if in.DepartmentID != nil && !moving && u.DepartmentID != pre.DepartmentID {
		return nil, nil, nil, errUserStale
	}
	if err := requireRevision(u, in.ExpectedRevision); err != nil {
		return nil, nil, nil, err
	}
	return u, roles, target, nil
}

// lockTargetDepartment 处理 UpdateUser 的部门字段：moving（相对事务外读取的部门有变化）时先 LockTenant；目标部门
// 非空时 FOR KEY SHARE 读取并返回（为空或未修改部门时返回 nil）。
func (uc *UserUsecase) lockTargetDepartment(ctx context.Context, c *Caller, id *uuid.UUID, moving bool,
) (*Department, error) {
	tid := c.TenantID()
	if moving {
		if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
			return nil, err
		}
	}
	if id == nil || *id == uuid.Nil {
		return nil, nil //nolint:nilnil // 未调入部门
	}
	if moving {
		// 先不加锁读取并判定可见性：不存在与不可见都返回 DEPARTMENT_NOT_FOUND（不泄露范围外部门是否存在），
		// 也不锁不可见的部门。与用户当前部门相同时不是调入，留给 updatePatch 按锁定后的用户判断。
		d, err := uc.d.Departments.GetDepartment(ctx, tid, *id, LockNone)
		if err != nil {
			return nil, err
		}
		if err := requireDepartmentVisible(c, d); err != nil {
			return nil, err
		}
	}
	return uc.d.Departments.GetDepartment(ctx, tid, *id, LockKeyShare)
}

// lockManagedAfter 对用户 FOR UPDATE 读取：PII 合并后用户被修改返回 errUserStale；再判定全量可管理性。
func (uc *UserUsecase) lockManagedAfter(ctx context.Context, c *Caller, id uuid.UUID, pc *piiChange,
) (*User, []*Role, error) {
	tid := c.TenantID()
	u, err := uc.d.Users.GetUser(ctx, tid, id, LockUpdate)
	if err != nil {
		return nil, nil, err
	}
	if pc != nil && u.Revision != pc.base {
		return nil, nil, errUserStale
	}
	roles, err := uc.d.Roles.SubjectRoles(ctx, tid, SubjectUser, id)
	if err != nil {
		return nil, nil, err
	}
	if err := uc.d.Grants.CheckManageUser(ctx, c, u, roles, ManageFull); err != nil {
		return nil, nil, err
	}
	return u, roles, nil
}

// applyUpdate 写入修改；部门变化时递增用户授权版本（令牌需刷新）并为其负责的应用发布 app.changed；审计。
func (uc *UserUsecase) applyUpdate(ctx context.Context, u *User, roles []*Role, patch UserPatch, changed []string,
) (userRow, error) {
	updated, err := uc.d.Users.UpdateUser(ctx, u.TenantID, u.ID, patch)
	if err != nil {
		return userRow{}, err
	}
	if patch.DepartmentID != nil {
		if _, err := uc.d.Versions.BumpUser(ctx, u.TenantID, u.ID, RevokeUserDepartmentChanged); err != nil {
			return userRow{}, err
		}
		if err := uc.d.Versions.invalidate(ctx, uc.d.Auditor, u.TenantID, EpochOwner, u.ID,
			"department_changed"); err != nil {
			return userRow{}, err
		}
		if err := uc.d.Versions.TouchOwnedApps(ctx, u.TenantID, u.ID); err != nil {
			return userRow{}, err
		}
	}
	row := rowFromRoles(updated, roles)
	slices.Sort(changed)
	err = uc.d.Auditor.Record(ctx,
		userAudit(u.TenantID, u.ID, "updated", uc.view(rowFromRoles(u, roles)), uc.view(row), changed, nil))
	return row, err
}

// updatePatch 计算实际变化的字段（与当前值相同的字段被忽略），并判定部门修改的约束：不能修改自己的部门
// （USER_PROTECTED）；移出部门后用户须仍对调用方可见。新部门的可见性由 lockUpdateTarget 判定。
func (uc *UserUsecase) updatePatch(ctx context.Context, c *Caller, in UserUpdate, u *User, roles []*Role,
	target *Department, pc *piiChange,
) (UserPatch, []string, error) {
	var (
		patch   UserPatch
		changed []string
	)
	if in.DisplayName != nil && *in.DisplayName != u.DisplayName {
		patch.DisplayName = in.DisplayName
		changed = append(changed, "display_name")
	}
	if pc != nil && pc.sealed != nil {
		patch.PII = pc.sealed
		changed = append(changed, pc.fields...)
	}
	if in.DepartmentID == nil || *in.DepartmentID == u.DepartmentID {
		return patch, changed, nil
	}
	if err := CheckUserProtected(c, UserActionChangeDepartment, u, roles, nil, nil); err != nil {
		return UserPatch{}, nil, err
	}
	if target == nil {
		moved := *u
		moved.DepartmentID = uuid.Nil
		if err := requireCreatedVisible(ctx, c, &moved, "user.department"); err != nil {
			return UserPatch{}, nil, err
		}
	}
	patch.DepartmentID = in.DepartmentID
	return patch, append(changed, "department"), nil
}

// Delete 删除用户（DeleteUser，软删除）。锁顺序：tenant_setting（会改变有效系统管理员集合）→ 清空以其为负责人的
// 部门（department 行）→ 目标用户 FOR UPDATE → session → app。吊销全部会话、解除角色绑定、禁用其负责的应用，
// 发布 user.deleted 并逐个资源审计。事务提交后删除 Valkey 中该登录名的 lf / lk 键。
func (uc *UserUsecase) Delete(ctx context.Context, id uuid.UUID, expected int64) error {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return err
	}
	tid := c.TenantID()
	var username string
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
			return err
		}
		cleared, err := uc.d.Departments.ClearLeader(ctx, tid, id)
		if err != nil {
			return err
		}
		u, roles, err := uc.lockManaged(ctx, c, id, expected, ManageFull)
		if err != nil {
			return err
		}
		if err := CheckUserProtected(c, UserActionDelete, u, roles, nil, uc.activeAdmins(ctx, tid)); err != nil {
			return err
		}
		username = u.Username
		return uc.cascadeDelete(ctx, u, roles, cleared)
	})
	if err != nil {
		return err
	}
	// 删除已提交、不可重放（再次调用为 USER_NOT_FOUND），Valkey 失败不回滚也不报错：残留的失败计数与锁标记都带 TTL
	// （≤ 失败窗口 / 锁定时长），最多影响复用该登录名的新用户在到期前的登录，由日志与指标暴露。
	if err := uc.d.LoginState.Unlock(ctx, LoginSubject{TenantID: tid, Username: username}); err != nil {
		log.From(ctx).WarnContext(ctx, "删除用户后清除登录状态失败", slog.String("user_id", id.String()),
			slog.Any("error", err))
		uc.d.Metrics.LoginStateCleanupFailed()
	}
	return nil
}

// cascadeDelete 软删除已锁定并通过校验的用户：解除角色绑定、吊销会话、禁用其负责的应用，发布 user.deleted，
// 并为用户、被清空负责人的部门与被禁用的应用各记一条审计。
func (uc *UserUsecase) cascadeDelete(ctx context.Context, u *User, roles []*Role, cleared []*Department) error {
	tid, id := u.TenantID, u.ID
	deleted, err := uc.d.Users.SoftDeleteUser(ctx, tid, id)
	if err != nil {
		return err
	}
	if _, err := uc.d.Roles.DeleteSubjectBindings(ctx, tid, SubjectUser, id); err != nil {
		return err
	}
	if err := uc.d.Versions.revokeOwner(ctx, uc.d.Auditor, tid, id, RevokeUserDeleted); err != nil {
		return err
	}
	apps, err := uc.d.Versions.DisableOwnedApps(ctx, tid, id)
	if err != nil {
		return err
	}
	err = uc.d.Events.Publish(ctx, Event{
		TenantID: tid, AggregateID: id.String(), AggregateVersion: deleted.Revision,
		Payload: UserDeleted{UserID: id, Username: u.Username},
	})
	if err != nil {
		return err
	}
	audits := make([]AuditEntry, 0, 1+len(cleared)+len(apps))
	audits = append(audits, userAudit(tid, id, "deleted", uc.view(rowFromRoles(u, roles)), nil, nil, nil))
	audits = append(audits, leaderClearedAudits(tid, id, cleared)...)
	audits = append(audits, ownedAppAudits(tid, apps)...)
	return uc.d.Auditor.Record(ctx, audits...)
}

// activeAdmins 返回「有效系统管理员数」的读取函数（CheckUserProtected 按需调用，调用方须已 LockTenant）。
func (uc *UserUsecase) activeAdmins(ctx context.Context, tid uuid.UUID) func() (int64, error) {
	return func() (int64, error) {
		return uc.d.Users.CountActiveUsersWithTemplate(ctx, tid, TemplateTenantAdmin)
	}
}

// leaderClearedAudits 返回删除负责人时被清空负责人的每个部门的审计（前值为恢复负责人后的部门）。
func leaderClearedAudits(tid, userID uuid.UUID, deps []*Department) []AuditEntry {
	out := make([]AuditEntry, 0, len(deps))
	for _, d := range deps {
		before := d.Clone()
		before.LeaderUserID, before.Revision = userID, d.Revision-1
		out = append(out, AuditEntry{
			TenantID: tid, Entity: deptAuditEntity, Action: "updated", ResourceType: deptResourceType,
			ResourceName: deptResourceName(d.ID), Old: before, New: d, ChangedFields: []string{"leader"},
		})
	}
	return out
}
