package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
)

// 本文件实现用户的状态、口令、锁定、会话与角色用例（设计文档第 5.3、7.2、9.4 节，T2）。

// Disable 禁用用户（DisableUser）：吊销全部会话并禁用其负责的应用。锁顺序 tenant_setting（有效系统管理员集合可能
// 变化）→ 目标用户 FOR UPDATE → session → app。已禁用时幂等返回（不审计、不递增 revision）。
func (uc *UserUsecase) Disable(ctx context.Context, id uuid.UUID, expected int64) (*UserView, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var row userRow
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
			return err
		}
		u, roles, err := uc.lockManaged(ctx, c, id, expected, ManageFull)
		if err != nil {
			return err
		}
		if err := CheckUserProtected(c, UserActionDisable, u, roles, nil, uc.activeAdmins(ctx, tid)); err != nil {
			return err
		}
		row = rowFromRoles(u, roles)
		if !u.Active() {
			return nil
		}
		updated, err := uc.d.Users.SetUserState(ctx, tid, id, UserDisabled)
		if err != nil {
			return err
		}
		if err := uc.d.Versions.revokeOwner(ctx, uc.d.Auditor, tid, id, RevokeUserDisabled); err != nil {
			return err
		}
		apps, err := uc.d.Versions.DisableOwnedApps(ctx, tid, id)
		if err != nil {
			return err
		}
		before := uc.view(row)
		row = rowFromRoles(updated, roles)
		audits := append([]AuditEntry{userAudit(tid, id, "disabled", before, uc.view(row), nil, nil)},
			ownedAppAudits(tid, apps)...)
		return uc.d.Auditor.Record(ctx, audits...)
	})
	if err != nil {
		return nil, err
	}
	return uc.presentOne(ctx, row)
}

// Enable 启用用户（EnableUser）：不恢复被联动禁用的应用。已启用时幂等返回。启用不会减少有效系统管理员，不取租户级锁。
func (uc *UserUsecase) Enable(ctx context.Context, id uuid.UUID, expected int64) (*UserView, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var row userRow
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		u, roles, err := uc.lockManaged(ctx, c, id, expected, ManageFull)
		if err != nil {
			return err
		}
		if err := CheckUserProtected(c, UserActionEnable, u, roles, nil, nil); err != nil {
			return err
		}
		row = rowFromRoles(u, roles)
		if u.Active() {
			return nil
		}
		updated, err := uc.d.Users.SetUserState(ctx, tid, id, UserActive)
		if err != nil {
			return err
		}
		before := uc.view(row)
		row = rowFromRoles(updated, roles)
		return uc.d.Auditor.Record(ctx, userAudit(tid, id, "enabled", before, uc.view(row), nil, nil))
	})
	if err != nil {
		return nil, err
	}
	return uc.presentOne(ctx, row)
}

// lockManaged 对目标用户 FOR UPDATE 读取，判定目标可管理性（mode）并校验 etag，返回用户与其当前角色。
func (uc *UserUsecase) lockManaged(ctx context.Context, c *Caller, id uuid.UUID, expected int64, mode ManageMode,
) (*User, []*Role, error) {
	return uc.loadManaged(ctx, c, id, expected, mode, LockUpdate)
}

// loadManaged 按 lock 读取目标用户与其角色，判定目标可管理性（mode）并校验 etag。
func (uc *UserUsecase) loadManaged(ctx context.Context, c *Caller, id uuid.UUID, expected int64, mode ManageMode,
	lock LockMode,
) (*User, []*Role, error) {
	tid := c.TenantID()
	u, err := uc.d.Users.GetUser(ctx, tid, id, lock)
	if err != nil {
		return nil, nil, err
	}
	roles, err := uc.d.Roles.SubjectRoles(ctx, tid, SubjectUser, id)
	if err != nil {
		return nil, nil, err
	}
	if err := uc.d.Grants.CheckManageUser(ctx, c, u, roles, mode); err != nil {
		return nil, nil, err
	}
	if err := requireRevision(u, expected); err != nil {
		return nil, nil, err
	}
	return u, roles, nil
}

// presentOne 返回单个用户的对外表示。
func (uc *UserUsecase) presentOne(ctx context.Context, row userRow) (*UserView, error) {
	views, err := uc.present(ctx, []userRow{row})
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// ResetPassword 管理员重置口令（ResetUserPassword）：新口令按租户生效策略校验（含弱口令与历史），下次登录必须修改，
// 吊销全部会话。口令哈希（argon2id）在事务外计算（PG-43）：先在短事务中读取用户、判定可管理性与策略，计算完成后
// 在写事务中锁定用户并复核——口令或历史在此期间被并发修改时返回 ErrConflict。
// 不能重置自己的口令（USER_PROTECTED，padm 同样适用）：自助修改走 AccountService.ChangeAccountPassword（需原口令）。
func (uc *UserUsecase) ResetPassword(ctx context.Context, id uuid.UUID, password string, expected int64,
) (*UserView, error) {
	if password == "" {
		return nil, InvalidField("new_password", "必填")
	}
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	// 设计第 9.4 节「目标可管理性」第 3 条：否则只凭访问令牌即可绕过原口令校验接管账号。
	if c.IsUser(id) {
		return nil, ErrUserProtected.WithMetadata("user_id", id.String())
	}
	tid := c.TenantID()
	u, policy, err := uc.resetPrecheck(ctx, c, id, expected)
	if err != nil {
		return nil, err
	}
	change, err := uc.d.Passwords.Prepare(ctx, policy, u.Username, password, u.PasswordHash, u.PasswordHistory, true)
	if err != nil {
		return nil, err
	}
	var row userRow
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		locked, roles, err := uc.lockManaged(ctx, c, id, expected, ManageFull)
		if err != nil {
			return err
		}
		if locked.PasswordHash != u.PasswordHash || !slices.Equal(locked.PasswordHistory, u.PasswordHistory) {
			return ErrConflict
		}
		updated, err := uc.d.Users.SetPassword(ctx, tid, id, change)
		if err != nil {
			return err
		}
		if _, err := uc.d.Versions.RevokeUserSessions(ctx, tid, id, RevokePasswordChanged, uuid.Nil); err != nil {
			return err
		}
		row = rowFromRoles(updated, roles)
		return uc.d.Auditor.Record(ctx, userAudit(tid, id, "password_reset",
			uc.view(rowFromRoles(locked, roles)), uc.view(row), nil, nil))
	})
	if err != nil {
		return nil, err
	}
	return uc.presentOne(ctx, row)
}

// resetPrecheck 是重置口令的前置短事务：读取用户（不加锁）、判定全量可管理性与 etag，读取租户的生效口令策略。
func (uc *UserUsecase) resetPrecheck(ctx context.Context, c *Caller, id uuid.UUID, expected int64,
) (*User, PasswordPolicy, error) {
	tid := c.TenantID()
	var (
		u      *User
		policy PasswordPolicy
	)
	err := uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		if u, _, err = uc.loadManaged(ctx, c, id, expected, ManageFull, LockNone); err != nil {
			return err
		}
		policy, err = uc.effectivePasswordPolicy(ctx, tid)
		return err
	})
	if err != nil {
		return nil, PasswordPolicy{}, err
	}
	return u, policy, nil
}

// Unlock 解除登录锁定（UnlockUser）：只要求目标可见。清零库内锁定与失败计数（不递增 revision），提交后删除 Valkey
// 中的锁标记与失败计数。库内未锁定且无失败计数时不审计（Valkey 侧仍清理一次）。
func (uc *UserUsecase) Unlock(ctx context.Context, id uuid.UUID) (*UserView, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	var row userRow
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		u, roles, err := uc.lockManaged(ctx, c, id, 0, ManageScopeOnly)
		if err != nil {
			return err
		}
		if u, err = uc.clearLockout(ctx, u, roles, nil); err != nil {
			return err
		}
		row = rowFromRoles(u, roles)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := uc.unlockLoginState(ctx, tid, row.user.Username); err != nil {
		return nil, err
	}
	return uc.presentOne(ctx, row)
}

// UnlockByUsername 是 break-glass 解锁（iam user unlock 子命令复用），不经调用方判定：按登录名（不区分大小写）找到
// 用户，清零库内锁定与失败计数（有变化时在该租户以 actor 记 user.unlocked），再在平台租户以 actor 记一条
// user.unlocked（每次执行都记，包括库内本来未锁定、只清 Valkey 的情况；设计第 3 节），最后删除 Valkey 中的锁标记与
// 失败计数。三步依次提交：平台审计写入失败时返回错误（库内可能已解锁），重新执行是幂等的并会补记审计。
// 用户不存在返回 ErrUserNotFound；Valkey 不可用返回 ErrUnavailable（库内锁定已解除，可重试）。
func (uc *UserUsecase) UnlockByUsername(ctx context.Context, tenantID uuid.UUID, username string, actor *Actor,
) (*User, error) {
	username = strings.ToLower(strings.TrimSpace(username))
	var before, after userRow
	err := uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		u, err := uc.d.Users.GetUserByUsername(ctx, tenantID, username, LockUpdate)
		if err != nil {
			return err
		}
		roles, err := uc.d.Roles.SubjectRoles(ctx, tenantID, SubjectUser, u.ID)
		if err != nil {
			return err
		}
		before = rowFromRoles(u, roles)
		if u, err = uc.clearLockout(ctx, u, roles, actor); err != nil {
			return err
		}
		after = rowFromRoles(u, roles)
		return nil
	})
	if err != nil {
		return nil, err
	}
	u := after.user
	err = uc.d.Tx.InTx(ctx, PlatformTenantID, func(ctx context.Context) error {
		return uc.d.Auditor.Record(ctx, userAudit(PlatformTenantID, u.ID, "unlocked",
			uc.view(before), uc.view(after), []string{"locked"}, actor))
	})
	if err != nil {
		return nil, fmt.Errorf("库内已解锁，记录平台审计失败（可重新执行）: %w", err)
	}
	if err := uc.unlockLoginState(ctx, tenantID, u.Username); err != nil {
		return nil, err
	}
	return u, nil
}

// clearLockout 清零库内锁定与失败计数并审计（actor 为 nil 时取调用主体）；本来就没有锁定与计数时不做任何修改。
func (uc *UserUsecase) clearLockout(ctx context.Context, u *User, roles []*Role, actor *Actor) (*User, error) {
	if u.LockedUntil == nil && u.FailedLoginCount == 0 && u.FailedWindowStart == nil {
		return u, nil
	}
	updated, err := uc.d.Users.ClearLockout(ctx, u.TenantID, u.ID)
	if err != nil {
		return nil, err
	}
	err = uc.d.Auditor.Record(ctx, userAudit(u.TenantID, u.ID, "unlocked",
		uc.view(rowFromRoles(u, roles)), uc.view(rowFromRoles(updated, roles)), nil, actor))
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// unlockLoginState 删除 Valkey 中该登录名的锁标记与失败计数；失败返回 ErrUnavailable（解锁是本次调用的目的，
// 不能报告成功）。
func (uc *UserUsecase) unlockLoginState(ctx context.Context, tid uuid.UUID, username string) error {
	if err := uc.d.LoginState.Unlock(ctx, LoginSubject{TenantID: tid, Username: username}); err != nil {
		return ErrUnavailable.WithMessage("登录状态存储暂不可用，请稍后重试").WithCause(err)
	}
	return nil
}

// ForceLogout 强制下线（ForceLogoutUser）：只要求目标可见，吊销其全部有效会话，返回被吊销的会话数。
// 对用户行取 FOR SHARE（与登录的 FOR UPDATE 互斥，进行中的登录提交后其会话同样被吊销）。没有有效会话时不审计。
func (uc *UserUsecase) ForceLogout(ctx context.Context, id uuid.UUID) (int, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return 0, err
	}
	tid := c.TenantID()
	var n int
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		u, err := uc.d.Users.GetUser(ctx, tid, id, LockShare)
		if err != nil {
			return err
		}
		if err := uc.d.Grants.CheckManageUser(ctx, c, u, nil, ManageScopeOnly); err != nil {
			return err
		}
		ids, err := uc.d.Versions.RevokeUserSessions(ctx, tid, id, RevokeForceLogout, uuid.Nil)
		if err != nil {
			return err
		}
		n = len(ids)
		if n == 0 {
			return nil
		}
		return uc.d.Auditor.Record(ctx, userAudit(tid, id, "force_logged_out", nil, nil, nil, nil))
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// AssignRoles 全量替换用户的角色（AssignUserRoles）。锁顺序 tenant_setting（有效系统管理员集合可能变化）→ 角色
// FOR KEY SHARE → 目标用户 FOR UPDATE。目标须可全量管理（按当前角色）；不能改自己、平台超级管理员的角色，不能移除
// 最后一个系统管理员；新增的角色须可授予（本人部门类按目标的部门）。角色集合有变化时递增 revision 与用户授权版本
// （令牌需刷新）并审计；无变化时幂等返回。
func (uc *UserUsecase) AssignRoles(ctx context.Context, id uuid.UUID, roleIDs []uuid.UUID, expected int64,
) (*UserView, error) {
	if len(roleIDs) > MaxRolesPerSubject {
		return nil, InvalidField("roles", fmt.Sprintf("最多 %d 个", MaxRolesPerSubject))
	}
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tid := c.TenantID()
	ids := sortedUnique(roleIDs)
	var row userRow
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
			return err
		}
		next, err := uc.lockRoles(ctx, tid, ids)
		if err != nil {
			return err
		}
		u, current, err := uc.lockManaged(ctx, c, id, expected, ManageFull)
		if err != nil {
			return err
		}
		admins := uc.activeAdmins(ctx, tid)
		if err := CheckUserProtected(c, UserActionAssignRoles, u, current, next, admins); err != nil {
			return err
		}
		row, err = uc.replaceRoles(ctx, c, u, current, next)
		return err
	})
	if err != nil {
		return nil, err
	}
	return uc.presentOne(ctx, row)
}

// replaceRoles 把用户的角色从 current 替换为 next：集合相同时为幂等无操作；新增的角色须可授予（本人部门类按目标的
// 部门）；替换后以空补丁递增 revision（角色属于用户的对外表示，etag 随之失效）、递增用户授权版本并审计。
func (uc *UserUsecase) replaceRoles(ctx context.Context, c *Caller, u *User, current, next []*Role,
) (userRow, error) {
	before, after := rowFromRoles(u, current), rowFromRoles(u, next)
	if slices.Equal(before.roleIDs, after.roleIDs) {
		return before, nil
	}
	added := slices.DeleteFunc(slices.Clone(next), func(r *Role) bool { return slices.Contains(before.roleIDs, r.ID) })
	if err := uc.d.Grants.CheckAssignRoles(ctx, c, added, u.DepartmentID); err != nil {
		return userRow{}, err
	}
	if _, _, err := uc.d.Roles.ReplaceSubjectRoles(ctx, u.TenantID, SubjectUser, u.ID, after.roleIDs); err != nil {
		return userRow{}, err
	}
	updated, err := uc.d.Users.UpdateUser(ctx, u.TenantID, u.ID, UserPatch{})
	if err != nil {
		return userRow{}, err
	}
	if _, err := uc.d.Versions.BumpUser(ctx, u.TenantID, u.ID, RevokeUserRolesChanged); err != nil {
		return userRow{}, err
	}
	if subjectRolesInterrupted(current, next) {
		if err := uc.d.Versions.invalidate(ctx, uc.d.Auditor, u.TenantID, EpochUser, u.ID,
			"user_roles_changed"); err != nil {
			return userRow{}, err
		}
	}
	after.user = updated
	err = uc.d.Auditor.Record(ctx, userAudit(u.TenantID, u.ID, "roles_assigned", uc.view(before), uc.view(after),
		[]string{"roles"}, nil))
	return after, err
}
