package biz

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

// 本文件是应用作为授权主体的全貌（角色、负责人与其部门）及其读取（设计文档第 8.4、9.4 节，T5）：
// 目标可管理性判定（AppUsecase）与 AK 解析（AccessKeyResolver）共用。

// appState 是判定与解析所需的应用全貌（在该租户的事务内读取，读取不加锁）。
type appState struct {
	app *App
	// roles 为绑定的角色（带权限与自定义部门）。
	roles []*Role
	// owner 为负责人；nil 表示负责人已删除。
	owner *User
	// home 为负责人所在部门；nil 表示没有部门或负责人已删除。
	home *Department
	// custom 为自定义部门的现存记录（只在 full 时读取）。
	custom map[uuid.UUID]*Department
}

// appStateReader 读取 appState（AppUsecase 与 AccessKeyResolver 共用的依赖子集）。
type appStateReader struct {
	roles       RoleRepo
	users       UserRepo
	departments DepartmentRepo
}

// load 读取 a 的角色（roles 为 nil 时经 SubjectRoles 读取）、负责人（ErrUserNotFound → nil）与负责人部门
// （ErrDepartmentNotFound → nil）；full 为 true 时再读取自定义部门（GetDepartments(CustomDepartmentIDs, LockNone)）。
func (r appStateReader) load(ctx context.Context, a *App, roles []*Role, full bool) (*appState, error) {
	st := &appState{app: a, roles: roles}
	if st.roles == nil {
		var err error
		if st.roles, err = r.roles.SubjectRoles(ctx, a.TenantID, SubjectApp, a.ID); err != nil {
			return nil, err
		}
	}
	owner, err := r.users.GetUser(ctx, a.TenantID, a.OwnerUserID, LockNone)
	switch {
	case errors.Is(err, ErrUserNotFound):
	case err != nil:
		return nil, err
	default:
		st.owner = owner
	}
	if st.home, err = r.home(ctx, a.TenantID, st.owner); err != nil {
		return nil, err
	}
	if full {
		if st.custom, err = r.customDepartments(ctx, a.TenantID, st.roles); err != nil {
			return nil, err
		}
	}
	return st, nil
}

// home 读取负责人所在部门；负责人为 nil、没有部门或部门已删除时返回 nil。
func (r appStateReader) home(ctx context.Context, tid uuid.UUID, owner *User) (*Department, error) {
	if owner == nil || owner.DepartmentID == uuid.Nil {
		return nil, nil //nolint:nilnil // 没有部门
	}
	d, err := r.departments.GetDepartment(ctx, tid, owner.DepartmentID, LockNone)
	if errors.Is(err, ErrDepartmentNotFound) {
		return nil, nil //nolint:nilnil // 部门已删除，按没有部门处理
	}
	return d, err
}

// customDepartments 读取角色自定义部门中现存的部门（按 ID 索引）。
func (r appStateReader) customDepartments(ctx context.Context, tid uuid.UUID, roles []*Role,
) (map[uuid.UUID]*Department, error) {
	ids := CustomDepartmentIDs(roleScopeSpecs(roles))
	out := make(map[uuid.UUID]*Department, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	deps, err := r.departments.GetDepartments(ctx, tid, ids, LockNone)
	if err != nil {
		return nil, err
	}
	for _, d := range deps {
		out[d.ID] = d
	}
	return out, nil
}

// roleScopeSpecs 返回角色参与数据范围合成的部分。
func roleScopeSpecs(roles []*Role) []RoleScope {
	out := make([]RoleScope, len(roles))
	for i, r := range roles {
		out[i] = r.ScopeSpec()
	}
	return out
}

// scopeInput 返回数据范围合成的输入（应用的「本部门」类以负责人部门计算）。
func (s *appState) scopeInput() DataScopeInput {
	return DataScopeInput{Roles: roleScopeSpecs(s.roles), Home: s.home, Departments: s.custom}
}

// target 返回目标可管理性的判定对象：Permissions = EffectiveAppPermissions(全部角色权限的并集, app.Scopes)，
// Scope = ComposeDataScope(scopeInput())，CreatedBy = app.CreatedBy，OwnerDepartment = home。
func (s *appState) target() (AppTarget, error) {
	var perms []string
	for _, r := range s.roles {
		perms = append(perms, r.Permissions...)
	}
	eff, err := EffectiveAppPermissions(perms, s.app.Scopes)
	if err != nil {
		return AppTarget{}, err
	}
	return AppTarget{
		AppID: s.app.ID, CreatedBy: s.app.CreatedBy, Permissions: eff, Scope: ComposeDataScope(s.scopeInput()),
		OwnerDepartment: s.home,
	}, nil
}

// roleIDs 返回绑定的角色 ID（升序）。
func (s *appState) roleIDs() []uuid.UUID {
	ids := make([]uuid.UUID, len(s.roles))
	for i, r := range s.roles {
		ids[i] = r.ID
	}
	return sortedUnique(ids)
}

// view 返回对外与审计表示（角色 ID 升序）。
func (s *appState) view() *AppView {
	return &AppView{App: s.app, RoleIDs: s.roleIDs()}
}

// ownerDepartmentID 返回负责人的部门 ID；负责人已删除或没有部门时为 uuid.Nil（CheckAssignRoles 按「没有部门」处理）。
func (s *appState) ownerDepartmentID() uuid.UUID {
	if s.owner == nil {
		return uuid.Nil
	}
	return s.owner.DepartmentID
}
