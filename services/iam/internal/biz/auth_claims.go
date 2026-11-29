package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

// 本文件实现令牌签发时刻的授权快照与令牌签发（设计文档第 5.3、8.4 节，T4）：先读 perm_version、再读角色与数据范围，
// 交错时只会得到「旧 pv + 新数据范围」（客户端刷新即可），不会签出「新 pv + 旧数据范围」。

// SubjectGrant 是用户在签发时刻的授权快照（令牌与 AccountService 共用）。
type SubjectGrant struct {
	// Roles 为当前绑定的角色（按编码升序）。
	Roles []*Role
	// RoleCodes 为角色编码（升序）。
	RoleCodes []string
	// Permissions 为全部角色权限的并集（升序去重）。
	Permissions []string
	// Scope 为合成后的数据范围。
	Scope ComposedScope
	// PlatformAdmin 为平台超级管理员（平台租户且绑定 platform_super_admin 模板角色）。
	PlatformAdmin bool
}

// SubjectGrants 读取用户的角色绑定、本人部门与自定义部门并合成数据范围。可并发使用。
type SubjectGrants struct {
	roles       RoleRepo
	departments DepartmentRepo
	composer    *DataScopeComposer
}

// NewSubjectGrants 创建授权快照读取器。
func NewSubjectGrants(roles RoleRepo, departments DepartmentRepo, composer *DataScopeComposer) *SubjectGrants {
	return &SubjectGrants{roles: roles, departments: departments, composer: composer}
}

// ForUser 返回用户的授权快照：角色绑定 → 本人部门（已删除按没有部门）→ 自定义部门（已删除的被忽略）→ 合成数据范围。
// platform 为用户是否属于平台租户。必须在用户所属租户的事务内调用，读取不加锁。
func (g *SubjectGrants) ForUser(ctx context.Context, u *User, platform bool) (SubjectGrant, error) {
	tid := u.TenantID
	roles, err := g.roles.SubjectRoles(ctx, tid, SubjectUser, u.ID)
	if err != nil {
		return SubjectGrant{}, fmt.Errorf("读取用户角色: %w", err)
	}
	var home *Department
	if u.DepartmentID != uuid.Nil {
		home, err = g.departments.GetDepartment(ctx, tid, u.DepartmentID, LockNone)
		switch {
		case errors.Is(err, ErrDepartmentNotFound):
			home = nil
		case err != nil:
			return SubjectGrant{}, fmt.Errorf("读取用户部门: %w", err)
		}
	}
	specs := make([]RoleScope, len(roles))
	codes := make([]string, len(roles))
	var perms []string
	for i, r := range roles {
		specs[i], codes[i] = r.ScopeSpec(), r.Code
		perms = append(perms, r.Permissions...)
	}
	custom := map[uuid.UUID]*Department{}
	if ids := CustomDepartmentIDs(specs); len(ids) > 0 {
		deps, err := g.departments.GetDepartments(ctx, tid, ids, LockNone)
		if err != nil {
			return SubjectGrant{}, fmt.Errorf("读取自定义部门: %w", err)
		}
		for _, d := range deps {
			custom[d.ID] = d
		}
	}
	slices.Sort(codes)
	slices.Sort(perms)
	return SubjectGrant{
		Roles: roles, RoleCodes: codes, Permissions: slices.Compact(perms),
		Scope: g.composer.Compose(ctx, "user:"+u.ID.String(), DataScopeInput{
			Roles: specs, Home: home, Departments: custom,
		}),
		PlatformAdmin: platform && HasTemplate(roles, TemplatePlatformSuperAdmin),
	}, nil
}

// issueClaims 生成访问令牌的声明：先不加锁读 perm_version，再读角色绑定与数据范围（顺序由单测守护）；uv 为调用方
// 锁内读到的用户授权版本。必须在租户 t 的事务内调用。同时返回授权快照（审计值的角色）。
func (uc *AuthUsecase) issueClaims(ctx context.Context, t *Tenant, u *User, sid uuid.UUID,
) (AccessClaims, SubjectGrant, error) {
	setting, err := uc.d.Settings.GetTenantSetting(ctx, t.ID)
	if err != nil {
		return AccessClaims{}, SubjectGrant{}, fmt.Errorf("读取权限版本: %w", err)
	}
	grant, err := uc.d.Grants.ForUser(ctx, u, t.IsPlatform)
	if err != nil {
		return AccessClaims{}, SubjectGrant{}, err
	}
	return AccessClaims{
		TenantID: t.ID, UserID: u.ID, SessionID: sid, Roles: grant.RoleCodes, Scope: grant.Scope.Scope,
		Orgs: grant.Scope.Orgs, PermVersion: setting.PermVersion, UserVersion: u.AuthzVersion,
		PlatformAdmin: grant.PlatformAdmin,
	}, grant, nil
}

// sign 签发访问令牌与会话 s 当前代的 refresh token（纯计算）。refresh 过期时间为会话的空闲与绝对过期时间中较早者；
// 口令到期时间为 password_updated_at + max_age（max_age 为 0 时为空）。
func (uc *AuthUsecase) sign(c AccessClaims, s *Session, u *User, p PasswordPolicy) (*IssuedTokens, error) {
	access, accessExp, err := uc.d.AccessTokens.Sign(c)
	if err != nil {
		return nil, err
	}
	refresh, err := uc.d.RefreshTokens.Encode(s.TenantID, s.ID, s.RefreshGeneration, s.RefreshSalt)
	if err != nil {
		return nil, fmt.Errorf("签发 refresh token: %w", err)
	}
	out := &IssuedTokens{
		AccessToken: access, AccessExpireAt: accessExp, RefreshToken: refresh, RefreshExpireAt: s.ExpireAt(),
		TenantID: s.TenantID, UserID: s.UserID, SessionID: s.ID,
	}
	if p.MaxAge > 0 {
		at := u.PasswordUpdatedAt.Add(p.MaxAge)
		out.PasswordExpireAt = &at
	}
	return out, nil
}

// authUserView 返回用户审计值（不含 PII；角色取授权快照）。
func authUserView(u *User, roles []*Role, now time.Time) *UserView {
	r := rowFromRoles(u, roles)
	return &UserView{User: r.user, RoleIDs: r.roleIDs, PlatformAdmin: r.padm, Locked: u.Locked(now)}
}
