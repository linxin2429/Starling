package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// 本人账号用例的测试（标识符带 account 前缀）。

// accountPII 是本人的完整邮箱与手机号。
var accountPII = biz.UserPII{Email: "alice@example.com", Phone: "+8613800000001"}

// accountEnv 在认证测试环境之上加入 PII 加解密替身与菜单目录。
type accountEnv struct {
	*authEnv
	sealer *userFakeSealer
	cat    *biz.Catalog
}

func newAccountEnv(t *testing.T) *accountEnv {
	t.Helper()
	return &accountEnv{authEnv: newAuthEnv(t), sealer: &userFakeSealer{}, cat: accountTestCatalog(t)}
}

// account 构造本人账号用例（共用同一组 mock；吊销本人会话委托给同一环境的认证用例）。
func (e *accountEnv) account() *biz.AccountUsecase {
	return biz.NewAccountUsecase(biz.AccountDeps{
		Tx: e.tx, Tenants: e.tenants, Users: e.users, Sessions: e.sessions,
		Grants: biz.NewSubjectGrants(e.roles, e.deps, biz.NewDataScopeComposer(nil)),
		Menus:  biz.NewMenuReader(e.cat, e.tenants, biz.NewFeatureGate(e.cat, e.tenants, nil)), Sealer: e.sealer,
		Auth: e.uc(), Auditor: e.auditor, Clock: e.clk,
	})
}

// accountTestCatalog 构造账号菜单测试用的目录：两层嵌套目录、页面下的按钮、没有子节点的目录与平台专用目录。
func accountTestCatalog(t *testing.T) *biz.Catalog {
	t.Helper()
	name := biz.I18nText{Zh: "名", En: "name"}
	c, err := biz.NewCatalog(1,
		[]biz.Menu{
			{Code: "system", Kind: biz.MenuDirectory, Name: name, SortOrder: 1},
			{Code: "system-iam", Parent: "system", Kind: biz.MenuDirectory, Name: name, SortOrder: 1},
			{Code: "system-iam-user", Parent: "system-iam", Kind: biz.MenuPage, Name: name, Permission: "iam:user:read"},
			{Code: "system-iam-user-create", Parent: "system-iam-user", Kind: biz.MenuAction, Name: name, Permission: "iam:user:create"},
			{Code: "system-role", Parent: "system", Kind: biz.MenuPage, Name: name, Permission: "iam:role:read", SortOrder: 2},
			{Code: "audit", Kind: biz.MenuDirectory, Name: name, SortOrder: 2},
			{Code: "audit-log", Parent: "audit", Kind: biz.MenuPage, Name: name, Permission: "audit:log:read"},
			{Code: "empty", Kind: biz.MenuDirectory, Name: name, SortOrder: 3},
			{Code: "platform", Kind: biz.MenuDirectory, Name: name, PlatformOnly: true, SortOrder: 4},
			{Code: "platform-tenant", Parent: "platform", Kind: biz.MenuPage, Name: name, Permission: "iam:tenant:read"},
		},
		nil,
		[]biz.Plan{{Code: "basic", Name: name, DefaultStorageTier: biz.StorageTierD30}},
		nil,
	)
	require.NoError(t, err)
	return c
}

// accountTenant 返回租户 tid（tid 为平台租户时为平台租户），套餐 basic。
func accountTenant(tid uuid.UUID) *biz.Tenant {
	t := authTenant()
	if tid == biz.PlatformTenantID {
		t = authPlatformTenant()
	}
	t.DisplayName, t.PlanCode = "Acme", "basic"
	return t
}

// accountUser 返回租户 tid 中带完整 PII 的本人。
func accountUser(tid uuid.UUID) *biz.User {
	u := authUser(tid)
	u.PII = userSealed(accountPII)
	return u
}

// accountRole 返回一个自定义角色。
func accountRole(code string, scope biz.DataScope, perms ...string) *biz.Role {
	return &biz.Role{
		ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(code)), TenantID: tenantA, Code: code, DataScope: scope,
		Permissions: perms,
	}
}

// accountSession 返回本人当前的有效会话 authOldSID。
func accountSession(tid uuid.UUID) *biz.Session { return authRefreshSession(tid) }

// accountExpectTenant 登记读取租户（账号与菜单可见性都会读取）。
func (e *accountEnv) accountExpectTenant(t *biz.Tenant) {
	e.tenants.EXPECT().GetTenant(gomock.Any(), t.ID).Return(t, nil).AnyTimes()
}

// TestAccountGet 断言 GetAccount：本人规则（代租户主体取 htid）、权限并集（升序去重）、菜单按权限过滤且目录只在有可见
// 子节点时保留、上级不可见的节点不可见、平台超级管理员全部菜单可见、邮箱 / 手机号为完整值、只读快照。
func TestAccountGet(t *testing.T) {
	t.Parallel()
	all := []string{
		"system", "audit", "empty", "platform", "audit-log", "platform-tenant", "system-iam", "system-role",
		"system-iam-user", "system-iam-user-create",
	}
	cases := []struct {
		name      string
		tid       uuid.UUID
		ctx       func(t *testing.T) context.Context
		roles     []*biz.Role
		wantCodes []string
		wantPerms []string
		wantMenus []string
		wantScope biz.DataScope
		wantPadm  bool
	}{
		{
			name: "没有角色：权限与菜单为空", tid: tenantA,
			ctx: func(t *testing.T) context.Context { return authSelf(t, nil) },
		},
		{
			name: "权限并集与菜单过滤", tid: tenantA,
			ctx: func(t *testing.T) context.Context { return authSelf(t, nil) },
			roles: []*biz.Role{
				accountRole("ops", biz.DataScopeAll, "iam:role:*", "iam:user:read"),
				accountRole("auditor", biz.DataScopeSelf, "audit:log:read", "iam:user:read"),
			},
			wantCodes: []string{"auditor", "ops"},
			wantPerms: []string{"audit:log:read", "iam:role:*", "iam:user:read"},
			wantMenus: []string{"system", "audit", "audit-log", "system-iam", "system-role", "system-iam-user"},
			wantScope: biz.DataScopeAll,
		},
		{
			name: "只授予按钮、未授予其页面：按钮及其上级目录都不可见", tid: tenantA,
			ctx: func(t *testing.T) context.Context { return authSelf(t, nil) },
			roles: []*biz.Role{
				accountRole("creator", biz.DataScopeAll, "iam:user:create", "audit:log:read"),
			},
			wantCodes: []string{"creator"},
			wantPerms: []string{"audit:log:read", "iam:user:create"},
			wantMenus: []string{"audit", "audit-log"},
			wantScope: biz.DataScopeAll,
		},
		{
			name: "平台超级管理员代租户：本人在平台租户、全部菜单可见", tid: biz.PlatformTenantID,
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) {
					p.HomeTenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
				})
			},
			roles: []*biz.Role{{
				ID: authRoleID, TenantID: biz.PlatformTenantID, Code: biz.TemplatePlatformSuperAdmin,
				TemplateCode: biz.TemplatePlatformSuperAdmin, DataScope: biz.DataScopeAll, Permissions: []string{"*:*:*"},
			}},
			wantCodes: []string{biz.TemplatePlatformSuperAdmin},
			wantPerms: []string{"*:*:*"},
			wantMenus: func() []string {
				out := make([]string, 0, len(all))
				for _, c := range all {
					if c != "empty" {
						out = append(out, c)
					}
				}
				return out
			}(),
			wantScope: biz.DataScopeAll,
			wantPadm:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAccountEnv(t)
			tenant := accountTenant(tc.tid)
			e.accountExpectTenant(tenant)
			e.users.EXPECT().GetUser(gomock.Any(), tc.tid, authUserID, biz.LockNone).Return(accountUser(tc.tid), nil)
			e.roles.EXPECT().SubjectRoles(gomock.Any(), tc.tid, biz.SubjectUser, authUserID).Return(tc.roles, nil)

			v, err := e.account().Get(tc.ctx(t))
			require.NoError(t, err)
			assert.Equal(t, 1, e.tx.snapshots, "只读快照")
			assert.Empty(t, e.tx.tenants, "不开写事务")
			assert.Same(t, tenant, v.Tenant)
			assert.Equal(t, authUserID, v.User.User.ID)
			assert.Equal(t, accountPII.Email, v.User.Email, "邮箱为完整值")
			assert.Equal(t, accountPII.Phone, v.User.Phone, "手机号为完整值")
			assert.Equal(t, tc.wantPadm, v.User.PlatformAdmin)
			assert.Equal(t, tc.wantPadm, v.Grant.PlatformAdmin)
			assert.ElementsMatch(t, tc.wantCodes, v.Grant.RoleCodes)
			assert.Equal(t, tc.wantPerms, accountNilIfEmpty(v.Grant.Permissions))
			assert.Equal(t, tc.wantMenus, accountNilIfEmpty(menuCodes(v.Menus)))
			if tc.wantScope != biz.DataScopeUnspecified {
				assert.Equal(t, tc.wantScope, v.Grant.Scope.Scope)
			}
		})
	}
}

// accountNilIfEmpty 把空切片规范为 nil（便于与未设置的期望值比较）。
func accountNilIfEmpty(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	return s
}

// TestAccountGetErrors 断言 GetAccount 的错误透传：本人已删除 USER_NOT_FOUND、读租户失败、解密失败；非用户主体被拒。
func TestAccountGetErrors(t *testing.T) {
	t.Parallel()
	t.Run("本人已删除", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.accountExpectTenant(accountTenant(tenantA))
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).
			Return(nil, biz.ErrUserNotFound.WithMetadata("user_id", authUserID.String()))
		_, err := e.account().Get(authSelf(t, nil))
		requireAuthReason(t, err, "USER_NOT_FOUND", map[string]string{"user_id": authUserID.String()})
	})
	t.Run("读租户失败", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(nil, errAuthBoom)
		_, err := e.account().Get(authSelf(t, nil))
		require.ErrorIs(t, err, errAuthBoom)
		assert.Zero(t, e.tx.snapshots)
	})
	t.Run("解密失败", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.sealer.openErr = errAuthBoom
		e.accountExpectTenant(accountTenant(tenantA))
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(accountUser(tenantA), nil)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return(nil, nil)
		_, err := e.account().Get(authSelf(t, nil))
		require.ErrorIs(t, err, errAuthBoom)
	})
	t.Run("应用主体", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		_, err := e.account().Get(authSelf(t, func(p *principal.Principal) { p.Type = principal.TypeApp }))
		requireAuthReason(t, err, errorx.ReasonPermissionDenied, nil)
	})
}

// accountUpdateCase 是 UpdateAccount 的一个用例。
type accountUpdateCase struct {
	name string
	ctx  func(t *testing.T) context.Context
	in   biz.AccountUpdate
	// pre 为事务外读到的用户（修改 PII 时）；nil 表示与 locked 相同。
	pre *biz.User
	// locked 为锁内读到的用户。
	locked *biz.User
	// session 为当前会话；nil 表示 accountSession。
	session *biz.Session
	// noSessionRead 为 true 表示不读取会话（本人已禁用或主体没有会话）。
	noSessionRead bool
	// update 为 true 表示期望写入。
	update      bool
	wantChanged []string
	wantReason  string
	wantPatch   func(t *testing.T, p biz.UserPatch)
}

// TestAccountUpdate 断言 UpdateAccount：掩码字段、PII 合并（只改其一时保留另一个）、无变化幂等（Auditor 0 次）、
// 先校验 etag 再判定有无变化、有变化 Auditor 1 次且审计不含 PII、本人已禁用与当前会话已结束被拒。
func TestAccountUpdate(t *testing.T) {
	t.Parallel()
	str := func(s string) *string { return &s }
	disabled := accountUser(tenantA)
	disabled.State = biz.UserDisabled
	revoked := authEndedSession(tenantA)
	expired := accountSession(tenantA)
	expired.IdleExpireAt = authNow
	otherUser := accountSession(tenantA)
	otherUser.UserID = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e9")
	cases := []accountUpdateCase{
		{
			name: "只改显示名", in: biz.AccountUpdate{DisplayName: str("Alice Liddell"), ExpectedRevision: 4},
			update: true, wantChanged: []string{"display_name"},
			wantPatch: func(t *testing.T, p biz.UserPatch) {
				assert.Equal(t, "Alice Liddell", *p.DisplayName)
				assert.Nil(t, p.PII)
			},
		},
		{
			name: "只改邮箱：规范化并保留手机号", in: biz.AccountUpdate{Email: str("  Alice@New.Example  ")},
			update: true, wantChanged: []string{"email"},
			wantPatch: func(t *testing.T, p biz.UserPatch) {
				assert.Nil(t, p.DisplayName)
				want := userSealed(biz.UserPII{Email: "alice@new.example", Phone: accountPII.Phone})
				assert.Equal(t, &want, p.PII)
			},
		},
		{
			name: "清除手机号", in: biz.AccountUpdate{Phone: str(" ")},
			update: true, wantChanged: []string{"phone"},
			wantPatch: func(t *testing.T, p biz.UserPatch) {
				want := userSealed(biz.UserPII{Email: accountPII.Email})
				assert.Equal(t, &want, p.PII)
			},
		},
		{
			name: "三个字段", in: biz.AccountUpdate{
				DisplayName: str("A"), Email: str("a@b.example"), Phone: str("+8613800000002"),
			},
			update: true, wantChanged: []string{"display_name", "email", "phone"},
		},
		{
			name: "无变化且 etag 正确：幂等", in: biz.AccountUpdate{
				DisplayName: str("Alice"), Email: str(accountPII.Email), ExpectedRevision: 4,
			},
		},
		{
			name: "无变化但 etag 过期", in: biz.AccountUpdate{DisplayName: str("Alice"), ExpectedRevision: 3},
			wantReason: errorx.ReasonConflict,
		},
		{
			name: "有变化但 etag 过期", in: biz.AccountUpdate{DisplayName: str("B"), ExpectedRevision: 3},
			wantReason: errorx.ReasonConflict,
		},
		{
			name: "本人已禁用（锁内）", in: biz.AccountUpdate{DisplayName: str("B")}, locked: disabled,
			noSessionRead: true, wantReason: "USER_DISABLED",
		},
		{
			name: "本人已禁用（事务外）", in: biz.AccountUpdate{Email: str("x@y.example")}, pre: disabled,
			noSessionRead: true, wantReason: "USER_DISABLED",
		},
		{
			name: "当前会话已吊销", in: biz.AccountUpdate{DisplayName: str("B")}, session: revoked,
			wantReason: "USER_SESSION_NOT_FOUND",
		},
		{
			name: "当前会话已过期", in: biz.AccountUpdate{DisplayName: str("B")}, session: expired,
			wantReason: "USER_SESSION_NOT_FOUND",
		},
		{
			name: "当前会话不属于本人", in: biz.AccountUpdate{DisplayName: str("B")}, session: otherUser,
			wantReason: "USER_SESSION_NOT_FOUND",
		},
		{
			name: "主体没有会话", in: biz.AccountUpdate{DisplayName: str("B")},
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.SessionID = "" })
			},
			noSessionRead: true, wantReason: "USER_SESSION_NOT_FOUND",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runAccountUpdate(t, newAccountEnv(t), tc)
		})
	}
}

// runAccountUpdate 登记一个 UpdateAccount 用例的期望并执行断言。
func runAccountUpdate(t *testing.T, e *accountEnv, tc accountUpdateCase) {
	t.Helper()
	ctx := authSelf(t, nil)
	if tc.ctx != nil {
		ctx = tc.ctx(t)
	}
	locked := tc.locked
	if locked == nil {
		locked = accountUser(tenantA)
	}
	pre := tc.pre
	if pre == nil {
		pre = locked
	}
	session := tc.session
	if session == nil {
		session = accountSession(tenantA)
	}
	e.accountExpectTenant(accountTenant(tenantA))
	piiChange := tc.in.Email != nil || tc.in.Phone != nil
	if piiChange {
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(pre, nil)
	}
	if !piiChange || pre.Active() {
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(locked, nil)
	}
	if !tc.noSessionRead {
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).Return(session, nil).
			MinTimes(1)
	}
	if tc.wantReason == "" || tc.wantReason == errorx.ReasonConflict {
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return(nil, nil).
			MaxTimes(1)
	}
	var patch biz.UserPatch
	if tc.update {
		e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, authUserID, gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, p biz.UserPatch) (*biz.User, error) {
				patch = p
				out := locked.Clone()
				if p.DisplayName != nil {
					out.DisplayName = *p.DisplayName
				}
				if p.PII != nil {
					out.PII = *p.PII
				}
				out.Revision++
				return out, nil
			})
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, entries ...biz.AuditEntry) error {
				e.audits = append(e.audits, entries...)
				return nil
			}).Times(1)
	}

	v, err := e.account().Update(ctx, tc.in)
	if tc.wantReason != "" {
		requireAuthReason(t, err, tc.wantReason, nil)
		if tc.wantReason == "USER_SESSION_NOT_FOUND" && !tc.noSessionRead {
			assert.Equal(t, authOldSID.String(), errorx.From(err).Metadata()["session_id"])
		}
		assert.Empty(t, e.audits)
		return
	}
	require.NoError(t, err)
	if !tc.update {
		assert.Equal(t, int64(4), v.User.User.Revision, "无变化不写")
		assert.Empty(t, e.audits)
		return
	}
	assert.Equal(t, int64(5), v.User.User.Revision)
	if tc.wantPatch != nil {
		tc.wantPatch(t, patch)
	}
	require.Len(t, e.audits, 1)
	a := e.audits[0]
	assert.Equal(t, "user", a.Entity)
	assert.Equal(t, "updated", a.Action)
	assert.Equal(t, "users/"+authUserID.String(), a.ResourceName)
	assert.Equal(t, tc.wantChanged, a.ChangedFields)
	assert.Nil(t, a.Actor, "操作者取 context 中的本人")
	for _, val := range []any{a.Old, a.New} {
		uv, ok := val.(*biz.UserView)
		require.True(t, ok)
		assert.Empty(t, uv.Email, "审计值不含 PII")
		assert.Empty(t, uv.Phone, "审计值不含 PII")
	}
	// 返回值为更新后的完整 PII。
	pii, err := e.sealer.Open(t.Context(), tenantA, authUserID, v.User.User.PII)
	require.NoError(t, err)
	assert.Equal(t, pii.Email, v.User.Email)
	assert.Equal(t, pii.Phone, v.User.Phone)
}

// TestAccountUpdateRetry 断言 PII 的乐观重试：锁内 revision 与事务外不同则重新执行事务外的读取与合并，第二次一致时
// 成功；连续 3 次不一致返回 CONFLICT（不写入、不审计）。
func TestAccountUpdateRetry(t *testing.T) {
	t.Parallel()
	email := "new@example.com"
	t.Run("重试后成功", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.accountExpectTenant(accountTenant(tenantA))
		stale := accountUser(tenantA)
		fresh := accountUser(tenantA)
		fresh.Revision, fresh.PII = 5, userSealed(biz.UserPII{Email: accountPII.Email, Phone: "+8613800000009"})
		gomock.InOrder(
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(stale, nil),
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(fresh, nil),
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(fresh, nil),
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(fresh, nil),
		)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).
			Return(accountSession(tenantA), nil).Times(4)
		e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return(nil, nil)
		e.users.EXPECT().UpdateUser(gomock.Any(), tenantA, authUserID, gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, p biz.UserPatch) (*biz.User, error) {
				want := userSealed(biz.UserPII{Email: email, Phone: "+8613800000009"})
				assert.Equal(t, &want, p.PII, "按最新值合并，保留并发写入的手机号")
				out := fresh.Clone()
				out.PII, out.Revision = *p.PII, 6
				return out, nil
			})
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).Times(1)

		v, err := e.account().Update(authSelf(t, nil), biz.AccountUpdate{Email: &email})
		require.NoError(t, err)
		assert.Equal(t, email, v.User.Email)
	})
	t.Run("重试用尽", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.accountExpectTenant(accountTenant(tenantA))
		stale := accountUser(tenantA)
		fresh := accountUser(tenantA)
		fresh.Revision = 5
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(stale, nil).Times(3)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(fresh, nil).Times(3)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).
			Return(accountSession(tenantA), nil).Times(6)

		_, err := e.account().Update(authSelf(t, nil), biz.AccountUpdate{Email: &email})
		requireAuthReason(t, err, errorx.ReasonConflict, nil)
		assert.Equal(t, 3, e.sealer.seals, "每次重试重新合并加密")
	})
	t.Run("加密失败", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.sealer.sealErr = errAuthBoom
		e.accountExpectTenant(accountTenant(tenantA))
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(accountUser(tenantA), nil)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).
			Return(accountSession(tenantA), nil)
		_, err := e.account().Update(authSelf(t, nil), biz.AccountUpdate{Email: &email})
		require.ErrorIs(t, err, errAuthBoom)
	})
}

// TestAccountListSessions 断言本人会话列表：本人租户（代租户取 htid）、只读快照、上限 50、当前会话只在出现在列表中时标出；
// 本人已删除 USER_NOT_FOUND。
func TestAccountListSessions(t *testing.T) {
	t.Parallel()
	other := func(tid uuid.UUID) *biz.Session {
		s := accountSession(tid)
		s.ID = authOldSID2
		return s
	}
	cases := []struct {
		name string
		tid  uuid.UUID
		ctx  func(t *testing.T) context.Context
		// list 为 ListUserSessions 返回的会话（以租户构造）。
		list    func(tid uuid.UUID) []*biz.Session
		current uuid.UUID
	}{
		{
			name: "本租户", tid: tenantA, current: authOldSID,
			ctx:  func(t *testing.T) context.Context { return authSelf(t, nil) },
			list: func(tid uuid.UUID) []*biz.Session { return []*biz.Session{other(tid), accountSession(tid)} },
		},
		{
			name: "代租户主体取 htid", tid: biz.PlatformTenantID, current: authOldSID,
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.HomeTenantID = biz.PlatformTenantID.String() })
			},
			list: func(tid uuid.UUID) []*biz.Session { return []*biz.Session{accountSession(tid)} },
		},
		{
			name: "主体没有会话", tid: tenantA, current: uuid.Nil,
			ctx: func(t *testing.T) context.Context {
				return authSelf(t, func(p *principal.Principal) { p.SessionID = "" })
			},
			list: func(tid uuid.UUID) []*biz.Session { return []*biz.Session{accountSession(tid)} },
		},
		{
			name: "当前会话不在列表中（已结束）", tid: tenantA, current: uuid.Nil,
			ctx:  func(t *testing.T) context.Context { return authSelf(t, nil) },
			list: func(tid uuid.UUID) []*biz.Session { return []*biz.Session{other(tid)} },
		},
		{
			name: "没有有效会话", tid: tenantA, current: uuid.Nil,
			ctx:  func(t *testing.T) context.Context { return authSelf(t, nil) },
			list: func(uuid.UUID) []*biz.Session { return nil },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newAccountEnv(t)
			want := tc.list(tc.tid)
			e.users.EXPECT().GetUser(gomock.Any(), tc.tid, authUserID, biz.LockNone).Return(accountUser(tc.tid), nil)
			e.sessions.EXPECT().ListUserSessions(gomock.Any(), tc.tid, authUserID, authNow, biz.AuthMaxAccountSessions).
				Return(want, nil)
			got, current, uid, err := e.account().ListSessions(tc.ctx(t))
			require.NoError(t, err)
			assert.Equal(t, want, got)
			assert.Equal(t, tc.current, current)
			assert.Equal(t, authUserID, uid)
			assert.Equal(t, 1, e.tx.snapshots)
		})
	}
	t.Run("本人已删除", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).
			Return(nil, biz.ErrUserNotFound.WithMetadata("user_id", authUserID.String()))
		_, _, _, err := e.account().ListSessions(authSelf(t, nil))
		requireAuthReason(t, err, "USER_NOT_FOUND", map[string]string{"user_id": authUserID.String()})
	})
	t.Run("读取失败", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(accountUser(tenantA), nil)
		e.sessions.EXPECT().ListUserSessions(gomock.Any(), tenantA, authUserID, authNow, 50).Return(nil, errAuthBoom)
		_, _, _, err := e.account().ListSessions(authSelf(t, nil))
		require.ErrorIs(t, err, errAuthBoom)
	})
}

// TestAccountRevokeSession 断言吊销本人会话：资源名中的用户不是本人 USER_SESSION_NOT_FOUND（不开事务）；吊销本人的另一个
// 会话委托 Logout 的实现（原因 logout、Auditor 1 次）；已结束幂等（Auditor 0 次）；本人已删除 USER_NOT_FOUND（含会话已结束时，
// 不吊销）。
func TestAccountRevokeSession(t *testing.T) {
	t.Parallel()
	t.Run("不是本人", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		other := uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e9")
		err := e.account().RevokeSession(authSelf(t, nil), other, authOldSID2)
		requireAuthReason(t, err, "USER_SESSION_NOT_FOUND", map[string]string{"session_id": authOldSID2.String()})
		assert.Empty(t, e.tx.tenants)
		assert.Zero(t, e.tx.snapshots)
	})
	t.Run("本人已删除", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).
			Return(nil, biz.ErrUserNotFound.WithMetadata("user_id", authUserID.String()))
		err := e.account().RevokeSession(authSelf(t, nil), authUserID, authOldSID)
		requireAuthReason(t, err, "USER_NOT_FOUND", map[string]string{"user_id": authUserID.String()})
		assert.Empty(t, e.tx.tenants, "不开写事务、不吊销")
	})
	t.Run("吊销本人的另一个会话", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		e.recordLogs()
		ended := authEndedSession(tenantA)
		ended.ID = authOldSID2
		e.revoker.EXPECT().RevokeSessions(gomock.Any(), tenantA, authUserID, []uuid.UUID{authOldSID2}, "logout").
			Return([]uuid.UUID{authOldSID2}, nil)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID2, biz.LockNone).Return(ended, nil)
		// 事务前确认本人存在一次，实际吊销后读回用户一次。
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(authUser(tenantA), nil).Times(2)
		e.recordAudits(1)
		require.NoError(t, e.account().RevokeSession(authSelf(t, nil), authUserID, authOldSID2))
		require.Len(t, e.logs, 1)
		assert.Equal(t, biz.LoginEventLogout, e.logs[0].Event)
		assert.Equal(t, authOldSID2, e.logs[0].SessionID)
		require.Len(t, e.audits, 1)
		assert.Equal(t, "revoked", e.audits[0].Action)
	})
	t.Run("已结束幂等", func(t *testing.T) {
		t.Parallel()
		e := newAccountEnv(t)
		ended := authEndedSession(tenantA)
		e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(authUser(tenantA), nil)
		e.revoker.EXPECT().RevokeSessions(gomock.Any(), tenantA, authUserID, []uuid.UUID{authOldSID}, "logout").
			Return(nil, nil)
		e.sessions.EXPECT().GetSession(gomock.Any(), tenantA, authOldSID, biz.LockNone).Return(ended, nil)
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Times(0)
		require.NoError(t, e.account().RevokeSession(authSelf(t, nil), authUserID, authOldSID))
	})
}

// TestAccountMenusOrder 断言菜单过滤保持目录顺序（按层级、排序号、编码），通配权限按权限码匹配，不可见按钮被去掉。
func TestAccountMenusOrder(t *testing.T) {
	t.Parallel()
	e := newAccountEnv(t)
	e.accountExpectTenant(accountTenant(tenantA))
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockNone).Return(accountUser(tenantA), nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, authUserID).Return([]*biz.Role{
		accountRole("ops", biz.DataScopeAll, "iam:*:read"),
	}, nil)
	v, err := e.account().Get(authSelf(t, nil))
	require.NoError(t, err)
	assert.Equal(t, []string{"system", "system-iam", "system-role", "system-iam-user"}, menuCodes(v.Menus))
}
