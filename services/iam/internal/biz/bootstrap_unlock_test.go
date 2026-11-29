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
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// bgTx 是记录事务回调的 Transactor：inTx 为回调执行期间的标记，供仓储与审计替身断言自己在同一个回调内被调用。
type bgTx struct {
	tenants []uuid.UUID
	inTx    bool
}

func (t *bgTx) InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	t.tenants = append(t.tenants, tenantID)
	t.inTx = true
	defer func() { t.inTx = false }()
	return fn(ctx)
}

func (t *bgTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

// bgAuditor 记录审计及写入时是否处于事务回调内。
type bgAuditor struct {
	tx      *bgTx
	entries []biz.AuditEntry
	inTx    []bool
	err     error
}

func (a *bgAuditor) Record(_ context.Context, entries ...biz.AuditEntry) error {
	a.inTx = append(a.inTx, a.tx.inTx)
	if a.err != nil {
		return a.err
	}
	a.entries = append(a.entries, entries...)
	return nil
}

// bgEnv 是 break-glass 用例的测试环境：强制下线使用 bgTx / bgAuditor，解锁复用用户用例的测试环境。
type bgEnv struct {
	*userEnv
	reader *mock.MockTenantReader
	tx     *bgTx
	audit  *bgAuditor
	bg     *biz.BreakGlass
}

func newBGEnv(t *testing.T) *bgEnv {
	t.Helper()
	ue := newUserEnv(t)
	tx := &bgTx{}
	e := &bgEnv{
		userEnv: ue, reader: mock.NewMockTenantReader(gomock.NewController(t)), tx: tx, audit: &bgAuditor{tx: tx},
	}
	e.bg = biz.NewBreakGlass(biz.BreakGlassDeps{
		Tx: tx, Tenants: e.reader, Users: ue.users, Versions: biz.NewVersions(ue.vrepo, ue.sessions, ue.apps, ue.events, nil),
		Auditor: e.audit, Unlocker: ue.uc,
	})
	return e
}

// systemCLI 断言 context 主体为 system:iam-cli。
func systemCLI(ctx context.Context, t *testing.T) {
	t.Helper()
	p, ok := principal.From(ctx)
	require.True(t, ok)
	assert.Equal(t, principal.TypeService, p.Type)
	assert.Equal(t, biz.ActorCLI, p.ID)
}

func TestBreakGlassResolveTenant(t *testing.T) {
	t.Parallel()
	e := newBGEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").
		DoAndReturn(func(ctx context.Context, _ string) (*biz.Tenant, error) {
			systemCLI(ctx, t)
			return tenantRow(), nil
		})
	got, err := e.bg.ResolveTenant(t.Context(), "acme")
	require.NoError(t, err)
	assert.Equal(t, tenantA, got.ID)

	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "nope").Return(nil, biz.ErrTenantNotFound)
	_, err = e.bg.ResolveTenant(t.Context(), "nope")
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

// 强制下线：吊销与审计在同一个事务回调内；非平台租户吊销数 > 0 时租户与平台各一条，吊销数为 0 只记平台一条；
// 目标即平台租户时总是只记一条。操作者一律为 system:iam-cli。
func TestBreakGlassForceLogout(t *testing.T) {
	t.Parallel()
	actor := biz.SystemActor(biz.ActorCLI)
	two := []uuid.UUID{uuid.New(), uuid.New()}
	cases := []struct {
		name    string
		tenant  uuid.UUID
		revoked []uuid.UUID
		audits  []uuid.UUID // 审计的 TenantID（按写入顺序）
	}{
		{"普通租户有会话", tenantA, two, []uuid.UUID{tenantA, biz.PlatformTenantID}},
		{"普通租户无会话", tenantA, nil, []uuid.UUID{biz.PlatformTenantID}},
		{"平台租户有会话", biz.PlatformTenantID, two, []uuid.UUID{biz.PlatformTenantID}},
		{"平台租户无会话", biz.PlatformTenantID, nil, []uuid.UUID{biz.PlatformTenantID}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newBGEnv(t)
			target := userWith(userTarget(), func(u *biz.User) { u.TenantID = c.tenant })
			e.users.EXPECT().GetUserByUsername(gomock.Any(), c.tenant, "zhang", biz.LockShare).
				DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ string, _ biz.LockMode) (*biz.User, error) {
					systemCLI(ctx, t)
					assert.True(t, e.tx.inTx)
					return target, nil
				})
			e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), c.tenant, userTargetID, "force_logout", uuid.Nil).
				DoAndReturn(func(context.Context, uuid.UUID, uuid.UUID, string, uuid.UUID) ([]uuid.UUID, error) {
					assert.True(t, e.tx.inTx, "吊销在事务回调内")
					return c.revoked, nil
				})
			n, err := e.bg.ForceLogout(t.Context(), c.tenant, " Zhang ")
			require.NoError(t, err)
			assert.Equal(t, len(c.revoked), n)
			assert.Equal(t, []uuid.UUID{c.tenant}, e.tx.tenants, "一个租户事务")
			assert.Equal(t, []bool{true}, e.audit.inTx, "审计与吊销在同一个事务回调内写入")
			got := make([]uuid.UUID, 0, len(e.audit.entries))
			for _, a := range e.audit.entries {
				got = append(got, a.TenantID)
				assert.Equal(t, "user.force_logged_out", a.Entity+"."+a.Action)
				assert.Equal(t, "users/"+userTargetID.String(), a.ResourceName)
				assert.Equal(t, actor, a.Actor)
			}
			assert.Equal(t, c.audits, got)
			if len(c.revoked) > 0 {
				require.Len(t, e.events.events, 1)
				assert.Equal(t, biz.TokenRevoked{
					UserID: userTargetID, SessionIDs: c.revoked, Reason: biz.RevokeForceLogout,
				}, e.events.events[0].Payload, "发布 token.revoked")
			} else {
				assert.Empty(t, e.events.events)
			}
		})
	}
}

func TestBreakGlassForceLogoutErrors(t *testing.T) {
	t.Parallel()
	e := newBGEnv(t)
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "nobody", biz.LockShare).Return(nil, biz.ErrUserNotFound)
	_, err := e.bg.ForceLogout(t.Context(), tenantA, "nobody")
	require.ErrorIs(t, err, biz.ErrUserNotFound)

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockShare).Return(userTarget(), nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), uuid.Nil).
		Return(nil, errUserBoom)
	_, err = e.bg.ForceLogout(t.Context(), tenantA, "zhang")
	require.ErrorIs(t, err, errUserBoom)
	assert.Empty(t, e.audit.inTx, "吊销失败不审计")

	e.audit.err = errUserBoom
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockShare).Return(userTarget(), nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, gomock.Any(), uuid.Nil).
		Return([]uuid.UUID{uuid.New()}, nil)
	n, err := e.bg.ForceLogout(t.Context(), tenantA, "zhang")
	require.ErrorIs(t, err, errUserBoom)
	assert.Zero(t, n, "审计失败整体回滚，不报告吊销数")
}

// 解锁复用 UnlockByUsername：操作者为 system:iam-cli；Valkey 不可用的错误原样上抛（IsStateUnavailable）。
func TestBreakGlassUnlock(t *testing.T) {
	t.Parallel()
	e := newBGEnv(t)
	actor := biz.SystemActor(biz.ActorCLI)
	locked := userWith(userTarget(), func(x *biz.User) { x.FailedLoginCount = 2 })
	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(locked, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.users.EXPECT().ClearLockout(gomock.Any(), tenantA, userTargetID).Return(userTarget(), nil)
	e.login.EXPECT().Unlock(gomock.Any(), biz.LoginSubject{TenantID: tenantA, Username: "zhang"}).
		DoAndReturn(func(ctx context.Context, _ biz.LoginSubject) error {
			systemCLI(ctx, t)
			return nil
		})
	u, err := e.bg.Unlock(t.Context(), tenantA, "zhang")
	require.NoError(t, err)
	assert.Equal(t, userTargetID, u.ID)
	require.Len(t, e.auditor.entries, 2, "目标租户与平台租户各一条 user.unlocked")
	for _, a := range e.auditor.entries {
		assert.Equal(t, "user.unlocked", a.Entity+"."+a.Action)
		assert.Equal(t, actor, a.Actor)
	}
	assert.Equal(t, biz.PlatformTenantID, e.auditor.entries[1].TenantID)

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "zhang", biz.LockUpdate).Return(userTarget(), nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), tenantA, biz.SubjectUser, userTargetID).Return(nil, nil)
	e.login.EXPECT().Unlock(gomock.Any(), gomock.Any()).Return(biz.ErrStateUnavailable)
	_, err = e.bg.Unlock(t.Context(), tenantA, "zhang")
	assert.True(t, biz.IsStateUnavailable(err))
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))

	e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, "nobody", biz.LockUpdate).Return(nil, biz.ErrUserNotFound)
	_, err = e.bg.Unlock(t.Context(), tenantA, "nobody")
	require.ErrorIs(t, err, biz.ErrUserNotFound)
}
