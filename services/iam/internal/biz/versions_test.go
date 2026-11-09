package biz_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var (
	tenantA = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ab")
	userA   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ac")
)

type versionsEnv struct {
	repo     *mock.MockVersionRepo
	sessions *mock.MockSessionRevokeRepo
	apps     *mock.MockAppOwnerRepo
	events   *recordingEvents
	metrics  *countingMetrics
	v        *biz.Versions
}

func newVersionsEnv(t *testing.T) *versionsEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &versionsEnv{
		repo: mock.NewMockVersionRepo(ctrl), sessions: mock.NewMockSessionRevokeRepo(ctrl),
		apps: mock.NewMockAppOwnerRepo(ctrl), events: &recordingEvents{}, metrics: newCountingMetrics(),
	}
	e.v = biz.NewVersions(e.repo, e.sessions, e.apps, e.events, e.metrics)
	return e
}

func TestBumpPermAndOrgTree(t *testing.T) {
	t.Parallel()
	e := newVersionsEnv(t)
	ctx := t.Context()
	e.repo.EXPECT().LockTenantSetting(ctx, tenantA).Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 3}, nil)
	s, err := e.v.LockTenant(ctx, tenantA)
	require.NoError(t, err)
	assert.Equal(t, int64(3), s.PermVersion)

	e.repo.EXPECT().BumpPermVersion(ctx, tenantA).
		Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 4, OrgTreeVersion: 7}, nil)
	_, err = e.v.BumpPerm(ctx, tenantA, biz.PermReasonRoleDeleted, []string{"ops"})
	require.NoError(t, err)
	e.repo.EXPECT().BumpOrgTreeVersion(ctx, tenantA).
		Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 4, OrgTreeVersion: 8}, nil)
	_, err = e.v.BumpOrgTree(ctx, tenantA)
	require.NoError(t, err)

	require.Len(t, e.events.events, 2)
	assert.Equal(t, biz.PermissionChanged{
		PermVersion: 4, OrgTreeVersion: 7, Reason: biz.PermReasonRoleDeleted,
		RoleCodes: []string{"ops"},
	}, e.events.events[0].Payload)
	assert.Equal(t, biz.PermissionChanged{PermVersion: 4, OrgTreeVersion: 8, Reason: biz.PermReasonDepartmentTreeChanged},
		e.events.events[1].Payload)
	assert.Zero(t, e.events.events[0].AggregateVersion, "permission.changed 的 aggregate_version 为 0")
	assert.Equal(t, []string{"perm/role_deleted", "org_tree/department_tree_changed"}, e.metrics.bumps)

	boom := errors.New("boom")
	e.repo.EXPECT().BumpPermVersion(ctx, tenantA).Return(nil, boom)
	_, err = e.v.BumpPerm(ctx, tenantA, biz.PermReasonRoleDeleted, nil)
	require.ErrorIs(t, err, boom)
	e.repo.EXPECT().BumpOrgTreeVersion(ctx, tenantA).Return(nil, boom)
	_, err = e.v.BumpOrgTree(ctx, tenantA)
	require.ErrorIs(t, err, boom)
	e.repo.EXPECT().BumpPermVersion(ctx, tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
	e.events.err = boom
	_, err = e.v.BumpPerm(ctx, tenantA, biz.PermReasonRoleDeleted, nil)
	require.ErrorIs(t, err, boom)
}

func TestBumpUser(t *testing.T) {
	t.Parallel()
	e := newVersionsEnv(t)
	ctx := t.Context()
	e.repo.EXPECT().BumpUserAuthzVersion(ctx, tenantA, userA).Return(int64(9), nil)
	v, err := e.v.BumpUser(ctx, tenantA, userA, biz.RevokeUserRolesChanged)
	require.NoError(t, err)
	assert.Equal(t, int64(9), v)
	require.Len(t, e.events.events, 1)
	assert.Equal(t, biz.TokenRevoked{
		UserID: userA, Reason: biz.RevokeUserRolesChanged, RefreshAllowed: true,
		MinUserVersion: 9,
	}, e.events.events[0].Payload)
	assert.Equal(t, []string{"user/user_roles_changed"}, e.metrics.bumps)

	e.repo.EXPECT().BumpUserAuthzVersion(ctx, tenantA, userA).Return(int64(0), biz.ErrUserNotFound)
	_, err = e.v.BumpUser(ctx, tenantA, userA, biz.RevokeUserRolesChanged)
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	e.repo.EXPECT().BumpUserAuthzVersion(ctx, tenantA, userA).Return(int64(10), nil)
	e.events.err = errors.New("boom")
	_, err = e.v.BumpUser(ctx, tenantA, userA, biz.RevokeUserRolesChanged)
	require.Error(t, err)
}

func TestRevokeSessionsChunks(t *testing.T) {
	t.Parallel()
	e := newVersionsEnv(t)
	ctx := t.Context()
	ids := make([]uuid.UUID, 250)
	for i := range ids {
		ids[i] = uuid.New()
	}
	except := uuid.New()
	e.sessions.EXPECT().RevokeUserSessions(ctx, tenantA, userA, "user_disabled", except).Return(ids, nil)
	got, err := e.v.RevokeUserSessions(ctx, tenantA, userA, biz.RevokeUserDisabled, except)
	require.NoError(t, err)
	assert.Len(t, got, 250)
	require.Len(t, e.events.events, 3, "超过 100 个会话拆成多条事件")
	var all []uuid.UUID
	for _, ev := range e.events.events {
		p, ok := ev.Payload.(biz.TokenRevoked)
		require.True(t, ok)
		assert.False(t, p.RefreshAllowed)
		assert.LessOrEqual(t, len(p.SessionIDs), 100)
		all = append(all, p.SessionIDs...)
	}
	assert.Equal(t, ids, all)
	assert.Equal(t, 250, e.metrics.revoked["user_disabled"])

	// 没有被吊销的会话：不发事件、不计数。
	e.events.events = nil
	e.sessions.EXPECT().RevokeSessions(ctx, tenantA, userA, ids[:1], "force_logout").Return(nil, nil)
	got, err = e.v.RevokeSessions(ctx, tenantA, userA, ids[:1], biz.RevokeForceLogout)
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Empty(t, e.events.events)

	require.NoError(t, e.v.PublishSessionsRevoked(ctx, tenantA, userA, ids[:2], biz.RevokeRefreshTokenReused))
	assert.Len(t, e.events.events, 1)

	boom := errors.New("boom")
	e.sessions.EXPECT().RevokeUserSessions(ctx, tenantA, userA, "logout", uuid.Nil).Return(nil, boom)
	_, err = e.v.RevokeUserSessions(ctx, tenantA, userA, biz.RevokeLogout, uuid.Nil)
	require.ErrorIs(t, err, boom)
	e.sessions.EXPECT().RevokeSessions(ctx, tenantA, userA, ids[:1], "logout").Return(nil, boom)
	_, err = e.v.RevokeSessions(ctx, tenantA, userA, ids[:1], biz.RevokeLogout)
	require.ErrorIs(t, err, boom)
}

func TestOwnedApps(t *testing.T) {
	t.Parallel()
	e := newVersionsEnv(t)
	ctx := t.Context()
	app1 := biz.OwnedApp{AppID: uuid.New(), AccessKeyIDs: []string{"ak1"}, Disabled: true}
	e.apps.EXPECT().DisableAppsByOwner(ctx, tenantA, userA).Return([]biz.OwnedApp{app1}, nil)
	apps, err := e.v.DisableOwnedApps(ctx, tenantA, userA)
	require.NoError(t, err)
	assert.Equal(t, []biz.OwnedApp{app1}, apps)
	e.apps.EXPECT().ListAppsByOwner(ctx, tenantA, userA).Return([]biz.OwnedApp{app1}, nil)
	require.NoError(t, e.v.TouchOwnedApps(ctx, tenantA, userA))
	require.Len(t, e.events.events, 2)
	assert.Equal(t, biz.AppChanged{AppID: app1.AppID, AccessKeyIDs: []string{"ak1"}, Change: biz.AppDisabled},
		e.events.events[0].Payload)
	assert.Equal(t, biz.AppUpdated, e.events.events[1].Payload.(biz.AppChanged).Change)

	boom := errors.New("boom")
	e.apps.EXPECT().DisableAppsByOwner(ctx, tenantA, userA).Return(nil, boom)
	_, err = e.v.DisableOwnedApps(ctx, tenantA, userA)
	require.ErrorIs(t, err, boom)
	e.apps.EXPECT().ListAppsByOwner(ctx, tenantA, userA).Return(nil, boom)
	require.ErrorIs(t, e.v.TouchOwnedApps(ctx, tenantA, userA), boom)
	e.events.err = boom
	e.apps.EXPECT().DisableAppsByOwner(ctx, tenantA, userA).Return([]biz.OwnedApp{app1}, nil)
	_, err = e.v.DisableOwnedApps(ctx, tenantA, userA)
	require.ErrorIs(t, err, boom)
	e.apps.EXPECT().ListAppsByOwner(ctx, tenantA, userA).Return([]biz.OwnedApp{app1}, nil)
	require.ErrorIs(t, e.v.TouchOwnedApps(ctx, tenantA, userA), boom)
}
