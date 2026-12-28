package biz_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// TestOwnedAppAuditValues 覆盖负责人联动禁用应用的审计前后值（0030 遗留）：DisableAppsByOwner 返回带 Before / After 的
// OwnedApp 时，user.disabled 之后的 app.disabled 审计带对应视图；没有前后值时 Old / New 为无类型 nil。
func TestOwnedAppAuditValues(t *testing.T) {
	t.Parallel()
	e := newUserEnv(t)
	ctx := e.admin()
	u := userTarget()
	withValues, bare := uuid.New(), uuid.New()
	before := &biz.AppView{
		App:     &biz.App{ID: withValues, TenantID: tenantA, State: biz.AppStateActive, Revision: 2},
		RoleIDs: []uuid.UUID{userRoleOps},
	}
	after := &biz.AppView{
		App:     &biz.App{ID: withValues, TenantID: tenantA, State: biz.AppStateDisabled, Revision: 3},
		RoleIDs: []uuid.UUID{userRoleOps},
	}
	e.expectLockTenant()
	e.expectLocked(u)
	disabled := userWith(u, func(x *biz.User) { x.State, x.Revision = biz.UserDisabled, 4 })
	e.users.EXPECT().SetUserState(gomock.Any(), tenantA, userTargetID, biz.UserDisabled).Return(disabled, nil)
	e.sessions.EXPECT().RevokeUserSessions(gomock.Any(), tenantA, userTargetID, "user_disabled", uuid.Nil).
		Return(nil, nil)
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochOwner, userTargetID).
		DoAndReturn(epochAdvanced)
	e.expectGrantBroadcast()
	e.apps.EXPECT().DisableAppsByOwner(gomock.Any(), tenantA, userTargetID).Return([]biz.OwnedApp{
		{AppID: withValues, Disabled: true, Before: before, After: after},
		{AppID: bare, Disabled: true},
	}, nil)
	_, err := e.uc.Disable(ctx, userTargetID, 0)
	require.NoError(t, err)
	require.Equal(t, []string{"user.disabled", "app.disabled", "app.disabled"}, e.auditActions())
	require.Len(t, e.events.events, 3)
	assert.Equal(t, biz.PermissionChanged{
		PermVersion: 2, OrgTreeVersion: 1, Reason: biz.PermReasonGrantEpochChanged,
	}, e.events.events[0].Payload)

	got := e.auditor.entries[1]
	assert.Equal(t, biz.AppResourceType, got.ResourceType)
	assert.Equal(t, "apps/"+withValues.String(), got.ResourceName)
	assert.Same(t, before, got.Old)
	assert.Same(t, after, got.New)
	assert.Equal(t, []string{"state"}, got.ChangedFields)

	got = e.auditor.entries[2]
	assert.Equal(t, "app", got.Entity)
	assert.Equal(t, biz.AppResourceType, got.ResourceType)
	// 直接与 nil 比较：assert.Nil 会把类型化的 nil 指针也视为 nil。
	assert.True(t, got.Old == nil, "没有前值时为无类型 nil")
	assert.True(t, got.New == nil, "没有后值时为无类型 nil")
	assert.Equal(t, []string{"state"}, got.ChangedFields)
}
