package biz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

type grantReviewFixture struct {
	tx        *fakeTx
	tenant    *biz.Tenant
	setting   *biz.TenantSetting
	requested []biz.GrantIDs
	data      *biz.GrantMaterial
	err       error
	reviewer  *biz.GrantReviewer
}

func newGrantReviewFixture(t *testing.T) *grantReviewFixture {
	t.Helper()
	cat, err := catalog.Load()
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	tenants := mock.NewMockTenantReader(ctrl)
	settings := mock.NewMockVersionRepo(ctrl)
	e := &grantReviewFixture{
		tx: &fakeTx{}, tenant: &biz.Tenant{
			ID: tenantA, TenantEpoch: 7, State: biz.TenantActive,
			Revision: 13, PlanCode: "standard",
		}, setting: &biz.TenantSetting{TenantID: tenantA, GrantEpoch: 11, PermVersion: 15, OrgTreeVersion: 17},
		data: &biz.GrantMaterial{
			Identities: map[biz.GrantSubject]*biz.GrantIdentity{},
			Keys:       map[uuid.UUID]biz.GrantKey{}, Departments: map[uuid.UUID]*biz.Department{userDeptA: userDept(userDeptA)},
		},
	}
	tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(e.tenant, nil).AnyTimes()
	settings.EXPECT().GetTenantSetting(gomock.Any(), tenantA).Return(e.setting, nil).AnyTimes()
	e.reviewer = biz.NewGrantReviewer(biz.GrantReviewDeps{
		Tx: e.tx, Tenants: tenants, Settings: settings,
		Reader: e, Composer: biz.NewDataScopeComposer(nil), Catalog: cat,
		Features: biz.NewFeatureGate(cat, tenants, nil), Clock: clock.NewFake(userNow),
	})
	return e
}

func (f *grantReviewFixture) ReadGrants(_ context.Context, _ uuid.UUID, ids biz.GrantIDs) (*biz.GrantMaterial, error) {
	f.requested = append(f.requested, ids)
	return f.data, f.err
}

func reviewContext(t *testing.T, service string) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{ID: service, Type: principal.TypeService, IssuedBy: service})
}

func grantUserCheck() biz.GrantCheck {
	return biz.GrantCheck{
		ID: 1, Subject: biz.GrantSubject{Type: biz.SubjectUser, ID: userA}, Purpose: biz.ReviewPermissions,
		Permissions: []string{"device:device:read", "rule:rule:publish"},
	}
}

func TestGrantReviewerRejectsInvalidServiceAndCheck(t *testing.T) {
	t.Parallel()
	e := newGrantReviewFixture(t)
	check := grantUserCheck()
	for _, p := range []*principal.Principal{
		{ID: "rule", Type: principal.TypeUser},
		{ID: "rule", Type: principal.TypeService},
		{ID: "rule", Type: principal.TypeService, IssuedBy: "command"},
		{ID: "rule", Type: principal.TypeService, IssuedBy: "rule", HomeTenantID: tenantA.String()},
		{ID: "rule", Type: principal.TypeService, IssuedBy: "rule", TenantID: uuid.NewString()},
		{ID: "notify-egress", Type: principal.TypeService, IssuedBy: "notify-egress"},
		{ID: "rule-sink-g0", Type: principal.TypeService, IssuedBy: "rule-sink-g0"},
	} {
		_, err := e.reviewer.Review(principal.WithPrincipal(t.Context(), p), tenantA, []biz.GrantCheck{check})
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	}
	ctx := reviewContext(t, "rule")
	for _, checks := range [][]biz.GrantCheck{nil, {check, check}, make([]biz.GrantCheck, 101)} {
		_, err := e.reviewer.Review(ctx, tenantA, checks)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	for _, change := range []func(*biz.GrantCheck){
		func(c *biz.GrantCheck) { c.ID = 101 },
		func(c *biz.GrantCheck) { c.ID = 0 },
		func(c *biz.GrantCheck) { c.Purpose = 0 },
		func(c *biz.GrantCheck) { c.Subject.ID = uuid.Nil },
		func(c *biz.GrantCheck) { c.Subject.Type = "service" },
		func(c *biz.GrantCheck) { c.Subject.Type = biz.SubjectApp },
		func(c *biz.GrantCheck) { c.AppRevision = 5 },
		func(c *biz.GrantCheck) { c.KeyID = uuid.New() },
		func(c *biz.GrantCheck) { c.Expected = &biz.GrantEpochs{Grant: 1, Principal: 1} },
		func(c *biz.GrantCheck) { c.Permissions = nil },
		func(c *biz.GrantCheck) { c.Permissions = []string{"device:device:read", "device:device:read"} },
	} {
		in := grantUserCheck()
		change(&in)
		_, err := e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{in})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), in)
	}
	assert.Zero(t, e.tx.snapshots)
}

func TestGrantReviewerPurposeAndCallerBoundary(t *testing.T) {
	t.Parallel()
	e := newGrantReviewFixture(t)
	check := grantUserCheck()
	e.data.Identities[check.Subject] = &biz.GrantIdentity{UserVersion: 12, PrincipalEpoch: 4}
	for _, tc := range []struct {
		caller, code string
		allowed      bool
	}{
		{"rule", "device:device:read", true},
		{"rule", "rule:subscription:use", true},
		{"rule", "rule:sink:use", true},
		{"rule", "notify:route:use", true},
		{"rule", "alarm:security:read", true},
		{"rule", "alarm:alarmPolicy:disable", true},
		{"rule", "alarm:alarmPolicy:delete", false},
		{"rule", "data:property:aggregate", false},
		{"rule", "rule:sink:authorizeAttempt", false},
		{"rule", "rule:rule:*", false},
		{"rule", "device:device:revealSecret", false},
		{"data", "data:dataExportTask:generateDownloadUrl", true},
		{"data", "data:dlqMessage:read", false},
		{"alarm", "alarm:alarm:export", true},
		{"alarm", "product:thingModel:read", true},
		{"alarm", "command:message:send", false},
		{"command", "command:service:invoke", true},
		{"command", "data:property:read", false},
		{"notify", "notify:route:use", true},
		{"notify", "notify:dispatch:arm", false},
		{"notify", "device:device:read", false},
	} {
		check.Permissions = []string{tc.code}
		result, err := e.reviewer.Review(reviewContext(t, tc.caller), tenantA, []biz.GrantCheck{check})
		if tc.allowed {
			require.NoError(t, err, tc)
			assert.False(t, result.Results[0].Allowed, "无角色的用户不能使用业务操作")
		} else {
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), tc)
		}
	}
	check.Purpose = biz.ReviewSelfAddress
	check.Permissions = nil
	out, err := e.reviewer.Review(reviewContext(t, "notify"), tenantA, []biz.GrantCheck{check})
	require.NoError(t, err)
	require.True(t, out.Results[0].Allowed)
	assert.True(t, e.requested[len(e.requested)-1].SelfOnly)
	assert.Equal(t, biz.DataScopeSelf, out.Results[0].Scope.Scope)
	assert.Empty(t, out.Results[0].Scope.Orgs)
	_, err = e.reviewer.Review(reviewContext(t, "alarm"), tenantA, []biz.GrantCheck{check})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	check.Expected = &biz.GrantEpochs{Tenant: 7, Principal: 3, Grant: 11}
	out, err = e.reviewer.Review(reviewContext(t, "notify"), tenantA, []biz.GrantCheck{check})
	require.NoError(t, err)
	assert.False(t, out.Results[0].Allowed)
}

func TestGrantReviewerSnapshotAndEpochs(t *testing.T) {
	t.Parallel()
	e := newGrantReviewFixture(t)
	ctx := reviewContext(t, "rule")
	check := grantUserCheck()
	check.Expected = &biz.GrantEpochs{Tenant: 7, Principal: 4, Grant: 11}
	s := &biz.GrantIdentity{
		PrincipalEpoch: 4, UserVersion: 3, DepartmentID: userDeptA,
		Roles: []*biz.Role{{DataScope: biz.DataScopeDepartmentAndBelow, Permissions: []string{"rule:rule:*", "device:device:read"}}},
	}
	e.data.Identities[check.Subject] = s
	second := grantUserCheck()
	second.ID = 100
	second.Permissions = []string{"command:message:send"}
	out, err := e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{check, second})
	require.NoError(t, err)
	assert.Equal(t, 1, e.tx.snapshots)
	assert.Equal(t, []biz.GrantIDs{{Users: []uuid.UUID{userA}}}, e.requested)
	assert.Equal(t, userNow, out.CheckedAt)
	require.True(t, out.Results[0].Allowed)
	assert.Equal(t, biz.DataScopeDepartmentAndBelow, out.Results[0].Scope.Scope)
	assert.Equal(t, []uuid.UUID{userDeptA}, out.Results[0].Scope.Orgs)
	assert.False(t, out.Results[1].Allowed)
	assert.Equal(t, biz.DataScopeUnspecified, out.Results[1].Scope.Scope)
	for _, change := range []*int64{&s.PrincipalEpoch, &e.setting.GrantEpoch, &e.tenant.TenantEpoch} {
		*change++
		got, err := e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{check})
		require.NoError(t, err)
		assert.False(t, got.Results[0].Allowed)
		*change--
	}
	e.tenant.State = biz.TenantDisabled
	got, err := e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{check})
	require.NoError(t, err)
	assert.False(t, got.Enabled)
	assert.False(t, got.Results[0].Allowed)
	e.tenant.State = biz.TenantActive
	e.setting.GrantEpoch = 0
	_, err = e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{check})
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	e.setting.GrantEpoch = 1
	e.err = errors.New("snapshot unavailable")
	_, err = e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{check})
	require.ErrorIs(t, err, e.err)
}

func TestGrantReviewerAppKeyAndScope(t *testing.T) {
	t.Parallel()
	e := newGrantReviewFixture(t)
	ctx := reviewContext(t, "rule")
	check := grantUserCheck()
	check.Subject = biz.GrantSubject{Type: biz.SubjectApp, ID: appID}
	check.AppRevision, check.KeyID = 7, appKeyID
	s := &biz.GrantIdentity{
		PrincipalEpoch: 5, UserVersion: 3, AppRevision: 7,
		Roles:  []*biz.Role{{DataScope: biz.DataScopeAll, Permissions: []string{"rule:rule:*", "device:device:read"}}},
		Scopes: []string{"rule:rule:publish", "device:*:read"},
	}
	e.data.Identities[check.Subject] = s
	run := func(k biz.GrantKey, want bool) {
		t.Helper()
		e.data.Keys[appKeyID] = k
		out, err := e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{check})
		require.NoError(t, err)
		assert.Equal(t, want, out.Results[0].Allowed)
		if want {
			assert.Equal(t, k.ExpireAt, out.Results[0].ExpireAt)
		}
	}
	valid := biz.GrantKey{AppID: appID, ExpireAt: new(userNow.Add(time.Minute))}
	run(valid, true)
	run(biz.GrantKey{AppID: uuid.New()}, false)
	run(biz.GrantKey{AppID: appID, ExpireAt: new(userNow)}, false)
	run(biz.GrantKey{AppID: appID, ExpireAt: new(userNow.Add(-time.Second))}, false)
	s.AppRevision++
	run(valid, false)
	s.AppRevision--
	s.Scopes = []string{"device:device:read"}
	run(valid, false)
	s.Scopes = []string{"*"}
	run(valid, true)
	s.UserVersion = 0
	run(valid, false)
	delete(e.data.Identities, check.Subject)
	e.tenant.PlanCode = "basic"
	before := len(e.requested)
	run(valid, false)
	assert.Len(t, e.requested, before, "套餐不允许 open_api 时不读取应用及密钥")
}

func TestGrantReviewerRejectsIncompleteMaterial(t *testing.T) {
	t.Parallel()
	e := newGrantReviewFixture(t)
	ctx := reviewContext(t, "rule")
	user := grantUserCheck()
	app := grantUserCheck()
	app.ID = 2
	app.Subject = biz.GrantSubject{Type: biz.SubjectApp, ID: appID}
	app.KeyID, app.AppRevision = appKeyID, 8
	review := func() {
		t.Helper()
		result, err := e.reviewer.Review(ctx, tenantA, []biz.GrantCheck{user, app})
		require.Error(t, err)
		assert.Nil(t, result, "单项权威资料损坏不能交付部分结论")
	}
	role := &biz.Role{DataScope: biz.DataScopeAll, Permissions: []string{"*"}}
	e.data.Identities[user.Subject] = &biz.GrantIdentity{
		PrincipalEpoch: 1, UserVersion: 1, Roles: []*biz.Role{role},
	}
	e.data.Identities[app.Subject] = &biz.GrantIdentity{
		PrincipalEpoch: 1, UserVersion: 1, Roles: []*biz.Role{role}, AppRevision: 8, Scopes: []string{"bad"},
	}
	e.data.Keys[appKeyID] = biz.GrantKey{AppID: appID}
	review()
	role.Permissions = []string{"bad"}
	review()
	e.data = nil
	review()
}
