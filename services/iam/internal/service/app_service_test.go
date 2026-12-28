package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

// appSvcEnv 是 AppService 的测试环境：真实 biz 用例 + mock 仓储，调用方为代租户的平台超级管理员
// （豁免可管理性判定，便于聚焦 proto ↔ biz 转换），租户套餐为 standard（含 open_api）。
type appSvcEnv struct {
	apps  *mock.MockAppRepo
	keys  *mock.MockAccessKeyRepo
	roles *mock.MockRoleRepo
	users *mock.MockUserRepo
	vrepo *mock.MockVersionRepo
	// sealer、creds 为访问密钥签发的凭据生成与加密。
	sealer *mock.MockSecretSealer
	creds  *mock.MockCredentialGenerator
	svc    *AppService
	ctx    context.Context
}

func newAppSvcEnv(t *testing.T) *appSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	cat, err := catalog.Load()
	require.NoError(t, err)
	e := &appSvcEnv{
		apps: mock.NewMockAppRepo(ctrl), keys: mock.NewMockAccessKeyRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl),
		users: mock.NewMockUserRepo(ctrl), vrepo: mock.NewMockVersionRepo(ctrl),
		sealer: mock.NewMockSecretSealer(ctrl), creds: mock.NewMockCredentialGenerator(ctrl),
	}
	tenants, deps := mock.NewMockTenantReader(ctrl), mock.NewMockDepartmentRepo(ctrl)
	tenants.EXPECT().GetTenant(gomock.Any(), userTestTenant).
		Return(&biz.Tenant{ID: userTestTenant, State: biz.TenantActive, PlanCode: "standard"}, nil).AnyTimes()
	events, auditor := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	tx := snapshotTx{}
	uc := biz.NewAppUsecase(biz.AppDeps{
		Tx: tx, Callers: biz.NewCallerResolver(tx, e.roles, deps), Grants: biz.NewGrantChecker(cat),
		Features: biz.NewFeatureGate(cat, tenants, nil), Apps: e.apps, Keys: e.keys, Roles: e.roles, Users: e.users,
		Departments: deps,
		Versions: biz.NewVersions(e.vrepo, mock.NewMockSessionRevokeRepo(ctrl), mock.NewMockAppOwnerRepo(ctrl),
			events, nil),
		Events: events, Auditor: auditor, Sealer: e.sealer, Credentials: e.creds, Clock: clock.NewFake(appSvcNow),
		IDs: idgen.V7{},
	})
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	e.svc = NewAppService(uc, pager)
	e.ctx = principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: userTestTenant.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(), DataScope: principal.ScopeAll,
	})
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochApp, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	return e
}

// expectLoad 登记应用（LockMode 为 lock）与其全貌的读取（负责人已删除，padm 不判定可见性）。
func (e *appSvcEnv) expectLoad(a *biz.App, lock biz.LockMode) {
	e.apps.EXPECT().GetApp(gomock.Any(), userTestTenant, a.ID, lock).Return(a, nil)
	e.roles.EXPECT().SubjectRoles(gomock.Any(), userTestTenant, biz.SubjectApp, a.ID).Return(nil, nil)
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, a.OwnerUserID, biz.LockNone).Return(nil, biz.ErrUserNotFound)
}

func TestAppServiceGet(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	v := appSvcView()
	e.expectLoad(v.App, biz.LockNone)
	got, err := e.svc.GetApp(e.ctx, &iamv1.GetAppRequest{Name: "apps/" + appSvcID.String()})
	require.NoError(t, err)
	assert.Equal(t, "apps/"+appSvcID.String(), got.GetName())

	_, err = e.svc.GetApp(e.ctx, &iamv1.GetAppRequest{Name: "apps/bad"})
	require.ErrorIs(t, err, biz.ErrAppNotFound)
	e.apps.EXPECT().GetApp(gomock.Any(), userTestTenant, appSvcID, biz.LockNone).Return(nil, biz.ErrAppNotFound)
	_, err = e.svc.GetApp(e.ctx, &iamv1.GetAppRequest{Name: "apps/" + appSvcID.String()})
	require.ErrorIs(t, err, biz.ErrAppNotFound)
}

func TestAppServiceList(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	other := appSvcView().App
	other.ID = uuid.New()
	filter := `state = STATE_ACTIVE AND display_name = "订单*"`
	wantFilter := []listing.FilterCondition{
		{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"},
		{Field: "display_name", Op: listing.OpEq, Value: "订单", Prefix: true},
	}
	q := listing.Query{
		Filter: wantFilter, OrderBy: []listing.OrderField{{Field: "display_name"}}, Page: listing.Page{Limit: 2},
	}
	e.apps.EXPECT().ListApps(gomock.Any(), userTestTenant, q, biz.OrgScope{All: true}).
		Return([]*biz.App{appSvcView().App, other}, nil)
	e.apps.EXPECT().CountApps(gomock.Any(), userTestTenant, wantFilter, biz.OrgScope{All: true}).Return(int64(5), nil)
	e.roles.EXPECT().SubjectRoleIDs(gomock.Any(), userTestTenant, biz.SubjectApp, gomock.Any()).
		Return(map[uuid.UUID][]uuid.UUID{appSvcID: {appSvcRole}}, nil)
	resp, err := e.svc.ListApps(e.ctx, &iamv1.ListAppsRequest{PageSize: 1, Filter: filter, OrderBy: "display_name"})
	require.NoError(t, err)
	require.Len(t, resp.GetApps(), 1, "多取的一条被截断")
	assert.Equal(t, []string{"roles/" + appSvcRole.String()}, resp.GetApps()[0].GetRoles())
	assert.Equal(t, int32(5), resp.GetTotalSize())
	require.NotEmpty(t, resp.GetNextPageToken())

	// 分页令牌绑定租户与过滤条件：条件变化后旧令牌失效。
	_, err = e.svc.ListApps(e.ctx, &iamv1.ListAppsRequest{
		PageToken: resp.GetNextPageToken(), Filter: "state = STATE_DISABLED", OrderBy: "display_name",
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	otherTenant := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: uuid.NewString(), PlatformAdmin: true,
	})
	_, err = e.svc.ListApps(otherTenant, &iamv1.ListAppsRequest{
		PageToken: resp.GetNextPageToken(), Filter: filter, OrderBy: "display_name",
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	for _, req := range []*iamv1.ListAppsRequest{
		{Filter: "owner = users/x"}, {Filter: "state > 1"}, {OrderBy: "owner"}, {OrderBy: "display_name sideways"},
	} {
		_, err := e.svc.ListApps(e.ctx, req)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%v", req)
	}
	_, err = e.svc.ListApps(t.Context(), &iamv1.ListAppsRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestAppServiceCreate(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	_, err := e.svc.CreateApp(e.ctx, &iamv1.CreateAppRequest{})
	assert.Contains(t, errorx.From(err).Metadata(), "field.app")
	_, err = e.svc.CreateApp(e.ctx, &iamv1.CreateAppRequest{App: &iamv1.App{Owner: "nope"}})
	require.ErrorIs(t, err, biz.ErrUserNotFound)

	owner := &biz.User{ID: appSvcOwner, TenantID: userTestTenant, State: biz.UserActive}
	role := &biz.Role{ID: appSvcRole, TenantID: userTestTenant, DataScope: biz.DataScopeAll, Permissions: []string{"device:*:read"}}
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	e.apps.EXPECT().CountApps(gomock.Any(), userTestTenant, gomock.Any(), gomock.Any()).Return(int64(0), nil)
	e.roles.EXPECT().GetRoles(gomock.Any(), userTestTenant, []uuid.UUID{appSvcRole}, biz.LockKeyShare).
		Return([]*biz.Role{role}, nil)
	e.users.EXPECT().GetUser(gomock.Any(), userTestTenant, appSvcOwner, biz.LockShare).Return(owner, nil)
	e.apps.EXPECT().InsertApp(gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), userTestTenant, biz.SubjectApp, gomock.Any()).Return(nil)
	got, err := e.svc.CreateApp(e.ctx, &iamv1.CreateAppRequest{App: &iamv1.App{
		DisplayName: "订单同步", Roles: []string{"roles/" + appSvcRole.String()}, Owner: "users/" + appSvcOwner.String(),
		IpAllowlist: []string{"192.0.2.1"},
	}})
	require.NoError(t, err)
	assert.Equal(t, []string{"192.0.2.1/32"}, got.GetIpAllowlist())
	assert.Equal(t, iamv1.App_STATE_ACTIVE, got.GetState())
	assert.Equal(t, `"1"`, got.GetEtag())
}

func TestAppServiceUpdate(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	name := "apps/" + appSvcID.String()
	for _, req := range []*iamv1.UpdateAppRequest{
		{},
		{App: &iamv1.App{Name: "apps/bad"}},
		{App: &iamv1.App{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}}},
		{App: &iamv1.App{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"rate_limit.burst"}}},
		{App: &iamv1.App{Name: name, Etag: "bad"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}}},
	} {
		_, err := e.svc.UpdateApp(e.ctx, req)
		require.Error(t, err, "%v", req)
	}

	// etag 取 app.etag，其次 metadata if-match；修改描述时不取租户锁。
	cur := appSvcView().App
	e.expectLoad(cur, biz.LockUpdate)
	updated := *cur
	updated.Description, updated.Revision = "新描述", 6
	e.apps.EXPECT().UpdateApp(gomock.Any(), userTestTenant, appSvcID, biz.AppPatch{Description: &updated.Description}).
		Return(&updated, nil)
	e.keys.EXPECT().AccessKeyIDsOfApp(gomock.Any(), userTestTenant, appSvcID).Return(nil, nil)
	ctx := metadata.NewIncomingContext(e.ctx, metadata.Pairs("if-match", `"5"`))
	got, err := e.svc.UpdateApp(ctx, &iamv1.UpdateAppRequest{
		App: &iamv1.App{Name: name, Description: "新描述"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
	})
	require.NoError(t, err)
	assert.Equal(t, `"6"`, got.GetEtag())

	e.expectLoad(cur, biz.LockUpdate)
	_, err = e.svc.UpdateApp(e.ctx, &iamv1.UpdateAppRequest{
		App:        &iamv1.App{Name: name, Description: "x", Etag: `"4"`},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
	})
	require.ErrorIs(t, err, biz.ErrConflict)
}

func TestAppServiceStateAndDelete(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	name := "apps/" + appSvcID.String()
	for _, call := range []func() error{
		func() error { _, err := e.svc.DisableApp(e.ctx, &iamv1.DisableAppRequest{Name: "x"}); return err },
		func() error {
			_, err := e.svc.EnableApp(e.ctx, &iamv1.EnableAppRequest{Name: name, Etag: "bad"})
			return err
		},
		func() error { _, err := e.svc.DeleteApp(e.ctx, &iamv1.DeleteAppRequest{Name: "x"}); return err },
		func() error {
			_, err := e.svc.DeleteApp(e.ctx, &iamv1.DeleteAppRequest{Name: name, Etag: "bad"})
			return err
		},
	} {
		require.Error(t, call())
	}

	// 已禁用的应用：禁用幂等返回当前值。
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	got, err := e.svc.DisableApp(e.ctx, &iamv1.DisableAppRequest{Name: name, Etag: `"5"`})
	require.NoError(t, err)
	assert.Equal(t, iamv1.App_STATE_DISABLED, got.GetState())

	// 启用：负责人已删除 → PRECONDITION_FAILED。
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	_, err = e.svc.EnableApp(e.ctx, &iamv1.EnableAppRequest{Name: name})
	assert.Equal(t, "PRECONDITION_FAILED", errorx.ReasonOf(err))

	// 强制删除。
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	e.keys.EXPECT().DeleteAppAccessKeys(gomock.Any(), userTestTenant, appSvcID).Return(nil, nil)
	e.roles.EXPECT().DeleteSubjectBindings(gomock.Any(), userTestTenant, biz.SubjectApp, appSvcID).Return(nil, nil)
	e.apps.EXPECT().DeleteApp(gomock.Any(), userTestTenant, appSvcID).Return(nil)
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	_, err = e.svc.DeleteApp(e.ctx, &iamv1.DeleteAppRequest{Name: name, Force: true})
	require.NoError(t, err)

	e.expectLoad(appSvcView().App, biz.LockUpdate)
	e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), userTestTenant, appSvcID, appSvcNow).Return(1, nil)
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	_, err = e.svc.DeleteApp(e.ctx, &iamv1.DeleteAppRequest{Name: name})
	assert.Equal(t, "1", errorx.From(err).Metadata()["access_keys"])
}

// appSvcActive 返回有效的应用（签发与轮换要求应用有效）。
func appSvcActive() *biz.App {
	a := appSvcView().App
	a.State = biz.AppStateActive
	return a
}

// appSvcKeyOf 返回应用的访问密钥 appSvcKey（expire 为 nil 表示长期有效）。
func appSvcKeyOf(expire *time.Time) *biz.AccessKey {
	return &biz.AccessKey{
		ID: appSvcKey, TenantID: userTestTenant, AppID: appSvcID, AccessKeyID: "ak1-old", ExpireAt: expire,
		CreatedAt: appSvcNow,
	}
}

// expectIssue 登记一次凭据生成与加密（SK 为 sk）。
func (e *appSvcEnv) expectIssue(sk string) {
	e.creds.EXPECT().NewCredentials(userTestTenant).Return("ak1-new", sk)
	e.sealer.EXPECT().SealSecret(gomock.Any(), userTestTenant, gomock.Any(), sk).Return([]byte("cipher"), uint32(1), nil)
}

func TestAppServiceReadAccessKeys(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	keyName := "apps/" + appSvcID.String() + "/accessKeys/" + appSvcKey.String()

	_, err := e.svc.GetAccessKey(e.ctx, &iamv1.GetAccessKeyRequest{Name: "apps/" + appSvcID.String()})
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)
	e.expectLoad(appSvcView().App, biz.LockNone)
	expired := appSvcNow
	e.keys.EXPECT().GetAccessKey(gomock.Any(), userTestTenant, appSvcID, appSvcKey, biz.LockNone).
		Return(appSvcKeyOf(&expired), nil)
	got, err := e.svc.GetAccessKey(e.ctx, &iamv1.GetAccessKeyRequest{Name: keyName})
	require.NoError(t, err)
	assert.Equal(t, keyName, got.GetName())
	assert.Equal(t, iamv1.AccessKey_STATE_EXPIRED, got.GetState())
	assert.Empty(t, got.GetSecretAccessKey())

	// ListAccessKeys：多取的一条被截断；分页令牌绑定租户与应用。
	_, err = e.svc.ListAccessKeys(e.ctx, &iamv1.ListAccessKeysRequest{Parent: "apps/bad"})
	require.ErrorIs(t, err, biz.ErrAppNotFound)
	e.expectLoad(appSvcView().App, biz.LockNone)
	e.keys.EXPECT().ListAccessKeys(gomock.Any(), userTestTenant, appSvcID, listing.Page{Limit: 2}).
		Return([]*biz.AccessKey{appSvcKeyOf(nil), appSvcKeyOf(nil)}, nil)
	parent := "apps/" + appSvcID.String()
	resp, err := e.svc.ListAccessKeys(e.ctx, &iamv1.ListAccessKeysRequest{Parent: parent, PageSize: 1})
	require.NoError(t, err)
	require.Len(t, resp.GetAccessKeys(), 1)
	assert.Equal(t, iamv1.AccessKey_STATE_ACTIVE, resp.GetAccessKeys()[0].GetState())
	require.NotEmpty(t, resp.GetNextPageToken())
	_, err = e.svc.ListAccessKeys(e.ctx, &iamv1.ListAccessKeysRequest{
		Parent: "apps/" + uuid.NewString(), PageToken: resp.GetNextPageToken(),
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "换一个应用后旧令牌失效")
	_, err = e.svc.ListAccessKeys(t.Context(), &iamv1.ListAccessKeysRequest{Parent: parent})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))

	// 下一页：offset 1，令牌有效。
	e.expectLoad(appSvcView().App, biz.LockNone)
	e.keys.EXPECT().ListAccessKeys(gomock.Any(), userTestTenant, appSvcID, listing.Page{Offset: 1, Limit: 2}).
		Return([]*biz.AccessKey{appSvcKeyOf(nil)}, nil)
	resp, err = e.svc.ListAccessKeys(e.ctx, &iamv1.ListAccessKeysRequest{
		Parent: parent, PageSize: 1, PageToken: resp.GetNextPageToken(),
	})
	require.NoError(t, err)
	assert.Len(t, resp.GetAccessKeys(), 1)
	assert.Empty(t, resp.GetNextPageToken())

	e.expectLoad(appSvcView().App, biz.LockNone)
	e.keys.EXPECT().ListAccessKeys(gomock.Any(), userTestTenant, appSvcID, gomock.Any()).Return(nil, biz.ErrConflict)
	_, err = e.svc.ListAccessKeys(e.ctx, &iamv1.ListAccessKeysRequest{Parent: parent})
	require.ErrorIs(t, err, biz.ErrConflict)
}

func TestAppServiceCreateAccessKey(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	parent := "apps/" + appSvcID.String()
	_, err := e.svc.CreateAccessKey(e.ctx, &iamv1.CreateAccessKeyRequest{Parent: parent})
	assert.Contains(t, errorx.From(err).Metadata(), "field.access_key")
	_, err = e.svc.CreateAccessKey(e.ctx, &iamv1.CreateAccessKeyRequest{Parent: "apps/x", AccessKey: &iamv1.AccessKey{}})
	require.ErrorIs(t, err, biz.ErrAppNotFound)

	// ttl 换算为过期时间；响应含一次性 SK。
	e.expectIssue("sk-1")
	e.expectLoad(appSvcActive(), biz.LockUpdate)
	e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), userTestTenant, appSvcID, appSvcNow).Return(0, nil)
	e.keys.EXPECT().InsertAccessKey(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, k *biz.AccessKey) error {
		require.NotNil(t, k.ExpireAt)
		assert.Equal(t, appSvcNow.Add(time.Hour), *k.ExpireAt)
		return nil
	})
	got, err := e.svc.CreateAccessKey(e.ctx, &iamv1.CreateAccessKeyRequest{
		Parent: parent, AccessKey: &iamv1.AccessKey{Ttl: durationpb.New(time.Hour)},
	})
	require.NoError(t, err)
	assert.Equal(t, "sk-1", got.GetSecretAccessKey())
	assert.Equal(t, "ak1-new", got.GetAccessKeyId())
	assert.True(t, got.GetExpireTime().AsTime().Equal(appSvcNow.Add(time.Hour)))

	// 已禁用的应用：APP_DISABLED。
	e.expectIssue("sk-2")
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	_, err = e.svc.CreateAccessKey(e.ctx, &iamv1.CreateAccessKeyRequest{
		Parent: parent, AccessKey: &iamv1.AccessKey{ExpireTime: timestamppb.New(appSvcNow.Add(time.Hour))},
	})
	require.ErrorIs(t, err, biz.ErrAppDisabled)
}

func TestAppServiceDeleteAndRotateAccessKey(t *testing.T) {
	t.Parallel()
	e := newAppSvcEnv(t)
	keyName := "apps/" + appSvcID.String() + "/accessKeys/" + appSvcKey.String()
	_, err := e.svc.DeleteAccessKey(e.ctx, &iamv1.DeleteAccessKeyRequest{Name: "apps/x/accessKeys/y"})
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	e.keys.EXPECT().DeleteAccessKey(gomock.Any(), userTestTenant, appSvcID, appSvcKey).Return(appSvcKeyOf(nil), nil)
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	_, err = e.svc.DeleteAccessKey(e.ctx, &iamv1.DeleteAccessKeyRequest{Name: keyName})
	require.NoError(t, err)
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	e.keys.EXPECT().DeleteAccessKey(gomock.Any(), userTestTenant, appSvcID, appSvcKey).Return(nil, biz.ErrAccessKeyNotFound)
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), userTestTenant).Return(&biz.TenantSetting{}, nil)
	_, err = e.svc.DeleteAccessKey(e.ctx, &iamv1.DeleteAccessKeyRequest{Name: keyName})
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

	_, err = e.svc.RotateAccessKey(e.ctx, &iamv1.RotateAccessKeyRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrAccessKeyNotFound)

	// grace_period 未设置取默认 24 小时；显式 0 表示旧密钥立即失效。
	for _, tc := range []struct {
		grace   *durationpb.Duration
		end     time.Time
		expired bool
	}{
		{grace: nil, end: appSvcNow.Add(biz.DefaultRotateGracePeriod)},
		{grace: durationpb.New(0), end: appSvcNow, expired: true},
	} {
		e.expectIssue("sk-r")
		e.expectLoad(appSvcActive(), biz.LockUpdate)
		e.keys.EXPECT().GetAccessKey(gomock.Any(), userTestTenant, appSvcID, appSvcKey, biz.LockUpdate).
			Return(appSvcKeyOf(nil), nil)
		e.keys.EXPECT().CountValidAccessKeys(gomock.Any(), userTestTenant, appSvcID, appSvcNow).Return(1, nil)
		end := tc.end
		e.keys.EXPECT().SetAccessKeyExpiry(gomock.Any(), userTestTenant, appSvcKey, tc.end).Return(appSvcKeyOf(&end), nil)
		e.keys.EXPECT().InsertAccessKey(gomock.Any(), gomock.Any()).Return(nil)
		resp, err := e.svc.RotateAccessKey(e.ctx, &iamv1.RotateAccessKeyRequest{Name: keyName, GracePeriod: tc.grace})
		require.NoError(t, err)
		assert.Equal(t, "sk-r", resp.GetNewAccessKey().GetSecretAccessKey())
		assert.Nil(t, resp.GetNewAccessKey().GetExpireTime(), "新密钥长期有效")
		assert.Empty(t, resp.GetOldAccessKey().GetSecretAccessKey())
		assert.Equal(t, keyName, resp.GetOldAccessKey().GetName())
		assert.True(t, resp.GetOldAccessKey().GetExpireTime().AsTime().Equal(tc.end))
		assert.Equal(t, tc.expired, resp.GetOldAccessKey().GetState() == iamv1.AccessKey_STATE_EXPIRED)
	}

	e.expectIssue("sk-x")
	e.expectLoad(appSvcView().App, biz.LockUpdate)
	_, err = e.svc.RotateAccessKey(e.ctx, &iamv1.RotateAccessKeyRequest{Name: keyName})
	require.ErrorIs(t, err, biz.ErrAppDisabled)
}
