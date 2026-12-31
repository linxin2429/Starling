package service

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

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

// 同一测试进程只解析一次只读目录，不共享用例的仓储和时钟。
var loadEmbeddedCatalog = sync.OnceValues(catalog.Load)

// tenantSvcEnv 是 TenantService 的测试环境：真实 biz 用例 + mock 仓储，调用方为平台租户的用户。
type tenantSvcEnv struct {
	reader  *mock.MockTenantReader
	repo    *mock.MockTenantRepo
	builtin *mock.MockBuiltinRoleRepo
	roles   *mock.MockRoleRepo
	users   *mock.MockUserRepo
	pager   *pagination.Pager
	uc      *biz.TenantUsecase
	svc     *TenantService
	ctx     context.Context
}

func newTenantSvcEnv(t *testing.T) *tenantSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	cat, err := loadEmbeddedCatalog()
	require.NoError(t, err)
	e := &tenantSvcEnv{
		reader: mock.NewMockTenantReader(ctrl), repo: mock.NewMockTenantRepo(ctrl),
		builtin: mock.NewMockBuiltinRoleRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl), users: mock.NewMockUserRepo(ctrl),
	}
	events, auditor, weak, hasher := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl),
		mock.NewMockWeakPasswordChecker(ctrl), mock.NewMockPasswordHasher(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	weak.EXPECT().IsWeak(gomock.Any()).Return(false).AnyTimes()
	hasher.EXPECT().Hash(gomock.Any(), gomock.Any()).Return("h", nil).AnyTimes()
	e.pager, err = pagination.NewPager(strings.Repeat("k", 32), "")
	require.NoError(t, err)
	versionRepo := mock.NewMockVersionRepo(ctrl)
	versionRepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochGrant, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	e.uc = biz.NewTenantUsecase(biz.TenantDeps{
		Versions: biz.NewVersions(versionRepo, nil, nil, nil, nil),
		Tx:       snapshotTx{}, Tenants: e.reader, Repo: e.repo, Catalog: cat, Features: biz.NewFeatureGate(cat, e.reader),
		Templates: biz.NewCatalogSyncer(snapshotTx{}, cat, e.reader, e.builtin, nil, auditor, idgen.V7{}, nil),
		Roles:     e.roles, Users: e.users, Passwords: biz.NewPasswords(hasher, weak), Sealer: mock.NewMockPIISealer(ctrl),
		Bounds: biz.DefaultPolicyBounds(), Events: events, Auditor: auditor, Clock: clock.NewFake(tenantTestNow),
		IDs: idgen.V7{},
	})
	e.svc = NewTenantService(e.uc, e.pager)
	e.ctx = principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: biz.PlatformTenantID.String(),
	})
	return e
}

// tenantSvcRow 返回普通租户行。
func tenantSvcRow(id uuid.UUID, code string) *biz.Tenant {
	return &biz.Tenant{
		ID: id, Code: code, DisplayName: code, State: biz.TenantActive, PlanCode: "standard",
		StorageTier: biz.StorageTierD90, FeatureOverrides: map[string]bool{}, Revision: 3, CreatedAt: tenantTestNow,
		UpdatedAt: tenantTestNow,
	}
}

func TestTenantServiceGet(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	e.reader.EXPECT().GetTenant(gomock.Any(), userTestTenant).Return(tenantSvcRow(userTestTenant, "acme"), nil)
	got, err := e.svc.GetTenant(e.ctx, &iamv1.GetTenantRequest{Name: "tenants/" + userTestTenant.String()})
	require.NoError(t, err)
	assert.Equal(t, "acme", got.GetCode())
	assert.Equal(t, []string{biz.FeatureOpenAPI}, got.GetFeatures())
	assert.Equal(t, `"3"`, got.GetEtag())

	_, err = e.svc.GetTenant(e.ctx, &iamv1.GetTenantRequest{Name: "tenants/bad"})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	e.reader.EXPECT().GetTenant(gomock.Any(), userTestTenant).Return(nil, biz.ErrTenantNotFound)
	_, err = e.svc.GetTenant(e.ctx, &iamv1.GetTenantRequest{Name: "tenants/" + userTestTenant.String()})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

func TestTenantServiceList(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	rows := []*biz.Tenant{
		tenantSvcRow(uuid.New(), "a1"), tenantSvcRow(uuid.New(), "a2"), tenantSvcRow(uuid.New(), "a3"),
	}
	filter := []listing.FilterCondition{{Field: "plan", Op: listing.OpEq, Value: "standard"}}
	order := []listing.OrderField{{Field: "code"}}
	e.repo.EXPECT().ListTenants(gomock.Any(), listing.Query{Filter: filter, OrderBy: order, Page: listing.Page{Limit: 3}}).
		Return(rows, nil)
	e.repo.EXPECT().CountTenants(gomock.Any(), filter).Return(int64(3), nil)
	req := &iamv1.ListTenantsRequest{PageSize: 2, Filter: `plan = "plans/standard"`, OrderBy: "code"}
	resp, err := e.svc.ListTenants(e.ctx, req)
	require.NoError(t, err)
	require.Len(t, resp.GetTenants(), 2, "多取的一条被截断")
	assert.Equal(t, int32(3), resp.GetTotalSize())
	require.NotEmpty(t, resp.GetNextPageToken())

	e.repo.EXPECT().ListTenants(gomock.Any(), listing.Query{
		Filter: filter, OrderBy: order, Page: listing.Page{Offset: 2, Limit: 3},
	}).Return(rows[2:], nil)
	e.repo.EXPECT().CountTenants(gomock.Any(), filter).Return(int64(3), nil)
	req.PageToken = resp.GetNextPageToken()
	resp, err = e.svc.ListTenants(e.ctx, req)
	require.NoError(t, err)
	require.Len(t, resp.GetTenants(), 1)
	assert.Empty(t, resp.GetNextPageToken())

	for name, r := range map[string]*iamv1.ListTenantsRequest{
		"filter":     {Filter: "plan = basic"},
		"order_by":   {OrderBy: "display_name"},
		"page_token": {PageToken: resp.GetTenants()[0].GetName()},
		"条件变化后旧令牌失效": {Filter: `state = STATE_ACTIVE`, PageToken: req.GetPageToken()},
	} {
		_, err := e.svc.ListTenants(e.ctx, r)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), name)
	}
	e.repo.EXPECT().ListTenants(gomock.Any(), gomock.Any()).Return(nil, biz.ErrUnavailable)
	_, err = e.svc.ListTenants(e.ctx, &iamv1.ListTenantsRequest{})
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestTenantServiceCreate(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	_, err := e.svc.CreateTenant(e.ctx, &iamv1.CreateTenantRequest{Tenant: &iamv1.Tenant{Code: "acme"}})
	assert.Contains(t, errorx.From(err).Metadata(), "field.tenant.initial_admin")

	req := &iamv1.CreateTenantRequest{Tenant: &iamv1.Tenant{
		Code: "acme", DisplayName: "Acme", Plan: "plans/basic",
		InitialAdmin: &iamv1.Tenant_InitialAdmin{Username: "admin", Password: "Str0ng-Secret!x"},
	}}
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(tenantSvcRow(userTestTenant, "acme"), nil)
	_, err = e.svc.CreateTenant(e.ctx, req)
	require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated)

	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.repo.EXPECT().InsertTenant(gomock.Any(), gomock.Any()).Return(nil)
	e.repo.EXPECT().InsertTenantSetting(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	e.builtin.EXPECT().ListBuiltinRoles(gomock.Any(), gomock.Any()).Return(nil, nil)
	e.builtin.EXPECT().InsertBuiltinRole(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	e.builtin.EXPECT().ReplaceRolePermissions(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).
		AnyTimes()
	e.builtin.EXPECT().SetCatalogVersion(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().GetRolesByCodes(gomock.Any(), gomock.Any(), []string{biz.TemplateTenantAdmin}).
		Return([]*biz.Role{{ID: uuid.New(), Code: biz.TemplateTenantAdmin, TemplateCode: biz.TemplateTenantAdmin}}, nil)
	e.users.EXPECT().InsertUsers(gomock.Any(), gomock.Any()).Return(nil)
	e.roles.EXPECT().InsertSubjectBindings(gomock.Any(), gomock.Any(), biz.SubjectUser, gomock.Any()).Return(nil)
	got, err := e.svc.CreateTenant(e.ctx, req)
	require.NoError(t, err)
	assert.Equal(t, "acme", got.GetCode())
	assert.Equal(t, iamv1.StorageTier_STORAGE_TIER_D30, got.GetStorageTier(), "档位取套餐默认值")
	assert.Equal(t, `"1"`, got.GetEtag())
	assert.Nil(t, got.GetInitialAdmin())
}

func TestTenantServiceUpdate(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	name := "tenants/" + userTestTenant.String()
	cur := tenantSvcRow(userTestTenant, "acme")
	updated := cur.Clone()
	updated.DisplayName, updated.Revision = "新名", 4
	e.repo.EXPECT().LockTenantRow(gomock.Any(), userTestTenant).Return(cur, nil)
	newName := "新名"
	e.repo.EXPECT().UpdateTenant(gomock.Any(), userTestTenant, biz.TenantPatch{DisplayName: &newName}).Return(updated, nil)
	ctx := metadata.NewIncomingContext(e.ctx, metadata.Pairs("if-match", `"3"`))
	got, err := e.svc.UpdateTenant(ctx, &iamv1.UpdateTenantRequest{
		Tenant:     &iamv1.Tenant{Name: name, DisplayName: "新名", Plan: "plans/basic"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	require.NoError(t, err, "掩码外的 plan 不更新；etag 取 if-match")
	assert.Equal(t, `"4"`, got.GetEtag())

	e.repo.EXPECT().LockTenantRow(gomock.Any(), userTestTenant).Return(cur, nil)
	_, err = e.svc.UpdateTenant(e.ctx, &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: name, DisplayName: "新名", Etag: `"2"`},
	})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err), "隐式掩码 + etag 冲突")

	for label, req := range map[string]*iamv1.UpdateTenantRequest{
		"资源名非法": {Tenant: &iamv1.Tenant{Name: "tenants/x"}},
		"档位清空": {
			Tenant: &iamv1.Tenant{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"storage_tier"}},
		},
		"隐式换档":    {Tenant: &iamv1.Tenant{Name: name, StorageTier: iamv1.StorageTier_STORAGE_TIER_D365}},
		"掩码非法":    {Tenant: &iamv1.Tenant{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"quotas"}}},
		"套餐引用非法":  {Tenant: &iamv1.Tenant{Name: name, Plan: "basic"}},
		"etag 非法": {Tenant: &iamv1.Tenant{Name: name, DisplayName: "x", Etag: "abc"}},
	} {
		_, err := e.svc.UpdateTenant(e.ctx, req)
		assert.Error(t, err, label)
	}
}

func TestTenantUpdateWildcardRequiresTierAndClearsOmittedOverrides(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	cur := tenantSvcRow(userTestTenant, "acme")
	cur.QuotaOverrides = map[string]int64{"rules_per_tenant": 2}
	req := &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{
			Name: "tenants/" + cur.ID.String(), DisplayName: cur.DisplayName, Plan: "plans/standard",
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"*"}},
	}
	_, err := e.svc.UpdateTenant(e.ctx, req)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.tenant.storage_tier")

	req.Tenant.StorageTier = iamv1.StorageTier_STORAGE_TIER_D90
	updated := cur.Clone()
	updated.QuotaOverrides = nil
	updated.Revision++
	e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(cur, nil)
	e.repo.EXPECT().UpdateTenant(gomock.Any(), cur.ID,
		biz.TenantPatch{QuotaOverrides: &updated.QuotaOverrides}).Return(updated, nil)
	got, err := e.svc.UpdateTenant(e.ctx, req)
	require.NoError(t, err)
	require.Empty(t, got.GetQuotaOverrides())
	require.Equal(t, int64(1000), got.GetQuotas()["rules_per_tenant"])
}

func TestTenantServiceDisableEnable(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	name := "tenants/" + userTestTenant.String()
	cur := tenantSvcRow(userTestTenant, "acme")
	cur.TenantEpoch = 1
	disabled := cur.Clone()
	disabled.TenantEpoch = 2
	disabled.State, disabled.Revision = biz.TenantDisabled, 4
	disabled.DisabledAt, disabled.SessionsNotBefore = &tenantTestNow, &tenantTestNow
	e.repo.EXPECT().LockTenantRow(gomock.Any(), userTestTenant).Return(cur, nil)
	e.repo.EXPECT().MarkTenantDisabled(gomock.Any(), userTestTenant, tenantTestNow).Return(disabled, nil)
	got, err := e.svc.DisableTenant(e.ctx, &iamv1.DisableTenantRequest{Name: name, Etag: `"3"`})
	require.NoError(t, err)
	assert.Equal(t, iamv1.Tenant_STATE_DISABLED, got.GetState())

	e.repo.EXPECT().LockTenantRow(gomock.Any(), userTestTenant).Return(disabled, nil)
	enabled := cur.Clone()
	enabled.TenantEpoch = disabled.TenantEpoch
	e.repo.EXPECT().MarkTenantEnabled(gomock.Any(), userTestTenant).Return(enabled, nil)
	got, err = e.svc.EnableTenant(e.ctx, &iamv1.EnableTenantRequest{Name: name})
	require.NoError(t, err)
	assert.Equal(t, iamv1.Tenant_STATE_ACTIVE, got.GetState())

	_, err = e.svc.EnableTenant(e.ctx, &iamv1.EnableTenantRequest{Name: "tenants/bad"})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	_, err = e.svc.DisableTenant(e.ctx, &iamv1.DisableTenantRequest{Name: name, Etag: "bad"})
	require.ErrorIs(t, err, biz.ErrConflict)
	e.repo.EXPECT().LockTenantRow(gomock.Any(), userTestTenant).Return(nil, biz.ErrTenantNotFound)
	_, err = e.svc.DisableTenant(e.ctx, &iamv1.DisableTenantRequest{Name: name})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

func TestTenantServicePlans(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	en := metadata.NewIncomingContext(e.ctx, metadata.Pairs("accept-language", "en-US"))
	p, err := e.svc.GetPlan(en, &iamv1.GetPlanRequest{Name: "plans/platform"})
	require.NoError(t, err, "可读取内部套餐")
	assert.Equal(t, "Platform", p.GetDisplayName())
	for _, name := range []string{"plans/gold", "basic", "plans/"} {
		_, err := e.svc.GetPlan(e.ctx, &iamv1.GetPlanRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrPlanNotFound, name)
	}

	resp, err := e.svc.ListPlans(e.ctx, &iamv1.ListPlansRequest{PageSize: 2})
	require.NoError(t, err)
	require.Len(t, resp.GetPlans(), 2)
	assert.Equal(t, "plans/basic", resp.GetPlans()[0].GetName())
	assert.Equal(t, "基础版", resp.GetPlans()[0].GetDisplayName())
	require.NotEmpty(t, resp.GetNextPageToken())
	resp, err = e.svc.ListPlans(e.ctx, &iamv1.ListPlansRequest{PageSize: 2, PageToken: resp.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, resp.GetPlans(), 1, "不含内部套餐")
	assert.Equal(t, "plans/enterprise", resp.GetPlans()[0].GetName())
	assert.Empty(t, resp.GetNextPageToken())

	_, err = e.svc.ListPlans(e.ctx, &iamv1.ListPlansRequest{PageToken: "garbage"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	tenantUser := principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "u", TenantID: userTestTenant.String(),
	})
	_, err = e.svc.ListPlans(tenantUser, &iamv1.ListPlansRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	_, err = e.svc.GetPlan(tenantUser, &iamv1.GetPlanRequest{Name: "plans/basic"})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
}

// 非平台租户的调用方无论输入是否合法都得到 PERMISSION_DENIED：调用方判定先于资源名、过滤条件、分页令牌与掩码的解析。
func TestTenantServiceDeniesBeforeParsing(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	ctx := principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "u", TenantID: userTestTenant.String(),
	})
	calls := map[string]func() error{
		"GetTenant 名称非法": func() error {
			_, err := e.svc.GetTenant(ctx, &iamv1.GetTenantRequest{Name: "tenants/x"})
			return err
		},
		"ListTenants 过滤非法": func() error {
			_, err := e.svc.ListTenants(ctx, &iamv1.ListTenantsRequest{Filter: "bogus = 1", PageToken: "garbage"})
			return err
		},
		"CreateTenant 缺初始管理员": func() error {
			_, err := e.svc.CreateTenant(ctx, &iamv1.CreateTenantRequest{Tenant: &iamv1.Tenant{Plan: "basic"}})
			return err
		},
		"UpdateTenant 掩码非法": func() error {
			_, err := e.svc.UpdateTenant(ctx, &iamv1.UpdateTenantRequest{
				Tenant:     &iamv1.Tenant{Name: "x"},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"storage_tier"}},
			})
			return err
		},
		"DisableTenant 名称非法": func() error {
			_, err := e.svc.DisableTenant(ctx, &iamv1.DisableTenantRequest{Name: "x", Etag: "bad"})
			return err
		},
		"EnableTenant 名称非法": func() error {
			_, err := e.svc.EnableTenant(ctx, &iamv1.EnableTenantRequest{Name: "x"})
			return err
		},
		"GetPlan 名称非法": func() error {
			_, err := e.svc.GetPlan(ctx, &iamv1.GetPlanRequest{Name: "basic"})
			return err
		},
		"ListPlans 令牌非法": func() error {
			_, err := e.svc.ListPlans(ctx, &iamv1.ListPlansRequest{PageToken: "garbage"})
			return err
		},
	}
	for name, call := range calls {
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(call()), name)
	}
}
