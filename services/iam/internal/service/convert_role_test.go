package service

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

var (
	roleSvcTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ab")
	roleSvcID     = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-00000000a001")
	roleSvcDept   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-00000000d001")
	roleSvcNow    = time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)
)

func roleSvcRole() *biz.Role {
	return &biz.Role{
		ID: roleSvcID, TenantID: roleSvcTenant, Code: "ops", DisplayName: "运维", Description: "d",
		DataScope: biz.DataScopeCustom, Permissions: []string{"device:*:read"}, CustomDepartmentIDs: []uuid.UUID{roleSvcDept},
		Revision: 3, CreatedAt: roleSvcNow, UpdatedAt: roleSvcNow.Add(time.Hour),
	}
}

// roleSvcEnv 是 RoleService 的测试环境：真实的 biz 用例 + 仓储 mock，调用方为 padm（不读取角色）。
type roleSvcEnv struct {
	roles  *mock.MockRoleRepo
	depts  *mock.MockDepartmentRepo
	vrepo  *mock.MockVersionRepo
	audit  *mock.MockAuditor
	events *mock.MockEventPublisher
	svc    *RoleService
	ctx    context.Context
}

func newRoleSvcEnv(t *testing.T) *roleSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &roleSvcEnv{
		roles: mock.NewMockRoleRepo(ctrl), depts: mock.NewMockDepartmentRepo(ctrl), vrepo: mock.NewMockVersionRepo(ctrl),
		audit: mock.NewMockAuditor(ctrl), events: mock.NewMockEventPublisher(ctrl),
	}
	name := biz.I18nText{Zh: "名", En: "name"}
	cat, err := biz.NewCatalog(1, []biz.Menu{{Code: "system", Kind: biz.MenuDirectory, Name: name}}, nil, nil, nil)
	require.NoError(t, err)
	versions := biz.NewVersions(e.vrepo, mock.NewMockSessionRevokeRepo(ctrl), mock.NewMockAppOwnerRepo(ctrl), e.events,
		nil)
	uc := biz.NewRoleUseCase(biz.RoleDeps{
		Tx: snapshotTx{}, Callers: biz.NewCallerResolver(snapshotTx{}, e.roles, e.depts), Grants: biz.NewGrantChecker(cat),
		Catalog: cat, Roles: e.roles, Departments: e.depts, Versions: versions, Auditor: e.audit,
		Clock: clock.NewFake(roleSvcNow), IDs: idgen.V7{},
	})
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	e.svc = NewRoleService(uc, pager)
	e.ctx = principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: roleSvcTenant.String(), PlatformAdmin: true,
	})
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochGrant, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	return e
}

func TestRoleToProto(t *testing.T) {
	t.Parallel()
	r := roleSvcRole()
	want := &iamv1.Role{
		Name: "roles/" + roleSvcID.String(), Code: "ops", DisplayName: "运维", Description: "d",
		Permissions: []string{"device:*:read"}, DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM,
		CustomDepartments: []string{"departments/" + roleSvcDept.String()}, CreateTime: timestamppb.New(roleSvcNow),
		UpdateTime: timestamppb.New(roleSvcNow.Add(time.Hour)), Etag: `"3"`,
	}
	assert.True(t, proto.Equal(want, RoleToProto(r)), "%v", RoleToProto(r))
	r.TemplateCode = "tenant_admin"
	assert.True(t, RoleToProto(r).GetBuiltin())

	c := aip.NewCodec("审计值")
	RegisterRoleAudit(c)
	m, err := c.Encode(roleSvcRole())
	require.NoError(t, err)
	assert.True(t, proto.Equal(want, m))

	for s, v := range roleScopes {
		assert.Equal(t, s, roleScopeFromProto(v))
	}
	assert.Equal(t, biz.DataScopeUnspecified, roleScopeFromProto(iamv1.DataScope_DATA_SCOPE_UNSPECIFIED))
}

func TestRoleParseNames(t *testing.T) {
	t.Parallel()
	id, err := roleParseName("roles/" + roleSvcID.String())
	require.NoError(t, err)
	assert.Equal(t, roleSvcID, id)
	id, err = roleParseName("roles/" + uuid.Nil.String())
	require.NoError(t, err, "uuid.Nil 格式合法，交给 biz 查询")
	assert.Equal(t, uuid.Nil, id)
	// metadata role 与其他路径一致为裸值（去掉 roles/ 前缀）。
	for bad, want := range map[string]string{
		"": "", "roles/x": "x", "users/" + roleSvcID.String(): "users/" + roleSvcID.String(),
	} {
		_, err := roleParseName(bad)
		require.ErrorIs(t, err, biz.ErrRoleNotFound, bad)
		assert.Equal(t, want, errorx.From(err).Metadata()["role"], bad)
	}
	_, err = roleParseDepartments([]string{"departments/" + roleSvcDept.String(), "departments/------------------------------------"})
	assert.Contains(t, errorx.From(err).Metadata(), "field.role.custom_departments")
	_, err = roleDraftFromProto(&iamv1.Role{CustomDepartments: []string{"x"}})
	require.Error(t, err)
	_, err = rolePatchFromProto(&iamv1.Role{CustomDepartments: []string{"x"}}, []string{"custom_departments"})
	require.Error(t, err)
}

func TestRolePatchFromProto(t *testing.T) {
	t.Parallel()
	in := &iamv1.Role{
		DisplayName: "n", DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM, CustomDepartments: []string{
			"departments/" + roleSvcDept.String(),
		},
	}
	mask, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{"*"}}, in, roleUpdatableFields...)
	require.NoError(t, err)
	p, err := rolePatchFromProto(in, mask)
	require.NoError(t, err)
	scope := biz.DataScopeCustom
	assert.Equal(t, biz.RolePatch{
		DisplayName: proto.String("n"), Description: proto.String(""), DataScope: &scope,
		Permissions: &[]string{}, CustomDepartmentIDs: &[]uuid.UUID{roleSvcDept},
	}, p, "掩码中的字段一律视为显式提供（零值由 biz 判定）")

	mask, err = aip.ResolveMask(nil, in, roleUpdatableFields...)
	require.NoError(t, err)
	assert.Equal(t, []string{"custom_departments", "data_scope", "display_name"}, mask, "隐式掩码只取已设置的字段")
	for _, bad := range []string{"code", "builtin", "name", "etag"} {
		_, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{bad}}, in, roleUpdatableFields...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

// TestRoleRequestsValidate 校验 protovalidate 规则与部分更新的兼容性：只带单个字段的 PATCH 必须通过校验。
func TestRoleRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "roles/" + roleSvcID.String()
	singles := map[string]*iamv1.Role{
		"display_name":       {Name: name, DisplayName: "新名"},
		"description":        {Name: name, Description: "新描述"},
		"permissions":        {Name: name, Permissions: []string{"device:*:read"}},
		"data_scope":         {Name: name, DataScope: iamv1.DataScope_DATA_SCOPE_SELF},
		"custom_departments": {Name: name, CustomDepartments: []string{"departments/" + roleSvcDept.String()}},
		"etag":               {Name: name, Etag: `"3"`},
	}
	for field, r := range singles {
		req := &iamv1.UpdateRoleRequest{Role: r, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{field}}}
		require.NoError(t, v.Validate(req), field)
	}
	require.NoError(t, v.Validate(&iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "ops", DisplayName: "运维", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
	}}))
	for _, bad := range []*iamv1.CreateRoleRequest{
		{Role: &iamv1.Role{Code: "Ops"}},
		{Role: &iamv1.Role{Permissions: []string{"bad"}}},
		{Role: &iamv1.Role{CustomDepartments: []string{"x"}}},
		{Role: &iamv1.Role{}, RequestId: "not-uuid"},
	} {
		assert.Error(t, v.Validate(bad))
	}
}

func TestRoleServiceReadMethods(t *testing.T) {
	t.Parallel()
	e := newRoleSvcEnv(t)
	r := roleSvcRole()
	e.roles.EXPECT().GetRole(gomock.Any(), roleSvcTenant, roleSvcID, biz.LockNone).Return(r, nil)
	got, err := e.svc.GetRole(e.ctx, &iamv1.GetRoleRequest{Name: "roles/" + roleSvcID.String()})
	require.NoError(t, err)
	assert.Equal(t, "ops", got.GetCode())
	_, err = e.svc.GetRole(e.ctx, &iamv1.GetRoleRequest{Name: "roles/x"})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	e.roles.EXPECT().GetRole(gomock.Any(), roleSvcTenant, roleSvcID, biz.LockNone).Return(nil, biz.ErrRoleNotFound)
	_, err = e.svc.GetRole(e.ctx, &iamv1.GetRoleRequest{Name: "roles/" + roleSvcID.String()})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)

	filter := []listing.FilterCondition{
		{Field: "builtin", Op: listing.OpEq, Value: "false"}, {Field: "code", Op: listing.OpEq, Value: "op", Prefix: true},
	}
	order := []listing.OrderField{{Field: "code"}}
	e.roles.EXPECT().ListRoles(gomock.Any(), roleSvcTenant, listing.Query{
		Filter: filter, OrderBy: order, Page: listing.Page{Limit: 2},
	}).Return([]*biz.Role{r, r}, nil)
	e.roles.EXPECT().CountRoles(gomock.Any(), roleSvcTenant, filter).Return(int64(3), nil)
	req := &iamv1.ListRolesRequest{PageSize: 1, Filter: `builtin = false AND code = "op*"`, OrderBy: "code"}
	resp, err := e.svc.ListRoles(e.ctx, req)
	require.NoError(t, err)
	assert.Len(t, resp.GetRoles(), 1)
	assert.Equal(t, int32(3), resp.GetTotalSize())
	require.NotEmpty(t, resp.GetNextPageToken())

	e.roles.EXPECT().ListRoles(gomock.Any(), roleSvcTenant, listing.Query{
		Filter: filter, OrderBy: order, Page: listing.Page{Offset: 1, Limit: 2},
	}).Return([]*biz.Role{r}, nil)
	e.roles.EXPECT().CountRoles(gomock.Any(), roleSvcTenant, filter).Return(int64(3), nil)
	req.PageToken = resp.GetNextPageToken()
	resp, err = e.svc.ListRoles(e.ctx, req)
	require.NoError(t, err)
	assert.Empty(t, resp.GetNextPageToken())

	// 过滤条件变化后旧令牌失效；非法过滤与排序字段报错。
	for _, bad := range []*iamv1.ListRolesRequest{
		{Filter: "builtin = true", PageToken: req.GetPageToken()},
		{Filter: "state = x"},
		{OrderBy: "display_name"},
		{Filter: "builtin > true"},
	} {
		_, err := e.svc.ListRoles(e.ctx, bad)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad.String())
	}
	_, err = e.svc.ListRoles(context.Background(), &iamv1.ListRolesRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	e.roles.EXPECT().ListRoles(gomock.Any(), roleSvcTenant, gomock.Any()).Return(nil, biz.ErrRoleNotFound)
	_, err = e.svc.ListRoles(e.ctx, &iamv1.ListRolesRequest{})
	require.Error(t, err)
	assert.Equal(t, int32(0), roleTotalSize(-1))
	assert.Equal(t, int32(1<<31-1), roleTotalSize(1<<40))
}

func TestRoleServiceWriteMethods(t *testing.T) {
	t.Parallel()
	e := newRoleSvcEnv(t)
	r := roleSvcRole()
	lockTenant := func() {
		e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), roleSvcTenant).Return(&biz.TenantSetting{TenantID: roleSvcTenant}, nil)
	}

	// CreateRole：proto → 领域输入；request_id 只接受不去重。
	lockTenant()
	e.roles.EXPECT().CountRoles(gomock.Any(), roleSvcTenant, nil).Return(int64(0), nil)
	e.depts.EXPECT().GetDepartments(gomock.Any(), roleSvcTenant, []uuid.UUID{roleSvcDept}, biz.LockKeyShare).
		Return([]*biz.Department{{ID: roleSvcDept}}, nil)
	e.roles.EXPECT().InsertRole(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, in *biz.Role) error {
		assert.Equal(t, "ops", in.Code)
		assert.Equal(t, biz.DataScopeCustom, in.DataScope)
		assert.Equal(t, []uuid.UUID{roleSvcDept}, in.CustomDepartmentIDs)
		return nil
	})
	e.audit.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	created, err := e.svc.CreateRole(e.ctx, &iamv1.CreateRoleRequest{RequestId: uuid.NewString(), Role: &iamv1.Role{
		Code: "ops", DisplayName: "运维", DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM, Permissions: []string{"device:*:read"},
		CustomDepartments: []string{"departments/" + roleSvcDept.String()},
	}})
	require.NoError(t, err)
	assert.Equal(t, `"1"`, created.GetEtag())
	_, err = e.svc.CreateRole(e.ctx, &iamv1.CreateRoleRequest{})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.CreateRole(e.ctx, &iamv1.CreateRoleRequest{Role: &iamv1.Role{CustomDepartments: []string{"x"}}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.CreateRole(e.ctx, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "tenant_x", DisplayName: "x",
		DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
	}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	// UpdateRole：只带单个字段的 PATCH；etag 不匹配返回 ABORTED。
	lockTenant()
	e.roles.EXPECT().GetRole(gomock.Any(), roleSvcTenant, roleSvcID, biz.LockUpdate).Return(r, nil)
	newName := "新名"
	updated := r.Clone()
	updated.DisplayName, updated.Revision = newName, 4
	e.roles.EXPECT().UpdateRole(gomock.Any(), roleSvcTenant, roleSvcID, biz.RolePatch{DisplayName: &newName}).
		Return(updated, nil)
	e.audit.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	got, err := e.svc.UpdateRole(e.ctx, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: "roles/" + roleSvcID.String(), DisplayName: newName, Etag: `"3"`},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	require.NoError(t, err)
	assert.Equal(t, `"4"`, got.GetEtag())

	lockTenant()
	e.roles.EXPECT().GetRole(gomock.Any(), roleSvcTenant, roleSvcID, biz.LockUpdate).Return(r, nil)
	_, err = e.svc.UpdateRole(e.ctx, &iamv1.UpdateRoleRequest{
		Role: &iamv1.Role{Name: "roles/" + roleSvcID.String(), DisplayName: "x", Etag: `"2"`},
	})
	assert.Equal(t, errorx.CodeAborted, errorx.CodeOf(err))

	for _, bad := range []*iamv1.UpdateRoleRequest{
		{},
		{Role: &iamv1.Role{Name: "roles/x"}},
		{Role: &iamv1.Role{Name: "roles/" + roleSvcID.String()}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"code"}}},
		{
			Role:       &iamv1.Role{Name: "roles/" + roleSvcID.String(), CustomDepartments: []string{"x"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"custom_departments"}},
		},
		{Role: &iamv1.Role{Name: "roles/" + roleSvcID.String(), Etag: "bad"}},
	} {
		_, err := e.svc.UpdateRole(e.ctx, bad)
		require.Error(t, err, bad.String())
	}

	// DeleteRole：etag 取 metadata if-match。
	lockTenant()
	e.roles.EXPECT().GetRole(gomock.Any(), roleSvcTenant, roleSvcID, biz.LockUpdate).Return(r, nil)
	e.roles.EXPECT().RoleInUse(gomock.Any(), roleSvcTenant, roleSvcID).Return(false, nil)
	e.roles.EXPECT().DeleteRole(gomock.Any(), roleSvcTenant, roleSvcID).Return(nil)
	e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), roleSvcTenant).Return(&biz.TenantSetting{TenantID: roleSvcTenant}, nil)
	e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	e.audit.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).Times(2)
	ctx := metadata.NewIncomingContext(e.ctx, metadata.Pairs("if-match", `"3"`))
	_, err = e.svc.DeleteRole(ctx, &iamv1.DeleteRoleRequest{Name: "roles/" + roleSvcID.String()})
	require.NoError(t, err)
	_, err = e.svc.DeleteRole(e.ctx, &iamv1.DeleteRoleRequest{Name: "roles/x"})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	_, err = e.svc.DeleteRole(e.ctx, &iamv1.DeleteRoleRequest{Name: "roles/" + roleSvcID.String(), Etag: "bad"})
	assert.Equal(t, errorx.CodeAborted, errorx.CodeOf(err))
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), roleSvcTenant).Return(nil, biz.ErrTenantNotFound)
	_, err = e.svc.DeleteRole(e.ctx, &iamv1.DeleteRoleRequest{Name: "roles/" + roleSvcID.String()})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}
