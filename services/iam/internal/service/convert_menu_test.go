package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

// menuSvcService 返回 MenuService：目录含平台专用目录与普通租户可见的目录、页面、操作，租户为普通租户。
func menuSvcService(t *testing.T) (*MenuService, context.Context) {
	t.Helper()
	tenant := uuid.New()
	text := func(zh, en string) biz.I18nText { return biz.I18nText{Zh: zh, En: en} }
	cat, err := biz.NewCatalog(1,
		[]biz.Menu{
			{Code: "platform", Kind: biz.MenuDirectory, Name: text("平台", "Platform"), PlatformOnly: true},
			{Code: "system", Kind: biz.MenuDirectory, Name: text("系统管理", "System"), SortOrder: 1},
			{
				Code: "system-user", Parent: "system", Kind: biz.MenuPage, Name: text("用户", "Users"),
				Permission: "iam:user:read", Path: "/system/users", Icon: "user", SortOrder: 1,
			},
			{
				Code: "system-user-create", Parent: "system-user", Kind: biz.MenuAction, Name: text("新建", "Create"),
				Permission: "iam:user:create",
			},
			{Code: "system-role", Parent: "system", Kind: biz.MenuPage, Name: text("角色", "Roles"), Permission: "iam:role:read", SortOrder: 2},
		},
		nil, []biz.Plan{{Code: "basic", Name: text("基础", "Basic"), DefaultStorageTier: biz.StorageTierD30}}, nil)
	require.NoError(t, err)
	tenants := mock.NewMockTenantReader(gomock.NewController(t))
	tenants.EXPECT().GetTenant(gomock.Any(), tenant).Return(&biz.Tenant{ID: tenant, PlanCode: "basic"}, nil).AnyTimes()
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	svc := NewMenuService(biz.NewMenuReader(cat, tenants, biz.NewFeatureGate(cat, tenants, nil)), pager)
	ctx := principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(),
	})
	return svc, ctx
}

func menuSvcNames(menus []*iamv1.Menu) []string {
	out := make([]string, 0, len(menus))
	for _, m := range menus {
		out = append(out, m.GetName())
	}
	return out
}

func TestMenuToProto(t *testing.T) {
	t.Parallel()
	m := &biz.Menu{
		Code: "system-app", Parent: "system", Kind: biz.MenuPage, Name: biz.I18nText{Zh: "应用", En: "Apps"},
		Permission: "iam:app:read", Path: "/system/apps", Icon: "app", SortOrder: 3, PlatformOnly: true, Feature: "open_api",
	}
	want := &iamv1.Menu{
		Name: "menus/system-app", Parent: "menus/system", Kind: iamv1.Menu_KIND_PAGE, DisplayName: "Apps",
		Permission: "iam:app:read", Path: "/system/apps", Icon: "app", SortOrder: 3, PlatformOnly: true, Feature: "open_api",
	}
	assert.True(t, proto.Equal(want, MenuToProto(m, "en-US")))
	assert.Equal(t, "应用", MenuToProto(m, "zh-CN").GetDisplayName())
	m.Parent = ""
	assert.Empty(t, MenuToProto(m, "zh-CN").GetParent())
}

func TestMenuMatcher(t *testing.T) {
	t.Parallel()
	page := &biz.Menu{Code: "a-b", Parent: "a", Kind: biz.MenuPage}
	top := &biz.Menu{Code: "a", Kind: biz.MenuDirectory}
	cases := []struct {
		filter   string
		page     bool
		top      bool
		badValue bool
	}{
		{filter: "", page: true, top: true},
		{filter: "kind = KIND_PAGE", page: true},
		{filter: "kind != KIND_PAGE", top: true},
		{filter: `parent = ""`, top: true},
		{filter: `parent = "menus/a" AND kind = KIND_PAGE`, page: true},
		{filter: `parent != "menus/a"`, top: true},
		{filter: "kind = KIND_UNSPECIFIED", badValue: true},
		{filter: "kind = PAGE", badValue: true},
		{filter: "parent = a", badValue: true},
		{filter: `parent = "menus/"`, badValue: true},
	}
	for _, c := range cases {
		conds, err := listing.ParseFilter(c.filter, menuFilterFields)
		require.NoError(t, err, c.filter)
		match, err := menuMatcher(conds)
		if c.badValue {
			assert.Contains(t, errorx.From(err).Metadata(), "field.filter", c.filter)
			continue
		}
		require.NoError(t, err, c.filter)
		assert.Equal(t, c.page, match(page), c.filter)
		assert.Equal(t, c.top, match(top), c.filter)
	}
	for _, bad := range []string{"kind < KIND_PAGE", "code = x", `parent = "menus/a*"`} {
		_, err := listing.ParseFilter(bad, menuFilterFields)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

func TestMenuService(t *testing.T) {
	t.Parallel()
	svc, ctx := menuSvcService(t)

	m, err := svc.GetMenu(ctx, &iamv1.GetMenuRequest{Name: "menus/system-user"})
	require.NoError(t, err)
	assert.Equal(t, "用户", m.GetDisplayName(), "缺省语言为中文")
	en := metadata.NewIncomingContext(ctx, metadata.Pairs("accept-language", "en-US,en;q=0.9"))
	m, err = svc.GetMenu(en, &iamv1.GetMenuRequest{Name: "menus/system-user"})
	require.NoError(t, err)
	assert.Equal(t, "Users", m.GetDisplayName())
	for _, name := range []string{"menus/platform", "menus/nope", "roles/system", "menus/"} {
		_, err := svc.GetMenu(ctx, &iamv1.GetMenuRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrMenuNotFound, name)
	}

	resp, err := svc.ListMenus(ctx, &iamv1.ListMenusRequest{PageSize: 2})
	require.NoError(t, err)
	assert.Equal(t, []string{"menus/system", "menus/system-user"}, menuSvcNames(resp.GetMenus()),
		"普通租户不返回平台专用节点，按 (depth, sort_order) 排序")
	require.NotEmpty(t, resp.GetNextPageToken())
	resp, err = svc.ListMenus(ctx, &iamv1.ListMenusRequest{PageSize: 2, PageToken: resp.GetNextPageToken()})
	require.NoError(t, err)
	assert.Equal(t, []string{"menus/system-role", "menus/system-user-create"}, menuSvcNames(resp.GetMenus()))
	assert.Empty(t, resp.GetNextPageToken())

	resp, err = svc.ListMenus(en, &iamv1.ListMenusRequest{PageSize: 500, Filter: `parent = "menus/system"`})
	require.NoError(t, err)
	assert.Equal(t, []string{"menus/system-user", "menus/system-role"}, menuSvcNames(resp.GetMenus()))
	assert.Equal(t, "Users", resp.GetMenus()[0].GetDisplayName())

	for _, bad := range []*iamv1.ListMenusRequest{
		{Filter: "kind = X"}, {Filter: "code = x"}, {PageToken: "garbage"},
	} {
		_, err := svc.ListMenus(ctx, bad)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad.String())
	}
	_, err = svc.ListMenus(context.Background(), &iamv1.ListMenusRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = svc.GetMenu(context.Background(), &iamv1.GetMenuRequest{Name: "menus/system"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestMenuServiceTenantError(t *testing.T) {
	t.Parallel()
	cat, err := biz.NewCatalog(1, []biz.Menu{{Code: "system", Kind: biz.MenuDirectory, Name: biz.I18nText{Zh: "a", En: "a"}}},
		nil, nil, nil)
	require.NoError(t, err)
	tenants := mock.NewMockTenantReader(gomock.NewController(t))
	tenants.EXPECT().GetTenant(gomock.Any(), gomock.Any()).Return(nil, biz.ErrTenantNotFound).Times(2)
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	svc := NewMenuService(biz.NewMenuReader(cat, tenants, biz.NewFeatureGate(cat, tenants, nil)), pager)
	ctx := principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: uuid.NewString(),
	})
	_, err = svc.ListMenus(ctx, &iamv1.ListMenusRequest{})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	_, err = svc.GetMenu(ctx, &iamv1.GetMenuRequest{Name: "menus/system"})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}
