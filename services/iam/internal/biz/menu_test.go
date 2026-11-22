package biz_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// menuTestCatalog 构造菜单测试用的目录：平台专用目录、依赖 open_api 的页面与按排序号乱序给出的普通节点。
func menuTestCatalog(t *testing.T) *biz.Catalog {
	t.Helper()
	name := biz.I18nText{Zh: "名", En: "name"}
	c, err := biz.NewCatalog(1,
		[]biz.Menu{
			{Code: "system", Kind: biz.MenuDirectory, Name: name, SortOrder: 2},
			{Code: "platform", Kind: biz.MenuDirectory, Name: name, PlatformOnly: true, SortOrder: 1},
			{Code: "platform-tenant", Parent: "platform", Kind: biz.MenuPage, Name: name, Permission: "iam:tenant:read"},
			{Code: "system-user", Parent: "system", Kind: biz.MenuPage, Name: name, Permission: "iam:user:read", SortOrder: 2},
			{Code: "system-app", Parent: "system", Kind: biz.MenuPage, Name: name, Permission: "iam:app:read", SortOrder: 1, Feature: "open_api"},
			{Code: "system-app-create", Parent: "system-app", Kind: biz.MenuAction, Name: name, Permission: "iam:app:create"},
			{Code: "audit", Kind: biz.MenuDirectory, Name: name, SortOrder: 2},
		},
		nil,
		[]biz.Plan{
			{Code: "basic", Name: name, DefaultStorageTier: biz.StorageTierD30},
			{Code: "standard", Name: name, DefaultStorageTier: biz.StorageTierD90, Features: []string{"open_api"}},
		},
		[]biz.Feature{{Code: "open_api", Name: name}},
	)
	require.NoError(t, err)
	return c
}

func menuCodes(menus []biz.Menu) []string {
	out := make([]string, 0, len(menus))
	for i := range menus {
		out = append(out, menus[i].Code)
	}
	return out
}

func TestMenuReader(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		tenant *biz.Tenant
		want   []string
	}{
		{
			name:   "普通租户不含平台专用与未开通功能的节点",
			tenant: &biz.Tenant{ID: tenantA, PlanCode: "basic"},
			want:   []string{"audit", "system", "system-user"},
		},
		{
			name:   "开通 open_api 的租户可见应用菜单",
			tenant: &biz.Tenant{ID: tenantA, PlanCode: "standard"},
			want:   []string{"audit", "system", "system-app", "system-user", "system-app-create"},
		},
		{
			name:   "功能覆盖关闭 open_api",
			tenant: &biz.Tenant{ID: tenantA, PlanCode: "standard", FeatureOverrides: map[string]bool{"open_api": false}},
			want:   []string{"audit", "system", "system-user"},
		},
		{
			name:   "平台租户可见平台专用节点",
			tenant: &biz.Tenant{ID: tenantA, PlanCode: "basic", IsPlatform: true},
			want:   []string{"platform", "audit", "system", "platform-tenant", "system-user"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			tenants := mock.NewMockTenantReader(ctrl)
			tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(c.tenant, nil).AnyTimes()
			cat := menuTestCatalog(t)
			r := biz.NewMenuReader(cat, tenants, biz.NewFeatureGate(cat, tenants, nil))
			got, err := r.ListMenus(t.Context(), tenantA)
			require.NoError(t, err)
			assert.Equal(t, c.want, menuCodes(got))
			for _, code := range []string{"platform-tenant", "system-app-create", "system-user"} {
				m, err := r.GetMenu(t.Context(), tenantA, code)
				if slices.Contains(c.want, code) {
					require.NoError(t, err)
					assert.Equal(t, code, m.Code)
					continue
				}
				require.ErrorIs(t, err, biz.ErrMenuNotFound, "不可见的节点按不存在处理")
				assert.Equal(t, code, errorx.From(err).Metadata()["menu"])
			}
		})
	}
}

func TestMenuReaderErrors(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	tenants := mock.NewMockTenantReader(ctrl)
	cat := menuTestCatalog(t)
	r := biz.NewMenuReader(cat, tenants, biz.NewFeatureGate(cat, tenants, nil))

	_, err := r.GetMenu(t.Context(), tenantA, "nope")
	require.ErrorIs(t, err, biz.ErrMenuNotFound)
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))

	tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound).Times(2)
	_, err = r.ListMenus(t.Context(), tenantA)
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	_, err = r.GetMenu(t.Context(), tenantA, "system")
	require.ErrorIs(t, err, biz.ErrTenantNotFound)

	boom := errors.New("boom")
	tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(nil, boom)
	_, err = r.ListMenus(t.Context(), tenantA)
	require.ErrorIs(t, err, boom)
}
