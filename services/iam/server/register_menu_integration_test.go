//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// menuITNames 返回菜单资源名。
func menuITNames(menus []*iamv1.Menu) []string {
	out := make([]string, 0, len(menus))
	for _, m := range menus {
		out = append(out, m.GetName())
	}
	return out
}

func TestRegisterMenuService(t *testing.T) {
	e := startServer(t)
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{Plan: "standard"})
	platform := e.db.CreateTenant(t, testutil.TenantSpec{Plan: "platform", Platform: true})
	menus := iamv1.NewMenuServiceClient(e.conn)
	roles := iamv1.NewRoleServiceClient(e.conn)

	// 准备持有 iam:menu:read 的角色与没有该权限的角色。
	for _, r := range []*iamv1.Role{
		{Code: "menu_reader", DisplayName: "菜单", DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Permissions: []string{"iam:menu:read"}},
		{Code: "no_menu", DisplayName: "无菜单", DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Permissions: []string{"iam:role:read"}},
	} {
		_, err := roles.CreateRole(roleITPadm(t, e, tenant), &iamv1.CreateRoleRequest{Role: r})
		require.NoError(t, err)
	}
	user := roleITToken(t, e, principal.TypeUser, tenant, "menu_reader")

	// 普通租户：不返回平台专用节点；开通 open_api（standard 套餐）时可见应用菜单；一次取全部。
	resp, err := menus.ListMenus(user, &iamv1.ListMenusRequest{PageSize: 500})
	require.NoError(t, err)
	names := menuITNames(resp.GetMenus())
	assert.Contains(t, names, "menus/system")
	assert.Contains(t, names, "menus/system-user-create")
	assert.Contains(t, names, "menus/system-app")
	assert.NotContains(t, names, "menus/platform")
	assert.NotContains(t, names, "menus/platform-tenant")
	assert.Empty(t, resp.GetNextPageToken())
	for _, m := range resp.GetMenus() {
		assert.False(t, m.GetPlatformOnly(), m.GetName())
	}

	top, err := menus.ListMenus(user, &iamv1.ListMenusRequest{PageSize: 500, Filter: `parent = ""`})
	require.NoError(t, err)
	for _, m := range top.GetMenus() {
		assert.Empty(t, m.GetParent())
		assert.Equal(t, iamv1.Menu_KIND_DIRECTORY, m.GetKind())
	}
	page, err := menus.ListMenus(user, &iamv1.ListMenusRequest{PageSize: 2})
	require.NoError(t, err)
	assert.Len(t, page.GetMenus(), 2)
	assert.NotEmpty(t, page.GetNextPageToken())

	m, err := menus.GetMenu(user, &iamv1.GetMenuRequest{Name: "menus/system-user"})
	require.NoError(t, err)
	assert.Equal(t, "iam:user:read", m.GetPermission())
	zh := m.GetDisplayName()
	en, err := menus.GetMenu(metadata.AppendToOutgoingContext(user, "accept-language", "en-US"),
		&iamv1.GetMenuRequest{Name: "menus/system-user"})
	require.NoError(t, err)
	assert.NotEqual(t, zh, en.GetDisplayName(), "显示名按 accept-language 返回")
	_, err = menus.GetMenu(user, &iamv1.GetMenuRequest{Name: "menus/platform"})
	assert.Equal(t, errorx.CodeNotFound, roleITCode(err), "平台专用节点对普通租户不可见")

	// 平台租户：返回平台专用节点，内部套餐不含 open_api，不返回应用菜单。
	platformResp, err := menus.ListMenus(roleITPadm(t, e, platform), &iamv1.ListMenusRequest{PageSize: 500})
	require.NoError(t, err)
	names = menuITNames(platformResp.GetMenus())
	assert.Contains(t, names, "menus/platform")
	assert.Contains(t, names, "menus/platform-tenant")
	assert.NotContains(t, names, "menus/system-app")

	// 鉴权：匿名、缺权限码、应用与服务主体都被拒绝。
	_, err = menus.ListMenus(context.Background(), &iamv1.ListMenusRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, roleITCode(err))
	noMenu := roleITToken(t, e, principal.TypeUser, tenant, "no_menu")
	_, err = menus.ListMenus(noMenu, &iamv1.ListMenusRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	denied, err := menus.GetMenu(noMenu, &iamv1.GetMenuRequest{Name: m.GetName()})
	assert.Nil(t, denied)
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	_, err = menus.GetMenu(roleITToken(t, e, principal.TypeApp, tenant, "menu_reader"),
		&iamv1.GetMenuRequest{Name: "menus/system"})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	service := withToken(e.apigw.token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"}))
	_, err = menus.ListMenus(service, &iamv1.ListMenusRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
}
