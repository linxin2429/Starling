package biz_test

import (
	"context"
	"errors"
	"math"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

func TestCreatedBy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert.Equal(t, "system:iam", biz.CreatedBy(ctx))
	for typ, want := range map[principal.Type]string{
		principal.TypeUser: "user:x", principal.TypeApp: "app:x", principal.TypeService: "system:x",
		principal.TypeDevice: "system:iam",
	} {
		assert.Equal(t, want, biz.CreatedBy(principal.WithPrincipal(ctx, &principal.Principal{Type: typ, ID: "x"})))
	}
	assert.Equal(t, "system:iam", biz.ActorCreatedBy(nil))
	assert.Equal(t, "system:iam-cli", biz.ActorCreatedBy(biz.SystemActor("iam-cli")))
	sid := uuid.New()
	a := biz.UserActor(tenantA, userA, "张三", sid)
	assert.Equal(t, "user:"+userA.String(), biz.ActorCreatedBy(a))
	assert.Equal(t, sid.String(), a.SessionID)
	assert.Empty(t, biz.UserActor(tenantA, userA, "", uuid.Nil).SessionID)
	assert.Equal(t, "app:x", biz.ActorCreatedBy(&biz.Actor{Type: principal.TypeApp, ID: "x"}))
}

func TestEventNames(t *testing.T) {
	t.Parallel()
	cases := []struct {
		p              biz.EventPayload
		entity, action string
		agg            string
	}{
		{biz.TenantCreated{}, "tenant", "created", "tenant"},
		{biz.TenantUpdated{}, "tenant", "updated", "tenant"},
		{biz.TenantStateChanged{Disabled: true}, "tenant", "disabled", "tenant"},
		{biz.TenantStateChanged{}, "tenant", "enabled", "tenant"},
		{biz.PermissionChanged{}, "permission", "changed", "tenant_authz"},
		{biz.TokenRevoked{}, "token", "revoked", "user"},
		{biz.UserCreated{}, "user", "created", "user"},
		{biz.UserDeleted{}, "user", "deleted", "user"},
		{biz.DepartmentDeleted{}, "department", "deleted", "department"},
		{biz.AppChanged{}, "app", "changed", "app"},
	}
	for _, c := range cases {
		e, a := c.p.EventName()
		assert.Equal(t, c.entity, e)
		assert.Equal(t, c.action, a)
		assert.Equal(t, c.agg, c.p.AggregateType())
	}
	for r := biz.PermissionChangeReason(0); r <= biz.PermReasonRoleTemplateChanged; r++ {
		assert.NotEmpty(t, r.String())
	}
	for r := biz.TokenRevokeReason(0); r <= biz.RevokeUserDepartmentChanged; r++ {
		assert.NotEmpty(t, r.String())
	}
	assert.Equal(t, "unspecified", biz.TokenRevokeReason(0).String())
}

func TestEnums(t *testing.T) {
	t.Parallel()
	for _, tier := range []biz.StorageTier{biz.StorageTierD30, biz.StorageTierD90, biz.StorageTierD365, biz.StorageTierD1095} {
		got, ok := biz.ParseStorageTier(tier.String())
		require.True(t, ok)
		assert.Equal(t, tier, got)
		assert.True(t, tier.Valid())
	}
	_, ok := biz.ParseStorageTier("d7")
	assert.False(t, ok)
	assert.False(t, biz.StorageTierUnspecified.Valid())
	for s := biz.DataScopeAll; s <= biz.DataScopeCustom; s++ {
		got, ok := biz.ParseDataScope(s.String())
		require.True(t, ok)
		assert.Equal(t, s, got)
	}
	_, ok = biz.ParseDataScope("everything")
	assert.False(t, ok)
	assert.Empty(t, biz.DataScopeUnspecified.String())
}

func TestTenantHelpersAndFeatures(t *testing.T) {
	t.Parallel()
	ten := &biz.Tenant{ID: tenantA, State: biz.TenantActive, PlanCode: "basic", FeatureOverrides: map[string]bool{"open_api": true}}
	c := ten.Clone()
	c.FeatureOverrides["open_api"] = false
	assert.True(t, ten.FeatureOverrides["open_api"], "深拷贝")
	assert.True(t, ten.Active())

	ctrl := gomock.NewController(t)
	tenants := mock.NewMockTenantReader(ctrl)
	g := biz.NewFeatureGate(testCatalog(t, 1), tenants, nil)
	ctx := t.Context()
	ten2 := &biz.Tenant{ID: tenantA, PlanCode: "basic"}
	gomock.InOrder(
		tenants.EXPECT().GetTenant(ctx, tenantA).Return(ten, nil),
		tenants.EXPECT().GetTenant(ctx, tenantA).Return(ten2, nil),
		tenants.EXPECT().GetTenant(ctx, tenantA).Return(ten, nil),
	)
	require.NoError(t, g.Require(ctx, tenantA, "open_api"))
	err := g.Require(ctx, tenantA, "open_api")
	require.ErrorIs(t, err, biz.ErrFeatureNotEnabled)
	ok, err := g.Enabled(ctx, tenantA, "open_api")
	require.NoError(t, err)
	assert.True(t, ok)
	boom := errors.New("boom")
	tenants.EXPECT().GetTenant(ctx, tenantA).Return(nil, boom)
	require.ErrorIs(t, g.Require(ctx, tenantA, "open_api"), boom)

	// ForEachTenant 分页遍历。
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	tenants.EXPECT().ListTenantIDs(ctx, uuid.Nil, 2).Return(ids[:2], nil)
	tenants.EXPECT().ListTenantIDs(ctx, ids[1], 2).Return(ids[2:], nil)
	var seen []uuid.UUID
	require.NoError(t, biz.ForEachTenant(ctx, tenants, 2, func(_ context.Context, id uuid.UUID) error {
		seen = append(seen, id)
		return nil
	}))
	assert.Equal(t, ids, seen)
	tenants.EXPECT().ListTenantIDs(ctx, uuid.Nil, 2).Return(ids[:2], nil)
	require.ErrorIs(t, biz.ForEachTenant(ctx, tenants, 2, func(context.Context, uuid.UUID) error { return boom }), boom)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	tenants.EXPECT().ListTenantIDs(canceled, uuid.Nil, 2).Return(ids[:2], nil)
	require.ErrorIs(t, biz.ForEachTenant(canceled, tenants, 2, func(context.Context, uuid.UUID) error { return nil }),
		context.Canceled)
}

func TestCatalogVersionBounds(t *testing.T) {
	t.Parallel()
	maxVersion := math.MaxInt32
	catalog, err := biz.NewCatalog(maxVersion, nil, nil, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, maxVersion, catalog.Version())
	if strconv.IntSize == 64 {
		_, err = biz.NewCatalog(maxVersion+1, nil, nil, nil, nil)
		require.ErrorContains(t, err, "catalog_version")
	}
}

func TestNewCatalogValidation(t *testing.T) {
	t.Parallel()
	name := biz.I18nText{Zh: "名", En: "name"}
	page := func(code, parent, perm string) biz.Menu {
		return biz.Menu{Code: code, Parent: parent, Kind: biz.MenuPage, Name: name, Permission: perm}
	}
	tpl := biz.RoleTemplate{Code: "tenant_x", Name: name, DataScope: biz.DataScopeAll, Permissions: []string{"iam:user:read"}}
	cases := map[string]func() error{
		"版本非正": func() error { _, err := biz.NewCatalog(0, nil, nil, nil, nil); return err },
		"菜单编码非法": func() error {
			_, err := biz.NewCatalog(1, []biz.Menu{page("Bad", "", "a:b:c")}, nil, nil, nil)
			return err
		},
		"上级不存在": func() error {
			_, err := biz.NewCatalog(1, []biz.Menu{page("aa", "zz", "a:b:c")}, nil, nil, nil)
			return err
		},
		"上级为操作": func() error {
			_, err := biz.NewCatalog(1, []biz.Menu{
				{Code: "aa", Kind: biz.MenuAction, Name: name, Permission: "a:b:c"},
				page("bb", "aa", "a:b:d"),
			}, nil, nil, nil)
			return err
		},
		"缺英文名": func() error {
			_, err := biz.NewCatalog(1, []biz.Menu{{Code: "aa", Kind: biz.MenuDirectory, Name: biz.I18nText{Zh: "x"}}}, nil, nil, nil)
			return err
		},
		"目录有权限": func() error {
			_, err := biz.NewCatalog(1, []biz.Menu{{Code: "aa", Kind: biz.MenuDirectory, Name: name, Permission: "a:b:c"}}, nil, nil, nil)
			return err
		},
		"页面无权限": func() error { _, err := biz.NewCatalog(1, []biz.Menu{page("aa", "", "")}, nil, nil, nil); return err },
		"类型非法": func() error {
			_, err := biz.NewCatalog(1, []biz.Menu{{Code: "aa", Name: name}}, nil, nil, nil)
			return err
		},
		"功能不存在": func() error {
			m := page("aa", "", "a:b:c")
			m.Feature = "nope"
			_, err := biz.NewCatalog(1, []biz.Menu{m}, nil, nil, nil)
			return err
		},
		"模板范围非法": func() error {
			x := tpl
			x.DataScope = biz.DataScopeCustom
			_, err := biz.NewCatalog(1, nil, []biz.RoleTemplate{x}, nil, nil)
			return err
		},
		"模板权限非法": func() error {
			x := tpl
			x.Permissions = []string{"bad"}
			_, err := biz.NewCatalog(1, nil, []biz.RoleTemplate{x}, nil, nil)
			return err
		},
		"模板重复": func() error { _, err := biz.NewCatalog(1, nil, []biz.RoleTemplate{tpl, tpl}, nil, nil); return err },
		"普通模板含平台权限": func() error {
			m := page("aa", "", "iam:tenant:read")
			m.PlatformOnly = true
			x := tpl
			x.Permissions = []string{"*"}
			_, err := biz.NewCatalog(1, []biz.Menu{m}, []biz.RoleTemplate{x}, nil, nil)
			return err
		},
		"套餐档位非法": func() error {
			_, err := biz.NewCatalog(1, nil, nil, []biz.Plan{{Code: "basic", Name: name}}, nil)
			return err
		},
		"套餐功能不存在": func() error {
			_, err := biz.NewCatalog(1, nil, nil, []biz.Plan{{
				Code: "basic", Name: name, DefaultStorageTier: biz.StorageTierD30,
				Features: []string{"nope"},
			}}, nil)
			return err
		},
		"功能重复": func() error {
			_, err := biz.NewCatalog(1, nil, nil, nil, []biz.Feature{{Code: "aa", Name: name}, {Code: "aa", Name: name}})
			return err
		},
	}
	for n, fn := range cases {
		assert.Error(t, fn(), n)
	}
	c := testCatalog(t, 1)
	_, ok := c.Template("nope")
	assert.False(t, ok)
	_, ok = c.Plan("nope")
	assert.False(t, ok)
	_, ok = c.Menu("nope")
	assert.False(t, ok)
	_, ok = c.Feature("nope")
	assert.False(t, ok)
	assert.Len(t, c.Menus(), 4)
	assert.Len(t, c.Templates(), 3)
	assert.Len(t, c.Features(), 1)
	assert.Equal(t, []string{"iam:tenant:read"}, c.PlatformOnlyPermissions())
	assert.Equal(t, "name", biz.I18nText{Zh: "名", En: "name"}.In("en"))
	assert.Equal(t, "名", biz.I18nText{Zh: "名"}.In("en-US"), "英文缺失时回退中文")
}
