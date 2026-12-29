//go:build integration

package data_test

import (
	"context"
	"os"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
)

// seedCatalogV8 用第 8 版已发布的权限和数据范围复原租户，并将测试账号绑定到系统管理员。
func seedCatalogV8(t *testing.T, e *userEnv, userID uuid.UUID) {
	t.Helper()
	raw, err := os.ReadFile("catalog/testdata/role_templates_v8.yaml")
	require.NoError(t, err)
	var old struct {
		Version   int `yaml:"catalog_version"`
		Templates []struct {
			Code        string   `yaml:"code"`
			Scope       string   `yaml:"scope"`
			DataScope   string   `yaml:"data_scope"`
			Permissions []string `yaml:"permissions"`
		} `yaml:"templates"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &old))
	require.Equal(t, 8, old.Version)
	repo := data.NewBuiltinRoleRepo(e.data)
	require.NoError(t, e.run(t.Context(), func(ctx context.Context) error {
		for _, tpl := range old.Templates {
			if tpl.Scope != "tenant" {
				continue
			}
			scope, ok := biz.ParseDataScope(tpl.DataScope)
			require.True(t, ok)
			role := biz.NewBuiltinRole{ID: idgen.New(), Code: tpl.Code, DisplayName: tpl.Code, DataScope: scope}
			require.NoError(t, repo.InsertBuiltinRole(ctx, e.tenant, role))
			require.NoError(t, repo.ReplaceRolePermissions(ctx, e.tenant, role.ID, tpl.Permissions))
			if tpl.Code == biz.TemplateTenantAdmin {
				require.NoError(t, data.NewRoleRepo(e.data).InsertSubjectBindings(ctx, e.tenant,
					biz.SubjectUser, map[uuid.UUID][]uuid.UUID{userID: {role.ID}}))
			}
		}
		return repo.SetCatalogVersion(ctx, e.tenant, old.Version)
	}))
}

func TestCatalogUpgradeGrantContinuity(t *testing.T) {
	e := newUserEnv(t)
	u := e.newUser("catalog-admin", uuid.Nil, "system:test")
	e.insert(t, u)
	seedCatalogV8(t, e, u.ID)
	c, err := catalog.Load()
	require.NoError(t, err)
	require.Equal(t, 9, c.Version())
	tenants := data.NewTenantReader(e.data)
	settings := data.NewVersionRepo(e.data)
	syncTenant := func(catalog *biz.Catalog) bool {
		t.Helper()
		syncer := biz.NewCatalogSyncer(e.tx, catalog, tenants, data.NewBuiltinRoleRepo(e.data),
			e.versions, e.auditor, idgen.V7{}, nil)
		changed, err := syncer.SyncTenant(t.Context(), e.tenant)
		require.NoError(t, err)
		return changed
	}
	reviewer := biz.NewGrantReviewer(biz.GrantReviewDeps{
		Tx: e.tx, Tenants: tenants, Settings: settings, Reader: data.NewGrantRepo(e.data),
		Features: biz.NewFeatureGate(c, tenants), Composer: biz.NewDataScopeComposer(nil), Catalog: c, Clock: e.clk,
	})
	renew := func(expected *biz.GrantEpochs) *biz.GrantReview {
		t.Helper()
		ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
			ID: "rule", Type: principal.TypeService, IssuedBy: "rule",
		})
		review, err := reviewer.Review(ctx, e.tenant, []biz.GrantCheck{{
			ID: 1, Subject: biz.GrantSubject{Type: biz.SubjectUser, ID: u.ID}, Purpose: biz.ReviewPermissions,
			Permissions: []string{"device:device:read", "rule:rule:publish"}, Expected: expected,
		}})
		require.NoError(t, err)
		require.Len(t, review.Results, 1)
		return review
	}

	resolver := biz.NewRoleResolver(e.tx, settings, settings)
	checkAdmin := func(version int64, hasOTA bool) {
		t.Helper()
		perms, current, err := resolver.Resolve(t.Context(), e.tenant, biz.TemplateTenantAdmin)
		require.NoError(t, err)
		assert.Equal(t, version, current)
		assert.Equal(t, hasOTA, slices.Contains(perms, "ota:package:*"))
	}
	first := renew(nil)
	require.True(t, first.Results[0].Allowed)
	checkAdmin(first.PermVersion, false)
	frozen := &biz.GrantEpochs{
		Tenant: first.TenantEpoch, Grant: first.GrantEpoch, Principal: first.Results[0].PrincipalEpoch,
	}
	require.True(t, syncTenant(c))
	require.False(t, syncTenant(c), "重复同步不能再次递增版本")
	after := renew(frozen)
	require.True(t, after.Results[0].Allowed, "第 8 版核准的规则授权仍可续租")
	assert.Equal(t, first.PermVersion+1, after.PermVersion)
	checkAdmin(after.PermVersion, true)
	assert.Equal(t, first.GrantEpoch, after.GrantEpoch)
	assert.ElementsMatch(t, []string{"dom.iam.permission.changed", "audit.iam.catalog.synced"}, e.outboxSubjects(t))

	// 模拟后续版本撤回只读模板的权限。管理员本身仍有复核所需权限，只有旧租约失效。
	templates := c.Templates()
	for i := range templates {
		if templates[i].Code == "tenant_viewer" {
			templates[i].Permissions = slices.DeleteFunc(slices.Clone(templates[i].Permissions),
				func(p string) bool { return p == "device:device:read" })
		}
	}
	reduced, err := biz.NewCatalog(c.Version()+1, c.Menus(), templates, c.Plans(true), c.Features())
	require.NoError(t, err)
	require.True(t, syncTenant(reduced))
	require.False(t, syncTenant(c), "滚动升级中的旧副本不能回退版本")
	final := renew(frozen)
	assert.False(t, final.Results[0].Allowed)
	assert.Equal(t, after.PermVersion+1, final.PermVersion)
	assert.Equal(t, after.GrantEpoch+1, final.GrantEpoch)
	assert.True(t, renew(nil).Results[0].Allowed)
	assert.Contains(t, e.outboxSubjects(t), "audit.iam.grant_epoch.advanced")
}

// 服务启动后首轮目录同步的时刻不确定，可能落在用例建租户与写入模板角色之间。默认的测试租户须与开通完成的租户一样
// 处于当前目录版本，同步不改动它，模板角色才能由用例自行写入。
func TestCatalogSyncSkipsFixtureTenant(t *testing.T) {
	e := newUserEnv(t)
	c, err := catalog.Load()
	require.NoError(t, err)
	builtin := data.NewBuiltinRoleRepo(e.data)
	syncer := biz.NewCatalogSyncer(e.tx, c, data.NewTenantReader(e.data), builtin, e.versions, e.auditor, idgen.V7{}, nil)

	changed, err := syncer.SyncTenant(t.Context(), e.tenant)
	require.NoError(t, err)
	assert.False(t, changed, "默认的测试租户不应被目录同步改动")
	require.NoError(t, e.run(t.Context(), func(ctx context.Context) error {
		return builtin.InsertBuiltinRole(ctx, e.tenant, biz.NewBuiltinRole{
			ID: idgen.New(), Code: biz.TemplateTenantAdmin, DisplayName: "管理员", DataScope: biz.DataScopeAll,
		})
	}))
}
