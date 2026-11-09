package catalog

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	_ "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1" // 注册 iam proto 描述符
	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// templateDigests 登记每个 catalog_version 对应的角色模板内容摘要。修改 role_templates.yaml 的模板时必须递增
// catalog_version，并在此追加新版本的摘要（旧版本的摘要不得修改）：目录同步只在租户库中的版本更小时重写内置角色。
var templateDigests = map[int]string{
	1: "7f6e890eb4dd26afd6a489f3b5bc07ed8b3d69a60e5f6eca2f3b925f46d50a99",
}

// menuReadExempt 是不出现在菜单节点上的权限码：MenuService 本身（控制台加载菜单树所需的根节点隐式权限，
// 所有控制台角色模板都包含它）。
const menuReadExempt = "iam:menu:read"

func load(t *testing.T) *biz.Catalog {
	t.Helper()
	c, err := Load()
	require.NoError(t, err)
	return c
}

func TestTemplatesVersionDigest(t *testing.T) {
	t.Parallel()
	c := load(t)
	digest, err := TemplatesDigest()
	require.NoError(t, err)
	want, ok := templateDigests[c.Version()]
	require.True(t, ok, "catalog_version %d 未在 templateDigests 登记", c.Version())
	assert.Equal(t, want, digest, "角色模板内容变化后必须递增 catalog_version 并登记新摘要")
	for v := range templateDigests {
		assert.LessOrEqual(t, v, c.Version(), "登记表中不能出现大于当前版本的条目")
	}
}

// protoPermissions 返回 iam proto 中声明的权限码：外部方法与内部方法分开。
func protoPermissions(t *testing.T) (external, internal []string) {
	t.Helper()
	protoregistry.GlobalFiles.RangeFilesByPackage("iot.iam.v1", func(fd protoreflect.FileDescriptor) bool {
		for i := range fd.Services().Len() {
			sd := fd.Services().Get(i)
			for j := range sd.Methods().Len() {
				opts := sd.Methods().Get(j).Options()
				if opts == nil || !proto.HasExtension(opts, commonv1.E_Auth) {
					continue
				}
				rule, _ := proto.GetExtension(opts, commonv1.E_Auth).(*commonv1.AuthRule)
				switch {
				case rule.GetPermission() == "":
				case rule.GetInternal():
					internal = append(internal, rule.GetPermission())
				default:
					external = append(external, rule.GetPermission())
				}
			}
		}
		return true
	})
	slices.Sort(external)
	slices.Sort(internal)
	require.NotEmpty(t, external)
	return slices.Compact(external), slices.Compact(internal)
}

func TestMenusReconcileWithProto(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, internal := protoPermissions(t)
	var onMenus []string
	for _, m := range c.Menus() {
		if m.Permission != "" {
			onMenus = append(onMenus, m.Permission)
		}
	}
	for _, p := range external {
		if p == menuReadExempt {
			continue
		}
		assert.Contains(t, onMenus, p, "proto 权限码未出现在任何菜单节点上")
	}
	for _, p := range onMenus {
		assert.Contains(t, external, p, "菜单节点的权限码在 proto 中不存在")
		assert.NotContains(t, internal, p, "内部权限码不能出现在菜单上")
	}
	assert.NotContains(t, onMenus, menuReadExempt)
}

func TestTemplatesMatchProtoAndRules(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, internal := protoPermissions(t)
	for _, tpl := range c.Templates() {
		set := authz.MustNewSet(tpl.Permissions...)
		for _, p := range tpl.Permissions {
			pat, err := authz.ParsePattern(p)
			require.NoError(t, err)
			s := pat.String()
			if s != authz.Wildcard {
				assert.NotEqual(t, authz.Wildcard, strings.SplitN(s, ":", 2)[0],
					"模板 %s 不得包含跨模块通配 %s", tpl.Code, p)
			}
			matched := slices.ContainsFunc(external, func(code string) bool {
				q, _ := authz.ParsePattern(code)
				return pat.Covers(q)
			})
			assert.True(t, matched, "模板 %s 的权限 %s 不匹配任何对外权限码", tpl.Code, p)
		}
		// 内部方法只接受服务主体（按 internal.callers 判定），模板中的通配（如 iam:department:*）即使匹配内部权限码也
		// 不会让用户调用内部方法；但模板不得显式列出内部权限码。
		for _, code := range internal {
			assert.NotContains(t, tpl.Permissions, code, "模板 %s 不得显式列出内部权限 %s", tpl.Code, code)
		}
		assert.True(t, set.AllowsCode(menuReadExempt), "控制台角色模板 %s 必须包含 iam:menu:read", tpl.Code)
		if !tpl.Platform {
			for _, p := range c.PlatformOnlyPermissions() {
				assert.False(t, set.AllowsCode(p), "普通租户模板 %s 不得匹配平台专用权限 %s", tpl.Code, p)
			}
		}
	}
}

func TestTemplateCoverage(t *testing.T) {
	t.Parallel()
	c := load(t)
	set := func(code string) *authz.Set {
		tpl, ok := c.Template(code)
		require.True(t, ok, code)
		return authz.MustNewSet(tpl.Permissions...)
	}
	admin := set("tenant_admin")
	assert.True(t, admin.CoversSet(set("tenant_viewer")), "系统管理员必须覆盖只读用户，否则无法分配或管理")
	assert.False(t, admin.CoversSet(set("tenant_security_admin")), "系统管理员不能覆盖安全管理员（三员分立）")
	assert.False(t, admin.CoversSet(set("tenant_auditor")), "系统管理员不能覆盖审计管理员（三员分立）")
	assert.False(t, set("tenant_security_admin").CoversSet(set("tenant_auditor")))

	super, ok := c.Template("platform_super_admin")
	require.True(t, ok)
	assert.False(t, super.Assignable, "平台超级管理员不能经 API 分配")
	assert.True(t, super.Platform)
	for _, tpl := range c.Templates() {
		if tpl.Code != "platform_super_admin" {
			assert.True(t, tpl.Assignable, tpl.Code)
		}
	}
	assert.Len(t, c.TemplatesFor(true), 3)
	assert.Len(t, c.TemplatesFor(false), 4)
}

func TestPlansAndFeatures(t *testing.T) {
	t.Parallel()
	c := load(t)
	codes := func(plans []biz.Plan) []string {
		out := make([]string, 0, len(plans))
		for i := range plans {
			out = append(out, plans[i].Code)
		}
		return out
	}
	assert.Equal(t, []string{"basic", "standard", "enterprise"}, codes(c.Plans(false)))
	assert.Contains(t, codes(c.Plans(true)), "platform")
	platform, ok := c.Plan("platform")
	require.True(t, ok)
	assert.True(t, platform.Internal)
	assert.NotContains(t, platform.Features, biz.FeatureOpenAPI, "平台租户内不开放应用（MFA 补偿控制）")
	std, _ := c.Plan("standard")
	assert.Equal(t, biz.StorageTierD90, std.DefaultStorageTier)

	assert.Equal(t, []string{"open_api"}, biz.EffectiveFeatures(c, "standard", nil, nil))
	assert.Empty(t, biz.EffectiveFeatures(c, "standard", map[string]bool{"open_api": false}, nil))
	assert.Equal(t, []string{"open_api"}, biz.EffectiveFeatures(c, "basic", map[string]bool{"open_api": true}, nil))
	assert.Empty(t, biz.EffectiveFeatures(c, "basic", map[string]bool{"totp": true}, nil), "预留功能需平台级开关")
	assert.Equal(t, []string{"totp"}, biz.EffectiveFeatures(c, "basic", map[string]bool{"totp": true},
		map[string]bool{"totp": true}))
	assert.Empty(t, biz.EffectiveFeatures(c, "basic", map[string]bool{"nope": true}, nil), "未知功能被忽略")
	assert.Empty(t, biz.EffectiveFeatures(c, "ghost", nil, nil))
}

func TestMenuInheritance(t *testing.T) {
	t.Parallel()
	c := load(t)
	m, ok := c.Menu("platform-tenant-create")
	require.True(t, ok)
	assert.True(t, m.PlatformOnly, "平台专用沿树继承")
	assert.Equal(t, 3, m.Depth)
	ak, ok := c.Menu("system-app-access-key-rotate")
	require.True(t, ok)
	assert.Equal(t, biz.FeatureOpenAPI, ak.Feature, "功能依赖沿树继承")
	assert.Equal(t, "system-app-access-key", ak.Parent)
	assert.True(t, c.MatchesPlatformOnly("*"))
	assert.True(t, c.MatchesPlatformOnly("iam:*:*"))
	assert.True(t, c.MatchesPlatformOnly("iam:tenant:read"))
	assert.False(t, c.MatchesPlatformOnly("iam:user:*"))
	assert.False(t, c.MatchesPlatformOnly("bad"))
	assert.Equal(t, "租户管理", mustMenu(t, c, "platform-tenant").Name.In("zh-CN"))
	assert.Equal(t, "Tenants", mustMenu(t, c, "platform-tenant").Name.In("en-US"))
}

func mustMenu(t *testing.T, c *biz.Catalog, code string) biz.Menu {
	t.Helper()
	m, ok := c.Menu(code)
	require.True(t, ok)
	return m
}
