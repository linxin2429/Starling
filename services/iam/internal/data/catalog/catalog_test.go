package catalog

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	_ "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"   // 注册 alarm proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/command/v1" // 注册 command proto 描述符
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	_ "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1" // 注册 connector proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"      // 注册 data proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"    // 注册 device proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"       // 注册 iam proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"    // 注册 notify proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"       // 注册 ota proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"       // 注册 pki proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1" // 注册 processor proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"   // 注册 product proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"      // 注册 rule proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1" // 注册 scheduler proto 描述符
	_ "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"    // 注册 script proto 描述符
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// templateDigests 登记每个 catalog_version 对应的角色模板内容摘要。修改 role_templates.yaml 的模板时必须递增
// catalog_version，并在此追加新版本的摘要（旧版本的摘要不得修改）：目录同步只在租户库中的版本更小时重写内置角色。
var templateDigests = map[int]string{
	1: "7f6e890eb4dd26afd6a489f3b5bc07ed8b3d69a60e5f6eca2f3b925f46d50a99",
	2: "a009a9910c2f170670fed1abba68bddc7e38a469aa8cca141b0bf4033dbbad93",
	3: "a8d4b2bed3ef9d8ca3b97fb16bc7554cbaff1f8cb545a7b8a9236fa32ed581e8",
	4: "0d20dc5068365b28d531be2595ac461e60365abccc1f02579addb3b730887c70",
	5: "7454b8e269d8df1b9499972b744d54f3b258101bfe1f08c82abdd3b6d4356ead",
	6: "7454b8e269d8df1b9499972b744d54f3b258101bfe1f08c82abdd3b6d4356ead", // 只增加菜单操作「在线调试」，模板不变
	7: "efbdb6da41a370dc33f3d4ce663d85632002827df775557dd3ac574a76dd6a8e",
	8: "f6511165a1b58f050ea5f931e3f4cdc953169276c998cbd082cf76c100b0e849",
	9: "797ded20a6e30187f0b55f1da94b94834d7617634d4a4973a1a11f696e6b1b5a",
}

// menuReadExempt 是不出现在菜单节点上的权限码：MenuService 本身（控制台加载菜单树所需的根节点隐式权限，
// 所有控制台角色模板都包含它）。
const menuReadExempt = "iam:menu:read"

var loadEmbeddedCatalog = sync.OnceValues(Load)

func load(t *testing.T) *biz.Catalog {
	t.Helper()
	c, err := loadEmbeddedCatalog()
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

// catalogPackages 是目录登记了菜单与权限的服务 proto 包；新服务接入目录时追加，并空导入其生成代码以注册描述符。
var catalogPackages = []protoreflect.FullName{
	"iot.alarm.v1", "iot.notify.v1", "iot.rule.v1", "iot.ota.v1",
	"iot.iam.v1", "iot.product.v1", "iot.device.v1", "iot.pki.v1",
	"iot.connector.v1", "iot.processor.v1", "iot.command.v1", "iot.data.v1", "iot.scheduler.v1", "iot.script.v1",
}

// protoPermissions 返回 catalogPackages 的 proto 中声明的权限码：外部方法与内部方法分开。
func protoPermissions(t *testing.T) (external, internal []string) {
	t.Helper()
	for _, pkg := range catalogPackages {
		files := 0
		protoregistry.GlobalFiles.RangeFilesByPackage(pkg, func(fd protoreflect.FileDescriptor) bool {
			files++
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
		require.Positive(t, files, "proto 包 %s 未注册（缺少生成代码的空导入）", pkg)
	}
	slices.Sort(external)
	slices.Sort(internal)
	require.NotEmpty(t, external)
	return slices.Compact(external), slices.Compact(internal)
}

// TestProtoPermissionsScanProduct 确认对账覆盖 product：外部权限码含品类、产品、物模型、Topic 类与解析脚本，内部权限码含
// 五个内部方法。
func TestProtoPermissionsScanProduct(t *testing.T) {
	t.Parallel()
	external, internal := protoPermissions(t)
	for _, p := range []string{
		"product:category:create", "product:product:revealSecret", "product:thingModel:import", "product:topicClass:read",
		"product:script:publish",
	} {
		assert.Contains(t, external, p)
	}
	for _, p := range []string{
		"product:productConfig:resolve", "product:thingModel:resolve", "product:storageSchema:resolve",
		"product:productSecret:verify", "product:productScript:resolve",
	} {
		assert.Contains(t, internal, p)
	}
}

// deviceInternalPermissions 登记设备内部接口，不允许普通租户角色命中。
var deviceInternalPermissions = []string{
	"device:productDevice:count", "device:deviceAuthContext:resolve", "device:deviceTarget:resolve",
	"device:deviceIdentity:resolve", "device:ruleScope:read", "device:security:report",
	"device:subDevice:resolve", "device:subDevice:check", "device:deviceGateway:read",
	"device:registration:authorize", "device:registration:execute", "device:provision:execute", "device:deviceStatus:read",
	"device:ruleShadow:write", "device:ruleShadow:read", "device:jobShadow:write", "device:configPush:build",
	"device:tenantUsage:read", "device:deviceSummary:read", "device:deviceTarget:list",
	"device:purge:resolve", "device:purge:report",
}

// TestProtoPermissionsScanDevice 确认对账覆盖 device：外部权限码含设备、分组与两类任务，内部方法包括设备接入、运维与清理。
func TestProtoPermissionsScanDevice(t *testing.T) {
	t.Parallel()
	external, internal := protoPermissions(t)
	for _, p := range []string{
		"device:device:revealSecret", "device:deviceGroup:removeDevices", "device:deviceImportTask:cancel",
		"device:deviceExportTask:create",
	} {
		assert.Contains(t, external, p)
	}
	for _, p := range deviceInternalPermissions {
		assert.Contains(t, internal, p)
	}
}

// publicPermissions 额外包含由业务层复核、没有单独 RPC 的敏感操作。若日后拆成 RPC 就必须删除对应例外。
func publicPermissions(t *testing.T) (external, internal []string) {
	t.Helper()
	external, internal = protoPermissions(t)
	for _, code := range []string{
		"alarm:alarm:export", "alarm:security:read", "rule:sink:use", "rule:subscription:use", "notify:route:use",
		"ota:package:deploy",
	} {
		require.NotContains(t, external, code)
		require.NotContains(t, internal, code)
		external = append(external, code)
	}
	return external, internal
}

func TestRuleAlarmNotifyCatalog(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, internal := publicPermissions(t)
	for _, tpl := range c.Templates() {
		set := authz.MustNewSet(tpl.Permissions...)
		for _, code := range external {
			module, _, _ := strings.Cut(code, ":")
			if module != "alarm" && module != "rule" && module != "notify" {
				continue
			}
			assert.False(t, c.MatchesPlatformOnly(code), code)
			want := tpl.Code == "tenant_admin" || tpl.Code == "platform_super_admin"
			assert.Equal(t, want, set.AllowsCode(code), "%s %s", tpl.Code, code)
		}
		if tpl.Platform {
			continue
		}
		for _, code := range internal {
			module, _, _ := strings.Cut(code, ":")
			if module == "alarm" || module == "rule" || module == "notify" || module == "data" {
				assert.False(t, set.AllowsCode(code), "%s %s", tpl.Code, code)
			}
		}
	}
}

func TestMenusReconcileWithProto(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, internal := publicPermissions(t)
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
		assert.Contains(t, external, p, "菜单权限码未在 proto 或业务复核清单中登记")
		assert.NotContains(t, internal, p, "内部权限码不能出现在菜单上")
	}
	assert.NotContains(t, onMenus, menuReadExempt)
}

func TestProtoPermissionsScanScheduler(t *testing.T) {
	t.Parallel()
	external, internal := protoPermissions(t)
	for _, code := range []string{"scheduler:timer:schedule", "scheduler:timer:scheduleIntents", "scheduler:timer:cancel"} {
		assert.Contains(t, internal, code)
		assert.NotContains(t, external, code)
	}
}

func TestProtoPermissionsScanScript(t *testing.T) {
	t.Parallel()
	external, internal := protoPermissions(t)
	for _, code := range []string{"script:rawData:decode", "script:rawData:encode", "script:payload:transform", "script:draftScript:run"} {
		assert.Contains(t, internal, code)
		assert.NotContains(t, external, code)
	}
}

// TestDataPlaneCatalog 按每个对外权限检查模板，平台独占标记应沿目录继承到所有操作节点。
func TestDataPlaneCatalog(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, _ := protoPermissions(t)
	for code, parent := range map[string]string{
		"device-session": "device-device", "device-command": "device-device", "device-broadcast": "device",
		"platform-uplink-script-circuit": "platform", "platform-downlink-script-circuit": "platform",
		"data-property": "data", "platform-ops-dlq-message": "platform-ops", "platform-ops-dlq-replay-task": "platform-ops",
	} {
		assert.Equal(t, parent, mustMenu(t, c, code).Parent, code)
	}
	viewer := []string{
		"connector:deviceSession:read", "command:command:read",
		"data:property:read", "data:eventLog:read", "data:statusLog:read",
		"command:job:read", "data:jobLog:read", "data:otaLog:read", "data:usage:read",
		"data:statistics:read", "data:dashboard:read",
	}
	for _, code := range external {
		module, _, _ := strings.Cut(code, ":")
		switch module {
		case "connector", "processor", "command", "data":
		default:
			continue
		}
		operator := strings.HasPrefix(code, "data:dlq") || code == "data:tenantUsage:read"
		platform := operator || strings.Contains(code, ":scriptCircuit:")
		assert.Equal(t, platform, c.MatchesPlatformOnly(code), code)
		for _, tpl := range c.Templates() {
			var want bool
			switch tpl.Code {
			case "platform_super_admin":
				want = true
			case "platform_operator":
				want = operator
			case "tenant_admin":
				want = !platform
			case "tenant_viewer":
				want = slices.Contains(viewer, code)
			}
			assert.Equal(t, want, authz.MustNewSet(tpl.Permissions...).AllowsCode(code), "%s %s", tpl.Code, code)
		}
	}
}

func TestTemplatesMatchProtoAndRules(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, internal := publicPermissions(t)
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

	assert.Len(t, c.Features(), 3)
	assert.Equal(t, []string{"open_api"}, biz.EffectiveFeatures(c, "standard", nil))
	assert.Empty(t, biz.EffectiveFeatures(c, "standard", map[string]bool{"open_api": false}))
	assert.Equal(t, []string{"open_api"}, biz.EffectiveFeatures(c, "basic", map[string]bool{"open_api": true}))
	assert.Equal(t, []string{"ldap", "oidc", "open_api"}, biz.EffectiveFeatures(c, "enterprise", nil))
	assert.Equal(t, []string{"oidc", "open_api"}, biz.EffectiveFeatures(c, "enterprise", map[string]bool{"ldap": false}))
	assert.Equal(t, []string{"ldap", "oidc"}, biz.EffectiveFeatures(c, "basic", map[string]bool{"ldap": true, "oidc": true}))
	assert.Empty(t, biz.EffectiveFeatures(c, "basic", map[string]bool{
		"totp": true, "user_import": true, "log_export": true, "nope": true,
	}), "移除的功能和未知编码均忽略")
	assert.Empty(t, biz.EffectiveFeatures(c, "ghost", nil))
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

// TestProductCatalog 校验 product 的菜单与模板登记（product 设计第 9.4 节）：品类写操作平台专用，物模型、Topic 类与解析脚本是
// 产品页的页签；租户模板可管理产品但不能写品类、不匹配内部权限码，只读用户只能查看脚本，平台运营可写品类。
func TestProductCatalog(t *testing.T) {
	t.Parallel()
	c := load(t)
	for code, platformOnly := range map[string]bool{
		"product-category": false, "product-category-create": true, "product-category-update": true,
		"product-category-delete": true, "product-product": false, "product-product-reveal-secret": false,
	} {
		assert.Equal(t, platformOnly, mustMenu(t, c, code).PlatformOnly, code)
	}
	for code, parent := range map[string]string{
		"product-thing-model": "product-product", "product-topic-class": "product-product",
		"product-thing-model-import": "product-thing-model", "product-topic-class-delete": "product-topic-class",
		"product-script": "product-product", "product-script-publish": "product-script",
	} {
		assert.Equal(t, parent, mustMenu(t, c, code).Parent, code)
	}
	assert.True(t, c.MatchesPlatformOnly("product:*:*"), "product:*:* 会匹配品类写权限码，普通租户模板不能使用")
	assert.True(t, c.MatchesPlatformOnly("product:category:*"))
	assert.False(t, c.MatchesPlatformOnly("product:product:*"))
	assert.False(t, c.MatchesPlatformOnly("product:category:read"))

	set := func(code string) *authz.Set {
		tpl, ok := c.Template(code)
		require.True(t, ok, code)
		return authz.MustNewSet(tpl.Permissions...)
	}
	admin, viewer, operator := set("tenant_admin"), set("tenant_viewer"), set("platform_operator")
	for _, p := range []string{
		"product:product:create", "product:product:resetSecret", "product:thingModel:publish",
		"product:topicClass:delete", "product:script:run", "product:script:publish", "product:category:read",
	} {
		assert.True(t, admin.AllowsCode(p), p)
	}
	assert.False(t, admin.AllowsCode("product:category:create"))
	assert.False(t, admin.AllowsCode("product:productScript:resolve"), "模板不匹配内部权限码")
	assert.True(t, viewer.AllowsCode("product:thingModel:read"))
	assert.True(t, viewer.AllowsCode("product:script:read"))
	assert.False(t, viewer.AllowsCode("product:script:run"))
	assert.False(t, viewer.AllowsCode("product:product:update"))
	assert.True(t, operator.AllowsCode("product:category:delete"))
	assert.False(t, operator.AllowsCode("product:product:read"))
	for _, s := range []*authz.Set{set("tenant_security_admin"), set("tenant_auditor"), set("platform_auditor")} {
		assert.False(t, s.AllowsCode("product:product:read"), "三员与平台审计员不含 product 权限")
	}
}

// TestDeviceCatalog 校验设备菜单的位置及权限。只读模板不包含设备文件下载。
func TestDeviceCatalog(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, _ := protoPermissions(t)
	for code, parent := range map[string]string{
		"device-device": "device", "device-group": "device", "device-import-task": "device", "device-export-task": "device",
		"device-device-reveal-secret": "device-device", "device-device-debug": "device-device",
		"device-topology": "device-device", "device-shadow": "device-device",
		"device-product-config": "device", "device-file": "device", "device-job": "device",
		"device-group-add-devices":  "device-group",
		"device-import-task-cancel": "device-import-task", "device-export-task-create": "device-export-task",
	} {
		m := mustMenu(t, c, code)
		assert.Equal(t, parent, m.Parent, code)
		assert.False(t, m.PlatformOnly, code)
	}
	for code, perm := range map[string]string{
		"device-device": "device:device:read", "device-group": "device:deviceGroup:read",
		"device-import-task": "device:deviceImportTask:read", "device-export-task": "device:deviceExportTask:read",
		"device-topology": "device:topology:read", "device-shadow": "device:deviceShadow:read",
		"device-product-config": "device:productConfig:read", "device-file": "device:deviceFile:read",
	} {
		m := mustMenu(t, c, code)
		assert.Equal(t, biz.MenuPage, m.Kind, code)
		assert.Equal(t, perm, m.Permission, code)
	}
	assert.False(t, c.MatchesPlatformOnly("device:*:*"), "device 没有平台专用权限码")

	set := func(code string) *authz.Set {
		tpl, ok := c.Template(code)
		require.True(t, ok, code)
		return authz.MustNewSet(tpl.Permissions...)
	}
	admin, viewer := set("tenant_admin"), set("tenant_viewer")
	deviceCodes := 0
	for _, p := range external {
		if !strings.HasPrefix(p, "device:") {
			continue
		}
		deviceCodes++
		assert.True(t, admin.AllowsCode(p), "tenant_admin 应拥有 %s", p)
		assert.Equal(t, strings.HasSuffix(p, ":read"), viewer.AllowsCode(p), "tenant_viewer 只有读权限：%s", p)
	}
	assert.Equal(t, 32, deviceCodes, "原 21 项以及拓扑 2、影子 2、配置 4、文件 3")
	for _, p := range deviceInternalPermissions {
		assert.False(t, admin.AllowsCode(p), "模板逐资源列举，不匹配内部权限码 %s", p)
	}
	for _, s := range []*authz.Set{
		set("tenant_security_admin"), set("tenant_auditor"), set("platform_auditor"), set("platform_operator"),
	} {
		assert.False(t, s.AllowsCode("device:device:read"), "三员与平台运营、平台审计员不含 device 权限")
	}
}

func mustMenu(t *testing.T, c *biz.Catalog, code string) biz.Menu {
	t.Helper()
	m, ok := c.Menu(code)
	require.True(t, ok)
	return m
}

// TestPKICatalog 校验 proto 对账、证书目录与模板授权，确保内部权限不会授予租户。
func TestPKICatalog(t *testing.T) {
	t.Parallel()
	c := load(t)
	external, internal := protoPermissions(t)
	filterPKI := func(codes []string) []string {
		var found []string
		for _, code := range codes {
			if strings.HasPrefix(code, "pki:") {
				found = append(found, code)
			}
		}
		return found
	}
	const page = "pki-device-certificate"
	perms := []string{
		"pki:deviceCertificate:read", "pki:deviceCertificate:issue",
		"pki:deviceCertificate:generate", "pki:deviceCertificate:revoke",
		"pki:tenantCa:read", "pki:tenantCa:create", "pki:tenantCa:update", "pki:tenantCa:delete",
		"pki:tenantCa:verify", "pki:tenantCa:importCrl",
	}
	assert.ElementsMatch(t, perms, filterPKI(external))
	assert.ElementsMatch(t, []string{
		"pki:certificateBinding:resolve", "pki:certificateRevocationList:read", "pki:trustedCa:read",
		"pki:certificate:provision", "pki:certificate:bind", "pki:certificate:reportUse", "pki:certificate:resolve",
		"pki:tenantUsage:read",
	}, filterPKI(internal))
	for i, code := range []string{page, page + "-issue", page + "-generate", page + "-revoke"} {
		m := mustMenu(t, c, code)
		assert.Equal(t, perms[i], m.Permission)
		assert.False(t, m.PlatformOnly)
		if code == page {
			assert.Equal(t, "pki", m.Parent)
			assert.Equal(t, biz.MenuPage, m.Kind)
		} else {
			assert.Equal(t, page, m.Parent)
			assert.Equal(t, biz.MenuAction, m.Kind)
		}
	}
	for _, code := range []string{
		"tenant_admin", "tenant_viewer", "tenant_security_admin",
		"tenant_auditor", "platform_auditor", "platform_operator",
	} {
		tpl, ok := c.Template(code)
		require.True(t, ok, code)
		set := authz.MustNewSet(tpl.Permissions...)
		for _, p := range perms {
			want := code == "tenant_admin" || (code == "tenant_viewer" && strings.HasSuffix(p, ":read"))
			assert.Equal(t, want, set.AllowsCode(p), "%s %s", code, p)
		}
		for _, p := range filterPKI(internal) {
			assert.False(t, set.AllowsCode(p), "%s %s", code, p)
		}
	}
}
