package catalog

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
)

// TestCatalogV9Expansion 按 P4 IAM §8.2 逐个核对模板增量，避免误删旧权限或引入过宽的通配。
func TestCatalogV9Expansion(t *testing.T) {
	t.Parallel()
	c := load(t)
	previous, err := os.ReadFile("testdata/role_templates_v8.yaml")
	require.NoError(t, err)
	digest, err := templatesDigest(previous)
	require.NoError(t, err)
	require.Equal(t, templateDigests[8], digest, "旧版本样本须与实际发布的第 8 版一致")
	var old templatesFile
	require.NoError(t, decode(previous, &old))
	require.Equal(t, 8, old.CatalogVersion)
	require.Equal(t, 9, c.Version())
	added := map[string][]string{
		"platform_super_admin": {},
		"platform_operator":    {"iam:tenantPurge:read", "iam:platformOverview:read", "data:tenantUsage:read"},
		"platform_auditor":     {"iam:auditLogExportTask:*", "iam:loginLogExportTask:*", "iam:tenantPurge:read"},
		"tenant_admin": {
			"iam:identityProvider:*", "iam:resourceGrant:*", "iam:userImportTask:*",
			"device:topology:*", "device:deviceShadow:*", "device:productConfig:*", "device:deviceFile:*",
			"command:job:*", "ota:package:*", "ota:deviceModule:read", "ota:signingKey:read", "pki:tenantCa:*",
			"data:deviceLog:read", "data:jobLog:read", "data:otaLog:read", "data:messageReplayTask:*",
			"data:usage:read", "data:statistics:read", "data:dashboard:*",
		},
		"tenant_viewer": {
			"device:topology:read", "device:deviceShadow:read", "device:productConfig:read", "device:deviceFile:read",
			"command:job:read", "ota:package:read", "ota:deviceModule:read", "ota:signingKey:read", "pki:tenantCa:read",
			"data:jobLog:read", "data:otaLog:read", "data:usage:read", "data:statistics:read", "data:dashboard:read",
		},
		"tenant_security_admin": {
			"iam:officer:*", "iam:identityProvider:read", "iam:resourceGrant:read", "iam:loginLogExportTask:*",
		},
		"tenant_auditor": {"iam:auditLogExportTask:*", "iam:loginLogExportTask:*"},
	}
	templates, err := convertTemplates(old.Templates)
	require.NoError(t, err)
	require.Len(t, templates, len(added))
	require.Len(t, c.Templates(), len(added))
	for _, before := range templates {
		current, ok := c.Template(before.Code)
		require.True(t, ok, before.Code)
		require.Contains(t, added, before.Code)
		assert.Equal(t, before.Platform, current.Platform, before.Code)
		assert.Equal(t, before.DataScope, current.DataScope, before.Code)
		assert.Equal(t, before.Assignable, current.Assignable, before.Code)
		assert.ElementsMatch(t, slices.Concat(before.Permissions, added[before.Code]), current.Permissions, before.Code)
	}
}

// TestCatalogV9Boundaries 核对任免与用户管理分离、平台权限继承及只读模板的敏感权限边界。
func TestCatalogV9Boundaries(t *testing.T) {
	t.Parallel()
	c := load(t)
	users := authz.MustNewSet("iam:user:*")
	for _, perm := range []string{"iam:officer:appoint", "iam:officer:dismiss"} {
		assert.False(t, users.AllowsCode(perm), perm)
	}
	for _, perm := range []string{
		"iam:tenant:delete", "iam:tenant:undelete", "iam:tenantPurge:read", "iam:platformOverview:read",
		"data:tenantUsage:read",
	} {
		assert.True(t, c.MatchesPlatformOnly(perm), perm)
	}
	assert.Equal(t, "ota:package:deploy", mustMenu(t, c, "ota-package-deploy").Permission)
	_, internal := protoPermissions(t)
	for _, tpl := range c.Templates() {
		set := authz.MustNewSet(tpl.Permissions...)
		super := tpl.Code == "platform_super_admin"
		admin := super || tpl.Code == "tenant_admin"
		for _, perm := range []string{"iam:officer:appoint", "iam:officer:dismiss"} {
			assert.Equal(t, super || tpl.Code == "tenant_security_admin", set.AllowsCode(perm), "%s %s", tpl.Code, perm)
		}
		for _, perm := range []string{
			"iam:user:resetMfa", "ota:package:deploy", "ota:package:download", "device:deviceFile:download",
			"data:deviceLog:read", "data:messageReplayTask:read",
		} {
			assert.Equal(t, admin, set.AllowsCode(perm), "%s %s", tpl.Code, perm)
		}
		if super {
			continue
		}
		for _, perm := range internal {
			module, _, _ := strings.Cut(perm, ":")
			if module == "ota" || module == "device" || module == "pki" {
				assert.False(t, set.AllowsCode(perm), "%s %s", tpl.Code, perm)
			}
		}
	}
}
