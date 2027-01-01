package migrations

import (
	"io/fs"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGoMigrations(t *testing.T) {
	t.Parallel()
	ms, err := GoMigrations(Roles{App: "device_app", Platform: "device_platform"})
	require.NoError(t, err)
	versions := make([]int64, 0, len(ms))
	for _, m := range ms {
		versions = append(versions, m.Version)
		assert.NotNil(t, m.UpFnContext, m.Version)
		assert.NotNil(t, m.DownFnContext, m.Version)
	}
	assert.Equal(t, []int64{versionOutbox, versionTask, versionDEK, versionGrants, versionScopeGrants, versionRegistrationGrants}, versions)
}

func TestGoMigrationsInvalidRoles(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		roles Roles
	}{
		{"missing_app", Roles{Platform: "device_platform"}},
		{"missing_platform", Roles{App: "device_app"}},
		{"invalid_app", Roles{App: "bad-role", Platform: "device_platform"}},
		{"invalid_platform", Roles{App: "device_app", Platform: "x;DROP"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := GoMigrations(tt.roles)
			assert.Error(t, err)
		})
	}
}

// TestVersionSegment 保留 T1 至 T6 的预留版本段，T8 后的增量按完整文件名逐项登记（设计第 19 节）。
// 所有 SQL 版本号都必须是合法的 UTC 时间，且不能与其他 SQL 或 Go 迁移重复。
func TestVersionSegment(t *testing.T) {
	t.Parallel()
	files, err := fs.Glob(FS, "*.sql")
	require.NoError(t, err)
	const expandCounts = "20261216182500_expand_device_counts.sql"
	const scope = "20261227051900_create_device_scope.sql"
	const security = "20261227051901_create_security_sample.sql"
	added := []string{
		expandCounts, scope, security,
		"20261227051903_index_device_scope.sql", "20261227051904_index_device_group_scope.sql",
		"20270101010000_create_registration.sql", "20270101010001_validate_registration.sql",
		"20270101020000_expand_device_topology.sql", "20270101020001_validate_device_gateway.sql",
		"20270101020002_index_device_gateway.sql",
	}
	for _, f := range added {
		require.Contains(t, files, f)
	}
	seen := map[string]bool{}
	for _, f := range files {
		require.Greater(t, len(f), 14, f)
		_, err := time.ParseInLocation("20060102150405", f[:14], time.UTC)
		require.NoError(t, err, f)
		reserved := f[:10] >= "2026120701" && f[:10] <= "2026120706" && f[14] == '_'
		assert.True(t, reserved || slices.Contains(added, f), f)
		assert.False(t, seen[f[:14]], "版本号重复：%s", f)
		seen[f[:14]] = true
	}
	for _, v := range []int64{versionOutbox, versionTask, versionDEK, versionGrants, versionScopeGrants, versionRegistrationGrants} {
		assert.True(t, v >= 20261207010000 && v <= 20261207019999 || v == versionScopeGrants || v == versionRegistrationGrants, v)
		assert.False(t, seen[strconv.FormatInt(v, 10)], "Go 迁移与 SQL 迁移版本号重复：%d", v)
	}
}
