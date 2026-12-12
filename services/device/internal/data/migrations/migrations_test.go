package migrations

import (
	"io/fs"
	"strconv"
	"testing"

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
	assert.Equal(t, []int64{versionOutbox, versionTask, versionDEK, versionGrants}, versions)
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

// TestVersionSegment 校验迁移文件都在 device 各任务的版本段内（2026120701～2026120706，设计第 19 节），
// T1 的 SQL 迁移与 Go 迁移都在 T1 版本段（20261207010000～20261207019999）且版本号互不重复。
func TestVersionSegment(t *testing.T) {
	t.Parallel()
	files, err := fs.Glob(FS, "*.sql")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	seen := map[string]bool{}
	for _, f := range files {
		assert.True(t, f[:10] >= "2026120701" && f[:10] <= "2026120706" && f[14] == '_', f)
		assert.False(t, seen[f[:14]], "版本号重复：%s", f)
		seen[f[:14]] = true
	}
	for _, v := range []int64{versionOutbox, versionTask, versionDEK, versionGrants} {
		assert.True(t, v >= 20261207010000 && v <= 20261207019999, v)
		assert.False(t, seen[strconv.FormatInt(v, 10)], "Go 迁移与 SQL 迁移版本号重复：%d", v)
	}
}
