package migrations

import (
	"io/fs"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGoMigrations(t *testing.T) {
	t.Parallel()
	ms, err := GoMigrations(Roles{App: "product_app", Platform: "product_platform"})
	require.NoError(t, err)
	versions := make([]int64, 0, len(ms))
	for _, m := range ms {
		versions = append(versions, m.Version)
		assert.NotNil(t, m.UpFnContext, m.Version)
	}
	assert.Equal(t, []int64{versionOutbox, versionDEK, versionGrants}, versions)
}

func TestGoMigrationsInvalidRoles(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		roles Roles
	}{
		{"missing_app", Roles{Platform: "product_platform"}},
		{"missing_platform", Roles{App: "product_app"}},
		{"invalid_app", Roles{App: "bad-role", Platform: "product_platform"}},
		{"invalid_platform", Roles{App: "product_app", Platform: "x;DROP"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := GoMigrations(tt.roles)
			assert.Error(t, err)
		})
	}
}

// TestVersionSegment 校验迁移文件都在 product 各任务的版本段内（2026120601～2026120605，设计第 19 节），
// Go 迁移在 T1 版本段（20261206010000～20261206019999）。
func TestVersionSegment(t *testing.T) {
	t.Parallel()
	files, err := fs.Glob(FS, "*.sql")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		assert.True(t, f[:10] >= "2026120601" && f[:10] <= "2026120605" && f[14] == '_', f)
	}
	for _, v := range []int64{versionOutbox, versionDEK, versionGrants} {
		assert.True(t, v >= 20261206010000 && v <= 20261206019999, v)
	}
}
