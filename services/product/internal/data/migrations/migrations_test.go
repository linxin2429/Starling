package migrations

import (
	"io/fs"
	"slices"
	"strings"
	"testing"
	"time"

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
	assert.Equal(t, []int64{versionOutbox, versionDEK, versionGrants, versionScriptGrants}, versions)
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

// TestVersionSegment 保留 T1～T5 的初始号段约束。后续迁移按文件名逐项登记，版本为 UTC 时间戳（PG-48）。
func TestVersionSegment(t *testing.T) {
	t.Parallel()
	files, err := fs.Glob(FS, "*.sql")
	require.NoError(t, err)
	later := []string{
		"20261216182603_expand_product_counts.sql",
		"20261224155937_create_product_scripts.sql",
		"20261224155938_validate_product_scripts.sql",
	}
	require.Subset(t, files, later)
	for _, f := range files {
		version, _, ok := strings.Cut(f, "_")
		require.True(t, ok, f)
		_, err := time.Parse("20060102150405", version)
		require.NoError(t, err, f)
		initial := version >= "20261206010000" && version < "20261206060000"
		assert.True(t, initial || slices.Contains(later, f), f)
	}
	for _, v := range []int64{versionOutbox, versionDEK, versionGrants} {
		assert.True(t, v >= 20261206010000 && v <= 20261206019999, v)
	}
}
