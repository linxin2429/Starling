package data

import (
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm/schema"

	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
)

var (
	createTablePattern = regexp.MustCompile(`(?s)CREATE TABLE (\w+) \((.*?)\n\);`)
	columnLinePattern  = regexp.MustCompile(`^\s+(\w+)\s+`)
	addColumnPattern   = regexp.MustCompile(`(?m)^ALTER TABLE (\w+) ADD COLUMN (\w+)\s+`)
)

// migrationColumns 从 SQL 迁移中提取每张表的列名。
func migrationColumns(t *testing.T) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	files, err := fs.Glob(migrations.FS, "*.sql")
	require.NoError(t, err)
	for _, f := range files {
		b, err := fs.ReadFile(migrations.FS, f)
		require.NoError(t, err)
		up, _, _ := strings.Cut(string(b), "-- +goose Down")
		for _, m := range createTablePattern.FindAllStringSubmatch(up, -1) {
			for line := range strings.SplitSeq(m[2], "\n") {
				c := columnLinePattern.FindStringSubmatch(line)
				if len(c) == 2 && c[1] != "CONSTRAINT" {
					out[m[1]] = append(out[m[1]], c[1])
				}
			}
		}
		for _, m := range addColumnPattern.FindAllStringSubmatch(up, -1) {
			out[m[1]] = append(out[m[1]], m[2])
		}
	}
	return out
}

// TestT2ModelsMatchMigrations 校验 T2 模型声明的表名与列都存在于迁移中，且完整模型覆盖表的全部列（PG-71）。
func TestT2ModelsMatchMigrations(t *testing.T) {
	t.Parallel()
	cols := migrationColumns(t)
	cache := &sync.Map{}
	for _, model := range []any{&departmentModel{}, &roleDepartmentModel{}, &roleBindingModel{}, &userModel{}} {
		s, err := schema.Parse(model, cache, schema.NamingStrategy{})
		require.NoError(t, err)
		table, ok := cols[s.Table]
		require.True(t, ok, "表 %s 不在迁移中", s.Table)
		var fields []string
		for _, f := range s.Fields {
			require.NotEmpty(t, f.DBName, "%s.%s 缺少列名", s.Table, f.Name)
			assert.Contains(t, table, f.DBName, "%s 的列 %s 不在迁移中", s.Table, f.DBName)
			fields = append(fields, f.DBName)
		}
		slices.Sort(fields)
		want := slices.Clone(table)
		slices.Sort(want)
		assert.Equal(t, want, fields, "%s 为完整模型，应覆盖全部列", s.Table)
	}
}

func TestTextArray(t *testing.T) {
	t.Parallel()
	var a textArray
	require.NoError(t, a.Scan(`{"$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA","with,comma",plain}`))
	assert.Equal(t, textArray{"$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA", "with,comma", "plain"}, a)
	require.NoError(t, a.Scan("{}"))
	assert.Empty(t, a)
	require.NoError(t, a.Scan([]byte("{x}")))
	assert.Equal(t, textArray{"x"}, a)
	require.Error(t, a.Scan(42))

	v, err := textArray(nil).Value()
	require.NoError(t, err)
	assert.Equal(t, []string{}, v, "nil 写为空数组")
	v, err = textArray{"a"}.Value()
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, v)
}
