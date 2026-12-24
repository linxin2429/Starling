//go:build integration

package data_test

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/product/internal/data/migrations"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

// TestScriptMigration 从带产品与 Topic 类的 P1 库升级，不创建占位草稿或启用脚本。
func TestScriptMigration(t *testing.T) {
	e := newRepoEnv(t)
	d := e.db.Database
	gm, err := migrations.GoMigrations(e.db.Roles)
	require.NoError(t, err)
	m, err := db.OpenMigrator(testutil.Config(d.MigratorDSN, d.Password, nil), migrations.FS,
		db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateDownTo, "20261216182603"}))
	tenant, pid := idgen.New(), idgen.New()
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := insertRow(ctx, e.db, "product", pid, tenant); err != nil {
			return err
		}
		return insertRow(ctx, e.db, "product_topic_class", pid, tenant)
	}))
	for range 2 {
		require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}))
	}
	var version int64
	var enabled bool
	require.NoError(t, e.adminRow(t, `SELECT p.script_version, t.is_script_enabled
FROM product p JOIN product_topic_class t ON t.tenant_id = p.tenant_id AND t.product_id = p.id
WHERE p.tenant_id = $1 AND p.id = $2`, tenant, pid).Scan(&version, &enabled))
	assert.Zero(t, version)
	assert.False(t, enabled)
	assert.Zero(t, e.countRows(t, "product_script_draft"))
	assert.Zero(t, e.countRows(t, "product_script_version"))
	assert.Equal(t, 2, e.countRows(t, "pg_constraint WHERE convalidated AND conname IN "+
		"('ck_product_script_version', 'ck_product_topic_class_script_access')"))
}

func TestScriptConstraints(t *testing.T) {
	e := newRepoEnv(t)
	tenant := idgen.New()
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		for _, table := range []string{"product", "product_topic_class", "product_script_draft", "product_script_version"} {
			if err := insertRow(ctx, e.db, table, idgen.New(), tenant); err != nil {
				return err
			}
		}
		return nil
	}))
	for _, tc := range []struct {
		stmt string
		code errorx.Code
	}{
		{"UPDATE product_script_version SET description = 'x'", errorx.CodePermissionDenied},
		{"DELETE FROM product_script_version", errorx.CodePermissionDenied},
		{"TRUNCATE product_script_version", errorx.CodePermissionDenied},
		{"UPDATE product_script_draft SET source = repeat('x', 131073)", errorx.CodeInvalidArgument},
		{"UPDATE product_script_draft SET source_sha256 = repeat('G', 64)", errorx.CodeInvalidArgument},
		{"UPDATE product SET script_version = -1", errorx.CodeInvalidArgument},
		{"UPDATE product_topic_class SET access = 'sub', is_script_enabled = true", errorx.CodeInvalidArgument},
	} {
		t.Run(tc.stmt, func(t *testing.T) {
			err := e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
				return db.MapError(e.db.App.Conn(ctx).Exec(tc.stmt).Error)
			})
			require.Error(t, err)
			assert.Equal(t, tc.code, errorx.CodeOf(err))
		})
	}
}
