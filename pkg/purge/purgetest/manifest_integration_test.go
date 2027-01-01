//go:build integration

package purgetest

import (
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/purge"
)

func TestManifestGrants(t *testing.T) {
	const raw = `service: fixtures
tables:
  - {name: goose_db_version, tenant: {action: none, reason: 版本}}
  - {name: sample, key: [id, created_at], tenant: delete, device: delete, device_column: device_id}
  - {name: trace, tenant: {action: retained, reason: 审计}}
`
	const ddl = `-- +goose Up
CREATE TABLE sample (
 id uuid, created_at timestamptz, tenant_id uuid NOT NULL, device_id uuid NOT NULL,
 payload bytea NOT NULL CHECK (length(payload)>99), flag boolean NOT NULL, size integer NOT NULL,
 tags text[] NOT NULL, properties jsonb NOT NULL, ip inet NOT NULL, PRIMARY KEY(id,created_at)
) PARTITION BY RANGE(created_at);
ALTER TABLE sample ENABLE ROW LEVEL SECURITY;
ALTER TABLE sample FORCE ROW LEVEL SECURITY;
CREATE POLICY sample_rls ON sample USING (tenant_id=current_setting('app.tenant_id')::uuid);
CREATE TABLE trace(id uuid PRIMARY KEY, tenant_id uuid NOT NULL, who text NOT NULL);
`
	d := New(t)
	d.Role(t, "extra")
	m, err := purge.ParseManifest([]byte(raw))
	require.NoError(t, err)
	d.Migrate(t, fstest.MapFS{"00001_sample.sql": {Data: []byte(ddl)}}, nil, raw)
	ctx := t.Context()
	require.Error(t, purge.SyncGrants(ctx, d.cfg, d.AppRole(), "invalid"))
	require.Error(t, purge.SyncGrants(ctx, d.cfg, "invalid", raw))
	require.ErrorContains(t, purge.SyncGrants(ctx, d.cfg, "absent_app", raw), "不存在")
	role := d.PurgeRole()
	for _, c := range []struct{ change, restore string }{
		{"ALTER ROLE " + role + " CREATEDB", "ALTER ROLE " + role + " NOCREATEDB"},
		{"ALTER ROLE " + role + " REPLICATION", "ALTER ROLE " + role + " NOREPLICATION"},
		{"GRANT extra TO " + role, "REVOKE extra FROM " + role},
		{"GRANT " + role + " TO extra", "REVOKE " + role + " FROM extra"},
	} {
		t.Run(c.change, func(t *testing.T) {
			_, err := d.admin.Exec(ctx, c.change)
			require.NoError(t, err)
			syncErr := purge.SyncGrants(ctx, d.cfg, d.AppRole(), raw)
			_, err = d.admin.Exec(ctx, c.restore)
			require.NoError(t, err)
			require.ErrorContains(t, syncErr, "角色属性不符")
		})
	}
	// 撤权后若重新授权失败，原权限必须完整回滚。
	require.ErrorContains(t, purge.SyncGrants(ctx, d.cfg, d.AppRole(), raw+"  - {name: absent, tenant: delete}\n"), "absent")
	AssertManifest(t, d, m)
}
