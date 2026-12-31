//go:build integration

package cli_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/apps/iotctl/internal/cli"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func newPGHarness(t *testing.T, pg *testutil.Postgres) (*harness, map[string]string) {
	t.Helper()
	u, err := url.Parse(pg.AdminDSN())
	require.NoError(t, err)
	password, ok := u.User.Password()
	require.True(t, ok)
	u.User = url.User(u.User.Username())
	u.Path = "/postgres"
	u.RawQuery = "sslmode=disable"
	h := newHarness(t, "IOT_IOTCTL_PG__DSN="+u.String())
	secrets := map[string]string{"": password}
	dir := t.TempDir()
	for _, suffix := range []string{"", "app", "migrator", "platform", "ro", "purge", "importer"} {
		key := "PASSWORD"
		if suffix != "" {
			key = strings.ToUpper(suffix) + "_" + key
			secrets[suffix] = rand.Text() + "'\\demo-ü"
		}
		path := filepath.Join(dir, key)
		require.NoError(t, os.WriteFile(path, []byte(secrets[suffix]+"\n"), 0o600))
		h.env = append(h.env, "IOT_IOTCTL_PG__"+key+"_FILE="+path)
	}
	return h, secrets
}

func connectPG(ctx context.Context, t *testing.T, pg *testutil.Postgres, db, user, password string) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig(pg.AdminDSN())
	require.NoError(t, err)
	cfg.Database = db
	if user != "" {
		cfg.User, cfg.Password = user, password
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(ctx))) })
	return conn
}

func TestPGInit(t *testing.T) {
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	h, secret := newPGHarness(t, pg)
	admin := connectPG(ctx, t, pg, "postgres", "", "")
	_, err = admin.Exec(ctx, "CREATE ROLE iot_monitor LOGIN")
	require.NoError(t, err)
	args := []string{"pg", "init", "--service", "pki"}
	// 只缺最后一个导入角色的口令，前面的角色必须一起回滚。
	missing := newHarness(t, h.env[:len(h.env)-1]...)
	failure := missing.mustFail(args...)
	assert.Contains(t, failure, "pki_importer")
	for _, pw := range secret {
		assert.NotContains(t, failure, pw)
	}
	var count int
	require.NoError(t, admin.QueryRow(ctx, "SELECT count(*) FROM pg_roles WHERE rolname LIKE 'pki_%'").Scan(&count))
	assert.Zero(t, count)
	out := h.mustRun(args...)
	assert.Contains(t, out, "iot_pki")
	for _, pw := range secret {
		assert.NotContains(t, out, pw)
	}
	mig := connectPG(ctx, t, pg, "iot_pki", "pki_migrator", secret["migrator"])
	_, err = mig.Exec(ctx, `CREATE TABLE acl_test (id bigserial PRIMARY KEY);
		CREATE FUNCTION acl_probe() RETURNS int LANGUAGE SQL AS 'SELECT 1';
		INSERT INTO acl_test DEFAULT VALUES`)
	require.NoError(t, err)
	for _, tc := range []struct {
		suffix, timeout                      string
		read, write, execute, create, bypass bool
	}{
		{"migrator", "15min", true, true, true, true, false},
		{"app", "5s", true, true, true, false, false},
		{"platform", "1min", false, false, true, false, true},
		{"ro", "30s", true, false, false, false, false},
		{"purge", "10min", false, false, false, false, false},
		{"importer", "1min", false, false, false, false, false},
	} {
		t.Run(tc.suffix, func(t *testing.T) {
			conn := connectPG(ctx, t, pg, "iot_pki", "pki_"+tc.suffix, secret[tc.suffix])
			var timeout string
			var read, write, execute, create, bypass bool
			require.NoError(t, conn.QueryRow(ctx, `SELECT current_setting('statement_timeout'),
				has_table_privilege('acl_test','SELECT'),has_table_privilege('acl_test','INSERT'),
				has_function_privilege('acl_probe()','EXECUTE'),has_schema_privilege('public','CREATE'),
				rolbypassrls FROM pg_roles WHERE rolname = current_user`).Scan(&timeout, &read, &write, &execute, &create, &bypass))
			assert.Equal(t, tc.timeout, timeout)
			assert.Equal(t, tc.read, read)
			assert.Equal(t, tc.write, write)
			assert.Equal(t, tc.execute, execute)
			assert.Equal(t, tc.create, create)
			assert.Equal(t, tc.bypass, bypass)
			_, err := conn.Exec(ctx, "SELECT acl_probe()")
			if tc.execute {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
	// 重跑只需管理员凭据，旧口令仍可连接，现有数据不受影响。
	existing := newHarness(t, h.env[:2]...)
	existing.mustRun(args...)
	checkPurgeUpgrade(t, pg, h, existing, secret["purge"])
	app := connectPG(ctx, t, pg, "iot_pki", "pki_app", secret["app"])
	require.NoError(t, app.QueryRow(ctx, "SELECT count(*) FROM acl_test").Scan(&count))
	assert.Equal(t, 1, count)
	_, err = app.Exec(ctx, "INSERT INTO acl_test DEFAULT VALUES")
	require.NoError(t, err)
	// 模拟旧环境，导入账号尚未创建。只允许补建该角色。
	_, err = admin.Exec(ctx, "ALTER ROLE pki_importer RENAME TO pki_previous")
	require.NoError(t, err)
	missing.mustFail(args...)
	h.mustRun(args...)
	connectPG(ctx, t, pg, "iot_pki", "pki_importer", secret["importer"])

	// 并发引导同一服务的两次调用在管理员库中串行，不会互相覆盖。
	var g errgroup.Group
	for range 2 {
		g.Go(func() error {
			d := cli.Deps{Environ: func() []string { return missing.env }, Out: &strings.Builder{}, Err: &strings.Builder{}}
			if cli.Execute(ctx, []string{"pg", "init", "--service", "device"}, d) != 0 {
				return errors.New("并发初始化失败")
			}
			return nil
		})
	}
	require.NoError(t, g.Wait())
	checkPGAccess(t, admin)
	_, err = admin.Exec(ctx, "ALTER DATABASE iot_device CONNECTION LIMIT 0")
	require.NoError(t, err)
	assert.Contains(t, missing.mustFail("pg", "init", "--service", "device"), "暂停连接")
	require.NoError(t, admin.QueryRow(ctx, "SELECT datconnlimit FROM pg_database WHERE datname='iot_device'").Scan(&count))
	assert.Zero(t, count)
	_, err = admin.Exec(ctx, "ALTER DATABASE iot_device CONNECTION LIMIT -1")
	require.NoError(t, err)
	device := connectPG(ctx, t, pg, "iot_device", "", "")
	_, err = device.Exec(ctx, "ALTER SCHEMA public OWNER TO device_ro")
	require.NoError(t, err)
	assert.Contains(t, missing.mustFail("pg", "init", "--service", "device"), "拒绝接管")
	_, err = device.Exec(ctx, "ALTER SCHEMA public OWNER TO device_migrator")
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "ALTER ROLE device_app BYPASSRLS")
	require.NoError(t, err)
	assert.Contains(t, missing.mustFail("pg", "init", "--service", "device"), "属性")
	_, err = admin.Exec(ctx, "CREATE DATABASE iot_iam")
	require.NoError(t, err)
	assert.Contains(t, missing.mustFail("pg", "init", "--service", "iam"), "拒绝接管")
}

func checkPGAccess(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	var cross, monitor, temporary bool
	require.NoError(t, admin.QueryRow(t.Context(), `SELECT
		has_database_privilege('pki_app','iot_device','CONNECT'),
		has_database_privilege('iot_monitor','iot_device','CONNECT'),
		has_database_privilege('pki_importer','iot_pki','TEMP')`).Scan(&cross, &monitor, &temporary))
	assert.False(t, cross)
	assert.True(t, monitor)
	assert.False(t, temporary)
}

func checkPurgeUpgrade(t *testing.T, pg *testutil.Postgres, h, existing *harness, password string) {
	t.Helper()
	ctx := t.Context()
	admin := connectPG(ctx, t, pg, "postgres", "", "")
	args := []string{"pg", "init", "--service", "pki"}
	// 旧库只有通用账号和导入账号，升级时只给管理员和新增角色的口令。
	_, err := admin.Exec(ctx, "ALTER ROLE pki_purge RENAME TO previous_purge")
	require.NoError(t, err)
	require.Contains(t, existing.mustFail(args...), "pki_purge")
	upgrade := newHarness(t, h.env[0], h.env[1], h.env[len(h.env)-2])
	upgrade.mustRun(args...)
	existing.mustRun(args...)
	other, _ := newPGHarness(t, pg)
	other.mustRun(args...)
	login := connectPG(ctx, t, pg, "iot_pki", "pki_purge", password)
	var safe bool
	require.NoError(t, login.QueryRow(ctx, `SELECT
		current_setting('statement_timeout') = '10min' AND current_setting('lock_timeout') = '5s'
		AND current_setting('idle_in_transaction_session_timeout') = '1min'
		AND has_schema_privilege('public', 'USAGE') AND NOT has_database_privilege('iot_pki','TEMP')
		AND NOT rolinherit AND NOT rolbypassrls FROM pg_roles WHERE rolname=current_user`).Scan(&safe))
	require.True(t, safe)
	for _, stmt := range []string{
		"SET ROLE pki_platform", "DELETE FROM acl_test", "TRUNCATE acl_test", "SELECT id FROM acl_test",
	} {
		_, err = login.Exec(ctx, stmt)
		require.Error(t, err, stmt)
	}
	for _, tc := range []struct{ change, repair string }{
		{"ALTER ROLE pki_purge BYPASSRLS", "ALTER ROLE pki_purge NOBYPASSRLS"},
		{"ALTER ROLE pki_purge INHERIT", "ALTER ROLE pki_purge NOINHERIT"},
		{"GRANT previous_purge TO pki_purge", "REVOKE previous_purge FROM pki_purge"},
		{"GRANT pki_purge TO previous_purge", "REVOKE pki_purge FROM previous_purge"},
	} {
		_, err = admin.Exec(ctx, tc.change)
		require.NoError(t, err)
		require.Contains(t, existing.mustFail(args...), "pki_purge")
		_, err = admin.Exec(ctx, tc.repair)
		require.NoError(t, err)
		existing.mustRun(args...)
	}
}

func additionalPGRole(t *testing.T, pg *testutil.Postgres, kind, group string) (*harness, map[string]string) {
	t.Helper()
	h, secret := newPGHarness(t, pg)
	h.env = h.env[:len(h.env)-1] // importer 仅 pki 使用。
	pw := rand.Text()
	path := filepath.Join(t.TempDir(), "role")
	require.NoError(t, os.WriteFile(path, []byte(pw+"\n"), 0o600))
	secret[kind] = pw
	h.env = append(h.env, "IOT_IOTCTL_PG__"+strings.ToUpper(kind)+"_PASSWORD_FILE="+path)
	if group != "" {
		h.env = append(h.env, "IOT_IOTCTL_PG__SINK_GROUP="+group)
	}
	return h, secret
}

func TestPGP3Roles(t *testing.T) {
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	t.Run("独立写入身份", func(t *testing.T) {
		ctx := t.Context()
		h, secret := additionalPGRole(t, pg, "writer", "")
		args := []string{"pg", "init", "--service", "data"}
		h.mustFail("pg", "init", "--service", "rule")
		h.mustRun(args...)
		h.mustRun(args...)
		mig := connectPG(ctx, t, pg, "iot_data", "data_migrator", secret["migrator"])
		_, err := mig.Exec(ctx, `CREATE TABLE source_proof (id bigint PRIMARY KEY, hidden text);
			GRANT INSERT(id) ON source_proof TO data_writer_app`)
		require.NoError(t, err)
		w := connectPG(ctx, t, pg, "iot_data", "data_writer_app", secret["writer"])
		_, err = w.Exec(ctx, "INSERT INTO source_proof(id) VALUES (1)")
		require.NoError(t, err)
		for _, stmt := range []string{
			"SELECT hidden FROM source_proof", "SET ROLE data_app", "SET ROLE data_platform",
			"INSERT INTO source_proof VALUES (2,'secret')", "CREATE TABLE unexpected(id bigint)",
		} {
			_, err := w.Exec(ctx, stmt)
			require.Error(t, err, stmt)
		}
		admin := connectPG(ctx, t, pg, "postgres", "", "")
		_, err = admin.Exec(ctx, "GRANT data_app TO data_writer_app")
		require.NoError(t, err)
		require.Contains(t, h.mustFail(args...), "data_writer_app")
	})
	t.Run("转发组隔离", func(t *testing.T) {
		checkSinkRoles(t, pg)
	})
}

func checkSinkRoles(t *testing.T, pg *testutil.Postgres) {
	t.Helper()
	ctx := t.Context()
	args := []string{"pg", "init", "--service", "rule"}
	for _, name := range []string{"app", "confirmed", "bad_name"} {
		bad, _ := additionalPGRole(t, pg, "sink", name)
		require.Contains(t, bad.mustFail(args...), "sink_group")
	}
	h, secret := additionalPGRole(t, pg, "sink", "a-1")
	h.mustRun(args...)
	h.mustRun(args...)
	h2, other := additionalPGRole(t, pg, "sink", "b")
	h2.mustRun(args...)
	mig := connectPG(ctx, t, pg, "iot_rule", "rule_migrator", secret["migrator"])
	_, err := mig.Exec(ctx, `CREATE TABLE handoff (group_name text, secret text);
		INSERT INTO handoff VALUES('a-1','x'), ('b','y');
		ALTER TABLE handoff ENABLE ROW LEVEL SECURITY;
		ALTER TABLE handoff FORCE ROW LEVEL SECURITY;
		CREATE POLICY per_group ON handoff TO rule_sink_app
			USING (session_user='rule_sink_'||replace(group_name,'-','_'));
		GRANT SELECT(group_name) ON handoff TO rule_sink_app`)
	require.NoError(t, err)
	for group, pw := range map[string]string{"a-1": secret["sink"], "b": other["sink"]} {
		name := "rule_sink_" + strings.ReplaceAll(group, "-", "_")
		c := connectPG(ctx, t, pg, "iot_rule", name, pw)
		var groups []string
		require.NoError(t, c.QueryRow(ctx, "SELECT array_agg(group_name) FROM handoff").Scan(&groups))
		require.Equal(t, []string{group}, groups)
		statements := []string{
			"SET ROLE rule_sink_app", "SET ROLE rule_app", "SET ROLE rule_platform",
			"SELECT secret FROM handoff", "UPDATE handoff SET group_name = 'b'",
		}
		if group == "a-1" {
			statements = append(statements, "SET ROLE rule_sink_b")
		}
		for _, stmt := range statements {
			_, err := c.Exec(ctx, stmt)
			require.Error(t, err, stmt)
		}
	}
	admin := connectPG(ctx, t, pg, "postgres", "", "")
	// 以 a-1 重新初始化时也要核查 b。授权给独立角色，避免其他服务账号的
	// 自身检查掩盖转发组校验遗漏。修复后仍应能复用原有登录及授权。
	_, err = admin.Exec(ctx, "CREATE ROLE unrelated_reader NOLOGIN")
	require.NoError(t, err)
	for _, tc := range []struct{ name, change, repair string }{
		{"其他登录不继承", "ALTER ROLE rule_sink_b NOINHERIT", "ALTER ROLE rule_sink_b INHERIT"},
		{"转授登录", "GRANT rule_sink_b TO unrelated_reader", "REVOKE rule_sink_b FROM unrelated_reader"},
		{"允许切换组角色", "GRANT rule_sink_app TO rule_sink_b WITH SET TRUE", "GRANT rule_sink_app TO rule_sink_b WITH SET FALSE"},
	} {
		_, err := admin.Exec(ctx, tc.change)
		require.NoError(t, err)
		code, _, stderr := h.run(args...)
		assert.Equal(t, 1, code, tc.name)
		assert.Contains(t, stderr, "rule_sink_app", tc.name)
		_, err = admin.Exec(ctx, tc.repair)
		require.NoError(t, err)
		h.mustRun(args...)
	}
	_, err = admin.Exec(ctx, "ALTER ROLE rule_sink_app LOGIN")
	require.NoError(t, err)
	require.Contains(t, h.mustFail(args...), "NOLOGIN")
	_, err = admin.Exec(ctx, "ALTER ROLE rule_sink_app NOLOGIN; GRANT rule_app TO rule_sink_b")
	require.NoError(t, err)
	require.Contains(t, h.mustFail(args...), "rule_sink_app")
}
