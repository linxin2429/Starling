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
	for _, suffix := range []string{"", "app", "migrator", "platform", "ro", "importer"} {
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
