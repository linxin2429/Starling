//go:build integration

package pipeline

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// 在独立的 PostgreSQL 容器建立最小登录投影，核对读取管理员时确实应用了平台 RLS。
func iamDatabase(t *testing.T) {
	t.Helper()
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	connect := func(dsn string) *pgx.Conn {
		conn, err := pgx.Connect(t.Context(), dsn)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
		return conn
	}
	password := rand.Text()
	admin := connect(pg.AdminDSN())
	_, err = admin.Exec(t.Context(), "CREATE ROLE iam_app LOGIN PASSWORD '"+password+"'")
	require.NoError(t, err)
	_, err = admin.Exec(t.Context(), "CREATE DATABASE iot_iam")
	require.NoError(t, err)
	db := connect(pg.AdminDSNFor(t, "iot_iam"))
	_, err = db.Exec(t.Context(), `CREATE TABLE iam_user (id uuid, tenant_id uuid, username text);
 ALTER TABLE iam_user ENABLE ROW LEVEL SECURITY;
 CREATE POLICY account ON iam_user USING (tenant_id=current_setting('app.tenant_id',true)::uuid);
 GRANT SELECT ON iam_user TO iam_app`)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), "INSERT INTO iam_user VALUES ($1,$2,'admin')", idgen.NewString(), platformTenant)
	require.NoError(t, err)

	endpoint, err := url.Parse(pg.AdminDSN())
	require.NoError(t, err)
	t.Setenv("IOT_PG_PORT", endpoint.Port())
	t.Setenv("IOT_PG_APP_PASSWORD", password)
}

func localTestKey(t *testing.T, l *layout, kid string) {
	t.Helper()
	dir := filepath.Join(l.root, "deploy", "compose", "data", "secrets", "keys")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := key.MarshalPEM()
	require.NoError(t, err)
	require.NoError(t, privateWrite(filepath.Join(dir, kid+".key"), pem))
}

func deploymentGateway(t *testing.T) {
	t.Helper()
	iam := &fakeIAM{id: idgen.NewString(), token: rand.Text(), key: rand.Text()}
	demoID := idgen.NewString()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
		if !strings.HasPrefix(path, "auth:") {
			auth := r.Header.Get("Authorization")
			assert.True(t, auth == "Bearer "+iam.token || strings.Count(auth, ".") == 2)
		}
		if path == "account" {
			sendJSON(t, w, &iamv1.Account{Tenant: "tenants/" + demoID, TenantCode: "demo"})
			return
		}
		if path == "tenants/"+demoID {
			sendJSON(t, w, &iamv1.Tenant{Name: path, Code: "demo", StorageTier: iamv1.StorageTier_STORAGE_TIER_D30})
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "tenants/") {
			sendJSON(t, w, &iamv1.Tenant{Name: path, Code: "load-shared", StorageTier: iamv1.StorageTier_STORAGE_TIER_D30})
			return
		}
		if strings.HasSuffix(path, ":disable") || strings.HasSuffix(path, ":enable") {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		iam.response(t, w, r, path, body)
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	t.Setenv("IOT_APIGW_HTTP_PORT", endpoint.Port())
}

func provisionFixture(t *testing.T, l *layout) {
	t.Helper()
	bin := filepath.Join(l.root, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(l.root, "deploy", "observability", "prometheus", "file_sd"), 0o700))
	// 测试控制面编排，隔离真实设备流量。CLI 替身只生成各个步骤约定的文件。
	script := `#!/bin/sh
set -eu
test "$1" = --config
test -r "$2"
test -r "$IOT_SIMULATOR_TDENGINE__PASSWORD_FILE"
test -z "${IOT_PG_APP_PASSWORD:-}"
dir=${2%/*}
shift 2
case "$1" in
 provision) echo '{"complete":true,"products":[{"tenant":"demo","product":"json4"}]}' >"$dir/devices.jsonl.meta.json";;
 validate) test -r "$3";;
 run)
  id="$5"
  run="tmp/load/$id"
  mkdir "$run/shard-0"
  echo "{\"run_id\":\"$id\",\"scenario\":\"smoke\",\"phases\":[{\"name\":\"steady\",\"start_ms\":1000,\"end_ms\":61000,\"measure\":true}]}" > "$run/shard-0/run.json"
  echo "{\"run_id\":\"$id\",\"scenario\":\"smoke\",\"devices\":6,\"valid\":true}" > "$run/report.json";;
 report) test -f "$3/report.json";;
 verify) echo '{"connected":6,"online":6}' >"$4/verify-$2.json";;
 *) exit 2;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "simulator"), []byte(script), 0o700))
}

func TestPlatformIdentityAndProvisioning(t *testing.T) {
	ctx := t.Context()
	iamDatabase(t)
	deploymentGateway(t)
	l := testLayout(t, smoke)
	fixtureEnv(t, l)
	localTestKey(t, l, "iamdev1")
	localTestKey(t, l, "productdev1")
	source, err := (&job{l: l, clk: clock.Real()}).scriptTokens()
	require.NoError(t, err)
	token, err := source.Token(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, token)
	provisionFixture(t, l)
	t.Setenv("SCENARIO", smoke)
	t.Setenv("FAULT", "")
	t.Setenv("IOT_LOAD_ACTION", "run")
	t.Setenv("IOT_IAM_SEED_PASSWORD", rand.Text())
	require.NoError(t, run(ctx))
	t.Setenv("IOT_LOAD_ACTION", "revoke")
	require.NoError(t, run(ctx))
	_, err = os.Stat(l.manifest())
	require.ErrorIs(t, err, os.ErrNotExist)
	t.Setenv("IOT_LOAD_ACTION", "down")
	require.Error(t, run(ctx))
	plan := testLayout(t, singleBaseline)
	fixtureEnv(t, plan)
	localTestKey(t, plan, "iamdev1")
	provisionFixture(t, plan)
	fixture, err := Prepare(ctx, plan.Name)
	require.NoError(t, err)
	require.NotEmpty(t, fixture.Tenants["load_a"])
	require.Equal(t, "iot_d90", fixture.Databases["load_a"])
	require.FileExists(t, filepath.Join(filepath.Dir(fixture.ScenarioPath), "provision.json"))
	token, err = AdminToken(ctx, plan.Name, "load_a")
	require.NoError(t, err)
	require.NotEmpty(t, token)
	var entries accounts
	require.NoError(t, readJSON(plan.manifest(), &entries))
	entries["load_a"].Code = "load-shared"
	require.NoError(t, writeJSON(plan.manifest(), entries))
	require.NoError(t, DisableTenant(ctx, plan.Name, "load_a", true))
	require.NoError(t, DisableTenant(ctx, plan.Name, "load_a", false))
}
