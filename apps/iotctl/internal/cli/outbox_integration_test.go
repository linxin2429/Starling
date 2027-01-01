//go:build integration

package cli_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/linxin2429/Starling/apps/iotctl/internal/cli"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

type requeueTest struct {
	admin         *pgx.Conn
	service       string
	env           []string
	dsn, password string
}

func TestOutboxRequeue(t *testing.T) {
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	e := newRequeueTest(t, pg, "device")
	t.Run("范围、预览与幂等", e.scope)
	t.Run("并发、回滚与数量上限", e.atomic)
	t.Run("账号权限漂移", e.permissions)
	t.Run("服务端异常与输出失败", e.failures)
	t.Run("修复 stream 后原 ID 发布", e.relay)
	for _, service := range []string{"command", "scheduler", "data", "rule", "alarm", "notify", "ota"} {
		t.Run("服务/"+service, func(t *testing.T) {
			newRequeueTest(t, pg, service).scope(t)
		})
	}
}

func newRequeueTest(t *testing.T, pg *testutil.Postgres, service string) *requeueTest {
	t.Helper()
	ctx := t.Context()
	h, secrets := newPGHarness(t, pg)
	// 只在初始化时使用管理连接。待测服务均无 importer 角色。
	if service == "data" {
		h, secrets = additionalPGRole(t, pg, "writer", "")
	} else {
		h.env = h.env[:len(h.env)-1]
	}
	h.mustRun("pg", "init", "--service", service)
	mig := connectPG(ctx, t, pg, "iot_"+service, service+"_migrator", secrets["migrator"])
	_, err := mig.Exec(ctx, outbox.SchemaUp)
	require.NoError(t, err)
	u, err := url.Parse(pg.AdminDSN())
	require.NoError(t, err)
	u.User, u.Path, u.RawQuery = url.User(service+"_app"), "/iot_"+service, "sslmode=disable"
	file := filepath.Join(t.TempDir(), "outbox")
	require.NoError(t, os.WriteFile(file, []byte(secrets["app"]+"\n"), 0o600))
	return &requeueTest{
		service: service,
		admin:   connectPG(ctx, t, pg, "iot_"+service, "", ""), dsn: u.String(), password: secrets["app"],
		env: []string{"IOT_IOTCTL_OUTBOX__DSN=" + u.String(), "IOT_IOTCTL_OUTBOX__PASSWORD_FILE=" + file},
	}
}

func (e *requeueTest) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := e.admin.Exec(t.Context(), sql, args...)
	require.NoError(t, err)
}

func (e *requeueTest) countDead(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(), "SELECT count(*) FROM mq_outbox WHERE dead_at IS NOT NULL").Scan(&n))
	return n
}

func (e *requeueTest) args(execute bool, flags ...string) []string {
	args := append([]string{"outbox", "requeue", "--service", e.service}, flags...)
	if execute {
		args = append(args, "--execute", "--operator", "ops.1")
	}
	return args
}

func (e *requeueTest) scope(t *testing.T) {
	h := newHarness(t, e.env...)
	tenant, other, marker := idgen.NewString(), idgen.NewString(), rand.Text()
	first, second, pending, done := idgen.NewString(), idgen.NewString(), idgen.NewString(), idgen.NewString()
	foreign, platform, operatorAudit := idgen.NewString(), idgen.NewString(), idgen.NewString()
	for _, row := range []struct {
		id              string
		tenant          any
		dead, published bool
	}{
		{first, tenant, true, false},
		{second, tenant, true, false},
		{pending, tenant, false, false},
		{done, tenant, true, true},
		{foreign, other, true, false},
		{platform, nil, true, false},
		{operatorAudit, audit.PlatformTenantID, true, false},
	} {
		e.exec(t, `INSERT INTO mq_outbox(id,tenant_id,subject,ce_type,headers,payload,attempts,last_error,next_attempt_at,dead_at,published_at)
			VALUES ($1, $2, $3, $3, jsonb_build_object('trace', $3::text), $4, 9, $3, now() + interval '1 hour',
				CASE WHEN $5 THEN now() END, CASE WHEN $6 THEN now() END)`, row.id, row.tenant, marker, []byte(marker), row.dead, row.published)
	}
	selection := []string{"--tenant-id", tenant, "--id", first, "--id", pending, "--id", done, "--id", foreign, "--id", platform}
	preview := h.mustRun(e.args(false, selection...)...)
	for _, want := range []string{`"mode": "preview"`, `"time": "2026-11-08T00:00:00Z"`, `"matched": 1`, `"requeued": 0`, `"attempts": 9`, `"deadAt"`, first, tenant} {
		assert.Contains(t, preview, want)
	}
	for _, hide := range []string{marker, second, pending, done, foreign, platform, operatorAudit, other, e.dsn, e.password} {
		assert.NotContains(t, preview, hide)
	}
	assert.Equal(t, 6, e.countDead(t))
	result := h.mustRun(e.args(true, selection...)...)
	assert.Contains(t, result, `"mode": "execute"`)
	assert.Contains(t, result, `"operator": "ops.1"`)
	assert.Contains(t, result, `"requeued": 1`)
	assert.NotContains(t, result, marker)
	var intact bool
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT attempts=0 AND dead_at IS NULL AND next_attempt_at IS NULL AND published_at IS NULL
		AND headers->>'trace'=$2 AND payload=$3 AND last_error=$2 AND subject=$2 AND ce_type=$2 AND tenant_id=$4
		FROM mq_outbox WHERE id=$1`, first, marker, []byte(marker), tenant).Scan(&intact))
	assert.True(t, intact)
	retry := h.mustRun(e.args(true, selection...)...)
	assert.Contains(t, retry, `"records": []`)
	assert.Contains(t, retry, `"requeued": 0`)
	assert.Equal(t, 5, e.countDead(t))
	assert.Contains(t, h.mustRun(e.args(true, "--tenant-id", tenant, "--all")...), second)
	// 固定平台租户的审计事件有 tenant_id，不能被 --platform 选中。
	anonymous := h.mustRun(e.args(true, "--platform", "--all")...)
	assert.Contains(t, anonymous, platform)
	assert.NotContains(t, anonymous, operatorAudit)
	assert.Contains(t, h.mustRun(e.args(true, "--tenant-id", audit.PlatformTenantID, "--id", operatorAudit)...), operatorAudit)
	assert.Equal(t, 2, e.countDead(t))
	var unchanged int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM mq_outbox WHERE id IN ($1,$2,$3)
		AND attempts=9 AND next_attempt_at IS NOT NULL`, foreign, done, pending).Scan(&unchanged))
	assert.Equal(t, 3, unchanged)
}

func (e *requeueTest) atomic(t *testing.T) {
	ctx := t.Context()
	h := newHarness(t, e.env...)
	e.exec(t, "TRUNCATE mq_outbox")
	first, second := idgen.NewString(), idgen.NewString()
	e.exec(t, `INSERT INTO mq_outbox (id,subject,ce_type,payload,dead_at) VALUES ($1,'a','a','',now()),($2,'b','b','',now())`, first, second)
	// 模拟 UPDATE 只改到一行，另一行被触发器跳过。要求整个事务回滚。
	e.exec(t, `CREATE FUNCTION skip_row() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.subject='b' THEN RETURN NULL; END IF; RETURN NEW; END $$;
		CREATE TRIGGER skip_row BEFORE UPDATE ON mq_outbox FOR EACH ROW EXECUTE FUNCTION skip_row()`)
	assert.Contains(t, h.mustFail(e.args(true, "--platform", "--all")...), "拒绝提交")
	assert.Equal(t, 2, e.countDead(t))
	e.exec(t, "DROP TRIGGER skip_row ON mq_outbox")
	var g errgroup.Group
	var reports [2]struct {
		Requeued int `json:"requeued"`
	}
	for i := range reports {
		g.Go(func() error {
			var out, errOut strings.Builder
			deps := cli.Deps{Environ: func() []string { return e.env }, Out: &out, Err: &errOut}
			if cli.Execute(ctx, e.args(true, "--platform", "--id", first, "--id", second), deps) != 0 {
				return errors.New(errOut.String())
			}
			return json.Unmarshal([]byte(out.String()), &reports[i])
		})
	}
	require.NoError(t, g.Wait())
	assert.Equal(t, 2, reports[0].Requeued+reports[1].Requeued)
	assert.Zero(t, e.countDead(t))
	e.exec(t, `INSERT INTO mq_outbox (id,subject,ce_type,payload,dead_at)
		SELECT gen_random_uuid(),'a','a','',now() FROM generate_series(1,1001)`)
	for _, execute := range []bool{false, true} {
		assert.Contains(t, h.mustFail(e.args(execute, "--platform", "--all")...), "1000")
	}
	assert.Equal(t, 1001, e.countDead(t))
}

func (e *requeueTest) permissions(t *testing.T) {
	h := newHarness(t, e.env...)
	args := e.args(true, "--platform", "--all")
	for _, change := range [][2]string{
		{"ALTER ROLE device_app BYPASSRLS", "ALTER ROLE device_app NOBYPASSRLS"},
		{"GRANT device_ro TO device_app", "REVOKE device_ro FROM device_app"},
		{"GRANT CREATE ON SCHEMA public TO device_app", "REVOKE CREATE ON SCHEMA public FROM device_app"},
	} {
		e.exec(t, change[0])
		assert.Contains(t, h.mustFail(args...), "PG-03")
		e.exec(t, change[1])
	}
	e.exec(t, "REVOKE UPDATE ON mq_outbox FROM device_app")
	assert.Contains(t, h.mustFail(args...), "SQLSTATE 42501")
	e.exec(t, "GRANT UPDATE ON mq_outbox TO device_app")
	e.exec(t, "ALTER TABLE mq_outbox OWNER TO device_app")
	assert.Contains(t, h.mustFail(args...), "PG-03")
	e.exec(t, "ALTER TABLE mq_outbox OWNER TO device_migrator")
	e.exec(t, "GRANT SELECT, INSERT, UPDATE, DELETE ON mq_outbox TO device_app")
}

type brokenOutput struct{}

func (brokenOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func (e *requeueTest) failures(t *testing.T) {
	h := newHarness(t, e.env...)
	mid, marker := idgen.NewString(), rand.Text()
	e.exec(t, "TRUNCATE mq_outbox")
	e.exec(t, `INSERT INTO mq_outbox(id,subject,ce_type,payload,last_error,dead_at) VALUES($1,'a','a','',$2,now())`, mid, marker)
	args := e.args(true, "--platform", "--id", mid)
	e.exec(t, `CREATE FUNCTION reject_event() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION '%', OLD.last_error; END $$;
		CREATE TRIGGER reject_event BEFORE UPDATE ON mq_outbox FOR EACH ROW EXECUTE FUNCTION reject_event()`)
	failure := h.mustFail(args...)
	assert.Contains(t, failure, "SQLSTATE P0001")
	assert.NotContains(t, failure, marker)
	assert.Equal(t, 1, e.countDead(t))
	e.exec(t, "DROP TRIGGER reject_event ON mq_outbox")
	var errOut strings.Builder
	deps := cli.Deps{Environ: func() []string { return e.env }, Out: brokenOutput{}, Err: &errOut}
	require.Equal(t, 1, cli.Execute(t.Context(), args, deps))
	assert.Contains(t, errOut.String(), "事务已完成")
	assert.NotContains(t, errOut.String(), marker)
	assert.Zero(t, e.countDead(t))
	assert.Contains(t, h.mustRun(args...), `"requeued": 0`)
}

func (e *requeueTest) relay(t *testing.T) {
	ctx := t.Context()
	e.exec(t, "TRUNCATE mq_outbox")
	dcfg := db.DefaultConfig("outbox-requeue-it")
	dcfg.DSN, dcfg.Password = e.dsn, e.password
	d, err := db.Open(ctx, dcfg)
	require.NoError(t, err)
	t.Cleanup(d.Close)
	ev := mq.Event{
		ID: idgen.New(), Tenant: idgen.New(), Subject: mq.DomainSubject("device", "device", "deleted"),
		Type: "iot.device.device.deleted.v1", Payload: wrapperspb.String(rand.Text()),
	}
	w := outbox.NewWriter(outbox.WriterOptions{Service: "device"})
	require.NoError(t, d.InTx(db.WithTenant(ctx, ev.Tenant.String()), func(ctx context.Context) error {
		return w.Add(ctx, d.Conn(ctx), ev)
	}))
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(ctx))) })
	js := conn.JetStream()
	el, err := leader.New(ctx, js, leader.Config{Bucket: "outbox_cli", TTL: time.Second}, "outbox.device", "test")
	require.NoError(t, err)
	// 初始缺少目标 stream，使真实 relay 达到重试上限进入隔离。
	r, err := outbox.NewRelay(d.Gorm(), mq.NewPublisher(conn, mq.PublisherOptions{Service: "device"}), el, "device",
		outbox.RelayConfig{MaxAttempts: 1, PublishTimeout: time.Second, PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond})
	require.NoError(t, err)
	rctx, cancel := context.WithCancel(ctx)
	var g errgroup.Group
	g.Go(func() error { return r.Run(rctx) })
	t.Cleanup(func() { cancel(); require.NoError(t, g.Wait()) })
	var payload []byte
	require.Eventually(t, func() bool {
		return e.admin.QueryRow(ctx, `SELECT payload FROM mq_outbox WHERE id=$1 AND dead_at IS NOT NULL AND attempts=1`, ev.ID).Scan(&payload) == nil
	}, 10*time.Second, 20*time.Millisecond)
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{})))
	h := newHarness(t, e.env...)
	args := e.args(true, "--tenant-id", ev.Tenant.String(), "--id", ev.ID.String())
	assert.Contains(t, h.mustRun(args...), `"requeued": 1`)
	require.Eventually(t, func() bool {
		var published bool
		err := e.admin.QueryRow(ctx, `SELECT published_at IS NOT NULL AND dead_at IS NULL FROM mq_outbox WHERE id=$1`, ev.ID).Scan(&published)
		return err == nil && published
	}, 10*time.Second, 20*time.Millisecond)
	stream, err := js.Stream(ctx, mq.StreamDomain)
	require.NoError(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, ev.Subject)
	require.NoError(t, err)
	assert.Equal(t, ev.ID.String(), msg.Header.Get(mq.HeaderMsgID))
	assert.Equal(t, ev.ID.String(), msg.Header.Get(mq.HeaderID))
	assert.Equal(t, ev.Tenant.String(), msg.Header.Get(mq.HeaderTenant))
	assert.Equal(t, payload, msg.Data)
	assert.Contains(t, h.mustRun(args...), `"requeued": 0`)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, info.State.Msgs)
}
