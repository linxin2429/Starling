//go:build integration

package server

import (
	"encoding/json/v2"
	"io"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// 为两个临时实例分别映射端口。副本仅通过容器内 Unix 套接字从原实例获取真实基础备份及 WAL。
// 不使用项目或宿主的 PostgreSQL，不改原主库时间线，也不在表内伪造 WAL 信息。
type recoveryPair struct {
	server           *testcontainers.DockerContainer
	primary, replica string
	password         string
}

func newRecoveryPair(t *testing.T) *recoveryPair {
	pass := idgen.New().String()
	ctx := t.Context()
	s, err := testcontainers.Run(ctx, pkgtest.PostgresImage,
		testcontainers.WithEnv(map[string]string{"POSTGRES_PASSWORD": pass}),
		testcontainers.WithExposedPorts("5432/tcp", "5433/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
			wait.ForListeningPort("5432/tcp")))
	testcontainers.CleanupContainer(t, s)
	require.NoError(t, err)
	a, err := s.PortEndpoint(ctx, "5432/tcp", "")
	require.NoError(t, err)
	b, err := s.PortEndpoint(ctx, "5433/tcp", "")
	require.NoError(t, err)
	return &recoveryPair{server: s, primary: a, replica: b, password: pass}
}

func (p *recoveryPair) admin(t *testing.T, host string) *pgx.Conn {
	u := url.URL{
		Scheme: "postgres", Host: host, Path: "/postgres", User: url.UserPassword("postgres", p.password),
		RawQuery: "sslmode=disable",
	}
	conn, err := pgx.Connect(t.Context(), u.String())
	require.NoError(t, err)
	return conn
}

func recoveryDSN(host, role string) string {
	u := url.URL{Scheme: "postgres", Host: host, Path: "/postgres", User: url.User(role), RawQuery: "sslmode=disable"}
	return u.String()
}

func (p *recoveryPair) pool(t *testing.T, host, role string) *db.DB {
	pool, err := db.Open(t.Context(), testutil.Config(recoveryDSN(host, role), p.password, nil),
		db.WithName("recovery-timeline"), db.WithClock(clock.Real()))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func (p *recoveryPair) primaryDB(t *testing.T) *testutil.DB {
	ctx := t.Context()
	admin := p.admin(t, p.primary)
	defer func() { require.NoError(t, admin.Close(ctx)) }()
	d := &pkgtest.Database{Name: "recovery", Password: p.password}
	d.MigratorDSN = recoveryDSN(p.primary, d.MigratorRole())
	writer := d.Name + "_writer"
	for _, role := range []string{d.MigratorRole(), d.AppRole(), d.PlatformRole(), d.PurgeRole(), writer} {
		_, err := admin.Exec(ctx, "CREATE ROLE "+pgx.Identifier{role}.Sanitize()+
			" LOGIN NOBYPASSRLS PASSWORD '"+p.password+"'")
		require.NoError(t, err)
	}
	_, err := admin.Exec(ctx, "GRANT CREATE ON SCHEMA public TO recovery_migrator")
	require.NoError(t, err)
	roles := testutil.Migrate(t, d)
	return &testutil.DB{
		Database: d, Roles: roles, Writer: p.pool(t, p.primary, writer),
		Migrator: p.pool(t, p.primary, d.MigratorRole()),
	}
}

func (p *recoveryPair) standby(t *testing.T) {
	ctx := t.Context()
	run := func(cmd ...string) {
		t.Helper()
		code, out, err := p.server.Exec(ctx, cmd, exec.WithUser("postgres"))
		require.NoError(t, err)
		log, err := io.ReadAll(out)
		require.NoError(t, err)
		require.Zero(t, code, string(log))
	}
	const dir = "/var/lib/postgresql/recovery-copy"
	run("pg_basebackup", "-h", "/var/run/postgresql", "-p", "5432", "-D", dir, "-R", "-X", "stream", "--checkpoint=fast")
	run("pg_ctl", "-D", dir, "-l", "/var/lib/postgresql/recovery-copy.log", "-o", "-p 5433 -c listen_addresses=*", "-w", "start")
}

func (p *recoveryPair) promote(t *testing.T, wal string) {
	ctx := t.Context()
	admin := p.admin(t, p.replica)
	defer func() { require.NoError(t, admin.Close(ctx)) }()
	var ok bool
	require.Eventually(t, func() bool {
		q := "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn()>=$1::pg_lsn"
		err := admin.QueryRow(ctx, q, wal).Scan(&ok)
		return err == nil && ok
	}, 15*time.Second, 100*time.Millisecond)
	require.NoError(t, admin.QueryRow(ctx, "SELECT pg_promote(true,15)").Scan(&ok))
	require.True(t, ok)
}

func TestIngestRecoveryPromotion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p := newRecoveryPair(t)
	d := p.primaryDB(t)
	i := recoveryInspector(t, clock.Real().Now().Add(-time.Hour))
	r := newRecoveryRig(t, d, i)
	r.round(t)
	p.standby(t)
	raw, err := r.job.Inspect(ctx, coverage.Timeline, r.j.Epoch, nil)
	require.NoError(t, err)
	votes := r.approve(t, raw)
	var req coverage.RecoveryRequest
	require.NoError(t, json.Unmarshal(raw, &req))
	p.promote(t, req.WAL)
	r.job.DB = p.pool(t, p.replica, d.Database.MigratorRole())
	r.j.DB = p.pool(t, p.replica, d.Roles.Writer)
	require.ErrorIs(t, r.j.Activate(ctx, i.Baseline, i.Pools), coverage.ErrIdentity)
	require.NoError(t, r.job.Apply(ctx, raw, votes))
	require.NoError(t, r.job.Apply(ctx, raw, votes))
	require.NoError(t, r.j.Activate(ctx, i.Baseline, i.Pools))
	r.round(t)
}
