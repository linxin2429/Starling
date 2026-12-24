//go:build integration

// Package testutil 为 scheduler 的进程级测试和容量测量建立隔离的数据库、消息流与副本。
package testutil

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	fixtures "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/server"
	containers "github.com/linxin2429/Starling/services/scheduler/testutil"
)

// PrometheusImage 与部署配置使用同一版本。
const PrometheusImage = fixtures.PrometheusImage

// Suite 在包级 TestMain 中复用依赖，每个用例创建独立数据库并在退出时删除自己的所有流和缓存。
type Suite struct{ containers.Environment }

// Run 在测试主进程中启动依赖，在子进程中只运行正式服务。凭据经标准输入传入，不落盘。
func (s *Suite) Run(m *testing.M) int {
	if os.Getenv(processFlag) == "1" {
		if err := serve(); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			return 1
		}
		return 0
	}
	s.Durable = true
	return s.Environment.Run(m)
}

// Cluster 只暴露用例自己建立的容器和管理连接。故障注入不会接触开发环境。
type Cluster struct {
	Config     conf.Config
	Admin      *pgx.Conn
	Valkey     *redis.Client
	NATS       *nats.Conn
	JS         jetstream.JetStream
	Bucket     jetstream.KeyValue
	Tokens     *authn.ServiceTokenSource
	CacheProxy *mqtest.Proxy
	PGProxy    *mqtest.Proxy
	broker     *tcnats.NATSContainer
	gateway    *endpoint
}

// NewCluster 运行正式迁移和流定义，生成只在本用例中有效的 processor 签名密钥。
func (s *Suite) NewCluster(t *testing.T, latency time.Duration) *Cluster {
	t.Helper()
	return s.newCluster(t, latency, false)
}

// NewLoadCluster 让调度服务直连数据库与 NATS，保留 Valkey 故障开关。
func (s *Suite) NewLoadCluster(t *testing.T) *Cluster {
	t.Helper()
	return s.newCluster(t, 0, true)
}

func (s *Suite) newCluster(t *testing.T, latency time.Duration, direct bool) *Cluster {
	t.Helper()
	ctx := t.Context()
	f := &Cluster{Config: conf.DefaultConfig()}
	cfg := &f.Config
	cfg.App.Env, cfg.App.Log.Level = app.EnvTest, "error"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Admin.Addr, cfg.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	pg := s.Postgres
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	_, err = admin.Exec(ctx, "ALTER ROLE "+d.PlatformRole()+" BYPASSRLS")
	require.NoError(t, err)
	f.Admin = admin
	var fsync, commit, buffers string
	require.NoError(t, admin.QueryRow(ctx, `
 SELECT current_setting('fsync'), current_setting('synchronous_commit'), current_setting('shared_buffers')
 `).Scan(&fsync, &commit, &buffers))
	require.Equal(t, "on", fsync)
	require.Equal(t, "on", commit)
	t.Logf("PostgreSQL fsync=%s，synchronous_commit=%s，shared_buffers=%s", fsync, commit, buffers)
	m := conf.Migration{App: app.DefaultConfig("scheduler")}
	m.Migrate.Config = db.DefaultMigrateConfig("scheduler")
	m.Migrate.AppRole, m.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	m.Migrate.DSN, m.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, server.RunMigrate(ctx, &m, []string{db.MigrateUp}, io.Discard))
	cfg.DB.DSN, cfg.DB.Password = d.AppDSN, d.Password
	cfg.DBPlatform.DSN, cfg.DBPlatform.Password = d.PlatformDSN, d.Password
	if !direct {
		f.PGProxy = mqtest.NewProxy(t, host(t, d.AppDSN))
		cfg.DB.DSN = redirect(t, d.AppDSN, f.PGProxy.Addr())
		cfg.DBPlatform.DSN = redirect(t, d.PlatformDSN, f.PGProxy.Addr())
	}
	v := s.Valkey
	f.CacheProxy = mqtest.NewProxy(t, v.Addr)
	cfg.Cache.Addrs, cfg.Cache.Username, cfg.Cache.Password = []string{f.CacheProxy.Addr()}, "default", v.Password
	f.Valkey = v.NewClient(t)
	f.broker = s.NATS
	f.startNATS(t, latency, direct)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		require.NoError(t, errors.Join(
			f.Valkey.FlushDB(ctx).Err(),
			f.JS.DeleteKeyValue(ctx, f.Config.Leader.Bucket),
			f.JS.DeleteStream(ctx, mq.StreamTimers),
			f.JS.DeleteStream(ctx, mq.StreamAudit),
		))
	})
	f.signer(t)
	return f
}

func (f *Cluster) signer(t *testing.T) {
	t.Helper()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
	require.NoError(t, err)
	cfg := &f.Config
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		key.ID: {Service: "processor", PrincipalTypes: []string{"service"}, PublicKey: string(pub)},
	}
	delete(cfg.Internal.Callers, "command")
	ks, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	f.Tokens, err = authn.NewServiceTokenSource(issuer, "processor", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
}

func (f *Cluster) startNATS(t *testing.T, latency time.Duration, direct bool) {
	t.Helper()
	ctx := t.Context()
	target, err := f.broker.ConnectionString(ctx)
	require.NoError(t, err)
	if !direct {
		f.gateway = newEndpoint(t, host(t, target), latency)
		target = "nats://" + f.gateway.addr()
	}
	f.Config.NATS.Servers, f.Config.NATS.User = []string{target}, ""
	nc, err := nats.Connect(f.Config.NATS.Servers[0], nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	f.NATS = nc
	f.JS, err = jetstream.New(nc)
	require.NoError(t, err)
	require.NoError(t, mq.EnsureStreams(ctx, f.JS, mq.TimerStream(mq.StreamOptions{}),
		mq.AuditStream(mq.StreamOptions{})))
	f.Bucket, err = leader.EnsureBucket(ctx, f.JS, f.Config.Leader)
	require.NoError(t, err)
}

// RestartNATS 停止并重启同一个容器，保留 JetStream 文件。Docker 若重新分配宿主端口则更新转发地址。
func (f *Cluster) RestartNATS(t *testing.T, during func()) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, f.broker.Stop(ctx, nil))
	defer f.resumeNATS(t)
	during()
}

func (f *Cluster) resumeNATS(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, f.broker.Start(ctx))
	target, err := f.broker.ConnectionString(ctx)
	require.NoError(t, err)
	f.gateway.setTarget(host(t, target))
	require.Eventually(t, func() bool {
		if !f.NATS.IsConnected() {
			return false
		}
		_, err := f.JS.Stream(ctx, mq.StreamTimers)
		return err == nil
	}, 10*time.Second, 100*time.Millisecond)
}

func host(t *testing.T, s string) string {
	t.Helper()
	u, err := url.Parse(s)
	require.NoError(t, err)
	return u.Host
}

func redirect(t *testing.T, dsn, target string) string {
	t.Helper()
	return strings.Replace(dsn, host(t, dsn), target, 1)
}

// Owners 从服务端读取 16 个租约，返回各分片的实际持有者。
func (f *Cluster) Owners(ctx context.Context) [16]string {
	var ids [16]string
	for shard := range ids {
		if e, err := f.Bucket.Get(ctx, fmt.Sprintf("shard-%02d.scheduler", shard)); err == nil {
			ids[shard] = string(e.Value())
		}
	}
	return ids
}

// Balanced 检查分片计数和发件箱是否都由预期的副本持有。
func (f *Cluster) Balanced(ctx context.Context, want map[string]int) bool {
	counts := map[string]int{}
	for _, id := range f.Owners(ctx) {
		counts[id]++
	}
	for id, n := range want {
		if counts[id] != n {
			return false
		}
	}
	e, err := f.Bucket.Get(ctx, "outbox.scheduler")
	return err == nil && want[string(e.Value())] > 0
}
