//go:build integration

package crash_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
	"github.com/linxin2429/Starling/services/scheduler/internal/data"
	"github.com/linxin2429/Starling/services/scheduler/server"
	containers "github.com/linxin2429/Starling/services/scheduler/testutil"
)

var deps containers.Environment

func TestMain(m *testing.M) {
	if testutil.IsCrashChild() {
		os.Exit(m.Run())
	}
	deps.Durable = true
	os.Exit(deps.Run(m))
}

const (
	owner      = "rule"
	registered = "registration_committed"
	published  = "published_before_mark"
	canceled   = "cancel_overtook_mark"
	workerTest = "TestTimerCrashWorker"
)

// 每轮使用独立的数据库和业务键。子进程只收到该轮的两个运行账号及临时总线、缓存地址。
type round struct {
	AppDSN, PlatformDSN, Password  string
	Server, Address, CachePassword string
	Step, Original                 string
	Now                            time.Time
	Spec                           biz.Spec
}

func newRound(t *testing.T, step string) round {
	t.Helper()
	ctx := t.Context()
	d := deps.Postgres.NewDatabase(t)
	admin, err := pgx.Connect(ctx, deps.Postgres.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "ALTER ROLE "+d.PlatformRole()+" BYPASSRLS")
	require.NoError(t, err)
	require.NoError(t, admin.Close(ctx))
	m := conf.Migration{App: app.DefaultConfig(conf.Name)}
	m.Migrate.Config = db.DefaultMigrateConfig(conf.Name)
	m.Migrate.AppRole, m.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	m.Migrate.DSN, m.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, server.RunMigrate(ctx, &m, []string{db.MigrateUp}, io.Discard))
	url, err := deps.NATS.ConnectionString(ctx)
	require.NoError(t, err)
	now := clock.Real().Now().UTC().Truncate(time.Microsecond)
	ref := idgen.New()
	return round{
		AppDSN: d.AppDSN, PlatformDSN: d.PlatformDSN, Password: d.Password, Server: url,
		Address: deps.Valkey.Addr, CachePassword: deps.Valkey.Password,
		Step: step, Original: idgen.NewString(), Now: now,
		Spec: biz.Spec{
			TenantID: idgen.New(), Key: biz.Key{Kind: "wait", Name: idgen.NewString()}, Version: 7,
			FireAt: now.Add(time.Second), Payload: ref[:],
			TraceParent: "00-" + idgen.Compact(ref) + "-" + idgen.Compact(idgen.New())[16:] + "-01",
		},
	}
}

func (r *round) key() biz.TimerKey {
	return biz.TimerKey{TenantID: r.Spec.TenantID, Owner: owner, Key: r.Spec.Key}
}

type node struct {
	clock    *clock.Fake
	store    *data.Store
	due      *data.DueStore
	index    *data.NearIndex
	calendar *biz.Calendar
	fires    *data.FirePublisher
	pool     *data.LeasePool
}

func bus(t *testing.T, url, instance string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name, cfg.Servers = instance, []string{url}
	c, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, c.Close(ctx))
	})
	return c
}

func (r *round) open(t *testing.T, instance string) *node {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.DB.DSN, cfg.DB.Password = r.AppDSN, r.Password
	cfg.DBPlatform.DSN, cfg.DBPlatform.Password = r.PlatformDSN, r.Password
	cfg.Cache.Addrs, cfg.Cache.Username, cfg.Cache.Password = []string{r.Address}, "default", r.CachePassword
	ctx := t.Context()
	application, err := db.Open(ctx, cfg.DB)
	require.NoError(t, err)
	t.Cleanup(application.Close)
	platform, err := db.Open(ctx, cfg.DBPlatform)
	require.NoError(t, err)
	t.Cleanup(platform.Close)
	client, err := cache.Open(cfg.Cache, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	require.Eventually(t, func() bool { return client.Ping(ctx).Err() == nil }, 3*time.Second, 50*time.Millisecond)
	conn := bus(t, r.Server, instance)
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: conf.Name})
	// 假时钟控制记录时间与证据保留。到期裁决取 PG 时刻，租约和消息确认使用真实时间。
	clk := clock.NewFake(r.Now)
	metrics, err := data.NewMetrics(nil, clk)
	require.NoError(t, err)
	cfg.Leader.TTL = 2 * time.Second
	bucket, err := leader.VerifyBucket(ctx, conn.JetStream(), cfg.Leader)
	require.NoError(t, err)
	pool := &data.LeasePool{
		Instance: instance, Clock: clock.Real(), Logger: slog.New(slog.DiscardHandler),
		Config: cfg.Leader, Metrics: leader.NewMetrics(nil), Monitor: metrics, Bucket: bucket,
		Conn: conn, Publisher: pub, App: application, Platform: platform, Outbox: cfg.Outbox,
	}
	n := &node{
		clock: clk, pool: pool, store: data.NewStore(application, outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: clk})),
		due: data.NewDueStore(platform, clk), index: data.NewNearIndex(client, clk, instance),
		fires: data.NewFirePublisher(mq.NewBuilder(conf.Name, clk, idgen.V7{}), pub, otel.Tracer(conf.Name)),
	}
	n.calendar = biz.NewCalendar(n.registrar(n.store), biz.CronOptions{Repo: n.store})
	return n
}

func (n *node) registrar(tx biz.Transactor) *biz.Registrar {
	return biz.NewRegistrar(biz.RegisterOptions{
		Tx: tx, Repo: n.store, Index: n.index, Metrics: n.pool.Monitor, Clock: n.clock,
		IDs: idgen.V7{}, Logger: n.pool.Logger, Quota: 100, Parallelism: 1,
	})
}

type delivery struct {
	stream   jetstream.Stream
	consumer jetstream.Consumer
}

func inbox(t *testing.T) delivery {
	t.Helper()
	ctx := t.Context()
	url, err := deps.NATS.ConnectionString(ctx)
	require.NoError(t, err)
	js := bus(t, url, "receiver").JetStream()
	_, err = leader.EnsureBucket(ctx, js, leader.Config{Bucket: leader.DefaultBucket, TTL: 2 * time.Second})
	require.NoError(t, err)
	cfg := mq.TimerStream(mq.StreamOptions{})
	require.NoError(t, mq.EnsureStreams(ctx, js, cfg))
	require.NoError(t, mq.VerifyStreams(ctx, js, cfg))
	stream, err := js.Stream(ctx, mq.StreamTimers)
	require.NoError(t, err)
	cons, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "rule-timer", FilterSubjects: []string{mq.TimerSubject(owner, ">")},
		AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
		AckWait: 30 * time.Second, MaxDeliver: 5, MaxAckPending: 4096,
	})
	require.NoError(t, err)
	return delivery{stream: stream, consumer: cons}
}

type evidence struct {
	Instance                      string
	Revision                      uint64
	RowID, FireID                 uuid.UUID
	Published, Duplicates, Marked int
}
