//go:build integration

package outbox

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// itEnv 是 outbox 集成测试环境：真实 PostgreSQL 17 与 NATS 2.15（JetStream）。
type itEnv struct {
	pool *pgxpool.Pool // 断言与准备数据用的原生连接池
	gdb  *gorm.DB      // 被测代码使用的 GORM 根连接（pkg/db）
	conn *mq.Conn
	reg  *prometheus.Registry
	tp   *sdktrace.TracerProvider
}

func newITEnv(t *testing.T, dsn, natsURL string) *itEnv {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(t.Context(), SchemaDown)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), SchemaUp)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), SchemaUp)
	require.NoError(t, err, "DDL 可重复执行")
	_, err = pool.Exec(t.Context(), `CREATE TABLE IF NOT EXISTS biz_device (id uuid PRIMARY KEY, name text NOT NULL);
		TRUNCATE biz_device`)
	require.NoError(t, err)

	dcfg := db.DefaultConfig("outbox-it")
	dcfg.DSN = dsn
	d, err := db.Open(t.Context(), dcfg)
	require.NoError(t, err)
	t.Cleanup(d.Close)

	env := &itEnv{pool: pool, gdb: d.Gorm(), reg: prometheus.NewRegistry(), tp: sdktrace.NewTracerProvider()}
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{natsURL}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(quiet()), mq.WithRegisterer(env.reg), mq.WithTracerProvider(env.tp))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	env.conn = conn
	js := conn.JetStream()
	_ = js.DeleteStream(t.Context(), mq.StreamDomain) // 子测试之间隔离
	require.NoError(t, mq.EnsureStreams(t.Context(), js, mq.DomainStream(mq.StreamOptions{})))
	return env
}

// addDevice 在一个事务中写业务数据与 outbox 事件；commit 为 false 时回滚。
func (e *itEnv) addDevice(ctx context.Context, w *Writer, name string, commit bool) (uuid.UUID, error) {
	id := uuid.Must(uuid.NewV7())
	tx := e.gdb.WithContext(ctx).Begin()
	if tx.Error != nil {
		return uuid.Nil, tx.Error
	}
	defer func() { _ = tx.Rollback() }()
	if err := tx.Exec(`INSERT INTO biz_device (id, name) VALUES (?, ?)`, id, name).Error; err != nil {
		return uuid.Nil, err
	}
	ev := deletedEvent()
	ev.ID = id
	if err := w.Add(ctx, tx, ev); err != nil {
		return uuid.Nil, err
	}
	if !commit {
		return id, tx.Rollback().Error
	}
	return id, tx.Commit().Error
}

func (e *itEnv) newRelay(t *testing.T, instance string, reg prometheus.Registerer) (*Relay, *mq.Metrics) {
	t.Helper()
	el, err := leader.New(t.Context(), e.conn.JetStream(), leader.Config{Bucket: "outbox_it", TTL: time.Second},
		"outbox.device", instance, leader.WithLogger(quiet()))
	require.NoError(t, err)
	m := mq.NewMetrics(reg)
	r, err := NewRelay(e.gdb, mq.NewPublisher(e.conn, mq.PublisherOptions{Service: "device"}), el, "device",
		RelayConfig{
			PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond,
			StatsInterval: 20 * time.Millisecond,
		},
		WithLogger(quiet()), WithMetrics(m))
	require.NoError(t, err)
	return r, m
}

func domainCount(t *testing.T, e *itEnv) uint64 {
	t.Helper()
	s, err := e.conn.JetStream().Stream(t.Context(), mq.StreamDomain)
	require.NoError(t, err)
	info, err := s.Info(t.Context())
	require.NoError(t, err)
	return info.State.Msgs
}

func unpublished(t *testing.T, e *itEnv) int {
	t.Helper()
	var n int
	require.NoError(t, e.pool.QueryRow(t.Context(), `SELECT count(id) FROM mq_outbox WHERE published_at IS NULL`).Scan(&n))
	return n
}

// TestIntegrationOutbox 在真实的 postgres:17.11 与 nats:2.15.2 上验证 outbox 的事务一致性、重发去重、选主与清理。
func TestIntegrationOutbox(t *testing.T) {
	dsn := mqtest.StartPostgres(t)
	natsURL := mqtest.StartNATS(t)

	t.Run("事务一致性与追踪传播", func(t *testing.T) {
		env := newITEnv(t, dsn, natsURL)
		w := NewWriter(WriterOptions{Service: "device"})
		ctx, span := env.tp.Tracer("it").Start(t.Context(), "DeleteDevice")
		committed, err := env.addDevice(ctx, w, "committed", true)
		require.NoError(t, err)
		_, err = env.addDevice(ctx, w, "rolled-back", false)
		require.NoError(t, err)
		span.End()
		assert.Equal(t, 1, unpublished(t, env), "回滚的事务不留下 outbox 记录")

		got := make(chan *mq.Delivery, 4)
		cons, err := mq.NewConsumer(env.conn, mq.ConsumerSpec{
			Service: "data", Durable: "data-dom-device", Streams: []string{mq.StreamDomain},
			FilterSubjects: []string{"dom.device.>"}, DisableAdvisory: true,
			Handler: func(hctx context.Context, d *mq.Delivery) error {
				if trace.SpanContextFromContext(hctx).TraceID() != span.SpanContext().TraceID() {
					return mq.Permanent(errors.New("追踪未续接"))
				}
				got <- d
				return nil
			},
		})
		require.NoError(t, err)
		cctx, ccancel := context.WithCancel(context.Background())
		cdone := make(chan error, 1)
		go func() { cdone <- cons.Run(cctx) }()
		defer func() { ccancel(); <-cdone }()

		r, m := env.newRelay(t, "relay-a", env.reg)
		rctx, rcancel := context.WithCancel(context.Background())
		rdone := make(chan error, 1)
		go func() { rdone <- r.Run(rctx) }()
		defer func() { rcancel(); <-rdone }()

		select {
		case d := <-got:
			assert.Equal(t, committed.String(), d.ID())
			assert.Equal(t, tenant, d.Tenant())
		case <-time.After(15 * time.Second):
			t.Fatal("消费者未收到 outbox 事件（或追踪未续接）")
		}
		require.Eventually(t, func() bool { return unpublished(t, env) == 0 }, 10*time.Second, 20*time.Millisecond)
		assert.Equal(t, uint64(1), domainCount(t, env))
		require.Eventually(t, func() bool { return testutil.ToFloat64(m.OutboxPending("device")) == 0 },
			5*time.Second, 20*time.Millisecond)
	})

	t.Run("重发去重", func(t *testing.T) {
		env := newITEnv(t, dsn, natsURL)
		w := NewWriter(WriterOptions{Service: "device"})
		for i := range 5 {
			_, err := env.addDevice(t.Context(), w, fmt.Sprintf("d%d", i), true)
			require.NoError(t, err)
		}
		// 模拟上一任 leader 已发布、但在标记 published_at 之前崩溃。
		rows, err := env.pool.Query(t.Context(), `SELECT id, subject, headers, payload FROM mq_outbox ORDER BY id`)
		require.NoError(t, err)
		var msgs []*nats.Msg
		for rows.Next() {
			var (
				id      uuid.UUID
				subject string
				h       nats.Header
				data    []byte
			)
			require.NoError(t, rows.Scan(&id, &subject, &h, &data))
			h[mq.HeaderMsgID] = []string{id.String()}
			msgs = append(msgs, &nats.Msg{Subject: subject, Header: h, Data: data})
		}
		require.NoError(t, rows.Err())
		pub := mq.NewPublisher(env.conn, mq.PublisherOptions{Service: "device"})
		for _, res := range pub.PublishMsgs(t.Context(), msgs) {
			require.NoError(t, res.Err)
		}
		require.Equal(t, uint64(5), domainCount(t, env))

		r, m := env.newRelay(t, "relay-b", env.reg)
		rctx, rcancel := context.WithCancel(context.Background())
		rdone := make(chan error, 1)
		go func() { rdone <- r.Run(rctx) }()
		require.Eventually(t, func() bool { return unpublished(t, env) == 0 }, 10*time.Second, 20*time.Millisecond)
		rcancel()
		require.NoError(t, <-rdone)
		assert.Equal(t, uint64(5), domainCount(t, env), "新 leader 重发的记录被 Nats-Msg-Id 去重")
		assert.InDelta(t, 5, testutil.ToFloat64(m.OutboxRelayed("device", "duplicate")), 0)
	})

	t.Run("多实例只有 leader 发布", func(t *testing.T) {
		env := newITEnv(t, dsn, natsURL)
		w := NewWriter(WriterOptions{Service: "device"})
		const n = 50
		regs := []*prometheus.Registry{prometheus.NewRegistry(), prometheus.NewRegistry(), prometheus.NewRegistry()}
		metrics := make([]*mq.Metrics, len(regs))
		cancels := make([]context.CancelFunc, len(regs))
		dones := make([]chan error, len(regs))
		for i := range regs {
			var r *Relay
			r, metrics[i] = env.newRelay(t, fmt.Sprintf("relay-%d", i), regs[i])
			ctx, cancel := context.WithCancel(context.Background())
			cancels[i], dones[i] = cancel, make(chan error, 1)
			go func() { dones[i] <- r.Run(ctx) }()
		}
		for i := range n {
			_, err := env.addDevice(t.Context(), w, fmt.Sprintf("m%d", i), true)
			require.NoError(t, err)
		}
		require.Eventually(t, func() bool { return unpublished(t, env) == 0 }, 15*time.Second, 20*time.Millisecond)
		var total, publishers float64
		for _, m := range metrics {
			v := testutil.ToFloat64(m.OutboxRelayed("device", "published"))
			total += v
			if v > 0 {
				publishers++
			}
		}
		assert.InDelta(t, n, total, 0, "每条记录恰好发布一次")
		assert.InDelta(t, 1, publishers, 0, "只有 leader 发布")
		assert.Equal(t, uint64(n), domainCount(t, env))
		for i := range cancels {
			cancels[i]()
			require.NoError(t, <-dones[i])
		}
	})

	t.Run("批前核验后换主", func(t *testing.T) {
		checkRelayTakeover(t, newITEnv(t, dsn, natsURL))
	})

	t.Run("清理与 inbox", func(t *testing.T) {
		env := newITEnv(t, dsn, natsURL)
		w := NewWriter(WriterOptions{Service: "device"})
		_, err := env.addDevice(t.Context(), w, "old", true)
		require.NoError(t, err)
		_, err = env.pool.Exec(t.Context(), `UPDATE mq_outbox SET published_at = now() - interval '8 days'`)
		require.NoError(t, err)
		_, err = env.addDevice(t.Context(), w, "pending", true)
		require.NoError(t, err)

		mid := uuid.Must(uuid.NewV7())
		require.NoError(t, env.gdb.WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
			first, err := inbox.MarkTx(t.Context(), tx, "notify-send", mid)
			require.True(t, first)
			return err
		}))
		require.NoError(t, env.gdb.WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
			first, err := inbox.MarkTx(t.Context(), tx, "notify-send", mid)
			require.False(t, first, "同一 consumer 与 mid 只登记一次")
			return err
		}))
		_, err = env.pool.Exec(t.Context(), `UPDATE mq_inbox SET processed_at = now() - interval '31 days'`)
		require.NoError(t, err)

		r, _ := env.newRelay(t, "relay-c", env.reg)
		r.cfg.CleanupBatch = 1
		r.cleanup(t.Context())
		var outboxRows, inboxRows int
		require.NoError(t, env.pool.QueryRow(t.Context(), `SELECT count(id) FROM mq_outbox`).Scan(&outboxRows))
		require.NoError(t, env.pool.QueryRow(t.Context(), `SELECT count(mid) FROM mq_inbox`).Scan(&inboxRows))
		assert.Equal(t, 1, outboxRows, "只删除已发布超过保留期的记录")
		assert.Zero(t, inboxRows)

		st, err := pgStore{db: env.gdb}.stats(t.Context())
		require.NoError(t, err)
		assert.Equal(t, int64(1), st.pending)
		assert.False(t, st.oldest.IsZero())
		assert.Zero(t, st.dead)
	})

	t.Run("发布失败记录 attempts 与 last_error", func(t *testing.T) {
		env := newITEnv(t, dsn, natsURL)
		w := NewWriter(WriterOptions{Service: "audit"})
		ev := deletedEvent()
		ev.Subject = mq.AuditSubject("iam", "user", "updated") // 没有 AUDIT stream：发布失败
		require.NoError(t, env.gdb.WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
			return w.Add(t.Context(), tx, ev)
		}))

		r, _ := env.newRelay(t, "relay-d", env.reg)
		r.cfg.PublishTimeout = 500 * time.Millisecond
		n, err := r.store.claim(t.Context(), 10, time.Now, func(recs []record) []outcome { return r.publish(t.Context(), recs) })
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		var (
			attempts int
			lastErr  *string
			next     *time.Time
			dead     *time.Time
		)
		require.NoError(t, env.pool.QueryRow(t.Context(),
			`SELECT attempts, last_error, next_attempt_at, dead_at FROM mq_outbox`).Scan(&attempts, &lastErr, &next, &dead))
		assert.Equal(t, 1, attempts)
		require.NotNil(t, lastErr)
		assert.NotEmpty(t, *lastErr)
		require.NotNil(t, next, "暂时性错误：设置下次重试时间")
		assert.True(t, next.After(time.Now()))
		assert.Nil(t, dead, "暂时性错误不隔离")
		assert.Equal(t, 1, unpublished(t, env), "失败的记录保留，稍后重试")
		n, err = r.store.claim(t.Context(), 10, time.Now, func([]record) []outcome {
			t.Fatal("退避期内的记录不参与拉取")
			return nil
		})
		require.NoError(t, err)
		assert.Zero(t, n)
	})

	t.Run("毒记录不阻塞后续记录且永久错误被隔离", func(t *testing.T) {
		env := newITEnv(t, dsn, natsURL)
		audit := NewWriter(WriterOptions{Service: "iam"})
		// 队头：3 条暂时性失败（没有 AUDIT stream）与 2 条永久失败（消息头缺字段、消息头结构损坏）的记录。
		for range 3 {
			ev := deletedEvent()
			ev.Subject = mq.AuditSubject("iam", "user", "updated")
			require.NoError(t, env.gdb.WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
				return audit.Add(t.Context(), tx, ev)
			}))
		}
		for _, h := range []string{`{}`, `{"ce-id": 1}`} {
			_, err := env.pool.Exec(t.Context(), `INSERT INTO mq_outbox (id, subject, ce_type, headers, payload)
				VALUES ($1, 'dom.device.device.deleted', 'iot.device.device.deleted.v1', $2, '\x00')`,
				uuid.Must(uuid.NewV7()), h)
			require.NoError(t, err)
		}
		w := NewWriter(WriterOptions{Service: "device"})
		for i := range 4 {
			_, err := env.addDevice(t.Context(), w, fmt.Sprintf("after-%d", i), true)
			require.NoError(t, err)
		}

		r, m := env.newRelay(t, "relay-e", env.reg)
		r.cfg.BatchSize = 2
		r.cfg.PublishTimeout = 500 * time.Millisecond
		rctx, rcancel := context.WithCancel(context.Background())
		rdone := make(chan error, 1)
		go func() { rdone <- r.Run(rctx) }()
		require.Eventually(t, func() bool { return domainCount(t, env) == 4 }, 15*time.Second, 20*time.Millisecond,
			"队头的失败记录退避或隔离后，后续记录照常发布")
		require.Eventually(t, func() bool {
			return testutil.ToFloat64(m.OutboxDead("device")) == 2 && testutil.ToFloat64(m.OutboxPending("device")) == 3
		}, 5*time.Second, 20*time.Millisecond)
		rcancel()
		require.NoError(t, <-rdone)

		var dead, retrying int
		require.NoError(t, env.pool.QueryRow(t.Context(), `SELECT count(id) FILTER (WHERE dead_at IS NOT NULL),
			count(id) FILTER (WHERE dead_at IS NULL AND next_attempt_at IS NOT NULL)
			FROM mq_outbox WHERE published_at IS NULL`).Scan(&dead, &retrying))
		assert.Equal(t, 2, dead, "永久错误立即隔离")
		assert.Equal(t, 3, retrying, "暂时性错误退避重试")

		// 修复根因后放回：隔离标记清除，重新参与拉取。
		n, err := Requeue(t.Context(), env.gdb)
		require.NoError(t, err)
		assert.Equal(t, int64(2), n)
		st, err := pgStore{db: env.gdb}.stats(t.Context())
		require.NoError(t, err)
		assert.Zero(t, st.dead)
		assert.Equal(t, int64(5), st.pending)
	})
}

// 只在旧主核验成功和取行锁之间暂停。数据库认领、发出、确认、标记都走真实路径。
type takeoverStore struct {
	store
	onClaim func()
}

func (s takeoverStore) claim(ctx context.Context, limit int, now func() time.Time,
	publish func([]record) []outcome,
) (int, error) {
	s.onClaim()
	return s.store.claim(ctx, limit, now, publish)
}

func holdTerm(t *testing.T, e Elector) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	entered := make(chan context.Context, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := e.Run(ctx, func(term context.Context) error {
			select {
			case entered <- term:
			case <-term.Done():
			}
			<-term.Done()
			return nil
		})
		assert.NoError(t, err)
	}()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case term := <-entered:
		return term
	case <-done:
		t.Fatal("未取得租约就退出")
	case <-time.After(15 * time.Second):
		t.Fatal("等待取得租约超时")
	}
	return nil
}

// checkRelayTakeover 复现 MQ-39 已知边界。新主只接任不取锁，区分旧主实际发送、PG 标记和本地接管。
func checkRelayTakeover(t *testing.T, env *itEnv) {
	t.Helper()
	ctx := t.Context()
	id, err := env.addDevice(ctx, NewWriter(WriterOptions{Service: "device"}), "takeover", true)
	require.NoError(t, err)
	cfg := leader.Config{Bucket: "outbox_it", TTL: time.Second}
	// 停住旧主的续约协程时钟，服务端 TTL 与新主照常推进。
	a, err := leader.New(ctx, env.conn.JetStream(), cfg, "outbox.device", "old",
		leader.WithClock(clock.NewFake(now)), leader.WithLogger(quiet()))
	require.NoError(t, err)
	old, err := NewRelay(env.gdb, mq.NewPublisher(env.conn, mq.PublisherOptions{Service: "device"}),
		a, "device", RelayConfig{}, WithLogger(quiet()))
	require.NoError(t, err)
	next, _ := env.newRelay(t, "new", env.reg)
	var nextTerm context.Context
	old.store = takeoverStore{store: old.store, onClaim: func() {
		nextTerm = holdTerm(t, next.elector)
		_, err := a.FencingToken(ctx)
		require.ErrorIs(t, err, leader.ErrNotLeader)
		domain, err := env.conn.JetStream().Stream(ctx, mq.StreamDomain)
		require.NoError(t, err)
		require.Zero(t, domain.CachedInfo().State.Msgs)
	}}
	oldTerm := holdTerm(t, a)
	require.Equal(t, stepPartial, old.step(oldTerm))
	require.NotNil(t, nextTerm)
	require.Equal(t, uint64(1), domainCount(t, env), "旧主检查时仍持有租约，发送时已被接管")
	require.Equal(t, uint64(1), streamSeqOf(t, env, id))
	require.Zero(t, unpublished(t, env))
	assert.Equal(t, stepFailed, old.step(oldTerm), "下一批的核验应拒绝旧主")
	assert.Equal(t, stepIdle, next.step(nextTerm))
	checkTakeoverInbox(t, env, id)
}

func checkTakeoverInbox(t *testing.T, env *itEnv, id uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	const durable = "data-dom-device"
	sub, err := env.conn.JetStream().CreateConsumer(ctx, mq.StreamDomain, jetstream.ConsumerConfig{
		Durable: durable, AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	for i := range 2 {
		msg, err := sub.Next(jetstream.FetchMaxWait(5 * time.Second))
		require.NoError(t, err)
		require.Equal(t, id.String(), msg.Headers().Get(mq.HeaderID))
		var accepted bool
		err = env.gdb.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var err error
			accepted, err = inbox.MarkTx(ctx, tx, durable, id)
			return err
		})
		require.NoError(t, err)
		assert.Equal(t, i == 0, accepted, "同一 MID 重投后，本地接管也只有一次")
		if i == 0 {
			require.NoError(t, msg.Nak())
		} else {
			require.NoError(t, msg.DoubleAck(ctx))
		}
	}
}
