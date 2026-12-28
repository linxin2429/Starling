//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/data"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
	"github.com/linxin2429/Starling/services/notify/internal/service"
)

const (
	crashIntake = "intake_before_ack"
	crashLease  = "lease_before_arm"
	crashLost   = "sent_without_report"
	crashQuery  = "committed_without_reply"
	crashReport = "settled_without_reply"
	crashLate   = "late_report"
)

// 仅经父子进程匿名管道传入本轮凭据，子进程没有迁移权限或受控目标库连接串。
type crashConfig struct {
	Point, AppDSN, PlatformDSN, Password, Activation, Bus, Target string
	Owner, Reviewer, Tenant                                       uuid.UUID
	At                                                            time.Time
	KEK                                                           []byte
	Report                                                        dispatch.Report
}

type crashProof struct {
	MID, AttemptID, DispatchID, Digest string
	Claim                              dispatch.Claim
	Sequence, Delivered                uint64
	Result                             dispatch.Result
}

func TestNotifyCrash(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	requireOK(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	for _, point := range []string{crashIntake, crashLease, crashLost, crashQuery, crashReport, crashLate} {
		for round := 1; round <= 3; round++ {
			t.Run(fmt.Sprintf("%s/%d", point, round), func(t *testing.T) {
				c := newCrashConfig(t, pg, point)
				if point == crashIntake {
					crashRedelivery(t, c)
					return
				}
				crashDispatch(t, c, pg)
			})
		}
	}
}

func TestNotifyCrashChild(t *testing.T) {
	c := testutil.CrashInput[crashConfig](t)
	r := crashReplica(t, c, "notify-before")
	if c.Point == crashIntake {
		consumer := r.consumer(t, crashBus(t, c.Bus), nil)
		requireOK(t, consumer.Run(t.Context()))
		t.Fatal("消费未抵达断点")
	}
	crashDispatchChild(t, c, r)
}

func newCrashConfig(t *testing.T, pg *testutil.Postgres, point string) crashConfig {
	t.Helper()
	d := pg.NewDatabase(t)
	cfg := conf.DefaultConfig()
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Migrate.DSN, cfg.Migrate.Password = d.MigratorDSN, d.Password
	requireOK(t, RunMigrate(t.Context(), &cfg, []string{db.MigrateUp}, io.Discard))
	return crashConfig{
		Point: point, AppDSN: d.AppDSN, PlatformDSN: d.PlatformDSN, Password: d.Password,
		Activation: rand.Text() + rand.Text(), KEK: dispatchTestKey(), At: clock.Real().Now().UTC().Truncate(time.Millisecond),
		Tenant: idgen.New(), Owner: idgen.New(), Reviewer: idgen.New(),
	}
}

type crashInstance struct {
	*flow
	*delivery
	recipients atomic.Int64
}

func (r *crashInstance) Recipients(ctx context.Context, tenant uuid.UUID,
	selectors []biz.Selector, field string, only []uuid.UUID,
) ([]biz.Recipient, error) {
	r.recipients.Add(1)
	return r.flow.Recipients(ctx, tenant, selectors, field, only)
}

// 每个副本均以独立业务、平台、DEK 连接池重新装配。只沿用数据库与启动密钥。
func crashReplica(t *testing.T, c crashConfig, instance string) *crashInstance {
	t.Helper()
	clk := clock.NewFake(c.At)
	pool := func(dsn string, platform bool) *db.DB {
		cfg := db.DefaultConfig("notify")
		cfg.DSN, cfg.Password, cfg.AllowPlatform = dsn, c.Password, platform
		cfg.TxMaxRetries = 0
		p, err := db.Open(t.Context(), cfg, db.WithClock(clk))
		requireOK(t, err)
		t.Cleanup(p.Close)
		return p
	}
	f := &flow{
		business: pool(c.AppDSN, false), platform: pool(c.PlatformDSN, true), clock: clk,
		tenant: c.Tenant, owner: c.Owner, reviewer: c.Reviewer, revision: 1,
		users: []uuid.UUID{c.Owner, c.Reviewer}, activationKey: c.Activation,
	}
	r := &crashInstance{flow: f}
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: c.KEK})
	requireOK(t, err)
	ks, err := dekstore.New("notify", pool(c.AppDSN, false), nil, clk, idgen.V7{})
	requireOK(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), ks, clk, crypto.DefaultEnvelopeConfig())
	requireOK(t, err)
	f.store, err = data.New(f.business, f.platform, env, clk, idgen.V7{}, instance)
	requireOK(t, err)
	m := observe.New(prometheus.NewRegistry())
	f.store.SetMetrics(m)
	gate, err := (rollout.Config{Internal: f.tenant.String(), External: f.tenant.String()}).Compile("test")
	requireOK(t, err)
	key, err := f.store.LoadPrivacyKey(t.Context(), f.activationKey, "")
	requireOK(t, err)
	f.system = biz.New(f.store, r, clk, idgen.V7{}, key, f, m, 1, gate)
	f.API, err = service.New(f.system, clk, rand.Text()+rand.Text(), "")
	requireOK(t, err)
	f.Internal = service.NewInternal(f.system, nil)
	var hooks dispatch.Hooks = f.system
	if testutil.IsCrashChild() && c.Point == crashLate {
		hooks = crashSettlement{Hooks: hooks, attemptID: c.Report.AttemptID}
	}
	r.delivery, err = newDelivery(f.business, f.platform, env, clk, idgen.V7{}, key, hooks, m,
		conf.DefaultDeliveryConfig(), gate, instance)
	requireOK(t, err)
	f.system.SetQueue(r.delivery.Queue)
	return r
}

func crashBus(t *testing.T, addr string) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Name = "notify-crash"
	cfg.Servers = []string{addr}
	conn, err := mq.Connect(t.Context(), cfg)
	requireOK(t, err)
	t.Cleanup(func() { requireOK(t, conn.Close(context.Background())) })
	return conn
}

func (r *crashInstance) consumer(t *testing.T, conn *mq.Conn, replay chan<- crashProof) *mq.Consumer {
	t.Helper()
	spec := r.ConsumerSpecs()[0]
	spec.AckWait, spec.HandlerTimeout = 3*time.Second, 2*time.Second
	spec.BatchSize, spec.Concurrency = 1, 1
	handle := spec.Handler
	spec.Handler = func(ctx context.Context, d *mq.Delivery) error {
		if err := handle(ctx, d); err != nil {
			return err
		}
		proof := crashProof{MID: d.ID(), Sequence: d.Sequence(), Delivered: d.NumDelivered()}
		if replay == nil {
			// 真实 Handler 已提交，尚未返回给 pkg/mq 发 ACK。
			testutil.CrashPoint(crashIntake, proof)
		}
		select {
		case replay <- proof:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	consumer, err := mq.NewConsumer(conn, spec)
	requireOK(t, err)
	return consumer
}

func crashRedelivery(t *testing.T, c crashConfig) {
	c.Bus = mqtest.StartNATS(t)
	conn := crashBus(t, c.Bus)
	ctx := t.Context()
	requireOK(t, mq.EnsureStreams(ctx, conn.JetStream(), mq.NotifyStream(mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})))
	seed := crashReplica(t, c, "notify-seed")
	req := seed.request(seed.route(t, seed.channel(t), seed.template(t)))
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	requireOK(t, err)
	ev := mq.Event{
		ID: uuid.MustParse(req.GetMid()), Tenant: c.Tenant, Time: req.GetOccurredAt().AsTime(),
		Subject: mq.NotifySubject(c.Tenant, "request"), Type: mq.CETypeNotificationRequested, Data: raw,
	}
	msg, err := mq.NewBuilder("alarm", seed.clock, idgen.V7{}).Build(ctx, &ev)
	requireOK(t, err)
	ack, err := conn.JetStream().PublishMsg(ctx, msg)
	requireOK(t, err)
	var proof crashProof
	testutil.CrashAt(t, "TestNotifyCrashChild", c.Point, c, &proof)
	require.Equal(t, crashProof{MID: req.GetMid(), Sequence: ack.Sequence, Delivered: 1}, proof)
	floor, err := conn.ConsumerAckFloor(ctx, mq.StreamNotify, "notify-send")
	requireOK(t, err)
	require.Zero(t, floor)

	r := crashReplica(t, c, "notify-after")
	var original uuid.UUID
	r.transaction(t, c.Tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT id FROM notification_intake WHERE tenant_id=? AND mid=? AND notification_id=? AND action_id=?`,
			c.Tenant, req.GetMid(), req.GetNotificationId(), req.GetActionId()).Row().Scan(&original)
	})
	require.NotEqual(t, uuid.Nil, original)
	r.drain(t, 1)
	r.clock.Advance(10 * time.Second)
	r.drain(t, 1)
	before := r.result(t, req)
	require.Equal(t, int32(1), before.GetCounts().GetDelivered())
	called := r.recipients.Load()
	require.Positive(t, called)
	r.replay(t, conn, proof)
	r.drain(t, 0)
	require.Equal(t, called, r.recipients.Load())
	require.Len(t, r.hints, 1)
	require.True(t, proto.Equal(before, r.result(t, req)))
	items, err := r.ListInboxMessages(user(ctx, c.Tenant, c.Owner), &v1.ListInboxMessagesRequest{})
	requireOK(t, err)
	require.Len(t, items.GetInboxMessages(), 1)
	var intake, identities, deliveries, targets, inbox, open int
	r.transaction(t, c.Tenant, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT
            (SELECT count(*) FROM notification_intake WHERE tenant_id=? AND id=?),
            (SELECT count(*) FROM notification_identity WHERE tenant_id=?),
            (SELECT count(*) FROM notification_delivery WHERE tenant_id=?),
            (SELECT count(*) FROM notify_target_key WHERE tenant_id=?),
            (SELECT count(*) FROM inbox_message WHERE tenant_id=?),
            (SELECT count(*) FROM notify_work WHERE tenant_id=? AND finished_at IS NULL)`,
			c.Tenant, original, c.Tenant, c.Tenant, c.Tenant, c.Tenant, c.Tenant).Row().
			Scan(&intake, &identities, &deliveries, &targets, &inbox, &open)
	})
	require.Equal(t, []int{1, 1, 1, 1, 1, 0}, []int{intake, identities, deliveries, targets, inbox, open})
	t.Logf("副本接管通知 %s，原序号 %d 重投已确认，收件人未再次展开，入箱 %d，业务修订 %d",
		req.GetNotificationId(), proof.Sequence, inbox, before.GetRevision())
}

func (r *crashInstance) replay(t *testing.T, conn *mq.Conn, proof crashProof) {
	t.Helper()
	ch := make(chan crashProof, 1)
	consumer := r.consumer(t, conn, ch)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	var g errgroup.Group
	g.Go(func() error { return consumer.Run(ctx) })
	defer func() { cancel(); requireOK(t, g.Wait()) }()
	select {
	case actual := <-ch:
		proof.Delivered++
		require.Equal(t, proof, actual)
	case <-ctx.Done():
		t.Fatal("未确认事件未重投")
	}
	require.Eventually(t, func() bool {
		floor, err := conn.ConsumerAckFloor(ctx, mq.StreamNotify, "notify-send")
		return err == nil && floor == proof.Sequence
	}, 5*time.Second, 10*time.Millisecond)
	stream, err := conn.JetStream().Stream(ctx, mq.StreamDLQ)
	requireOK(t, err)
	info, err := stream.Info(ctx)
	requireOK(t, err)
	require.Zero(t, info.State.Msgs)
}
