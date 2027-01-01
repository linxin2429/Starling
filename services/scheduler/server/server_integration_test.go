//go:build integration

package server

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	containers "github.com/linxin2429/Starling/services/scheduler/testutil"
)

var deps containers.Environment

func TestMain(m *testing.M) { os.Exit(deps.Run(m)) }

type fixture struct {
	cfg         conf.Config
	admin       *pgx.Conn
	platform    string
	application string
	issuers     map[string]*authn.PrincipalTokenIssuer
	bucket      jetstream.KeyValue
	js          jetstream.JetStream
}

func environment(t *testing.T) *fixture {
	t.Helper()
	ctx := t.Context()
	pg := deps.Postgres
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	_, err = admin.Exec(ctx, "ALTER ROLE "+d.PlatformRole()+" BYPASSRLS")
	require.NoError(t, err)
	m := conf.Migration{App: app.DefaultConfig("scheduler")}
	m.Migrate.Config = db.DefaultMigrateConfig("scheduler")
	m.Migrate.AppRole, m.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	m.Migrate.DSN, m.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, RunMigrate(ctx, &m, []string{db.MigrateUp}, io.Discard))
	m.App.Env = app.EnvProd
	require.ErrorIs(t, RunMigrate(ctx, &m, []string{db.MigrateDown}, io.Discard), db.ErrDestructiveMigration)
	require.NoError(t, RunMigrate(ctx, &m, []string{db.MigrateUp}, io.Discard))
	require.NoError(t, RunMigrate(ctx, &m, []string{"partitions"}, io.Discard))
	v := deps.Valkey
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Admin.Addr, cfg.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.DB.DSN, cfg.DB.Password = d.AppDSN, d.Password
	cfg.DBPlatform.DSN, cfg.DBPlatform.Password = d.PlatformDSN, d.Password
	cfg.Cache.Addrs, cfg.Cache.Username, cfg.Cache.Password = []string{v.Addr}, "default", v.Password
	url, err := deps.NATS.ConnectionString(ctx)
	require.NoError(t, err)
	cfg.NATS.Servers, cfg.NATS.User = []string{url}, ""
	c, err := mq.Connect(ctx, cfg.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background())) })
	js := c.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.TimerStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{})))
	bucket, err := leader.EnsureBucket(ctx, js, cfg.Leader)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.Background()
		require.NoError(t, js.DeleteKeyValue(ctx, cfg.Leader.Bucket))
		require.NoError(t, js.DeleteStream(ctx, mq.StreamTimers))
		require.NoError(t, js.DeleteStream(ctx, mq.StreamAudit))
	})
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	issuers := map[string]*authn.PrincipalTokenIssuer{}
	for _, name := range []string{"processor", "command", "alarm", "data", "rule"} {
		key, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
		require.NoError(t, err)
		cfg.PrincipalToken.Keys[key.ID] = authn.VerifierKeyConfig{
			Service: name, PrincipalTypes: []string{"service"}, PublicKey: string(pub),
		}
		ks, err := authn.NewKeySet(&key)
		require.NoError(t, err)
		issuers[name], err = authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, ks, clock.Real(), idgen.V7{})
		require.NoError(t, err)
	}
	cfg.Internal.Callers["alarm"] = []string{conf.PermSchedule}
	return &fixture{cfg: cfg, admin: admin, platform: d.PlatformRole(), application: d.AppRole(), issuers: issuers, bucket: bucket, js: js}
}

type replica struct {
	h        *Handle
	client   schedulerv1.InternalServiceClient
	cancel   context.CancelFunc
	finished chan struct{}
	err      error
}

func (f *fixture) start(t *testing.T, name string) *replica {
	t.Helper()
	cfg := f.cfg
	cfg.App.InstanceID = name
	h, err := New(t.Context(), &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	r := &replica{h: h, cancel: cancel, finished: make(chan struct{})}
	go func() { r.err = h.Run(ctx); close(r.finished) }()
	t.Cleanup(func() { r.stop(t) })
	require.Eventually(t, func() bool { return h.AdminAddr() != "" && h.app.Health().Ready() }, 8*time.Second, 20*time.Millisecond)
	client := grpcx.DefaultClientConfig(h.GRPCAddr())
	client.MaxAttempts = 1
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	r.client = schedulerv1.NewInternalServiceClient(conn)
	return r
}

func (r *replica) stop(t *testing.T) {
	t.Helper()
	r.cancel()
	select {
	case <-r.finished:
		require.NoError(t, r.err)
	case <-time.After(15 * time.Second):
		t.Fatal("服务退出超时")
	}
}

func (f *fixture) signed(t *testing.T, service string, typ principal.Type) context.Context {
	t.Helper()
	p := &principal.Principal{Type: typ, ID: service}
	if typ != principal.TypeService {
		p.TenantID = idgen.NewString()
	}
	token, _, err := f.issuers[service].Issue(p)
	require.NoError(t, err)
	return principal.WithToken(t.Context(), token)
}

func (f *fixture) owners(t *testing.T) map[string]int {
	t.Helper()
	owners := map[string]int{}
	for i := range 16 {
		if e, err := f.bucket.Get(t.Context(), fmt.Sprintf("shard-%02d.scheduler", i)); err == nil {
			owners[string(e.Value())]++
		}
	}
	return owners
}

func TestScheduler(t *testing.T) {
	f := environment(t)
	f.checkProvisioning(t)
	f.blockScans(t)
	r := f.start(t, "a")
	require.Eventually(t, func() bool { return f.owners(t)["a"] == 16 }, 12*time.Second, 100*time.Millisecond)
	// 先覆盖自取得租约起一直无法扫描的情形。随后在已知到期时间为一小时后时再次断开。
	f.checkStalled(t, r)
	f.checkRPC(t, r)
	start := time.Now()
	require.Eventually(t, func() bool {
		return time.Since(start) > 2*time.Second && r.metric("iot_scheduler_dispatch_lag_seconds", "") < 1.1
	}, 5*time.Second, 100*time.Millisecond)
	f.blockScans(t)
	f.checkStalled(t, r)
	f.checkDelivery(t, r)
	f.checkFullStream(t, r)
	second := f.start(t, "b")
	require.Eventually(t, func() bool {
		owners := f.owners(t)
		return owners["a"] == 8 && owners["b"] == 8
	}, 25*time.Second, 100*time.Millisecond)
	second.stop(t)
	require.Eventually(t, func() bool { return f.owners(t)["a"] == 16 }, time.Second, 30*time.Millisecond)
	r.stop(t)
	var acquired, released int
	err := f.admin.QueryRow(t.Context(), `
 SELECT count(*) FILTER (WHERE subject='audit.scheduler.shard.acquired'),
        count(*) FILTER (WHERE subject='audit.scheduler.shard.released')
 FROM mq_outbox`).Scan(&acquired, &released)
	require.NoError(t, err)
	require.GreaterOrEqual(t, acquired, 32)
	require.Equal(t, acquired, released)
	require.Empty(t, f.owners(t))
}

// 启动检查只核对运维已经部署的资源。缺少流或租约桶时，服务不能自行创建后开始工作。
func (f *fixture) checkProvisioning(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	cfg := f.cfg
	cfg.Leader.Bucket = "missing"
	_, err := New(ctx, &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.ErrorContains(t, err, "租约存储")
	_, err = f.js.KeyValue(ctx, cfg.Leader.Bucket)
	require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
	require.NoError(t, f.js.DeleteStream(ctx, mq.StreamTimers))
	_, err = New(ctx, &f.cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.ErrorContains(t, err, "TIMERS")
	_, err = f.js.Stream(ctx, mq.StreamTimers)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	require.NoError(t, mq.EnsureStreams(ctx, f.js, mq.TimerStream(mq.StreamOptions{})))
}

func (r *replica) metric(name, result string) float64 {
	families, err := r.h.app.Metrics().Gather()
	if err != nil {
		return -1
	}
	var sum float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			if result == "" {
				return m.GetGauge().GetValue()
			}
			for _, label := range m.GetLabel() {
				if label.GetName() == "result" && label.GetValue() == result {
					sum += m.GetCounter().GetValue()
				}
			}
		}
		return sum
	}
	return -1
}

func (f *fixture) blockScans(t *testing.T) {
	t.Helper()
	_, err := f.admin.Exec(t.Context(), "REVOKE SELECT ON timer FROM "+f.platform)
	require.NoError(t, err)
}

func (f *fixture) checkStalled(t *testing.T, r *replica) {
	t.Helper()
	// 权限故障不影响连接探活，租约仍然有效。水位必须持续落后，不能因“下一条还很久”被重置。
	const name = "iot_scheduler_dispatch_lag_seconds"
	require.Eventually(t, func() bool { return r.metric(name, "") > 2 }, 5*time.Second, 100*time.Millisecond)
	before := r.metric(name, "")
	require.Eventually(t, func() bool { return r.metric(name, "") > before+0.3 }, 2*time.Second, 100*time.Millisecond)
	require.True(t, r.h.app.Health().Ready())
	_, err := f.admin.Exec(t.Context(), "GRANT SELECT ON timer TO "+f.platform)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		lag := r.metric(name, "")
		return lag >= 0 && lag < 1.1
	}, 8*time.Second, 100*time.Millisecond)
}

func (f *fixture) checkRPC(t *testing.T, r *replica) {
	t.Helper()
	tenant := idgen.NewString()
	item := &schedulerv1.TimerSpec{
		TenantId: tenant, Kind: "rrpc", Key: "k", Version: 1,
		FireTime: timestamppb.New(time.Now().Add(time.Hour)),
	}
	req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}}
	ref := &schedulerv1.TimerRef{TenantId: tenant, Kind: "rrpc", Key: "k"}
	cancel := &schedulerv1.CancelTimersRequest{Timers: []*schedulerv1.TimerRef{ref}}
	ctx := f.signed(t, "command", principal.TypeService)
	scheduled, err := r.client.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_CREATED, scheduled.GetResults()[0].GetOutcome())
	same, err := r.client.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	require.Equal(t, scheduled.GetResults()[0].GetFireId(), same.GetResults()[0].GetFireId())
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_UNCHANGED, same.GetResults()[0].GetOutcome())
	other := f.signed(t, "processor", principal.TypeService)
	res, err := r.client.CancelTimers(other, cancel)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.CancelResult_OUTCOME_NOT_FOUND, res.GetResults()[0].GetOutcome())
	res, err = r.client.CancelTimers(ctx, cancel)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.CancelResult_OUTCOME_CANCELED, res.GetResults()[0].GetOutcome())
	for _, typ := range []principal.Type{principal.TypeUser, principal.TypeApp, principal.TypeDevice} {
		bad := f.signed(t, "processor", typ)
		_, err := r.client.ScheduleTimers(bad, req)
		require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
		_, err = r.client.CancelTimers(bad, cancel)
		require.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	}
	unlisted := f.signed(t, "data", principal.TypeService)
	_, err = r.client.ScheduleTimers(unlisted, req)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	_, err = r.client.CancelTimers(unlisted, cancel)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	restricted := f.signed(t, "alarm", principal.TypeService)
	item.Kind, item.Key = "escalation", idgen.NewString()
	_, err = r.client.ScheduleTimers(restricted, req)
	require.NoError(t, err)
	_, err = r.client.CancelTimers(restricted, cancel)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	// 权限码允许登记，但这个登记方不能使用该种类。拒绝同样记在登记方名下。
	item.Kind = "rrpc"
	_, err = r.client.ScheduleTimers(restricted, req)
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	require.Equal(t, map[string]float64{"command": 0, "processor": 0, "alarm": 1, "unknown": 4}, r.scheduleDenials(t))
	item.FireTime = timestamppb.New(time.Now().Add(8 * 24 * time.Hour))
	_, err = r.client.ScheduleTimers(ctx, req)
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[0].fire_time")
	item.Kind = "*"
	_, err = r.client.ScheduleTimers(ctx, req)
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[0].kind")
	require.Equal(t, 10., r.metric("iot_scheduler_internal_calls_total", "denied"))
}

// scheduleDenials 返回登记方法按调用方统计的拒绝数。
func (r *replica) scheduleDenials(t *testing.T) map[string]float64 {
	t.Helper()
	families, err := r.h.app.Metrics().Gather()
	require.NoError(t, err)
	calls := make(map[string]float64)
	for _, family := range families {
		if family.GetName() != "iot_scheduler_internal_calls_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := make(map[string]string)
			for _, label := range m.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["method"] == schedulerv1.InternalService_ScheduleTimers_FullMethodName && labels["result"] == "denied" {
				calls[labels["caller"]] = m.GetCounter().GetValue()
			}
		}
	}
	return calls
}

func (f *fixture) checkDelivery(t *testing.T, r *replica) {
	t.Helper()
	ctx := f.signed(t, "processor", principal.TypeService)
	item := &schedulerv1.TimerSpec{
		TenantId: idgen.NewString(), Kind: "debounce", Key: "d", Version: 2,
		FireTime: timestamppb.New(time.Now().Add(200 * time.Millisecond)), Payload: []byte("timer"),
	}
	req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}}
	got, err := r.client.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	stream, err := f.js.Stream(ctx, mq.StreamTimers)
	require.NoError(t, err)
	fireID := got.GetResults()[0].GetFireId()
	require.Eventually(t, func() bool {
		msg, err := stream.GetLastMsgForSubject(ctx, mq.TimerSubject("processor", "debounce"))
		if err != nil {
			return false
		}
		var event eventv1.TimerFired
		return proto.Unmarshal(msg.Data, &event) == nil && event.GetFireId() == fireID &&
			event.GetKey() == "d" && event.GetTenantId() == item.GetTenantId() && string(event.GetPayload()) == "timer"
	}, 3*time.Second, 25*time.Millisecond)
	require.Eventually(t, func() bool {
		var state string
		return f.admin.QueryRow(ctx, "SELECT state FROM timer WHERE fire_id=$1", fireID).Scan(&state) == nil && state == "fired"
	}, 2*time.Second, 25*time.Millisecond)
}

// checkFullStream 把刚刚发布的消息作为唯一可用槽位的占用者，验证服务端拒绝后保留原版本且恢复可投递。
func (f *fixture) checkFullStream(t *testing.T, r *replica) {
	t.Helper()
	ctx := f.signed(t, "processor", principal.TypeService)
	stream, err := f.js.Stream(ctx, mq.StreamTimers)
	require.NoError(t, err)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	cfg := info.Config
	cfg.MaxMsgs = 1
	_, err = f.js.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	item := &schedulerv1.TimerSpec{TenantId: idgen.NewString(), Kind: "full", Key: "retry", FireTime: timestamppb.Now()}
	res, err := r.client.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}})
	require.NoError(t, err)
	id := res.GetResults()[0].GetFireId()
	require.Eventually(t, func() bool {
		return r.metric("iot_scheduler_fires_total", "failed") >= 2 &&
			r.metric("iot_scheduler_dispatch_lag_seconds", "") > 2
	}, 6*time.Second, 100*time.Millisecond)
	var state string
	require.NoError(t, f.admin.QueryRow(ctx, "SELECT state FROM timer WHERE fire_id=$1", id).Scan(&state))
	require.Equal(t, "pending", state)
	_, err = f.js.UpdateStream(ctx, info.Config)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		msg, err := stream.GetLastMsgForSubject(ctx, mq.TimerSubject("processor", "full"))
		if err != nil || msg.Header.Get(mq.HeaderID) != id {
			return false
		}
		var got string
		return f.admin.QueryRow(ctx, "SELECT state FROM timer WHERE fire_id=$1", id).Scan(&got) == nil && got == "fired"
	}, 8*time.Second, 100*time.Millisecond)
}
