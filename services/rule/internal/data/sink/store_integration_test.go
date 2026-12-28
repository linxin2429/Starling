//go:build integration

package sink

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

type fixture struct {
	*Store
	worker, foreign       Work
	clk                   *clock.Fake
	actor                 biz.Actor
	target                *biz.Target
	destination           biz.Destination
	bindings              int64
	published             *nats.Msg
	publishErr, errorAuth error
	seq                   uint64
}

func (*fixture) Ensure(context.Context, string) error { return nil }
func (f *fixture) References(context.Context, string, string, string, int64) (int64, error) {
	return f.bindings, nil
}

func (f *fixture) Check(context.Context, biz.Actor, Epochs) (Epochs, func() bool, error) {
	return Epochs{1, 2, 3}, func() bool { return true }, f.errorAuth
}

func (f *fixture) AuthorizeAction(context.Context, string, string) (time.Time, error) {
	return f.now().Add(time.Second), f.errorAuth
}

func (f *fixture) AuthorizeSinkQuery(ctx context.Context, tenant, id string) (time.Time, error) {
	return f.AuthorizeAction(ctx, tenant, id)
}

func (f *fixture) PublishMsg(_ context.Context, msg *nats.Msg) (mq.PubAck, error) {
	f.published = msg
	f.seq++
	return mq.PubAck{Stream: "SINK_north", Sequence: f.seq}, f.publishErr
}

func fixtureDB(t *testing.T, clk clock.Clock) (*testkit.DB, *db.DB, *db.DB) {
	t.Helper()
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "CREATE ROLE rule_sink_app NOLOGIN NOBYPASSRLS")
	require.NoError(t, err)
	open := func(role string) *db.DB {
		// 仅固定测试角色，密码由容器独立随机生成。
		_, err := admin.Exec(ctx, "CREATE ROLE "+role+" LOGIN IN ROLE rule_sink_app PASSWORD '"+d.Password+"'")
		require.NoError(t, err)
		cfg := db.DefaultConfig("rule-sink")
		cfg.DSN, cfg.Password = strings.Replace(d.AppDSN, d.AppRole(), role, 1), d.Password
		conn, err := db.Open(ctx, cfg, db.WithClock(clk))
		require.NoError(t, err)
		t.Cleanup(conn.Close)
		return conn
	}
	local, foreign := open("rule_sink_north"), open("rule_sink_south")
	require.NoError(t, admin.Close(ctx))
	return testkit.NewDB(t, d, "rule_sink_app", clk), local, foreign
}

func testSecret() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}

func setup(t *testing.T) *fixture {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, time.December, 31, 23, 59, 59, 0, time.UTC))
	pools, worker, foreign := fixtureDB(t, clk)
	return newFixture(t, pools.App, worker, foreign, biz.Webhook, false)
}

func newFixture(t *testing.T, app, worker, foreign *db.DB, protocol string, serial bool) *fixture {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, time.December, 31, 23, 59, 59, 0, time.UTC))
	keyring, err := crypto.NewKeyring(1, map[uint32][]byte{1: testSecret()})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(keyring), crypto.NewMemoryDEKStore(),
		clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk})
	recorder, err := audit.NewRecorder("rule", writer, audit.WithClock(clk))
	require.NoError(t, err)
	d := biz.Destination{
		Protocol: protocol, Host: "ingest.example.org", Port: biz.PortFor(protocol), Serial: serial,
		VerificationID: "tested", SchemaRevision: 1,
		Projection: []biz.Projection{{SourcePath: "reading", OutputName: "temperature", ScalarType: "DOUBLE"}},
	}
	if protocol == biz.Redis {
		d.Prefix = "cold"
	} else {
		d.Path = "/cold"
	}
	d.Normalize()
	a := biz.Actor{Tenant: idgen.NewString(), User: idgen.NewString(), All: true}
	reg := biz.Registry{a.Tenant: {
		Group: "north", Revision: 1, PolicyRevision: 1, StreamCreatedNS: clk.Now().Add(-time.Hour).UnixNano(),
		Slots: 16, Endpoints: []biz.Endpoint{{
			Protocol: d.Protocol, Host: d.Host, Port: d.Port, CIDRs: []string{"203.0.113.0/24"},
			Resources: []string{d.Resource()}, Verified: true, VerificationID: d.VerificationID,
		}},
	}}
	base := func(pool *db.DB) Work {
		return Work{DB: pool, Clock: clk, Registry: reg, External: func(tenant string) bool { return tenant == a.Tenant }}
	}
	f := &fixture{clk: clk, actor: a, destination: d, worker: base(worker), foreign: base(foreign)}
	f.Store = &Store{
		Work: base(app), Catalog: f, Env: env, Audit: recorder,
		Grants: f, Authority: f, Publisher: f,
		StreamBirth: func(_ context.Context, _ string) (int64, error) { return reg[a.Tenant].StreamCreatedNS, nil },
	}
	return f
}

func (f *fixture) user(t *testing.T) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		ID: f.actor.User, Type: principal.TypeUser, TenantID: f.actor.Tenant, DataScope: principal.ScopeAll,
	})
}

func (f *fixture) change(t *testing.T, c biz.Change) biz.Mutation {
	t.Helper()
	if f.target != nil {
		c.TargetID, c.Expected = f.target.ID, f.target.Revision
		if c.DeliveryID != "" {
			c.Expected = c.Revision
		}
	}
	result, err := f.Change(f.user(t), f.actor, c)
	require.NoError(t, err)
	if result.Target != nil {
		f.target = result.Target
	}
	return result
}

func ticket(l biz.Lease) biz.Ticket {
	return biz.Ticket{
		Tenant: l.TenantID, Group: l.Group, WorkID: l.WorkID, AttemptID: l.AttemptID,
		Generation: l.Generation, RequestID: l.RequestID, Probe: l.Purpose == biz.ProbeOnly,
	}
}

func (f *fixture) issue(t *testing.T, l biz.Lease) *biz.Material {
	t.Helper()
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{ID: owner(l.Group), Type: principal.TypeService})
	m, err := f.Issue(ctx, ticket(l))
	require.NoError(t, err)
	require.Equal(t, l.Purpose, m.Purpose)
	_, err = f.Issue(ctx, ticket(l))
	require.Error(t, err, "旧许可不可二次签发")
	t.Cleanup(m.Clear)
	return m
}

func (f *fixture) claim(t *testing.T, probe bool) biz.Lease {
	t.Helper()
	l, ok, err := f.worker.Claim(t.Context(), f.actor.Tenant, probe)
	require.NoError(t, err)
	require.True(t, ok)
	return l
}

func TestStoreEndToEnd(t *testing.T) {
	f := setup(t)
	f.create(t)
	f.approve(t)
	f.freezeAndSettle(t)
	f.scenario(t, "Repair", biz.Webhook, false, (*fixture).repair)
	f.scenario(t, "Rollback", biz.Redis, false, (*fixture).rollback)
	f.scenario(t, "Closure", biz.Webhook, true, (*fixture).closure)
	f.scenario(t, "RetryAndPressure", biz.Webhook, false, (*fixture).retryAndPressure)
	f.scenario(t, "Access", biz.Webhook, false, (*fixture).access)
	f.scenario(t, "Pipeline", biz.Webhook, false, (*fixture).pipeline)
	f.scenario(t, "Rotate", biz.Webhook, false, (*fixture).rotate)
	f.scenario(t, "SerialRetry", biz.Webhook, true, (*fixture).serialRetry)
	f.scenario(t, "Expire", biz.Webhook, true, (*fixture).expire)
	f.scenario(t, "ChangedPolicy", biz.Webhook, false, (*fixture).changedPolicy)
}

func (f *fixture) scenario(t *testing.T, name, protocol string, serial bool, run func(*fixture, *testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		test := newFixture(t, f.DB, f.worker.DB, f.foreign.DB, protocol, serial)
		test.create(t)
		test.approve(t)
		test.clk.Advance(time.Second)
		run(test, t)
	})
}

func (f *fixture) credential() *biz.Credential {
	c := &biz.Credential{SigningKey: testSecret()}
	if f.destination.Protocol == biz.Redis {
		c.Scheme, c.Login, c.Secret = "account", "dbuser", []byte(idgen.NewString())
	}
	return c
}

func (f *fixture) create(t *testing.T) {
	t.Helper()
	ctx := f.user(t)
	c := biz.Change{
		Operation: biz.Create, DisplayName: new("name"), Config: &f.destination,
		RequestID: uuid.NewV4().String(), RequestDigest: sha256.Sum256([]byte("name")),
	}
	first := f.change(t, c)
	again := f.change(t, c)
	require.Equal(t, first, again)
	c.RequestDigest = sha256.Sum256([]byte("other"))
	_, err := f.Change(ctx, f.actor, c)
	require.Error(t, err)
	v, err := f.Get(ctx, f.actor, f.target.ID)
	require.NoError(t, err)
	require.Equal(t, first.Target, v)
	outsider := biz.Actor{Tenant: f.actor.Tenant, User: idgen.NewString()}
	_, err = f.Get(ctx, outsider, f.target.ID)
	require.ErrorIs(t, err, biz.ErrNotFound)
	items, total, err := f.List(ctx, f.actor, listing.Query{Page: listing.Page{Limit: 21}})
	require.NoError(t, err)
	require.Equal(t, int32(1), total)
	require.Len(t, items, 1)
	f.change(t, biz.Change{Operation: biz.Edit, DisplayName: new("cold")})
}

func (f *fixture) approve(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	rev := f.target.DraftRevision
	f.change(t, biz.Change{Operation: biz.Stage, Revision: rev, Credential: f.credential()})
	test := f.change(t, biz.Change{Operation: biz.Test, Revision: rev, CredentialVersion: 1}).Test
	require.Equal(t, "QUEUED", test.State)
	l := f.claim(t, true)
	require.Equal(t, l.WorkID, test.ID)
	m := f.issue(t, l)
	require.Empty(t, m.Payload)
	require.NoError(t, f.worker.Start(ctx, l, m.PermitUntil))
	require.NoError(t, f.worker.Settle(ctx, l, biz.Outcome{Kind: biz.Confirmed, Phases: []biz.Phase{{
		Name: "POLICY", State: "PASSED", Duration: time.Millisecond,
	}}}))
	state, err := f.GetTest(ctx, f.actor, f.target.ID, l.WorkID)
	require.NoError(t, err)
	require.Equal(t, "PASSED", state.State)
	history, err := f.ListTests(ctx, f.actor, f.target.ID, biz.Page{
		From:  f.now().Add(-time.Hour),
		Until: f.now().Add(time.Hour),
	})
	require.NoError(t, err)
	require.Len(t, history, 1)
	diff, err := f.Preview(ctx, f.actor, f.target.ID, rev)
	require.NoError(t, err)
	f.change(t, biz.Change{Operation: biz.Publish, Revision: rev, DiffDigest: diff.Digest[:]})
	f.change(t, biz.Change{Operation: biz.Activate, Revision: rev, CredentialVersion: 1})
	f.change(t, biz.Change{Operation: biz.Enable})
	compiled, err := f.Lookup(ctx, f.actor.Tenant, f.target.ID, rev)
	require.NoError(t, err)
	require.True(t, compiled.CanComplete)
	require.Equal(t, map[string]string{"temperature": "reading"}, compiled.Projection)
}

func (f *fixture) dispatch() wf.Dispatch {
	return wf.Dispatch{
		TenantID: f.actor.Tenant, DispatchID: idgen.NewString(), ActionID: idgen.NewString(),
		ExecutionID: idgen.NewString(),
		BindingID:   idgen.NewString(), BindingRevision: 1, VersionID: idgen.NewString(), InputMID: idgen.NewString(),
		RootMID: idgen.NewString(), CausationMID: idgen.NewString(), DestinationID: f.target.ID,
		TargetRevision: f.target.ActiveRevision, Grant: wf.Grant{ID: idgen.NewString(), TenantEpoch: 1},
		ObjectType: "DEVICE", ProductID: idgen.NewString(), DeviceID: idgen.NewString(),
		EventTime: f.now(), Deadline: f.now().Add(30 * time.Minute),
		Payload: []byte(`{"temperature":31.25,"other":"secret"}`),
	}
}

func (f *fixture) freeze(t *testing.T) wf.Dispatch {
	t.Helper()
	ctx := t.Context()
	a := f.dispatch()
	require.NoError(t, f.Prepare(ctx, a.TenantID))
	require.NoError(t, f.tx(ctx, a.TenantID, func(ctx context.Context, _ *gorm.DB) error { return f.Freeze(ctx, a) }))
	return a
}

func (f *fixture) pointer(a wf.Dispatch) biz.Pointer {
	return biz.Pointer{
		Tenant: a.TenantID, Group: "north", Action: a.ActionID, Target: a.DestinationID, Dispatch: a.DispatchID,
		Route: 1, Revision: a.TargetRevision, Digest: sha256.Sum256(f.published.Data), Sequence: int64(f.seq),
	}
}

func (f *fixture) result(t *testing.T, a wf.Dispatch, wanted string) wf.Result {
	t.Helper()
	ctx := t.Context()
	r, err := f.Result(ctx, a.TenantID, a.ActionID)
	require.NoError(t, err)
	require.Equal(t, wanted, r.Status)
	if r.Revision > 0 {
		require.NoError(t, f.tx(ctx, a.TenantID, func(ctx context.Context, _ *gorm.DB) error {
			return f.CommitResult(ctx, a.TenantID, a.ActionID, r.Revision)
		}))
	}
	return r
}

func (f *fixture) freezeAndSettle(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	a := f.freeze(t)
	f.result(t, a, "")
	_, status, err := f.PublishOne(ctx, a.TenantID, "")
	require.NoError(t, err)
	require.Equal(t, "ok", status)
	p := f.pointer(a)
	require.Error(t, f.foreign.Accept(ctx, p))
	forged := p
	forged.Digest[0] ^= 255
	require.ErrorIs(t, f.worker.Accept(ctx, forged), biz.ErrDenied)
	require.NoError(t, f.worker.Accept(ctx, p))
	require.NoError(t, f.worker.Accept(ctx, p))
	f.result(t, a, wf.Accepted)
	f.clk.Advance(100 * time.Millisecond)
	lease := f.claim(t, false)
	m := f.issue(t, lease)
	require.Contains(t, string(m.Payload), "31.25")
	require.NotContains(t, string(m.Payload), "secret")
	require.NoError(t, f.worker.Start(ctx, lease, m.PermitUntil))
	f.clk.Advance(2 * time.Second)
	o := biz.Result(biz.Confirmed, "OK", []byte("proof"))
	require.NoError(t, f.worker.Settle(ctx, lease, o))
	require.ErrorIs(t, f.worker.Settle(ctx, lease, o), biz.ErrConflict)
	f.result(t, a, wf.Succeeded)
	f.result(t, a, wf.Succeeded)
	stats, err := f.Stats(ctx, f.actor, f.target.ID)
	require.NoError(t, err)
	require.Zero(t, stats.Count)
	require.Zero(t, stats.Bytes)
	d, err := f.GetDelivery(ctx, f.actor, f.target.ID, lease.WorkID)
	require.NoError(t, err)
	require.Len(t, d.Attempts, 1)
	require.Equal(t, o.Evidence[:], d.Attempts[0].Evidence)
	rows, err := f.ListDeliveries(ctx, f.actor, f.target.ID, biz.Page{From: f.now().Add(-time.Minute), Until: f.now()})
	require.NoError(t, err)
	require.Len(t, rows, 1)
}
