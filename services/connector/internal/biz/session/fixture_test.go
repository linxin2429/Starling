package session

import (
	"context"
	"log/slog"
	"net/netip"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type repository struct {
	indexErr, claimErr, reconcileErr, lookupErr, readErr, watermarkErr, nodeErr error
	previous                                                                    string
	epoch                                                                       int64
	claim, reconciled                                                           biz.Status
	onIndex                                                                     func()
	onClaim                                                                     func(biz.Session)
	row                                                                         biz.Lookup
	mismatch                                                                    bool
	releases                                                                    chan biz.Session
	indexed                                                                     atomic.Int64
	nodes                                                                       []string
}

func (r *repository) Index(_ context.Context, _ string, keys []biz.Key) error {
	r.indexed.Add(int64(len(keys)))
	if r.onIndex != nil {
		r.onIndex()
	}
	return r.indexErr
}

func (r *repository) Claim(_ context.Context, s biz.Session, _ biz.Generation) (biz.Claim, error) {
	r.epoch++
	if r.onClaim != nil {
		r.onClaim(s)
	}
	return biz.Claim{Status: r.claim, Epoch: r.epoch, PriorNode: r.previous}, r.claimErr
}

func (r *repository) Generation(biz.Key) biz.Generation { return biz.Generation{} }
func (r *repository) LowerWatermark(context.Context, biz.Device, int64) (bool, error) {
	return false, nil
}

func (r *repository) Release(_ context.Context, s biz.Session) error {
	r.releases <- s
	return nil
}

func (r *repository) Reconcile(context.Context, biz.Session) (biz.Status, error) {
	return r.reconciled, r.reconcileErr
}

func (r *repository) Mismatches(_ context.Context, local []biz.Session) ([]biz.Session, error) {
	if r.mismatch {
		return local, r.readErr
	}
	return nil, r.readErr
}

func (r *repository) LookupMany(context.Context, []biz.Key) ([]biz.Lookup, error) {
	return []biz.Lookup{r.row}, r.lookupErr
}

func (r *repository) Watermark(context.Context, biz.Device) (biz.Session, bool, error) {
	return r.row.Session, r.row.Found, r.watermarkErr
}

func (r *repository) Nodes(context.Context) ([]string, error) { return r.nodes, r.nodeErr }

type authority struct {
	device                 biz.Device
	disabled, blocked      bool
	result                 biz.Result
	resolveCount, banCount atomic.Int64
	onResolve              func()
	withoutSecret          atomic.Bool
	secret                 string
}

func (a *authority) Cached(biz.Key, auth.Read) bool { return true }
func (a *authority) Resolve(_ context.Context, k biz.Key, read auth.Read) (auth.Record, biz.Result) {
	a.resolveCount.Add(1)
	if a.onResolve != nil {
		a.onResolve()
	}
	a.withoutSecret.Store(read.WithoutSecret)
	d := a.device
	d.Key = k
	r := auth.Record{
		Device: d, Direct: true, AllowSecret: true, AllowCertificate: true,
		PasswordTTL: devicesign.DefaultMaxTTL, Disabled: a.disabled,
	}
	if !read.WithoutSecret {
		r.Secret = []byte(a.secret)
	}
	return r, a.result
}
func (*authority) Allowed(context.Context, biz.Device, string, bool) bool { return true }
func (*authority) Check(context.Context, uuid.UUID) biz.Result            { return biz.Accepted }
func (*authority) Verify(context.Context, biz.Certificate) biz.Result     { return biz.Accepted }

func (*authority) Limits() admission.Limits {
	high := admission.Limit{Rate: 1000, Burst: 1000, Period: time.Second}
	one := admission.Limit{Rate: 1, Burst: 1, Period: time.Second}
	return admission.Limits{
		AuthFailures: high, Resolve: high, ResolvePerProduct: high,
		Uplink: high, UplinkBytes: high, GatewayUplink: high, GatewayUplinkBytes: high, Downlink: one,
	}
}
func (*authority) AllowIP(context.Context, netip.Addr) bool     { return true }
func (*authority) AllowDevice(context.Context, biz.Device) bool { return true }
func (*authority) AllowTenant(context.Context, biz.Device) bool { return true }
func (*authority) Banned(context.Context, biz.Device) bool      { return false }
func (a *authority) Ban(context.Context, biz.Device)            { a.banCount.Add(1) }
func (a *authority) Blocked(biz.Key, netip.Addr) bool           { return a.blocked }
func (*authority) Run(ctx context.Context, _ func()) error      { <-ctx.Done(); return nil }

type bus struct {
	events     chan *biz.Envelope
	traces     chan *biz.Trace
	commands   chan biz.Control
	blockedAck chan error
	outcome    biz.Outcome
}

func (*bus) Partition(id uuid.UUID) int { return int(id[0]) % 4 }

func (b *bus) Publish(_ context.Context, e *biz.Envelope) <-chan error {
	b.events <- e
	if e.Kind == biz.PublishEvent && b.blockedAck != nil {
		return b.blockedAck
	}
	return confirmed()
}

func confirmed() <-chan error {
	done := make(chan error, 1)
	done <- nil
	return done
}

func (b *bus) Trace(_ context.Context, tr *biz.Trace) <-chan error {
	b.traces <- tr
	return confirmed()
}

func (b *bus) Send(_ context.Context, _ string, c biz.Control) biz.Outcome {
	b.commands <- c
	return b.outcome
}

type socket struct {
	l      biz.Link
	closed atomic.Bool
	output chan *biz.Outbound
}

func (s *socket) Closed() bool { return s.closed.Load() }

func (s *socket) Disconnect(reason biz.Reason) {
	if s.closed.CompareAndSwap(false, true) {
		s.l.Closed(reason, false, 0)
	}
}

func (s *socket) Deliver(m *biz.Outbound, admit func(byte) biz.Receipt) biz.Receipt {
	if r := admit(m.QoS); r.Result != "" {
		return r
	}
	s.output <- m
	return biz.Receipt{Result: biz.Written}
}

type fixture struct {
	*Hub
	*repository
	*authority
	*bus
	clk                                                 *clock.Fake
	spec                                                biz.SessionSpec
	invalidations, certificateResets, refreshes, drains atomic.Int32
}

func setup(t *testing.T) *fixture {
	t.Helper()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	cfg := conf.DefaultConfig()
	m := telemetry.New(prometheus.NewRegistry())
	l := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	parts := uplink.NewPartitions(4, cfg.ConnEvents, cfg.Uplink.StallAfter, clk, m)
	repo := &repository{
		claim: biz.Registered, reconciled: biz.Registered, releases: make(chan biz.Session, 80),
		nodes: []string{"node-1", "node-2"},
	}
	k, err := biz.ParseKey("a1B2c3D4e5F.dev-0001")
	require.NoError(t, err)
	a := &authority{secret: idgen.Compact(idgen.New()), result: biz.Accepted, device: biz.Device{
		Key: k, TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New(), Revision: 5, CredentialRevision: 3,
	}}
	b := &bus{
		events: make(chan *biz.Envelope, 120), traces: make(chan *biz.Trace, 120),
		commands: make(chan biz.Control, 16), outcome: biz.Done,
	}
	f := &fixture{repository: repo, authority: a, bus: b, clk: clk}
	tasks := biz.NewTasks()
	t.Cleanup(tasks.Stop)

	gate := admission.New(a, clk)
	authn := &auth.Service{
		Node: "node-1", Wait: time.Second, Clock: clk, Metrics: m, Log: l, Source: a, Admission: gate,
		Tenants: a, Certificates: a, Registry: repo,
	}
	f.Hub = New(Options{
		Node: "node-1", LeaseTTL: 15 * time.Second, KickTimeout: 2 * time.Second, CommitTimeout: 5 * time.Second,
		ReconcileInterval: 30 * time.Second, RecheckTTL: 5 * time.Minute, RecheckRate: 500, DrainRatio: 0.01,
	}, Dependencies{
		Registry: repo, Auth: authn, Gate: gate, Clock: clk, Tasks: tasks, Metrics: m, Log: l, Control: b,
		Events: connevent.New(cfg.ConnEvents, 4, cfg.Uplink.CommitTimeout, parts, b, clk, tasks, l),
		Traces: connevent.NewTraces(cfg.Trace, b, clk, tasks, m), Uplink: uplink.New(cfg.Uplink, parts, b, clk, tasks, m),
		InvalidateTenants: func() { f.invalidations.Add(1) }, InvalidateCertificate: func(string) { f.certificateResets.Add(1) },
		RefreshCRL: func(string) { f.refreshes.Add(1) }, RequestDrain: func() { f.drains.Add(1) },
	})
	f.Renewed(clk.Now())
	f.spec = biz.SessionSpec{RemoteAddr: "127.0.0.1:2014", MQTTVersion: "5", KeepAlive: 45}
	f.identity(t, k)
	return f
}

func (f *fixture) identity(t *testing.T, k biz.Key) {
	t.Helper()
	signed := devicesign.NewPassword(k.ClientID(), k.ClientID(), f.clk.Now().Add(time.Hour).Unix(), []byte(f.secret))
	p, err := devicesign.Parse(signed)
	require.NoError(t, err)
	f.spec.Identity = biz.ClientIdentity{Key: k, Password: p}
}

func (f *fixture) connect(ctx context.Context) (biz.Handshake, *socket) {
	s := &socket{output: make(chan *biz.Outbound, 12)}
	hs := f.Connect(ctx, &f.spec, s)
	s.l = hs.Link
	return hs, s
}

func (f *fixture) online(t *testing.T) (*link, *socket) {
	t.Helper()
	hs, w := f.connect(t.Context())
	require.Equal(t, biz.Accepted, hs.Result)
	l, ok := hs.Link.(*link)
	require.True(t, ok)
	l.Connected()
	synctest.Wait()
	return l, w
}
