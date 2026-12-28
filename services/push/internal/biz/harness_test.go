package biz

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func testOptions() Options {
	return Options{
		Capacity: Capacity{
			Connections: 10000, Unauthenticated: 500,
			ConnectionsPerTenant: 5000, ConnectionsPerUser: 20,
			DeviceSubscriptions: 500000, DeviceSubscriptionsPerTenant: 250000,
			SubscriptionsPerConnection: 50, DevicesPerConnection: 500,
		},
		Session: SessionOptions{
			AuthenticateTimeout: 5 * time.Second, AuthenticateProcessingTimeout: 8 * time.Second,
			ReauthenticateTimeout: time.Minute, PingInterval: 30 * time.Second, ReceiveTimeout: 90 * time.Second,
			WSHeartbeat: 30 * time.Second, SSEHeartbeat: 15 * time.Second, WriteTimeout: 30 * time.Second,
			SlowCloseAfter: 30 * time.Second, SuspendNoticeAfter: 5 * time.Second, DrainWindow: 20 * time.Second,
		},
		Queue: QueueOptions{Frames: 256, Bytes: 256 << 10, TenantBytes: 128 << 20, TotalBytes: 256 << 20},
		Visibility: VisibilityOptions{
			TTL: 5 * time.Minute, RefreshAfter: 4 * time.Minute, MaxConcurrency: 16,
			OrgTreeDelay: time.Second, OrgTreeRecheckAfter: 10 * time.Second,
		},
		Realtime:   RealtimeOptions{UnsubscribeDelay: 30 * time.Second, DownAfter: 5 * time.Second},
		Revocation: RevocationOptions{Retention: 20 * time.Minute, MaxRecords: 100000}, NoticesPerSecond: 200,
	}
}

func newID() uuid.UUID { return uuid.UUID(idgen.New()) }

func identity() Identity {
	id := Identity{
		TenantID: newID(), UserID: newID(), ClientID: newID(), UserVersion: 1,
		Issued: clock.Real().Now(), Expire: clock.Real().Now().Add(time.Hour),
	}
	id.Principal = &principal.Principal{
		ID: id.UserID.String(), TenantID: id.TenantID.String(),
		SessionID: id.ClientID.String(), Type: principal.TypeUser, Roles: []string{"viewer"},
		DataScope: principal.ScopeAll, PermVersion: 1,
	}
	return id
}

func (i Identity) renewed() Identity {
	p := *i.Principal
	i.Principal = &p
	i.Expire = i.Expire.Add(time.Hour)
	return i
}

type counters struct {
	subscriptions, tenants, evicted, deliveries, losses, drops atomic.Int64
	hintDrops, lastAge                                         atomic.Int64
}

func (*counters) Connection(string, int)                                     {}
func (*counters) State(string, int)                                          {}
func (*counters) Handshake(string, string, time.Duration, trace.SpanContext) {}
func (*counters) Closed(string)                                              {}
func (c *counters) Subscriptions(d, t int)                                   { c.subscriptions.Add(int64(d)); c.tenants.Add(int64(t)) }
func (*counters) Queued(int64)                                               {}
func (c *counters) Dropped(_ string, n uint64)                               { c.drops.Add(int64(n)) }
func (c *counters) Notice(string)                                            { c.losses.Add(1) }
func (c *counters) Delivery(string, time.Duration, trace.SpanContext)        { c.deliveries.Add(1) }
func (c *counters) UpdateAge(_ string, age time.Duration, _ trace.SpanContext) {
	c.lastAge.Store(int64(age))
}
func (c *counters) UpdateDropped(string, string)                        { c.hintDrops.Add(1) }
func (*counters) Resolve(context.Context, string, time.Duration, error) {}
func (c *counters) Revocations(_, evicted int)                          { c.evicted.Add(int64(evicted)) }

type stub struct {
	mu sync.Mutex
	counters
	id                                Identity
	tokens                            map[string]Identity
	verify                            func(context.Context, string) (Identity, error)
	allowed                           func(context.Context, *principal.Principal) (map[string]bool, error)
	lookup                            func(context.Context, []string) (int64, bool, error)
	resolve                           func(context.Context, ScopeSnapshot, []uuid.UUID) ([]uuid.UUID, error)
	subscribe                         func(context.Context) error
	versions, resolves, starts, stops atomic.Int64
	dropped                           atomic.Uint64
}

func (m *stub) Verify(ctx context.Context, token string) (Identity, error) {
	if m.verify != nil {
		return m.verify(ctx, token)
	}
	switch token {
	case "expired":
		return Identity{}, ErrExpired
	case "unavailable":
		return Identity{}, ErrUnavailable
	case "stale":
		return Identity{}, ErrRefresh
	}
	if id, ok := m.tokens[token]; ok {
		return id, nil
	}
	return Identity{}, ErrTokenInvalid
}

func (m *stub) Allowed(ctx context.Context, p *principal.Principal, codes []string) (map[string]bool, error) {
	m.mu.Lock()
	fn := m.allowed
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, p)
	}
	out := map[string]bool{}
	for _, c := range codes {
		out[c] = true
	}
	return out, nil
}

func (m *stub) CurrentVersion(ctx context.Context, _ uuid.UUID, roles []string) (int64, bool, error) {
	m.versions.Add(1)
	m.mu.Lock()
	fn := m.lookup
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, roles)
	}
	return 1, true, nil
}

func (m *stub) Visible(ctx context.Context, _ uuid.UUID, scope ScopeSnapshot, ids []uuid.UUID) ([]uuid.UUID, error) {
	m.resolves.Add(1)
	m.mu.Lock()
	fn := m.resolve
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, scope, ids)
	}
	return ids, nil
}

func (m *stub) Subscribe(ctx context.Context, _ uuid.UUID, _ func(*Update)) (TenantStream, error) {
	m.starts.Add(1)
	if m.subscribe != nil {
		if err := m.subscribe(ctx); err != nil {
			return nil, err
		}
	}
	return m, nil
}
func (m *stub) Dropped() (uint64, error) { return m.dropped.Load(), nil }
func (m *stub) Close() error             { m.stops.Add(1); return nil }

type fixture struct {
	h      *Hub
	m      *stub
	cancel context.CancelFunc
	group  errgroup.Group
	mu     sync.Mutex
	frames []Control
}

func start(t *testing.T, opts ...func(*Options)) *fixture {
	t.Helper()
	cfg := testOptions()
	for _, opt := range opts {
		opt(&cfg)
	}
	id := identity()
	m := &stub{id: id, tokens: map[string]Identity{"ok": id}}
	log := slog.New(slog.DiscardHandler)
	deps := Dependencies{
		Clock: clock.Real(), IDs: idgen.V7{}, Tokens: m, Permissions: m, Devices: m, Realtime: m,
		Metrics: &m.counters, Logger: log, Access: log, Tracer: noop.NewTracerProvider().Tracer("push"),
	}
	ctx, cancel := context.WithCancel(t.Context())
	f := &fixture{h: NewHub(cfg, deps), m: m, cancel: cancel}
	f.group.Go(func() error { return f.h.Run(ctx) })
	<-f.h.Started()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, f.group.Wait())
		require.Zero(t, f.h.queued.Load())
		require.Zero(t, f.h.devices.Load())
		require.Zero(t, f.h.pending.Load())
		require.Zero(t, m.tenants.Load())
	})
	return f
}

func (f *fixture) encode(c Control) (Frame, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.frames = append(f.frames, c)
	event := "control"
	if c.Loss != nil {
		event = "dataLoss"
	}
	return Frame{Event: event, Data: []byte(strconv.Itoa(len(f.frames) - 1))}, nil
}

func (f *fixture) open(t *testing.T, sse bool) *Session {
	t.Helper()
	s, err := f.h.Open(Connection{SSE: sse, Encode: f.encode, IP: "127.0.0.1"})
	require.NoError(t, err)
	t.Cleanup(func() { s.Release(nil) })
	return s
}

func tick(d time.Duration) {
	synctest.Wait()
	if d > 0 {
		<-clock.Real().After(d)
		synctest.Wait()
	}
}

func take(s *Session) item {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expiredLocked(s.now())
	v, _ := s.nextLocked(s.now())
	s.releaseItem(v)
	return v
}

func (f *fixture) control(t *testing.T, s *Session) Control {
	t.Helper()
	tick(0)
	v := take(s)
	require.NotNil(t, v.msg)
	require.Zero(t, v.msg.kind)
	n, err := strconv.Atoi(string(v.msg.Data))
	require.NoError(t, err)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.frames[n]
}

func submit(t *testing.T, s *Session, token string) {
	t.Helper()
	var g errgroup.Group
	s.Authenticate(t.Context(), &g, token, token)
	require.NoError(t, g.Wait())
	tick(0)
}

func (f *fixture) active(t *testing.T, token string) *Session {
	t.Helper()
	s := f.open(t, false)
	submit(t, s, token)
	require.Nil(t, s.ending)
	c := f.control(t, s)
	require.NotNil(t, c.Session)
	require.Equal(t, activeState, c.Session.State)
	return s
}

func (f *fixture) sub(t *testing.T, s *Session, name string, types Kind, ids ...uuid.UUID) *SubscriptionStatus {
	t.Helper()
	s.Subscribe(name, Subscription{ID: name, Types: types, Devices: ids})
	c := f.control(t, s)
	require.Equal(t, name, c.RequestID)
	require.NoError(t, c.Err)
	require.NotNil(t, c.Subscription)
	return c.Subscription
}

func dispatch(s *Session, k Kind, d uuid.UUID, value string) {
	s.tenant.Load().dispatch(&Update{Kind: k, Device: d, Received: s.now(), Encode: func() (Frame, error) {
		return Frame{Event: k.String(), Data: []byte(value)}, nil
	}})
}

func task(s *Session, k TaskKind, creator string) {
	s.tenant.Load().dispatch(&Update{Kind: Task, TaskKind: k, Creator: creator, Received: s.now(), Encode: func() (Frame, error) {
		return Frame{Event: "task", Data: []byte(creator)}, nil
	}})
}

func stateOf(s *Session) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

func (m *stub) setResolve(fn func(context.Context, ScopeSnapshot, []uuid.UUID) ([]uuid.UUID, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.resolve = fn
}

func (m *stub) setLookup(fn func(context.Context, []string) (int64, bool, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lookup = fn
}

func (m *stub) setAllowed(fn func(context.Context, *principal.Principal) (map[string]bool, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.allowed = fn
}
