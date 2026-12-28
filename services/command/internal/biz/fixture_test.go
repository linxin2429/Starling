package biz

import (
	"context"
	"encoding/json/jsontext"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 领域层测试只模拟单台设备。真实的行锁、RLS 和队列并发由 data 集成测试验证。
type memoryStore struct {
	Store
	mu             sync.Mutex
	row            Command
	page           ResendCursor
	ready          time.Time
	created        Command
	saved          SavedRequest
	requestID      uuid.UUID
	events         []Command
	intents        []Intent
	superseded     bool
	changeErr      error
	stale, evicted uuid.UUID
	intervention   Circuit
	broadcast      Broadcast
}

func (s *memoryStore) Request(_ context.Context, _ uuid.UUID, r Request) (SavedRequest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.requestID == r.ID {
		return s.saved, nil
	}
	return SavedRequest{}, nil
}

func (s *memoryStore) Create(_ context.Context, c Command, r Request) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.created, s.row = c, c
	s.requestID = r.ID
	s.saved = SavedRequest{Resource: c.ID, Hash: r.Hash}
	return nil
}

func (s *memoryStore) History(ctx context.Context, r Ref) (Command, error) {
	c, err := s.Get(ctx, r)
	c.Rule, c.Payload = nil, nil
	return c, err
}

func (s *memoryStore) Get(_ context.Context, r Ref) (Command, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.ID != s.row.ID || r.TenantID != s.row.TenantID {
		return Command{}, ErrCommandNotFound
	}
	return s.row, nil
}

func (s *memoryStore) Change(_ context.Context, r Ref, fn func(*Change) error) (Command, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.changeErr != nil {
		return Command{}, s.changeErr
	}
	if r.TenantID != s.row.TenantID || r.ID != s.row.ID || (r.DeviceID != uuid.Nil && r.DeviceID != s.row.DeviceID) {
		return Command{}, ErrCommandNotFound
	}
	m := Change{Command: s.row}
	if err := fn(&m); err != nil {
		return Command{}, err
	}
	s.events = append(s.events, m.Events...)
	s.intents = append(s.intents, m.Intents...)
	s.row = m.Command
	if m.RequestFailure != "" {
		s.saved.ErrorReason = m.RequestFailure
	}
	return m.Command, nil
}

func (s *memoryStore) List(context.Context, Query) ([]Command, error) { return []Command{s.row}, nil }

func (s *memoryStore) FindNumeric(_ context.Context, _ Key, id int64, _ time.Time) (uuid.UUID, error) {
	if s.row.NumericID == id {
		return s.row.ID, nil
	}
	return uuid.Nil, nil
}

func (s *memoryStore) Queued(context.Context, Key, uuid.UUID, int) ([]Command, error) {
	if s.row.State != Queued {
		return nil, nil
	}
	return []Command{s.row}, nil
}

func (s *memoryStore) StaleMembers(context.Context, Key, []uuid.UUID) ([]uuid.UUID, error) {
	if s.stale == uuid.Nil {
		return nil, nil
	}
	return []uuid.UUID{s.stale}, nil
}

func (s *memoryStore) EvictFirst(context.Context, Key, time.Time) (uuid.UUID, error) {
	return s.evicted, nil
}

func (s *memoryStore) Superseded(context.Context, Command) (bool, error) { return s.superseded, nil }

func (s *memoryStore) SaveIntent(_ context.Context, in Intent) error {
	s.intents = append(s.intents, in)
	return nil
}
func (s *memoryStore) Circuit(context.Context, Key) (Circuit, error) { return s.intervention, nil }
func (s *memoryStore) Override(_ context.Context, c Circuit) (Circuit, error) {
	c.Revision = s.intervention.Revision + 1
	s.intervention = c
	return c, nil
}

func (s *memoryStore) CreateBroadcast(_ context.Context, b Broadcast, r Request) error {
	s.requestID = r.ID
	s.saved = SavedRequest{Resource: b.ID, Hash: r.Hash}
	s.broadcast = b
	return nil
}

func (s *memoryStore) GetBroadcast(context.Context, Key) (Broadcast, error) { return s.broadcast, nil }

func (s *memoryStore) FinishBroadcast(_ context.Context, b Broadcast) (Broadcast, error) {
	b.AuditedAt = b.FinishedAt
	s.broadcast = b
	return b, nil
}

func (s *memoryStore) ListBroadcasts(context.Context, Query) ([]Broadcast, error) {
	return []Broadcast{s.broadcast}, nil
}

type testQueue struct {
	entries []uuid.UUID
	addErr  error
	limited int
}

func (q *testQueue) NumericID(context.Context, Key) (int64, error) { return 456, nil }
func (q *testQueue) Add(_ context.Context, c Command, capacity int) (bool, error) {
	if q.addErr != nil {
		return false, q.addErr
	}
	if slices.Contains(q.entries, c.ID) {
		return capacity != 0, nil
	}
	if capacity > 0 && len(q.entries) >= capacity {
		return false, nil
	}
	q.entries = append(q.entries, c.ID)
	return true, nil
}
func (q *testQueue) Members(context.Context, Key) ([]uuid.UUID, error) { return q.entries, nil }
func (q *testQueue) Remove(_ context.Context, _ Key, ids []uuid.UUID) error {
	q.entries = slices.DeleteFunc(q.entries, func(id uuid.UUID) bool { return slices.Contains(ids, id) })
	return nil
}
func (q *testQueue) NeedsResend(context.Context, Key) (bool, error) { return true, nil }
func (q *testQueue) LimitBroadcast(context.Context, Key) error {
	q.limited++
	if q.limited > 1 {
		return ErrRate
	}
	return nil
}

type stats struct {
	waiting, unmatched, degraded, reset atomic.Int32
	result                              string
}

func (m *stats) Degraded(context.Context, string, error) { m.degraded.Add(1) }
func (m *stats) Begin(ctx context.Context, _ string, _ Command) (context.Context, func(Result, time.Duration)) {
	return ctx, func(Result, time.Duration) {}
}
func (*stats) RuleDispatch(string, string) {}
func (m *stats) Waiting(delta int)         { m.waiting.Add(int32(delta)) }
func (m *stats) Unmatched()                { m.unmatched.Add(1) }
func (m *stats) TimeoutWriteFailed()       { m.degraded.Add(1) }
func (m *stats) ResendDegraded()           { m.degraded.Add(1) }
func (m *stats) Broadcast(r string)        { m.result = r }

type fixture struct {
	*UseCase
	clk                                             *clock.Fake
	user                                            principal.Principal
	input                                           Input
	store                                           memoryStore
	metrics                                         stats
	queue                                           testQueue
	product                                         Product
	replacement                                     *Product
	model                                           *tsl.Validator
	session                                         Session
	resolveErr, productErr, sessionErr, scheduleErr error
	subscribeErr                                    error
	encoded                                         []byte
	scheduleResult                                  TimerResult
	scheduled                                       []Intent
	notify                                          chan struct{}
	pending                                         func(Command) Outcome
	sent                                            []Command
	expiration                                      time.Time
}

func (f *fixture) New() uuid.UUID { return idgen.NewV7At(f.clk.Now()) }
func (f *fixture) Resolve(context.Context, *principal.Principal, Key) (Device, error) {
	return Device{ProductID: f.product.ID, Name: "dev1"}, f.resolveErr
}
func (f *fixture) Product(context.Context, Key) (Product, error) { return f.product, f.productErr }
func (f *fixture) Current(ctx context.Context, key Key) (Product, error) {
	if f.replacement != nil {
		return *f.replacement, nil
	}
	return f.Product(ctx, key)
}

func (f *fixture) ByKey(context.Context, uuid.UUID, string) (Product, error) {
	return f.product, f.productErr
}

func (f *fixture) Validator(context.Context, Product) (*tsl.Validator, error) { return f.model, nil }

func (f *fixture) Recheck(context.Context, Product) (Product, bool, error) {
	if f.replacement != nil {
		return *f.replacement, true, nil
	}
	return Product{}, false, nil
}

func (f *fixture) Lookup(context.Context, Command) (Session, error) { return f.session, f.sessionErr }

func (f *fixture) Nodes(context.Context) ([]string, error) { return []string{"a", "b"}, f.sessionErr }

func (f *fixture) Encode(context.Context, Product, Command) ([]byte, Outcome) {
	return f.encoded, Outcome{}
}
func (f *fixture) Reset(Product) { f.metrics.reset.Add(1) }
func (f *fixture) Apply(_ context.Context, ins []Intent) ([]TimerResult, error) {
	f.scheduled = append(f.scheduled, ins...)
	return []TimerResult{f.scheduleResult}, f.scheduleErr
}

func (f *fixture) Send(_ context.Context, _ Session, c Command, until time.Time) Outcome {
	f.expiration = until
	f.sent = append(f.sent, c)
	if f.pending != nil {
		return f.pending(c)
	}
	return Outcome{Result: Written}
}

func (f *fixture) Broadcast(context.Context, []string, Broadcast, []byte) (int64, int64) {
	return 1, 23
}

func (f *fixture) Subscribe(context.Context, uuid.UUID) (<-chan struct{}, func(), error) {
	return f.notify, func() {}, f.subscribeErr
}

func (f *fixture) asUser(t *testing.T) context.Context {
	return principal.WithPrincipal(t.Context(), &f.user)
}

func (f *fixture) send(t *testing.T) (Command, error) { return f.UseCase.Send(f.asUser(t), f.input) }

func newFixture(t *testing.T) *fixture {
	t.Helper()
	m, err := tsl.Parse([]byte(`{
 "schema":"starling.tsl/v1",
 "properties":[
 {"identifier":"light","name":"灯","accessMode":"rw","dataType":{"type":"bool"}},
 {"identifier":"rpm","name":"转速","accessMode":"r","dataType":{"type":"int","specs":{"min":0,"max":3000}}}],
 "services":[
 {"identifier":"start","name":"启动","callType":"sync","outputs":[{"identifier":"ok","name":"结果","dataType":{"type":"bool"}}]},
 {"identifier":"reboot","name":"重启","callType":"async"}]
 }`))
	require.NoError(t, err)
	validator, err := tsl.Compile(m)
	require.NoError(t, err)
	tid := idgen.New()
	f := &fixture{clk: testClock(), model: validator, notify: make(chan struct{}, 1)}
	f.user = principal.Principal{ID: idgen.NewString(), TenantID: tid.String(), Type: principal.TypeUser, DataScope: principal.ScopeAll}
	f.product = Product{Key: Key{TenantID: tid, ID: idgen.New()}, ProductKey: "p123456789", ModelVersion: 1, Subscriptions: []string{"ctrl/+"}}
	f.input = Input{Kind: Set, DeviceID: idgen.New(), Properties: map[string]jsontext.Value{"light": []byte("true")}}
	f.session = Session{Node: "a", Epoch: 22, Connected: f.clk.Now()}
	f.UseCase = New(Dependencies{
		Store: &f.store, Queue: &f.queue, Devices: f, Products: f, Sessions: f, Encoder: f, Outbound: f,
		Scheduler: f, Metrics: &f.metrics, Clock: f.clk, IDs: f,
	},
		Options{
			DefaultTimeout: time.Second, DefaultTTL: time.Hour, Retention: 30 * 24 * time.Hour, MaxSync: 1, MaxSyncPerTenant: 1,
			MaxListsPerTenant: 1, QueueCapacity: 1, ResendBatch: 2, ResendDelay: time.Second, ResendInterval: time.Second, MaxAttempts: 4,
		})
	t.Cleanup(f.Wait)
	return f
}

func (s *memoryStore) StageResend(_ context.Context, first Ref, epoch int64, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.row.Creator != RuleCreator {
		return false, nil
	}
	s.page = ResendCursor{Ref: Ref{TenantID: first.TenantID, DeviceID: first.DeviceID, ID: idgen.New()}, Epoch: epoch, Start: first.ID}
	s.ready = now
	return true, nil
}

func (s *memoryStore) PendingResend(_ context.Context, ref Ref) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return ref.ID == s.page.Start, nil
}

func (s *memoryStore) TakeResend(_ context.Context, ref Ref, now, until time.Time) (ResendCursor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.page.Start == uuid.Nil || s.page.ID != ref.ID || now.Before(s.ready) {
		return ResendCursor{}, nil
	}
	s.page.Owner = idgen.New()
	s.ready = until
	return s.page, nil
}

func (s *memoryStore) AdvanceResend(_ context.Context, page ResendCursor, next uuid.UUID, _, ready time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if page.Owner != s.page.Owner {
		return ErrConflict
	}
	s.page.Start, s.page.Owner, s.ready = next, uuid.Nil, ready
	return nil
}
