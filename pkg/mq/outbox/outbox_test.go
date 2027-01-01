package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

var (
	tenant = uuid.MustParse("0190f3c2-0000-7000-8000-00000000b9c0")
	now    = time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC)
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func deletedEvent() mq.Event {
	return mq.Event{
		Subject: mq.DomainSubject("device", "device", "deleted"), Type: "iot.device.device.deleted.v1",
		Tenant: tenant, Payload: wrapperspb.String("dev-1"),
	}
}

func TestSchemaEmbedded(t *testing.T) {
	t.Parallel()
	assert.Contains(t, OutboxSchemaUp, "CREATE TABLE IF NOT EXISTS mq_outbox")
	assert.NotContains(t, OutboxSchemaUp, "mq_inbox")
	assert.True(t, strings.HasPrefix(SchemaUp, OutboxSchemaUp))
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS mq_outbox", "CREATE TABLE IF NOT EXISTS mq_inbox",
		"COMMENT ON COLUMN mq_outbox.published_at", "idx_mq_outbox_id",
	} {
		assert.Contains(t, SchemaUp, want)
	}
	assert.Contains(t, SchemaDown, "DROP TABLE IF EXISTS mq_outbox")
}

func TestWriterAdd(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse("0190f3f0-0000-7000-8000-00000000a1b2")
	w := NewWriter(WriterOptions{Service: "device", Clock: clock.NewFake(now), IDs: idgen.NewSequence(id)})
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("t").Start(t.Context(), "request")
	defer span.End()

	fake := dbtest.New()
	tx := fakeGorm(t, fake)
	require.NoError(t, w.Add(ctx, tx, deletedEvent()))
	calls := fake.Calls()
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].SQL, "INSERT INTO mq_outbox")
	args := calls[0].Args
	require.Len(t, args, 7)
	assert.Equal(t, id, args[0])
	assert.Equal(t, tenant, args[1])
	assert.Equal(t, "dom.device.device.deleted", args[2])
	assert.Equal(t, "iot.device.device.deleted.v1", args[3])
	var h nats.Header
	require.NoError(t, json.Unmarshal([]byte(args[4].(string)), &h))
	assert.Equal(t, id.String(), h.Get(mq.HeaderID))
	assert.Equal(t, "/iot/device", h.Get(mq.HeaderSource))
	assert.Contains(t, h.Get(mq.HeaderTraceparent), span.SpanContext().TraceID().String(), "写入时保存业务请求的追踪上下文")
	assert.Equal(t, now, args[6])

	// 平台级事件：tenant_id 为 NULL。
	platform := deletedEvent()
	platform.Tenant = uuid.Nil
	require.NoError(t, NewWriter(WriterOptions{Service: "device"}).Add(t.Context(), tx, platform))
	assert.Nil(t, fake.Calls()[1].Args[1])

	bad := deletedEvent()
	bad.Type = "bad"
	require.ErrorIs(t, w.Add(t.Context(), tx, bad), mq.ErrInvalidEvent)
	errSerialization := errors.New("serialization failure")
	fake.On(`INSERT INTO mq_outbox`).Fail(errSerialization)
	require.ErrorIs(t, w.Add(t.Context(), tx, deletedEvent()), errSerialization)
}

// memStore 是内存中的 store 实现。
type memStore struct {
	mu        sync.Mutex
	recs      map[uuid.UUID]*memRec
	claimErr  error
	statsErr  error
	purgeErr  error
	purged    map[string]int
	purgeLeft map[string]int64
}

type memRec struct {
	record
	published bool
	lastErr   string
	retryAt   time.Time
	dead      bool
}

func newMemStore() *memStore {
	return &memStore{recs: map[uuid.UUID]*memRec{}, purged: map[string]int{}, purgeLeft: map[string]int64{}}
}

func (s *memStore) add(subject string) uuid.UUID {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := uuid.Must(uuid.NewV7())
	s.recs[id] = &memRec{record: record{id: id, subject: subject, header: nats.Header{
		mq.HeaderSpecVersion: {"1.0"}, mq.HeaderID: {id.String()}, mq.HeaderType: {"iot.a.b.c.v1"},
		mq.HeaderSource: {"/iot/a"}, mq.HeaderTime: {"2026-11-08T08:00:00.000Z"},
		mq.HeaderContentType: {mq.ContentTypeProto},
	}, payload: []byte("x")}}
	return id
}

func (s *memStore) claim(_ context.Context, limit int, now func() time.Time, publish func([]record) []outcome) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimErr != nil {
		return 0, s.claimErr
	}
	var batch []record
	t := now()
	for _, r := range s.recs {
		if !r.published && !r.dead && !r.retryAt.After(t) {
			batch = append(batch, r.record)
		}
	}
	sort.Slice(batch, func(i, j int) bool { return batch[i].id.String() < batch[j].id.String() })
	if len(batch) > limit {
		batch = batch[:limit]
	}
	if len(batch) == 0 {
		return 0, nil
	}
	for _, o := range publish(batch) {
		r := s.recs[o.id]
		if o.err == nil {
			r.published = true
			continue
		}
		r.attempts++
		r.lastErr = o.err.Error()
		r.dead = o.dead
		r.retryAt = o.retryAt
	}
	return len(batch), nil
}

func (s *memStore) stats(context.Context) (stats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.statsErr != nil {
		return stats{}, s.statsErr
	}
	var st stats
	for _, r := range s.recs {
		switch {
		case r.published:
		case r.dead:
			st.dead++
		default:
			st.pending++
		}
	}
	if st.pending > 0 {
		st.oldest = now.Add(-30 * time.Second)
	}
	return st, nil
}

// rec 返回记录的快照。
func (s *memStore) rec(id uuid.UUID) memRec {
	s.mu.Lock()
	defer s.mu.Unlock()
	return *s.recs[id]
}

func (s *memStore) purge(what string, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.purgeErr != nil {
		return 0, s.purgeErr
	}
	s.purged[what]++
	n := min(s.purgeLeft[what], int64(limit))
	s.purgeLeft[what] -= n
	return n, nil
}

func (s *memStore) purgeOutbox(_ context.Context, _ time.Time, limit int) (int64, error) {
	return s.purge("outbox", limit)
}

func (s *memStore) purgeInbox(_ context.Context, _ time.Time, limit int) (int64, error) {
	return s.purge("inbox", limit)
}

func (s *memStore) published() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.recs {
		if r.published {
			n++
		}
	}
	return n
}

// fakePublisher 记录发布的消息：subject 含 "fail" 的消息暂时性失败，含 "huge" 的消息超过大小上限（永久错误）。
type fakePublisher struct {
	mu   sync.Mutex
	msgs []*nats.Msg
}

func (p *fakePublisher) PublishMsgs(_ context.Context, msgs []*nats.Msg) []mq.PublishResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]mq.PublishResult, len(msgs))
	for i, m := range msgs {
		if strings.Contains(m.Subject, "fail") {
			out[i].Err = errors.New("stream 已满")
			continue
		}
		if strings.Contains(m.Subject, "huge") {
			out[i].Err = fmt.Errorf("mq: 异步发布到 %s: %w", m.Subject, nats.ErrMaxPayload)
			continue
		}
		dup := false
		for _, prev := range p.msgs {
			dup = dup || prev.Header.Get(mq.HeaderMsgID) == m.Header.Get(mq.HeaderMsgID)
		}
		out[i].Ack.Duplicate = dup
		p.msgs = append(p.msgs, m)
	}
	return out
}

func (p *fakePublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.msgs)
}

// fakeElector 立即当选，FencingToken 的结果可控制。
type fakeElector struct {
	mu       sync.Mutex
	fenceErr error
	fences   int
}

func (e *fakeElector) Run(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func (e *fakeElector) FencingToken(context.Context) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.fences++
	return uint64(e.fences), e.fenceErr
}

func (e *fakeElector) setErr(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.fenceErr = err
}

func newTestRelay(t *testing.T, st *memStore, pub Publisher, el Elector, cfg RelayConfig) (*Relay, *mq.Metrics) {
	t.Helper()
	m := mq.NewMetrics(prometheus.NewRegistry())
	r, err := NewRelay(placeholderDB, pub, el, "device", cfg, WithLogger(quiet()), WithMetrics(m), WithClock(clock.Real()))
	require.NoError(t, err)
	r.store = st
	return r, m
}

// placeholderDB 只用于满足 NewRelay 的非空校验，测试中 store 会被替换。
var placeholderDB = &gorm.DB{}

// runRelay 在后台运行 relay；返回的 wait 等待 Run 返回并给出结果（可重复调用）。
func runRelay(t *testing.T, r *Relay) (cancel func(), wait func() error) {
	t.Helper()
	ctx, cancelFn := context.WithCancel(context.Background())
	ch := make(chan struct{})
	var runErr error
	go func() {
		runErr = r.Run(ctx)
		close(ch)
	}()
	t.Cleanup(func() {
		cancelFn()
		<-ch
	})
	return cancelFn, func() error { <-ch; return runErr }
}

func TestRelayPublishesAndBacksOff(t *testing.T) {
	t.Parallel()
	st := newMemStore()
	for range 5 {
		st.add("dom.device.device.deleted")
	}
	failID := st.add("dom.device.fail.deleted")
	pub := &fakePublisher{}
	el := &fakeElector{}
	r, m := newTestRelay(t, st, pub, el, RelayConfig{
		BatchSize: 2, PollInterval: 5 * time.Millisecond, MaxIdleInterval: 20 * time.Millisecond,
		CleanupInterval: 10 * time.Millisecond, StatsInterval: 10 * time.Millisecond,
		RetryBase: 5 * time.Millisecond, RetryMax: 20 * time.Millisecond,
	})
	st.purgeLeft["outbox"] = 2500
	st.purgeLeft["inbox"] = 10
	runRelay(t, r)

	require.Eventually(t, func() bool { return st.published() == 5 }, 5*time.Second, 5*time.Millisecond)
	for _, msg := range pub.msgs {
		assert.Equal(t, msg.Header.Get(mq.HeaderID), msg.Header.Get(mq.HeaderMsgID), "Nats-Msg-Id 等于记录 ID")
	}
	// 发布失败的记录保留并累计 attempts，稍后重试。
	require.Eventually(t, func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.recs[failID].attempts >= 2 && st.recs[failID].lastErr != "" && !st.recs[failID].dead
	}, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(m.OutboxPending("device")) == 1 && testutil.ToFloat64(m.OutboxLag("device")) > 0
	}, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.purgeLeft["outbox"] == 0 && st.purgeLeft["inbox"] == 0
	}, 5*time.Second, 5*time.Millisecond, "分批清理直到不足一批")
	assert.InDelta(t, 5, testutil.ToFloat64(m.OutboxRelayed("device", "published")), 0)
	assert.GreaterOrEqual(t, testutil.ToFloat64(m.OutboxRelayed("device", "failed")), 2.0)
}

func TestRelayFencingAndErrors(t *testing.T) {
	t.Parallel()
	st := newMemStore()
	st.add("dom.a.b.c")
	pub := &fakePublisher{}
	el := &fakeElector{fenceErr: errors.New("租约已失效")}
	r, m := newTestRelay(t, st, pub, el, RelayConfig{
		PollInterval: time.Millisecond, MaxIdleInterval: 2 * time.Millisecond,
		CleanupInterval: time.Millisecond, StatsInterval: time.Millisecond,
	})
	st.statsErr = errors.New("db down")
	st.purgeErr = errors.New("db down")
	cancel, wait := runRelay(t, r)
	require.Eventually(t, func() bool {
		el.mu.Lock()
		defer el.mu.Unlock()
		return el.fences >= 3
	}, 5*time.Second, time.Millisecond)
	assert.Zero(t, pub.count(), "租约校验失败时不得发布")

	el.setErr(nil)
	st.mu.Lock()
	st.claimErr = errors.New("db down")
	st.mu.Unlock()
	require.Eventually(t, func() bool {
		el.mu.Lock()
		defer el.mu.Unlock()
		return el.fences >= 6
	}, 5*time.Second, time.Millisecond)
	assert.Zero(t, pub.count())

	st.mu.Lock()
	st.claimErr = nil
	st.mu.Unlock()
	require.Eventually(t, func() bool { return pub.count() == 1 }, 5*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, wait())
	assert.Zero(t, testutil.ToFloat64(m.OutboxPending("device")), "不再是 leader 时清零积压指标")
}

func TestRelayNextInterval(t *testing.T) {
	t.Parallel()
	r := &Relay{cfg: RelayConfig{PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond}}
	tests := []struct {
		cur  time.Duration
		res  stepResult
		want time.Duration
	}{
		{10 * time.Millisecond, stepFull, 0},
		{40 * time.Millisecond, stepPartial, 10 * time.Millisecond},
		{0, stepIdle, 20 * time.Millisecond},
		{20 * time.Millisecond, stepIdle, 40 * time.Millisecond},
		{40 * time.Millisecond, stepFailed, 50 * time.Millisecond},
		{50 * time.Millisecond, stepFailed, 50 * time.Millisecond},
		{10 * time.Millisecond, stepResult(99), 10 * time.Millisecond},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, r.next(tt.cur, tt.res))
	}
}

func TestRelayConfigAndConstructor(t *testing.T) {
	t.Parallel()
	require.NoError(t, RelayConfig{}.Validate())
	require.ErrorContains(t, RelayConfig{PollInterval: -time.Second}.Validate(), "poll_interval")
	require.ErrorContains(t, RelayConfig{RetryBase: time.Minute, RetryMax: time.Second}.Validate(), "retry_max")
	require.ErrorContains(t, RelayConfig{MaxAttempts: -1}.Validate(), "max_attempts")
	require.ErrorContains(t, RelayConfig{PollInterval: time.Minute, MaxIdleInterval: time.Second}.Validate(), "max_idle_interval")
	def := RelayConfig{}.withDefaults()
	assert.Equal(t, DefaultBatchSize, def.BatchSize)
	assert.Equal(t, DefaultRetention, def.Retention)
	assert.Equal(t, DefaultInboxRetention, def.InboxRetention)
	assert.Equal(t, DefaultRetryBase, def.RetryBase)
	assert.Equal(t, DefaultRetryMax, def.RetryMax)
	assert.Zero(t, def.MaxAttempts, "默认不因次数隔离")

	_, err := NewRelay(nil, &fakePublisher{}, &fakeElector{}, "device", RelayConfig{})
	require.Error(t, err)
	_, err = NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, "device", RelayConfig{PollInterval: -1})
	require.Error(t, err)
	r, err := NewRelay(placeholderDB, &fakePublisher{}, &fakeElector{}, "device", RelayConfig{InboxRetention: -1})
	require.NoError(t, err)
	assert.Equal(t, "outbox-relay", r.Name())
	assert.NotNil(t, r.metrics)

	// 关闭 inbox 清理时只清理 outbox。
	st := newMemStore()
	r.store = st
	r.cleanup(t.Context())
	assert.Equal(t, 1, st.purged["outbox"])
	assert.Zero(t, st.purged["inbox"])
}

func TestRelayRunPropagatesElectorError(t *testing.T) {
	t.Parallel()
	r, err := NewRelay(placeholderDB, &fakePublisher{}, errElector{}, "device", RelayConfig{})
	require.NoError(t, err)
	require.ErrorContains(t, r.Run(t.Context()), "boom")
}

type errElector struct{}

func (errElector) Run(context.Context, func(context.Context) error) error { return errors.New("boom") }
func (errElector) FencingToken(context.Context) (uint64, error)           { return 0, nil }

// TestRelayPoisonRecordsDoNotBlock 是回归测试：队头堆积超过一批的持续失败记录时，后续记录仍能及时发布。
func TestRelayPoisonRecordsDoNotBlock(t *testing.T) {
	t.Parallel()
	st := newMemStore()
	poison := make([]uuid.UUID, 0, 3)
	for range 3 {
		poison = append(poison, st.add("dom.device.fail.deleted")) // UUIDv7：排在后续记录之前
	}
	for range 4 {
		st.add("dom.device.device.deleted")
	}
	pub := &fakePublisher{}
	r, m := newTestRelay(t, st, pub, &fakeElector{}, RelayConfig{
		BatchSize: 2, PollInterval: 5 * time.Millisecond, MaxIdleInterval: 20 * time.Millisecond,
		StatsInterval: 10 * time.Millisecond, RetryBase: time.Hour, RetryMax: time.Hour,
	})
	runRelay(t, r)
	require.Eventually(t, func() bool { return st.published() == 4 }, 5*time.Second, 5*time.Millisecond)
	for _, id := range poison {
		rec := st.rec(id)
		assert.Equal(t, 1, rec.attempts, "失败的记录进入退避期，不再占用批次")
		assert.False(t, rec.dead, "暂时性错误不隔离")
	}
	require.Eventually(t, func() bool { return testutil.ToFloat64(m.OutboxPending("device")) == 3 },
		5*time.Second, 5*time.Millisecond)
}

func TestRelayQuarantine(t *testing.T) {
	t.Parallel()
	st := newMemStore()
	huge := st.add("dom.device.huge.deleted")
	flaky := st.add("dom.device.fail.deleted")
	bad := st.add("dom.device.device.deleted")
	st.recs[bad].bad = fmt.Errorf("%w: 解析消息头", errBadRecord)
	ok := st.add("dom.device.device.deleted")
	pub := &fakePublisher{}
	r, m := newTestRelay(t, st, pub, &fakeElector{}, RelayConfig{
		PollInterval: 5 * time.Millisecond, MaxIdleInterval: 20 * time.Millisecond,
		StatsInterval: 10 * time.Millisecond, RetryBase: time.Millisecond, RetryMax: 2 * time.Millisecond,
		MaxAttempts: 3,
	})
	runRelay(t, r)
	require.Eventually(t, func() bool { return st.rec(flaky).dead }, 5*time.Second, time.Millisecond)
	assert.Equal(t, 3, st.rec(flaky).attempts, "达到 MaxAttempts 后隔离")
	for _, id := range []uuid.UUID{huge, bad} {
		assert.True(t, st.rec(id).dead, "永久错误立即隔离")
		assert.Equal(t, 1, st.rec(id).attempts)
	}
	assert.True(t, st.rec(ok).published)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(m.OutboxDead("device")) == 3 && testutil.ToFloat64(m.OutboxPending("device")) == 0 &&
			testutil.ToFloat64(m.OutboxLag("device")) == 0
	}, 5*time.Second, 5*time.Millisecond, "被隔离的记录单独计数，不计入积压与延迟")
	assert.InDelta(t, 3, testutil.ToFloat64(m.OutboxRelayed("device", "dead")), 0)
	assert.InDelta(t, 2, testutil.ToFloat64(m.OutboxRelayed("device", "failed")), 0)
}

func TestRelayStepResult(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		subjects []string
		want     stepResult
	}{
		{"整批暂时性失败时退避轮询", []string{"dom.a.fail.c", "dom.a.fail.c"}, stepFailed},
		{"部分失败不退避轮询", []string{"dom.a.fail.c", "dom.a.b.c"}, stepFull},
		{"被隔离的记录不算失败", []string{"dom.a.huge.c"}, stepPartial},
		{"空闲", nil, stepIdle},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			st := newMemStore()
			for _, s := range tt.subjects {
				st.add(s)
			}
			r, _ := newTestRelay(t, st, &fakePublisher{}, &fakeElector{}, RelayConfig{BatchSize: 2})
			assert.Equal(t, tt.want, r.step(t.Context()))
		})
	}
}

func TestRelayRetryDelayAndPermanent(t *testing.T) {
	t.Parallel()
	r := &Relay{cfg: RelayConfig{RetryBase: time.Second, RetryMax: 30 * time.Second}}
	for attempts, want := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 6: 30 * time.Second, 100: 30 * time.Second,
	} {
		assert.Equal(t, want, r.retryDelay(attempts), "第 %d 次失败", attempts)
	}
	tests := []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("x: %w", mq.ErrInvalidEvent), true},
		{fmt.Errorf("x: %w", nats.ErrMaxPayload), true},
		{errBadRecord, true},
		{&jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamMessageExceedsMaximum}, true},
		{&jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamNotFound}, false},
		{jetstream.ErrNoStreamResponse, false},
		{context.DeadlineExceeded, false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, permanent(tt.err), "%v", tt.err)
	}
}
