package biz_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 测试替身（TEST-22）：内存中的状态表、租户状态列表与指标记录。

// t0 是测试的起始时刻。
var t0 = time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)

// memState 是内存中的 Valkey 状态表：实现 StateReader、EpochStore、RevocationWriter 与 TenantStateStore。
type memState struct {
	mu       sync.Mutex
	clock    clock.Clock
	revoked  map[uuid.UUID]bool
	minUV    map[uuid.UUID]int64
	epoch    time.Time
	hasEpoch bool
	synced   bool
	gen      string
	genSeq   int
	tenants  map[uuid.UUID]biz.TenantEntry
	readErr  error
	writeErr error
	reads    int
	// forceUnsynced 使 ReadState 报告未同步而不影响重建写入（模拟重建完成后表随即被失效）。
	forceUnsynced bool
}

func newMemState(clk clock.Clock) *memState {
	return &memState{
		clock: clk, revoked: map[uuid.UUID]bool{}, minUV: map[uuid.UUID]int64{},
		tenants: map[uuid.UUID]biz.TenantEntry{},
	}
}

func (m *memState) ReadState(_ context.Context, q biz.StateQuery) (biz.StateSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	if m.readErr != nil {
		return biz.StateSnapshot{}, fmt.Errorf("%w: %w", biz.ErrStateUnavailable, m.readErr)
	}
	snap := biz.StateSnapshot{Synced: m.synced && !m.forceUnsynced, Tenants: map[uuid.UUID]biz.TenantEntry{}}
	if q.Session != nil {
		snap.SessionRevoked = m.revoked[q.Session.SessionID]
		snap.MinUserVersion = m.minUV[q.Session.UserID]
	}
	if q.Epoch {
		snap.Epoch, snap.EpochPresent = m.epoch, m.hasEpoch
	}
	for _, t := range q.Tenants {
		if e, ok := m.tenants[t]; ok {
			snap.Tenants[t] = e
		}
	}
	return snap, nil
}

func (m *memState) InitEpoch(context.Context) (time.Time, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return time.Time{}, false, m.writeErr
	}
	if m.hasEpoch {
		return m.epoch, false, nil
	}
	m.epoch, m.hasEpoch = m.clock.Now(), true
	return m.epoch, true, nil
}

func (m *memState) ResetEpoch(context.Context) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return time.Time{}, m.writeErr
	}
	m.epoch, m.hasEpoch = m.clock.Now(), true
	return m.epoch, nil
}

func (m *memState) ApplyRevocation(_ context.Context, r biz.Revocation, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return m.writeErr
	}
	for _, s := range r.SessionIDs {
		m.revoked[s] = true
	}
	if r.RefreshAllowed {
		m.minUV[r.UserID] = max(m.minUV[r.UserID], r.MinUserVersion)
	}
	return nil
}

func (m *memState) merge(rec biz.TenantRecord, maxJump int64) biz.MergeResult {
	cur, ok := m.tenants[rec.TenantID]
	switch {
	case ok && rec.Entry.Version <= cur.Version:
		return biz.MergeStale
	case maxJump > 0 && rec.Entry.Version > cur.Version+maxJump:
		return biz.MergeRejectedJump
	default:
		m.tenants[rec.TenantID] = rec.Entry
		return biz.MergeApplied
	}
}

func (m *memState) MergeEvent(_ context.Context, rec biz.TenantRecord, maxJump int64) (biz.MergeResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return 0, m.writeErr
	}
	return m.merge(rec, maxJump), nil
}

func (m *memState) BeginRebuild(context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return "", m.writeErr
	}
	if m.gen == "" {
		m.genSeq++
		m.gen = fmt.Sprintf("g%d", m.genSeq)
	}
	return m.gen, nil
}

func (m *memState) MergeRebuildPage(_ context.Context, recs []biz.TenantRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return m.writeErr
	}
	for _, r := range recs {
		m.merge(r, 0)
	}
	return nil
}

func (m *memState) FinishRebuild(_ context.Context, gen string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return false, m.writeErr
	}
	if m.gen != gen {
		return false, nil
	}
	m.synced = true
	return true, nil
}

func (m *memState) Invalidate(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return m.writeErr
	}
	m.synced, m.gen = false, ""
	return nil
}

// lose 模拟整张封禁哈希丢失（条目、_synced 与 _gen 一并消失）。
func (m *memState) lose() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenants, m.synced, m.gen = map[uuid.UUID]biz.TenantEntry{}, false, ""
}

func (m *memState) set(fn func(m *memState)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn(m)
}

func (m *memState) entry(t uuid.UUID) (biz.TenantEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.tenants[t]
	return e, ok
}

func (m *memState) isSynced() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.synced
}

// memSource 是内存中的 iam 租户状态列表：按 pageSize 分页，令牌为下一页的起始下标；hook 非空时先调用它。
type memSource struct {
	mu      sync.Mutex
	records []biz.TenantRecord
	calls   int
	hook    func(ctx context.Context, token string) error
}

func (s *memSource) ListTenantStates(ctx context.Context, token string, size int) (biz.TenantPage, error) {
	s.mu.Lock()
	s.calls++
	hook := s.hook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, token); err != nil {
			return biz.TenantPage{}, err
		}
	}
	s.mu.Lock()
	recs := slices.Clone(s.records)
	s.mu.Unlock()
	start := 0
	if token != "" {
		_, err := fmt.Sscanf(token, "p%d", &start)
		if err != nil {
			return biz.TenantPage{}, biz.ErrPageTokenInvalid
		}
	}
	end := min(start+size, len(recs))
	page := biz.TenantPage{Records: recs[start:end]}
	if end < len(recs) {
		page.NextPageToken = fmt.Sprintf("p%d", end)
	}
	return page, nil
}

func (s *memSource) set(fn func(s *memSource)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(s)
}

func (s *memSource) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// recMetrics 记录各项指标的调用次数（键形如 rebuild:startup:ok）。
type recMetrics struct {
	mu     sync.Mutex
	counts map[string]int
	lags   []float64
}

func newRecMetrics() *recMetrics { return &recMetrics{counts: map[string]int{}} }

func (r *recMetrics) inc(parts ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[strings.Join(parts, ":")]++
}

func (r *recMetrics) count(parts ...string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counts[strings.Join(parts, ":")]
}

func (r *recMetrics) RevocationEvent(kind, result string) { r.inc("revocation", kind, result) }
func (r *recMetrics) RevocationLag(s float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lags = append(r.lags, s)
}
func (r *recMetrics) EpochReset(reason string)    { r.inc("epoch", reason) }
func (r *recMetrics) TenantStateEvent(res string) { r.inc("tenant", res) }
func (r *recMetrics) TenantStateLag(s float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lags = append(r.lags, s)
}

func (r *recMetrics) TenantStateRebuild(trigger, result string, _ float64) {
	r.inc("rebuild", trigger, result)
}

func (r *recMetrics) DelegationAudit(ok bool) { r.inc("audit", fmt.Sprint(ok)) }

// stateEnv 是 Guard 与租户状态表的测试环境：Fake 时钟、内存状态表与列表，重建工作器在后台运行。
type stateEnv struct {
	clk     *clock.Fake
	state   *memState
	source  *memSource
	metrics *recMetrics
	tenants *biz.TenantStates
	epochs  *biz.Epochs
	guard   *biz.Guard
	cfg     biz.GuardConfig
}

func defaultGuardConfig() biz.GuardConfig {
	return biz.GuardConfig{
		EntryTTL: 20 * time.Minute, EpochSkew: 2 * time.Second, SignatureWindow: 5 * time.Minute,
		UnknownWait: time.Second,
	}
}

func newStateEnv(t *testing.T) *stateEnv {
	t.Helper()
	e := &stateEnv{
		clk: clock.NewFake(t0), source: &memSource{}, metrics: newRecMetrics(), cfg: defaultGuardConfig(),
	}
	e.state = newMemState(e.clk)
	var err error
	e.tenants, err = biz.NewTenantStates(e.state, e.source, e.state, e.metrics, e.clk,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		biz.TenantStateConfig{
			PageSize: 2, MinInterval: 5 * time.Second, MaxVersionJump: 1000, RetryBackoff: biz.DefaultRecoveryBackoff,
		})
	require.NoError(t, err)
	e.epochs, err = biz.NewEpochs(e.state, e.metrics)
	require.NoError(t, err)
	e.guard, err = biz.NewGuard(e.state, e.epochs, e.tenants, e.clk, e.cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = e.tenants.RunRebuilder(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return e
}

// syncedWith 把表置为已同步并写入租户条目。
func (e *stateEnv) syncedWith(entries map[uuid.UUID]biz.TenantEntry) {
	e.state.set(func(m *memState) {
		m.synced, m.gen = true, "g0"
		maps.Copy(m.tenants, entries)
	})
}

// waitTimers 等待 Fake 时钟上至少有 n 个定时器（被测协程已进入等待）。
func (e *stateEnv) waitTimers(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return e.clk.Waiters() >= n }, 5*time.Second, time.Millisecond)
}

// waitRebuilds 等待 trigger、result 的重建计数达到 n（工作器在后台执行重建）。
func (e *stateEnv) waitRebuilds(t *testing.T, trigger, result string, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return e.metrics.count("rebuild", trigger, result) >= n }, 5*time.Second,
		time.Millisecond)
}

func active(v int64) biz.TenantEntry { return biz.TenantEntry{Status: biz.TenantActive, Version: v} }

func disabled(v int64) biz.TenantEntry {
	return biz.TenantEntry{Status: biz.TenantDisabled, Version: v}
}
