package biz

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

type jobs struct {
	Platform
	pending     Pending
	intents     []Intent
	resolutions []Resolution
	tenants     []uuid.UUID
	filters     []IntentFilter
	markers     []int
	marked      []bool
	repairs     []string
	rows        []Command
	failure     error
	rebuildOK   bool
	quota       uuid.UUID
	quotaHits   int
}

func (j *jobs) Unready(context.Context) ([]int, error) { return j.markers, nil }
func (j *jobs) Mark(_ context.Context, _ []int, _ uuid.UUID, ready bool) error {
	j.marked = append(j.marked, ready)
	return nil
}
func (j *jobs) QuotaExceeded()                                         { j.quotaHits++ }
func (j *jobs) Rebuilt(_ string, ok bool)                              { j.rebuildOK = ok }
func (j *jobs) MarkersMissing(int)                                     {}
func (j *jobs) Repaired(kind string)                                   { j.repairs = append(j.repairs, kind) }
func (j *jobs) QueuePage(context.Context, Ref, int) ([]Command, error) { return j.rows, j.failure }
func (j *jobs) RepairTrigger(context.Context, Command, time.Time, time.Time) (bool, error) {
	return true, nil
}

func (j *jobs) Scan(context.Context, string, Pending, time.Time, time.Time, int) ([]Pending, error) {
	return []Pending{j.pending}, nil
}
func (j *jobs) Purge(context.Context, time.Time, int) (int64, error) { return 12, nil }
func (j *jobs) DueIntents(_ context.Context, filter IntentFilter) ([]Intent, error) {
	j.filters = append(j.filters, filter)
	if filter.TenantID != uuid.Nil {
		return []Intent{{Kind: TimerRetry, TenantID: filter.TenantID, Version: 1}}, nil
	}
	return j.intents, nil
}

func (j *jobs) RetryTenants(context.Context, time.Time, uuid.UUID, int) ([]uuid.UUID, error) {
	return j.tenants, nil
}

func (j *jobs) ResolveIntents(_ context.Context, items []Resolution) error {
	j.resolutions = append(j.resolutions, items...)
	return nil
}

func (j *jobs) Apply(_ context.Context, items []Intent) ([]TimerResult, error) {
	replies := make([]TimerResult, len(items))
	for i := range items {
		if items[i].TenantID == j.quota && !items[i].Cancel {
			replies[i] = TimerQuota
		}
	}
	return replies, j.failure
}

func maintenance(t *testing.T) (*Maintenance, *fixture, *jobs) {
	t.Helper()
	f, j := newFixture(t), &jobs{}
	f.Scheduler = j
	return &Maintenance{
		UseCase: f.UseCase, Platform: j, Observer: j, Markers: j, Guard: func(ctx context.Context) error { return ctx.Err() },
		Grace: time.Minute, ReconcileInterval: time.Hour, DevicesPerSecond: 64, RedispatchRate: 64, IntentBatch: 2, RetryRate: 200,
	}, f, j
}

func TestRepairAndGeneration(t *testing.T) {
	m, f, j := maintenance(t)
	c := sample(f.clk.Now(), Async, Queued)
	j.markers = []int{1, 2, 3}
	j.rows = []Command{c}
	j.failure = ErrUnavailable
	_, missing, err := m.Rebuild(t.Context())
	require.ErrorIs(t, err, ErrUnavailable)
	require.True(t, missing)
	require.Equal(t, []bool{false}, j.marked)
	require.False(t, j.rebuildOK)
	j.failure = nil
	f.clk.Advance(4 * time.Minute)
	w, missing, err := m.Rebuild(t.Context())
	require.NoError(t, err)
	require.True(t, missing)
	require.True(t, j.rebuildOK)
	require.Equal(t, int64(1), w.Processed)
	require.Equal(t, []bool{false, false, true}, j.marked)
	require.Equal(t, []string{"member", "trigger"}, j.repairs)
	j.markers = nil
	w, missing, err = m.Rebuild(t.Context())
	require.NoError(t, err)
	require.False(t, missing)
	require.Empty(t, w)
	m.Guard = func(context.Context) error { return context.Canceled }
	_, _, err = m.Rebuild(t.Context())
	require.ErrorIs(t, err, context.Canceled)
}

func TestBackoffIsolation(t *testing.T) {
	m, f, j := maintenance(t)
	good, bad := idgen.New(), idgen.New()
	j.quota = bad
	j.tenants = []uuid.UUID{bad, good}
	j.intents = []Intent{
		{TenantID: bad, Kind: TimerExpire, Cancel: true},
		{TenantID: bad, Kind: TimerExpire},
		{TenantID: good, Kind: TimerRPC},
	}
	w, err := m.Register(t.Context())
	require.NoError(t, err)
	require.Equal(t, Work{Processed: 2, Failed: 1}, w)
	require.Equal(t, 1, j.quotaHits)
	require.Equal(t, f.clk.Now().Add(time.Minute), j.resolutions[0].RetryAt)
	require.True(t, j.resolutions[2].Cancel)
	w, err = m.RegisterRetries(t.Context())
	require.NoError(t, err)
	require.Equal(t, Work{Processed: 1}, w)
	require.Equal(t, good, j.filters[1].TenantID)
	require.Equal(t, 200, j.filters[1].Limit)
	f.clk.Advance(time.Minute)
	j.quota = uuid.Nil
	w, err = m.RegisterRetries(t.Context())
	require.NoError(t, err)
	require.Equal(t, Work{Processed: 2}, w)
	require.Empty(t, m.quotas.paused(f.clk.Now()))
	j.failure = &InvalidTimer{Index: 0}
	w, err = m.RegisterRetries(t.Context())
	require.NoError(t, err)
	require.Equal(t, Work{Failed: 1}, w)
	require.True(t, j.resolutions[len(j.resolutions)-1].Quarantine)
	j.failure = ErrTimeout
	w, err = m.RegisterRetries(t.Context())
	require.NoError(t, err)
	require.Equal(t, Work{Failed: 2}, w)
	require.Equal(t, f.clk.Now().Add(time.Second), j.resolutions[len(j.resolutions)-1].RetryAt)
}

func TestSweepAndFire(t *testing.T) {
	m, f, j := maintenance(t)
	f.store.row = sample(f.clk.Now(), Async, Created)
	j.pending = Pending{Ref: f.store.row.Ref, Mode: Async}
	w, err := m.Sweep(t.Context(), SweepCreated)
	require.NoError(t, err)
	require.Equal(t, int64(1), w.Processed)
	require.Equal(t, Sent, f.store.row.State)
	f.clk.Advance(time.Hour)
	_, err = m.Sweep(t.Context(), SweepDeadline)
	require.NoError(t, err)
	require.Equal(t, Expired, f.store.row.State)
	_, err = m.Sweep(t.Context(), SweepBroadcast)
	require.NoError(t, err)
	require.Equal(t, "unknown", f.metrics.result)
	w, err = m.Sweep(t.Context(), SweepRequests)
	require.NoError(t, err)
	require.Equal(t, int64(12), w.Processed)
	known, err := f.Fire(t.Context(), Intent{Kind: "future"})
	require.NoError(t, err)
	require.False(t, known)
	for _, bad := range []Intent{
		{Kind: TimerRPC, Key: "invalid"},
		{Kind: TimerExpire, Key: idgen.NewString(), Version: 1},
		{Kind: TimerRetry, Key: idgen.NewString()},
		{Kind: TimerResend, Key: idgen.NewString() + ".bad", Version: 1},
	} {
		known, err = f.Fire(t.Context(), bad)
		require.ErrorIs(t, err, ErrBadTimer)
		require.True(t, known)
	}
}

func TestRebuildDoesNotRestoreEvictedCommand(t *testing.T) {
	m, f, j := maintenance(t)
	old := sample(f.clk.Now(), Async, Queued)
	newer := old
	newer.ID = idgen.NewV7At(f.clk.Now().Add(time.Second))
	// 平台扫描先读到两条，随后旧指令已在 PG 内淘汰并出队。
	j.rows = []Command{old, newer}
	f.store.stale = old.ID
	j.markers = []int{42}
	f.clk.Advance(4 * time.Minute)
	w, missing, err := m.Rebuild(t.Context())
	require.NoError(t, err)
	require.True(t, missing)
	require.Equal(t, int64(2), w.Processed)
	require.Equal(t, []uuid.UUID{newer.ID}, f.queue.entries)
	require.Equal(t, []string{"member", "trigger"}, j.repairs)
	require.Equal(t, []bool{false, true}, j.marked)
}

// 补发写出后没有记下结果、设备随后离线时，没有定时器也没有新会话。周期核对在期满后登记终结，不要求设备在线。
func TestRepairUnresolvedService(t *testing.T) {
	m, f, j := maintenance(t)
	f.session = Session{}
	c := sample(f.clk.Now(), Async, Queued)
	c.Type, c.Method, c.UnconfirmedAt, c.Attempts = Invoke, serviceMethod+"reboot", f.clk.Now(), 1
	j.rows = []Command{c}
	rebuild := func() {
		_, _, err := m.Rebuild(t.Context())
		require.NoError(t, err)
		m.lastRebuild = time.Time{}
	}
	f.clk.Advance(dedup - time.Microsecond)
	rebuild()
	require.Equal(t, []string{"member"}, j.repairs)
	f.clk.Advance(time.Microsecond)
	rebuild()
	require.Equal(t, []string{"member", "trigger"}, j.repairs)
	f.store.row = c
	timer := Intent{TenantID: c.TenantID, Kind: TimerRetry, Key: c.ID.String(), Version: c.Attempts}
	_, err := f.Fire(t.Context(), timer)
	require.NoError(t, err)
	require.Equal(t, Failed, f.store.row.State)
	require.Equal(t, ErrUnknown.Reason(), f.store.row.ErrorReason)
}
