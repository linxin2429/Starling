package biz

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type dispatchProbe struct {
	mu sync.Mutex
	TimerRepo
	NearIndex
	c                            *clock.Fake
	due                          []*Timer
	fail, stale                  uuid.UUID
	broken                       string
	sent                         []uuid.UUID
	scans                        []time.Time
	marks                        []FiredRef
	checks, reads, trims, counts int
	indexErr                     string
	hints                        []int
	degraded                     bool
	watermark                    time.Time
	results                      map[FiredResult]int
	delays                       []time.Duration
	pending                      int64
	purged                       []uuid.UUID
	expired                      []EndedRef
	lag                          time.Duration
}

func newDispatchFixture() (*Dispatcher, *dispatchProbe) {
	c := clock.NewFake(time.Unix(1700000000, 0).UTC())
	f := &dispatchProbe{c: c, results: map[FiredResult]int{}}
	return NewDispatcher(DispatchOptions{
		Clock: c, Metrics: f, Logger: slog.New(slog.DiscardHandler), Due: f, Publisher: f, Index: f, Repo: f, Tx: f,
		BatchSize: 2, Concurrency: 1, PublishTimeout: time.Second,
	}), f
}

func (f *dispatchProbe) appendDue(n int) {
	for i := range n {
		f.due = append(f.due, &Timer{
			ID: idgen.New(), FireID: idgen.New(), ScheduledAt: f.c.Now().Add(-time.Minute),
			FireAt: f.c.Now().Add(time.Duration(i-n) * time.Second),
		})
	}
}

func (f *dispatchProbe) err(s string) error {
	if f.broken == s {
		return errors.New(s)
	}
	return nil
}

func (f *dispatchProbe) Revision() uint64 { return 1 }

func (f *dispatchProbe) Verify(context.Context) error { f.checks++; return f.err("lease") }

func (f *dispatchProbe) ListDue(_ context.Context, _ int, cutoff time.Time, after Cursor, limit int) ([]*Timer, error) {
	f.scans = append(f.scans, f.c.Now())
	var rows []*Timer
	for _, row := range f.due {
		if row.FireAt.After(after.FireAt) && !row.FireAt.After(cutoff) {
			rows = append(rows, row)
		}
		if len(rows) == limit {
			break
		}
	}
	return rows, f.err("read")
}

func (f *dispatchProbe) NextFireTime(context.Context, int) (time.Time, bool, error) {
	if len(f.due) > 0 {
		return f.due[0].FireAt, true, f.err("next")
	}
	return time.Time{}, false, f.err("next")
}

func (f *dispatchProbe) MarkFired(_ context.Context, refs []FiredRef, _ time.Time) ([]uuid.UUID, error) {
	if err := f.err("mark"); err != nil {
		return nil, err
	}
	var marked []uuid.UUID
	for _, r := range refs {
		if r.ID == f.stale {
			continue
		}
		marked = append(marked, r.ID)
		f.marks = append(f.marks, r)
		f.due = slices.DeleteFunc(f.due, func(t *Timer) bool { return t.ID == r.ID })
	}
	return marked, nil
}

func (f *dispatchProbe) Publish(_ context.Context, ts []*Timer) []FireResult {
	if f.broken == "length" {
		return nil
	}
	results := make([]FireResult, len(ts))
	for i, t := range ts {
		results[i].Duplicate = slices.Contains(f.sent, t.FireID)
		f.sent = append(f.sent, t.FireID)
		if t.FireID == f.fail {
			results[i].Err = errors.New("publish")
		}
		if f.broken == "full" {
			results[i] = FireResult{Err: errors.New("full"), Unavailable: true}
		}
	}
	return results
}

func (f *dispatchProbe) CountPending(context.Context, int) (int64, error) {
	f.counts++
	return 42, f.err("count")
}

func (f *dispatchProbe) ListEnded(_ context.Context, _ int, _ time.Time, limit int) ([]EndedRef, error) {
	return f.expired[:min(limit, len(f.expired))], f.err("list")
}

func (f *dispatchProbe) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

func (f *dispatchProbe) DeleteEnded(_ context.Context, tenant uuid.UUID, ids []uuid.UUID, _ time.Time) (int64, error) {
	if err := f.err("delete"); err != nil {
		return 0, err
	}
	old := len(f.expired)
	f.expired = slices.DeleteFunc(f.expired, func(r EndedRef) bool {
		if r.TenantID != tenant || !slices.Contains(ids, r.ID) || r.ID == f.stale {
			return false
		}
		f.purged = append(f.purged, r.ID)
		return true
	})
	return int64(old - len(f.expired)), nil
}

func (f *dispatchProbe) Trim(context.Context, int, time.Time) error { f.trims++; return f.err("trim") }

func (f *dispatchProbe) Due(context.Context, []int, time.Time) ([]int, error) {
	f.reads++
	hints := f.hints
	f.hints = nil
	return hints, f.err("index")
}

func (f *dispatchProbe) Fired(r FiredResult, n int) { f.results[r] += n }

func (f *dispatchProbe) FireDelay(_ context.Context, d time.Duration) { f.delays = append(f.delays, d) }

func (f *dispatchProbe) Watermark(_ int, t time.Time) { f.watermark = t }

func (f *dispatchProbe) Pending(_ int, n int64) { f.pending = n }

func (f *dispatchProbe) PurgeLag(_ int, d time.Duration) { f.lag = d }

func (f *dispatchProbe) IndexDegraded(degraded bool) { f.degraded = degraded }

func (f *dispatchProbe) IndexError(op string) { f.mu.Lock(); defer f.mu.Unlock(); f.indexErr = op }

func (f *dispatchProbe) Forget(int) {}

func TestDispatchPagination(t *testing.T) {
	d, f := newDispatchFixture()
	f.appendDue(5)
	first, last := f.due[0], f.due[4]
	f.fail, f.stale = first.FireID, last.ID
	first.ScheduledAt = f.c.Now().Add(-2 * time.Second)
	r := &sweep{lease: f, cutoff: f.c.Now(), stats: &ShardStats{}}
	require.NoError(t, d.scan(t.Context(), r))
	require.Equal(t, first.ScheduledAt, f.watermark)
	require.Len(t, f.sent, 5)
	require.Equal(t, 3, f.checks)
	require.Len(t, f.marks, 3)
	require.Equal(t, ShardStats{Fired: 3, Failed: 1}, *r.stats)
	require.Equal(t, 1, f.results[FireStale])
	require.Zero(t, f.trims)
	f.fail, f.stale = uuid.Nil, uuid.Nil
	f.c.Advance(time.Second)
	r = &sweep{lease: f, cutoff: f.c.Now(), stats: &ShardStats{}}
	require.NoError(t, d.scan(t.Context(), r))
	require.Equal(t, 2, f.results[FireDuplicate])
	require.Equal(t, f.c.Now(), f.watermark)
	require.Equal(t, 1, f.trims)
	require.Equal(t, 3*time.Second, f.delays[4])
	require.Empty(t, f.due)
	require.Equal(t, first.FireID, f.sent[5])
}

func TestDispatchFailure(t *testing.T) {
	for _, broken := range []string{"lease", "read", "next", "length", "full", "mark", "trim"} {
		t.Run(broken, func(t *testing.T) {
			d, f := newDispatchFixture()
			f.appendDue(4)
			f.broken = broken
			r := &sweep{lease: f, cutoff: f.c.Now(), stats: &ShardStats{}}
			err := d.scan(t.Context(), r)
			if broken == "trim" {
				require.NoError(t, err)
				require.Equal(t, "trim", f.indexErr)
				return
			}
			require.Error(t, err)
			require.True(t, f.watermark.IsZero())
			require.Zero(t, f.trims)
			if broken != "next" {
				require.Len(t, f.due, 4)
			}
			if broken == "full" {
				require.Len(t, f.sent, 2)
			}
		})
	}
}

func runDispatcher(t *testing.T, d *Dispatcher, f *dispatchProbe) func() ShardStats {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan ShardStats, 1)
	exited := make(chan struct{})
	go func() { done <- d.Run(ctx, 0, f) }()
	go func() { defer close(exited); d.RunIndex(ctx) }()
	synctest.Wait()
	return func() ShardStats { cancel(); <-exited; return <-done }
}

func (f *dispatchProbe) advance(duration time.Duration) { f.c.Advance(duration); synctest.Wait() }

func TestDispatchWakeups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, f := newDispatchFixture()
		f.due = []*Timer{{ID: idgen.New(), FireID: idgen.New(), FireAt: f.c.Now().Add(250 * time.Millisecond)}}
		stop := runDispatcher(t, d, f)
		require.Len(t, f.scans, 1)
		require.Equal(t, int64(42), f.pending)
		f.hints = []int{0}
		f.advance(99 * time.Millisecond)
		require.Len(t, f.scans, 1)
		f.advance(time.Millisecond)
		require.Len(t, f.scans, 2)
		f.advance(150 * time.Millisecond)
		require.Len(t, f.scans, 3)
		require.Len(t, f.marks, 1)
		f.advance(time.Second)
		require.Len(t, f.scans, 4)
		f.broken = "index"
		f.advance(100 * time.Millisecond)
		require.True(t, f.degraded)
		require.Len(t, f.scans, 5)
		reads := f.reads
		f.advance(200 * time.Millisecond)
		require.Len(t, f.scans, 6)
		require.Equal(t, reads, f.reads)
		f.broken = ""
		for range 8 {
			f.advance(100 * time.Millisecond)
		}
		require.False(t, f.degraded)
		require.Equal(t, reads+1, f.reads)
		f.expired = []EndedRef{{ID: idgen.New(), TenantID: idgen.New(), EndedAt: f.c.Now().Add(-2 * Retention)}}
		f.advance(time.Minute)
		require.Equal(t, 2, f.counts)
		require.Equal(t, ShardStats{Fired: 1, Purged: 1}, stop())
	})
}

func TestVerifyFailureStaysInTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, f := newDispatchFixture()
		f.appendDue(1)
		fire := f.due[0].FireID
		f.broken = "lease"
		stop := runDispatcher(t, d, f)
		require.Equal(t, 1, f.checks)
		require.Empty(t, f.sent)
		f.hints = []int{0}
		f.advance(199 * time.Millisecond)
		require.Len(t, f.scans, 1)
		f.broken = "mark"
		f.advance(30 * time.Millisecond)
		require.Equal(t, []uuid.UUID{fire}, f.sent)
		f.advance(390 * time.Millisecond)
		require.Len(t, f.scans, 2)
		f.broken = ""
		f.advance(55 * time.Millisecond)
		require.Equal(t, []uuid.UUID{fire, fire}, f.sent)
		require.Equal(t, ShardStats{Fired: 1}, stop())
		require.LessOrEqual(t, backoff(100), 5*time.Second)
	})
}

func TestPurge(t *testing.T) {
	d, f := newDispatchFixture()
	now := f.c.Now()
	before := now.Add(-Retention)
	f.stale = idgen.New()
	f.expired = []EndedRef{
		{ID: f.stale, TenantID: idgen.New(), EndedAt: before.Add(-time.Minute)},
		{ID: idgen.New(), TenantID: idgen.New(), EndedAt: before.Add(-time.Second)},
	}
	for _, failure := range []string{"list", "delete"} {
		f.broken = failure
		_, err := d.purge(t.Context(), 0, before)
		require.Error(t, err)
	}
	f.broken = ""
	n, err := d.purge(t.Context(), 0, before)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	require.Equal(t, time.Minute, f.lag)
	f.stale = uuid.Nil
	_, err = d.purge(t.Context(), 0, before)
	require.NoError(t, err)
	require.Empty(t, f.expired)
	require.Zero(t, f.lag)
	_, err = d.purge(t.Context(), 0, before)
	require.NoError(t, err)
}
