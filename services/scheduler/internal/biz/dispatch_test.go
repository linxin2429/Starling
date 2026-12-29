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
	changed                      map[uuid.UUID]bool
	pgOffset                     time.Duration
	ackDelay                     time.Duration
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
	trimmed                      time.Time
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

func (f *dispatchProbe) ListDue(_ context.Context, _ int, cutoff time.Time, after Cursor, limit int) (DuePage, error) {
	f.scans = append(f.scans, f.c.Now())
	page := DuePage{Cutoff: cutoff}
	if after.ID == uuid.Nil {
		page.LocalCutoff = f.c.Now()
		page.Cutoff = page.LocalCutoff.Add(f.pgOffset)
	}
	for _, row := range f.due {
		if row.FireAt.After(after.FireAt) && !row.FireAt.After(page.Cutoff) {
			page.Candidates++
			page.Last = Cursor{FireAt: row.FireAt, ID: row.ID}
			if !f.changed[row.ID] {
				page.Rows = append(page.Rows, row)
			}
		}
		if page.Candidates == limit {
			break
		}
	}
	return page, f.err("read")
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
	if f.ackDelay > 0 {
		f.c.Advance(f.ackDelay)
	}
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

func (f *dispatchProbe) Trim(_ context.Context, _ int, cutoff time.Time) error {
	f.trims++
	f.trimmed = cutoff
	return f.err("trim")
}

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

func TestDispatchChangedCandidates(t *testing.T) {
	d, f := newDispatchFixture()
	f.appendDue(5)
	// 第一页末项被替换，第二页整页失效，两个稳定候选都必须在本轮投递。
	a, b, c, e, last := f.due[0], f.due[1], f.due[2], f.due[3], f.due[4]
	f.changed = map[uuid.UUID]bool{b.ID: true, c.ID: true, e.ID: true}
	start := f.c.Now().Add(-time.Hour)
	f.watermark = start
	require.NoError(t, d.scan(t.Context(), &sweep{lease: f, stats: &ShardStats{}}))
	require.Equal(t, []uuid.UUID{a.FireID, last.FireID}, f.sent)
	require.Len(t, f.scans, 3)
	require.Equal(t, 2, f.checks)
	require.Equal(t, start, f.watermark)
	require.Zero(t, f.trims)

	f.changed = nil
	require.NoError(t, d.scan(t.Context(), &sweep{lease: f, stats: &ShardStats{}}))
	require.Equal(t, []uuid.UUID{b.FireID, c.FireID, e.FireID}, f.sent[2:])
	require.Equal(t, f.c.Now(), f.watermark)
	require.Equal(t, 1, f.trims)
}

func TestDispatchUsesDatabaseTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, f := newDispatchFixture()
		f.pgOffset = 2 * time.Minute
		due := f.c.Now().Add(f.pgOffset + 250*time.Millisecond)
		f.due = []*Timer{{ID: idgen.New(), FireID: idgen.New(), FireAt: due}}
		stop := runDispatcher(t, d, f)
		require.Equal(t, f.c.Now().Add(f.pgOffset), f.trimmed)
		f.advance(249 * time.Millisecond)
		require.Empty(t, f.sent)
		f.advance(time.Millisecond)
		require.Equal(t, due, f.trimmed)
		require.Equal(t, f.c.Now(), f.watermark)
		require.Len(t, f.sent, 1)
		require.Equal(t, ShardStats{Fired: 1}, stop())
	})
}

func TestDispatchWatermarkClockSkew(t *testing.T) {
	for _, skew := range []time.Duration{-2 * time.Minute, 2 * time.Minute} {
		t.Run(skew.String(), func(t *testing.T) {
			d, f := newDispatchFixture()
			f.pgOffset = skew
			scan := func() error { return d.scan(t.Context(), &sweep{lease: f, stats: &ShardStats{}}) }
			require.NoError(t, scan())
			require.Equal(t, f.c.Now().Add(skew), f.trimmed)
			f.broken = "read"
			for i := range 2 {
				f.c.Advance(time.Minute)
				require.Error(t, scan())
				require.Equal(t, time.Duration(i+1)*time.Minute, max(0, f.c.Now().Sub(f.watermark)))
			}
			require.Equal(t, 1, f.trims)
			f.broken = ""
			require.NoError(t, scan())
			require.Equal(t, f.c.Now(), f.watermark)
		})
	}
}

func TestDispatchDelayAfterSlotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, f := newDispatchFixture()
		start := f.c.Now()
		f.ackDelay = 100 * time.Millisecond
		for _, offset := range []time.Duration{1900, 1940, 1980} {
			f.due = append(f.due, &Timer{
				ID: idgen.New(), FireID: idgen.New(), ScheduledAt: start.Add(-time.Hour),
				FireAt: start.Add(offset * time.Millisecond),
			})
		}
		// 独占唯一的投递槽，确保本轮已经开始但尚未读取主库时刻。
		d.slots <- struct{}{}
		done := make(chan error, 1)
		go func() { done <- d.scan(t.Context(), &sweep{lease: f, stats: &ShardStats{}}) }()
		synctest.Wait()
		f.c.Advance(2 * time.Second)
		<-d.slots
		require.NoError(t, <-done)
		require.Equal(t, []time.Duration{
			200 * time.Millisecond, 160 * time.Millisecond, 220 * time.Millisecond,
		}, f.delays)
		require.Equal(t, start, f.watermark)
		require.Equal(t, start.Add(2*time.Second), f.trimmed)
	})
}

func TestDispatchDueTimeClockSkew(t *testing.T) {
	for _, skew := range []time.Duration{-2 * time.Minute, 2 * time.Minute} {
		t.Run(skew.String(), func(t *testing.T) {
			d, f := newDispatchFixture()
			f.pgOffset = skew
			// 第一条是刚登记的过期任务，第二条按计划迟到了 15 秒。
			start := f.c.Now()
			cutoff := start.Add(skew)
			f.due = []*Timer{
				{ID: idgen.New(), FireID: idgen.New(), FireAt: cutoff.Add(-time.Hour), ScheduledAt: start},
				{ID: idgen.New(), FireID: idgen.New(), FireAt: cutoff.Add(-15 * time.Second), ScheduledAt: start.Add(-time.Hour)},
			}
			f.fail, f.stale = f.due[0].FireID, f.due[1].ID
			require.NoError(t, d.scan(t.Context(), &sweep{lease: f, stats: &ShardStats{}}))
			require.Equal(t, start.Add(-15*time.Second), f.watermark)
			require.Equal(t, []time.Duration{15 * time.Second}, f.delays)
			require.Zero(t, f.trims)
			f.fail, f.stale = uuid.Nil, uuid.Nil
			f.c.Advance(time.Second)
			require.NoError(t, d.scan(t.Context(), &sweep{lease: f, stats: &ShardStats{}}))
			require.Equal(t, []time.Duration{time.Second, 16 * time.Second}, f.delays[1:])
			require.Equal(t, f.c.Now(), f.watermark)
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
