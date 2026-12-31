package job

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestRateBound(t *testing.T) {
	rng := rand.New(rand.NewPCG(61, 71))
	for _, rate := range []int64{1, 16, 1000, 10000, 9973} {
		j := running(Message)
		j.RatePerMinute = rate
		now := time.Unix(100, 0)
		p := Progress{Round: 1, Ready: 1000000}
		// J2 等价于任意起点前的累计值减去线性额度，再加本段突发上限。
		// 每个终点只需比较此前最小的差，避免枚举所有起止点。
		var count, floor int64
		start := now
		for i := range 2000 {
			now = now.Add(time.Duration(200+rng.IntN(29801)) * time.Millisecond)
			if i%100 == 0 {
				saved := j.RolloutTAT
				j = running(Message)
				j.RatePerMinute, j.RolloutTAT = rate, saved
				require.True(t, j.RolloutTAT.IsZero() || j.RolloutTAT.Nanosecond()%1000 == 0)
			}
			b := j.Budget(now, p, 200, 200)
			available := b.Limit(Ready)
			require.LessOrEqual(t, available, int64(200))
			floor = min(floor, count*60000-rate*now.Sub(start).Milliseconds())
			for range available {
				e := NewExecution(now, Message, true)
				if _, ok := b.Claim(&e, uuid.UUID{1}, uuid.Nil, 0); !ok {
					t.Fatal("有额度时无法占用")
				}
				count++
			}
			require.Zero(t, b.Limit(Ready))
			require.LessOrEqual(t, count*60000-rate*now.Sub(start).Milliseconds()-floor, rate*2000+60000)
		}
		require.Positive(t, count)
	}
}

func TestBucket(t *testing.T) {
	now := time.Unix(100, 0)
	b := NewBucket(now, 3600)
	demand := []int64{0, 1, 100, 100}
	require.Equal(t, []int64{0, 0, 0, 0}, b.Allocate(now, demand))
	require.Nil(t, b.Allocate(now, nil))
	require.Equal(t, []int64{0, 1, 44, 15}, b.Allocate(now.Add(30*time.Second), demand))
	require.Equal(t, []int64{0, 1, 3, 2}, b.Allocate(now.Add(30100*time.Millisecond), demand))
	b = NewBucket(now, 60)
	require.Equal(t, []int64{0, 0, 0, 0}, b.Allocate(now.Add(500*time.Millisecond), demand))
	require.Equal(t, []int64{0, 1, 0, 0}, b.Allocate(now.Add(time.Second), demand))
}

func TestQuota(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	j.MaxInFlight = 2
	j.Stages = []Stage{{Count: 2}}
	p := Progress{Round: 1, Released: 2, Ready: 100000, Retrying: 1, InProgress: 1}
	b := j.Budget(now, p, 10, 10)
	require.Zero(t, b.Limit(Ready))
	require.Equal(t, int64(1), b.Limit(Retrying))
	e := Execution{State: Retrying, StageIndex: new(int), Attempt: 1}
	gw := uuid.UUID{3}
	_, ok := b.Claim(&e, uuid.UUID{1}, gw, 16)
	require.False(t, ok)
	require.True(t, e.NextAt.Equal(now.Add(30*time.Second)))
	_, ok = b.Claim(&e, uuid.UUID{1}, gw, 15)
	require.False(t, ok)
	require.True(t, j.RolloutTAT.IsZero())
	now = e.NextAt
	b = j.Budget(now, p, 1, 10)
	_, ok = b.Claim(&e, uuid.UUID{1}, gw, 15)
	require.True(t, ok)
	require.Equal(t, gw, e.GatewayID)
	require.Zero(t, b.Limit(Retrying))
	require.Equal(t, 2, e.Attempt)
	require.Zero(t, j.Budget(now, Progress{Round: 1, Releasing: 1, InProgress: 1}, 10, 10).Limit(Ready))
}

func TestStaleBudget(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	b := j.Budget(now, Progress{Round: 1, Ready: 1}, 10, 10)
	e := NewExecution(now, Message, true)
	require.NoError(t, j.Pause(User, ""))
	_, ok := b.Claim(&e, uuid.UUID{1}, uuid.Nil, 0)
	require.False(t, ok)
	require.NoError(t, j.Resume(now, Authorizer{ID: uuid.UUID{1}}, false))
	_, ok = b.Claim(&e, uuid.UUID{1}, uuid.Nil, 0)
	require.False(t, ok)
	require.True(t, j.RolloutTAT.IsZero())
}

func closed(t *testing.T) *Window {
	t.Helper()
	w, err := NewWindow("UTC", nil, 60, 120)
	require.NoError(t, err)
	return w
}

func TestWindow(t *testing.T) {
	for _, tc := range []struct {
		zone     string
		day      time.Weekday
		from, to int
		at, want string
	}{
		{"UTC", time.Sunday, 1380, 60, "2026-03-09T00:59:59Z", "2026-03-09T00:59:59Z"},
		{"UTC", time.Sunday, 1380, 60, "2026-03-09T01:00:00Z", "2026-03-15T23:00:00Z"},
		{"Asia/Shanghai", time.Sunday, 30, 90, "2026-03-07T16:00:00Z", "2026-03-07T16:30:00Z"},
		{"America/New_York", time.Sunday, 150, 210, "2026-03-08T06:40:00Z", "2026-03-08T07:00:00Z"},
		{"America/New_York", time.Sunday, 130, 150, "2026-03-08T06:40:00Z", "2026-03-15T06:10:00Z"},
		{"America/New_York", time.Sunday, 75, 90, "2026-11-01T05:45:00Z", "2026-11-01T06:15:00Z"},
		{"America/New_York", time.Sunday, 75, 90, "2026-11-01T05:15:00Z", "2026-11-01T05:15:00Z"},
	} {
		at, err := time.Parse(time.RFC3339, tc.at)
		require.NoError(t, err)
		w, err := NewWindow(tc.zone, []time.Weekday{tc.day}, tc.from, tc.to)
		require.NoError(t, err)
		require.Equal(t, tc.at == tc.want, w.Open(at))
		next := w.NextOpen(at)
		require.Equal(t, tc.want, next.Format(time.RFC3339))
		require.True(t, w.Open(next))
	}
	_, err := NewWindow("Local", nil, 0, 1)
	require.Error(t, err)
	_, err = NewWindow("UTC", nil, 1, 1)
	require.Error(t, err)
	_, err = NewWindow("UTC", []time.Weekday{0, 0}, 1, 2)
	require.Error(t, err)
}

func TestLoopDelay(t *testing.T) {
	now := time.Unix(100, 0)
	j := running(Message)
	j.Window = closed(t)
	p := Progress{Round: 1, Releasing: 1}
	require.True(t, j.NextRun(now, p).Equal(now))
	require.Zero(t, j.IdleDelay(Running, time.Second, p))
	p.Releasing = 0
	require.True(t, j.NextRun(now, p).Equal(time.Unix(3600, 0)))
	var wait time.Duration
	for _, want := range []time.Duration{1, 2, 3, 3} {
		wait = j.IdleDelay(Running, wait, p)
		require.Equal(t, want*time.Second, wait)
	}
	j.EndAt = now.Add(time.Minute)
	require.True(t, j.NextRun(now, p).Equal(j.EndAt))
	j.State = Paused
	require.Zero(t, j.IdleDelay(Running, wait, p))
	require.Equal(t, 5*time.Second, j.IdleDelay(Paused, wait, p))
	j.State, j.StartAt = Scheduled, now.Add(10*time.Second)
	require.True(t, j.NextRun(now, p).Equal(j.StartAt))
}

// BenchmarkClaimBatch 以单次占用上限 200 台测量，无终端 I/O。
func BenchmarkClaimBatch(b *testing.B) {
	now := time.Unix(100, 0)
	p := Progress{Round: 1, Ready: 1000000}
	j := running(Message)
	j.RatePerMinute = 10000
	b.ReportAllocs()
	for b.Loop() {
		now = now.Add(2 * time.Second)
		q := j.Budget(now, p, 200, 200)
		for range 200 {
			e := NewExecution(now, Message, true)
			if _, ok := q.Claim(&e, uuid.UUID{1}, uuid.Nil, 0); !ok {
				b.Fatal("批量占用未完成")
			}
		}
	}
}
