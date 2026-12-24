package cmdlog

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type reader func(context.Context, Query) (map[uuid.UUID]int64, error)

func (r reader) Revisions(ctx context.Context, q Query) (map[uuid.UUID]int64, error) {
	return r(ctx, q)
}

func snapshots(n int) []ingest.Row {
	start := time.Unix(1798128000, 0).UTC()
	device := ingest.Device{TenantID: uuid.New(), ProductID: uuid.New(), DeviceID: uuid.New()}
	target := schema.Target{Database: "iot_d30", Stable: schema.Commands}
	rows := make([]ingest.Row, n)
	for i := range rows {
		at := start.Add(time.Millisecond * time.Duration(i))
		rows[i] = ingest.Row{Device: device, Target: target, At: at, Mid: idgen.NewV7At(at), Revision: 1}
	}
	return rows
}

func TestSelector(t *testing.T) {
	t.Parallel()
	rows := snapshots(3)
	rows[1].DeviceID = uuid.New()
	older, newer := rows[0], rows[0]
	older.Revision = 2
	newer.Revision = 4
	rows = append(rows, newer, older, newer)
	var stale int
	read := reader(func(_ context.Context, q Query) (map[uuid.UUID]int64, error) {
		assert.Equal(t, "iot_d30", q.Database)
		assert.Equal(t, rows[0].TenantID, q.TenantID)
		assert.ElementsMatch(t, []uuid.UUID{rows[0].DeviceID, rows[1].DeviceID}, q.Devices)
		assert.ElementsMatch(t, []uuid.UUID{rows[0].Mid, rows[1].Mid, rows[2].Mid}, q.MIDs)
		assert.Equal(t, rows[0].At, q.Start)
		assert.Equal(t, rows[2].At.Add(time.Millisecond), q.End)
		return map[uuid.UUID]int64{rows[0].Mid: 3, rows[1].Mid: 1}, nil
	})
	b := circuit.New(circuit.Options{Clock: clock.Real(), Failures: 2})
	s := New(read, b, time.Second, func(n int) { stale = n })
	got, err := s.Filter(t.Context(), rows)
	require.NoError(t, err)
	assert.Equal(t, []ingest.Row{rows[2], newer}, got)
	assert.Equal(t, 4, stale)
	assert.False(t, b.IsOpen())
}

func TestSelectorChunking(t *testing.T) {
	t.Parallel()
	rows := snapshots(405)
	rows[400].TenantID = uuid.New()
	rows[401].Target.Database = "iot_d365"
	seen := make(map[uuid.UUID]bool)
	var mu sync.Mutex
	var calls int
	read := reader(func(_ context.Context, q Query) (map[uuid.UUID]int64, error) {
		assert.LessOrEqual(t, len(q.MIDs), 200)
		if q.TenantID == rows[400].TenantID {
			assert.Equal(t, []uuid.UUID{rows[400].Mid}, q.MIDs)
		}
		if q.Database == "iot_d365" {
			assert.Equal(t, []uuid.UUID{rows[401].Mid}, q.MIDs)
		}
		mu.Lock()
		defer mu.Unlock()
		calls++
		for _, mid := range q.MIDs {
			assert.False(t, seen[mid])
			seen[mid] = true
		}
		return nil, nil
	})
	s := New(read, circuit.New(circuit.Options{Failures: 3}), time.Second, nil)
	got, err := s.Filter(t.Context(), rows)
	require.NoError(t, err)
	assert.Equal(t, rows, got)
	assert.Len(t, seen, len(rows))
	assert.Equal(t, 5, calls)
}

func TestSelectorFailure(t *testing.T) {
	t.Parallel()
	rows := snapshots(2)
	rows[1].TenantID = uuid.New()
	b := circuit.New(circuit.Options{Clock: clock.Real(), Failures: 2})
	for _, tc := range []struct {
		err  error
		open bool
	}{
		{ingest.ErrUnavailable, false},
		{nil, false},
		{errors.New("schema"), false},
		{context.DeadlineExceeded, false},
		{ingest.ErrUnavailable, true},
	} {
		read := reader(func(_ context.Context, q Query) (map[uuid.UUID]int64, error) {
			if q.TenantID == rows[1].TenantID {
				return nil, tc.err
			}
			return nil, nil
		})
		s := New(read, b, time.Second, nil)
		got, err := s.Filter(t.Context(), rows)
		if tc.err != nil {
			require.ErrorIs(t, err, tc.err)
			assert.Nil(t, got)
		} else {
			require.NoError(t, err)
			assert.Equal(t, rows, got)
		}
		assert.Equal(t, tc.open, b.IsOpen())
	}
}

func TestSharedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rows := snapshots(8)
		for i := range rows {
			rows[i].TenantID = uuid.New()
		}
		var running, peak atomic.Int32
		read := reader(func(ctx context.Context, _ Query) (map[uuid.UUID]int64, error) {
			n := running.Add(1)
			defer running.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		s := New(read, circuit.New(circuit.Options{Failures: 3}), 3*time.Second, nil)
		start := time.Now()
		out := make(chan error, 2)
		for range 2 {
			go func() { _, err := s.Filter(t.Context(), rows); out <- err }()
		}
		synctest.Wait()
		assert.Equal(t, int32(4), running.Load())
		for range 2 {
			require.ErrorIs(t, <-out, context.DeadlineExceeded)
		}
		assert.Equal(t, 3*time.Second, time.Since(start))
		assert.Equal(t, int32(4), peak.Load())
		assert.Zero(t, running.Load())
	})
}
