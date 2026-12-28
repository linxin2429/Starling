package latest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type backend struct {
	complete                                         bool
	broken                                           uuid.UUID
	valueErr, markErr, routeErr, schemaErr, floorErr error
	mark                                             []ingest.Point
	marks, floors                                    int
	seq                                              atomic.Uint64
	version                                          int64
	history                                          func(route.Database) ([]ingest.Point, error)
	results                                          []string
	length                                           int
}

func (b *backend) Apply(_ context.Context, reports []Report) []Merged {
	merged := make([]Merged, len(reports))
	for i := range reports {
		r := &reports[i]
		merged[i] = Merged{Complete: b.complete, Err: b.valueErr}
		if r.DeviceID == b.broken {
			merged[i].Err = ErrUnavailable
		}
	}
	return merged
}

func applyOne(ctx context.Context, q *Queue, t Trigger) error {
	return q.Apply(ctx, []Report{{Trigger: t}})[0]
}

func (b *backend) MarkBackfilled(_ context.Context, _ ingest.Device, p []ingest.Point) error {
	b.mark = p
	b.marks++
	return b.markErr
}

func (b *backend) ConsumerAckFloor(context.Context, string, string) (uint64, error) {
	b.floors++
	return b.seq.Load(), b.floorErr
}

func (b *backend) Directory(_ context.Context, _, _ uuid.UUID, v int64) (schema.Directory, error) {
	b.version = v
	return schema.Directory{"Temp": {ID: "Temp"}}, b.schemaErr
}

func (b *backend) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "iot_d30"}, {Name: "iot_d365"}}, b.routeErr
}

func (b *backend) Load(_ context.Context, _ ingest.Device, d route.Database,
	_ schema.Directory, _ time.Time,
) (Samples, error) {
	if b.history == nil {
		return Samples{AllColumns: true}, nil
	}
	points, err := b.history(d)
	return Samples{Points: points, AllColumns: true}, err
}

func newRecovery() (*Queue, *backend, Trigger) {
	s := &backend{}
	s.seq.Store(32)
	trigger := Trigger{
		Device:  ingest.Device{TenantID: uuid.New(), ProductID: uuid.New(), DeviceID: uuid.New()},
		Version: 9, Stream: "EVENTS_3", Sequence: 32,
	}
	breaker := func() *circuit.Breaker { return circuit.New(circuit.Options{Clock: clock.Real(), Failures: 1}) }
	q := New(Config{Concurrency: 1, Queue: 1, Wait: 4 * time.Second}, Dependencies{
		Clock: clock.Real(), Floor: s, Store: s, Schemas: s, Routes: s, History: s,
		TD: breaker(), Valkey: breaker(), Product: breaker(),
		Observe: func(r string) { s.results = append(s.results, r) }, Length: func(n int) { s.length = n },
	})
	return q, s, trigger
}

func TestQueueFastPath(t *testing.T) {
	q, b, tr := newRecovery()
	ctx := t.Context()
	b.complete = true
	require.NoError(t, applyOne(ctx, q, tr))
	assert.Empty(t, q.jobs)
	b.complete = false
	b.valueErr = ingest.ErrInvalid
	require.ErrorIs(t, applyOne(ctx, q, tr), ingest.ErrInvalid)
	assert.False(t, q.deps.Valkey.IsOpen())
	b.valueErr = nil
	require.NoError(t, applyOne(ctx, q, tr))
	assert.Equal(t, 1, b.length)
	require.NoError(t, applyOne(ctx, q, tr))
	assert.Len(t, q.jobs, 1)
	assert.Empty(t, b.results)
	tr.DeviceID = uuid.New()
	require.NoError(t, applyOne(ctx, q, tr))
	assert.Equal(t, []string{"queue_full"}, b.results)
	b.valueErr = ErrUnavailable
	require.ErrorIs(t, applyOne(ctx, q, tr), ErrUnavailable)
	assert.True(t, q.deps.Valkey.IsOpen())
}

// 一条上报不可写时计入熔断，同批其余上报照常确认并触发回填。
func TestQueuePartialFailure(t *testing.T) {
	q, b, tr := newRecovery()
	bad := tr
	bad.DeviceID = uuid.New()
	b.broken = bad.DeviceID
	errs := q.Apply(t.Context(), []Report{{Trigger: bad}, {Trigger: tr}, {Trigger: tr}})
	require.Len(t, errs, 3)
	require.ErrorIs(t, errs[0], ErrUnavailable)
	require.NoError(t, errors.Join(errs[1:]...))
	assert.True(t, q.deps.Valkey.IsOpen())
	require.Len(t, q.jobs, 1)
	assert.Equal(t, tr, <-q.jobs)
}

func TestQueueWaitAndMerge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, b, tr := newRecovery()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b.seq.Store(31)
		now := time.Now()
		b.history = func(d route.Database) ([]ingest.Point, error) {
			if d.Name == "iot_d30" {
				return []ingest.Point{
					{ID: "Temp", Time: now, Value: "old-tie"},
					{ID: "counter", Time: now, Value: 31},
				}, nil
			}
			return []ingest.Point{
				{ID: "Temp", Time: now, Value: "new-tie"},
				{ID: "counter", Time: now.Add(-time.Second), Value: 41},
			}, nil
		}
		done := make(chan error, 1)
		go func() { done <- q.Run(ctx) }()
		require.NoError(t, applyOne(ctx, q, tr))
		synctest.Wait()
		assert.Equal(t, 1, b.floors)
		assert.Zero(t, b.marks)
		require.NoError(t, applyOne(ctx, q, tr))
		assert.Empty(t, q.jobs)
		b.seq.Store(32)
		<-time.After(time.Second)
		synctest.Wait()
		assert.Equal(t, 2, b.floors)
		assert.Equal(t, 1, b.marks)
		assert.Equal(t, tr.Version, b.version)
		assert.Empty(t, q.active)
		assert.Equal(t, []string{"succeeded"}, b.results)
		assert.ElementsMatch(t, []ingest.Point{
			{ID: "Temp", Time: now, Value: "new-tie"}, {ID: "counter", Time: now, Value: 31},
		}, b.mark)
		cancel()
		require.NoError(t, <-done)
	})
}

func TestQueueFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transient := errors.New("offline")
		for _, tc := range []struct {
			setup  func(*Queue, *backend)
			result string
			writes int
		}{
			{func(q *Queue, _ *backend) { q.deps.TD.Trip() }, "tdengine_open", 0},
			{func(q *Queue, _ *backend) { q.deps.Product.Trip() }, "product_open", 0},
			{func(_ *Queue, b *backend) { b.seq.Store(1) }, "wait_timeout", 0},
			{func(_ *Queue, b *backend) { b.floorErr = transient }, "wait_timeout", 0},
			{func(_ *Queue, b *backend) { b.routeErr = transient }, "route_error", 0},
			{func(_ *Queue, b *backend) { b.schemaErr = transient }, "schema_error", 0},
			{func(_ *Queue, b *backend) {
				b.history = func(d route.Database) ([]ingest.Point, error) {
					if d.Name == "iot_d365" {
						return nil, ingest.ErrUnavailable
					}
					return []ingest.Point{{ID: "Temp"}}, nil
				}
			}, "query_error", 0},
			{func(_ *Queue, b *backend) { b.markErr = ErrUnavailable }, "valkey_error", 1},
			{func(*Queue, *backend) {}, "succeeded", 1},
		} {
			q, b, tr := newRecovery()
			tc.setup(q, b)
			assert.Equal(t, tc.result, q.fill(t.Context(), tr))
			assert.Equal(t, tc.writes, b.marks)
			assert.Empty(t, b.mark)
			assert.Equal(t, tc.result == "valkey_error", q.deps.Valkey.IsOpen())
			assert.Equal(t, tc.result == "query_error" || tc.result == "tdengine_open", q.deps.TD.IsOpen())
			if tc.result == "wait_timeout" {
				assert.LessOrEqual(t, b.floors, 5)
			}
		}
	})
}

func TestFloorCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, s, tr := newRecovery()
		s.floorErr = errors.New("unavailable")
		_, err := q.floor(t.Context(), tr.Stream)
		require.ErrorIs(t, err, s.floorErr)
		s.floorErr = nil
		_, err = q.floor(t.Context(), tr.Stream)
		require.Error(t, err)
		n, err := q.floor(t.Context(), "EVENTS_2")
		require.NoError(t, err)
		assert.Equal(t, tr.Sequence, n)
		assert.Equal(t, 2, s.floors)
		<-time.After(time.Second)
		assert.Equal(t, "succeeded", q.fill(t.Context(), tr))
		assert.Equal(t, 3, s.floors)
		assert.Equal(t, "succeeded", q.fill(t.Context(), tr))
		assert.Equal(t, 3, s.floors)
	})
}
