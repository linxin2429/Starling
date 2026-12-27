package route

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func tiers() Catalog {
	return Catalog{"d30": {Name: "iot_d30", KeepDays: 30}, "d90": {Name: "iot_d90", KeepDays: 90}, "d365": {Name: "iot_d365", KeepDays: 365}}
}

func TestRoutePeriods(t *testing.T) {
	t.Parallel()
	now := time.UnixMilli(1001).UTC()
	tenant := uuid.New()
	catalog := tiers()
	r, ok := (Storage{}).Next(State{tenant, "d90", 1}, catalog, now, 2*time.Minute)
	require.True(t, ok)
	require.NoError(t, r.Validate(catalog))
	r2, ok := r.Next(State{tenant, "d30", 2}, catalog, now, 2*time.Minute)
	require.True(t, ok)
	require.Nil(t, r.Periods[0].EndTime)
	r3, _ := r2.Next(State{tenant, "d365", 3}, catalog, now.Add(-time.Second), 2*time.Minute)
	require.NoError(t, r3.Validate(catalog))
	require.Len(t, r3.Periods, 3)
	require.Equal(t, r3.Periods[1].StartTime, r3.Periods[1].EndTime)
	require.Equal(t, []Database{catalog["d90"], catalog["d30"], catalog["d365"]}, r3.active(catalog, now))
	// 第 31 天，只去掉短保留期的查询库；写入时仍能根据原时间段判断已过期。
	r4, ok := r3.Next(State{tenant, "d30", 2}, catalog, now.Add(31*24*time.Hour), 2*time.Minute)
	require.False(t, ok)
	require.Equal(t, r3, r4)
	require.Equal(t, []Database{catalog["d90"], catalog["d365"]}, r4.active(catalog, now.Add(31*24*time.Hour)))
	r5, ok := r4.Next(State{tenant, "d30", 2}, catalog, now.Add(91*24*time.Hour), 2*time.Minute)
	require.True(t, ok)
	require.Len(t, r5.Periods, 1)
	require.NoError(t, r5.Validate(catalog))
	assert.Equal(t, r3.State, r5.State)
	r6, _ := r3.Next(State{tenant, "d90", 4}, catalog, now.Add(24*time.Hour), time.Minute)
	require.Equal(t, []Database{catalog["d30"], catalog["d365"], catalog["d90"]}, r6.active(catalog, now))
	for _, periods := range [][]Period{
		nil,
		{{Database: "iot_d90", StartTime: &now}},
		{{Database: "missing", EndTime: &now}, {Database: "iot_d90", StartTime: &now}},
		{{Database: "iot_d30"}, {Database: "iot_d90"}},
		{{Database: "iot_d30", EndTime: &now}, {Database: "iot_d90", StartTime: new(now.Add(time.Millisecond))}},
	} {
		invalid := r
		invalid.Periods = periods
		require.Error(t, invalid.Validate(catalog))
	}
}

type store struct {
	mu         sync.Mutex
	row        Storage
	fail       error
	reads      int
	reconciles int
	states     []State
}

func (s *store) List(context.Context) ([]Storage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	if s.row.Version == 0 {
		return nil, s.fail
	}
	return []Storage{s.row}, s.fail
}

func (s *store) Apply(_ context.Context, state State, c Catalog, now time.Time, d time.Duration) (Storage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail != nil {
		return Storage{}, s.fail
	}
	s.row, _ = s.row.Next(state, c, now, d)
	return s.row, nil
}

func (s *store) ListStates(context.Context) ([]State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reconciles++
	return s.states, s.fail
}

func TestCacheRouting(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.UnixMilli(11111)
	clk := clock.NewFake(now)
	id := uuid.New()
	st := State{id, "d90", 2}
	db := &store{states: []State{st}}
	opts := Options{Clock: clk, Catalog: tiers(), Source: db, ActivationDelay: 2 * time.Minute}
	cache := NewCache(db, opts)
	db1, err := cache.Select(ctx, id, now)
	require.NoError(t, err)
	require.Equal(t, opts.Catalog["d90"], db1)
	require.NoError(t, cache.Apply(ctx, State{id, "d30", 3}))
	require.NoError(t, cache.Apply(ctx, st))
	for _, tc := range []struct {
		delay time.Duration
		db    string
	}{
		{-366 * 24 * time.Hour, "d90"}, {2*time.Minute - time.Millisecond, "d90"}, {2 * time.Minute, "d30"}, {time.Hour, "d30"},
	} {
		dst, err := cache.Select(ctx, id, now.Add(tc.delay))
		require.NoError(t, err)
		assert.Equal(t, opts.Catalog[tc.db], dst)
	}
	require.Error(t, cache.Apply(ctx, State{id, "d8", 5}))
	db.fail = errors.New("db")
	require.ErrorContains(t, cache.Refresh(ctx), "db")
	require.ErrorContains(t, cache.Apply(ctx, State{id, "d365", 4}), "db")
	require.ErrorContains(t, cache.Reconcile(ctx, "periodic"), "db")
	all, err := cache.Databases(ctx, id)
	require.NoError(t, err)
	require.Equal(t, []Database{opts.Catalog["d90"], opts.Catalog["d30"]}, all)
	_, err = cache.Select(ctx, uuid.New(), now)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	// 上一次未知租户对账至今不足五秒。
	require.Equal(t, 2, db.reconciles)
	clk.Advance(5 * time.Second)
	_, err = cache.Select(ctx, uuid.New(), now)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Equal(t, 3, db.reconciles)
}

func TestReadOnlyCache(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1, 0))
	id := uuid.New()
	db := &store{}
	misses := 0
	c := NewCache(db, Options{Clock: clk, Catalog: tiers(), Unknown: func() { misses++ }})
	require.Error(t, c.Reconcile(ctx, "startup"))
	require.Error(t, c.Apply(ctx, State{id, "d30", 1}))
	for range 2 {
		_, err := c.Databases(ctx, id)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	assert.Equal(t, 1, db.reads)
	assert.Equal(t, 2, misses)
	db.row = Storage{State: State{id, "d30", 1}}
	require.Error(t, c.Refresh(ctx))
	db.row.Periods = []Period{{Database: "iot_d30"}}
	clk.Advance(5 * time.Second)
	dbs, err := c.Databases(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, []Database{tiers()["d30"]}, dbs)
}

func TestReconcileLoop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		clk := clock.NewFake(time.Unix(1, 0))
		db := &store{}
		var triggers []string
		c := NewCache(db, Options{
			Clock: clk, Catalog: tiers(), Source: db, ActivationDelay: 2 * time.Minute,
			Refresh: 30 * time.Second, Reconcile: time.Minute, Observe: func(trigger string, _ error) { triggers = append(triggers, trigger) },
		})
		var failures int
		var wg sync.WaitGroup
		wg.Go(func() { c.Run(ctx, func(error) { failures++ }) })
		synctest.Wait()
		c.Updated()
		c.Updated()
		synctest.Wait()
		clk.Advance(10 * time.Second)
		synctest.Wait()
		require.Equal(t, []string{"startup", "updated"}, triggers)
		clk.Advance(20 * time.Second)
		synctest.Wait()
		assert.Equal(t, 2, db.reads)
		db.fail = errors.New("unavailable")
		clk.Advance(30 * time.Second)
		synctest.Wait()
		assert.Equal(t, 2, failures)
		assert.Equal(t, []string{"startup", "updated", "periodic"}, triggers)
		cancel()
		wg.Wait()
	})
}
