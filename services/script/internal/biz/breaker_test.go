package biz

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestProbes(t *testing.T) {
	for _, category := range []string{ordinary, resource} {
		for _, tc := range []struct {
			name   string
			result Result
			skip   bool
		}{
			{"成功", Result{Status: OK}, false}, {"普通异常", exception(), false}, {"资源失败", failure(), false}, {"未判定", Result{}, true},
		} {
			t.Run(category+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := testBreaker()
					opts.ResourceConsecutive, opts.FailureConsecutive = 1, 2
					m := &signals{}
					cs := newCircuits(clock.Real(), opts, m)
					key := batch(1).Key
					first, err := cs.begin(key, Decode)
					require.NoError(t, err)
					if category == resource {
						err = first.complete(failure())
					} else {
						require.NoError(t, first.complete(exception()))
						err = first.complete(exception())
					}
					require.ErrorIs(t, err, ErrCircuitOpen)
					require.ErrorIs(t, cs.check(key), ErrCircuitOpen)
					_, err = cs.begin(key, Encode)
					require.ErrorIs(t, err, ErrCircuitOpen)
					<-time.After(30*time.Second + time.Nanosecond)
					require.NoError(t, cs.check(key))
					a, err := cs.begin(key, Decode)
					require.NoError(t, err)
					require.ErrorIs(t, cs.check(key), ErrCircuitOpen)
					_, err = cs.begin(key, Transform)
					require.ErrorIs(t, err, ErrCircuitOpen)
					if tc.skip {
						a.cancel()
						a, err = cs.begin(key, Transform)
						require.NoError(t, err)
						require.NoError(t, a.complete(Result{Status: OK}))
						require.NoError(t, cs.check(key))
						return
					}
					err = a.complete(tc.result)
					if tc.result.Status == Timeout || category == ordinary && tc.result.Status == Exception {
						require.ErrorIs(t, err, ErrCircuitOpen)
						require.ErrorIs(t, cs.check(key), ErrCircuitOpen)
						if tc.result.Status == Timeout {
							assert.Equal(t, resource, cs.entries[key].category)
						}
					} else {
						require.NoError(t, err)
						require.NoError(t, cs.check(key))
						assert.Contains(t, m.events, "closed")
					}
				})
			})
		}
	}
}

func TestCounters(t *testing.T) {
	var history counts
	opts := testBreaker()
	now := time.Now()
	for range 10 {
		require.Empty(t, history.record(now, opts, Result{Status: OK}))
	}
	for i := range 10 {
		if i%2 == 0 {
			require.Empty(t, history.record(now, opts, exception()))
		}
		require.Empty(t, history.record(now, opts, failure()))
	}
	assert.Empty(t, history.record(now.Add(time.Minute), opts, exception()))
	history = counts{}
	for i := range 10 {
		require.Empty(t, history.record(now, opts, exception()))
		got := history.record(now, opts, failure())
		if i == 9 {
			require.Equal(t, resource, got)
		} else {
			require.Empty(t, got)
		}
	}
	history = counts{}
	for range 99 {
		require.Empty(t, history.record(now, opts, exception()))
	}
	require.Empty(t, history.record(now, opts, Result{Status: OK}))
	for range 99 {
		require.Empty(t, history.record(now, opts, exception()))
	}
	require.Empty(t, history.record(now, opts, failure()))
	assert.Equal(t, ordinary, history.record(now, opts, exception()))
}

func TestResultsWhileOpening(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		t.Run(map[bool]string{false: "成功样本达到占比门槛", true: "同版本另一批先打开"}[concurrent], func(t *testing.T) {
			b := batch(2)
			s := &scriptSession{}
			u, signals := setup(s)
			a, err := u.breakers.begin(b.Key, Encode)
			require.NoError(t, err)
			if !concurrent {
				for range 9 {
					require.NoError(t, a.complete(failure()))
					require.NoError(t, a.complete(Result{Status: OK}))
				}
				require.NoError(t, a.complete(failure()))
			}
			s.run = func(_ context.Context, i int) (Result, error) {
				if i == 1 {
					if concurrent {
						for range 4 {
							require.NoError(t, a.complete(failure()))
						}
						require.ErrorIs(t, a.complete(failure()), ErrCircuitOpen)
					}
					return Result{Status: OK}, nil
				}
				return exception(), nil
			}
			out, err := u.Execute(t.Context(), b)
			require.NoError(t, err)
			require.Equal(t, []Result{{Status: OK}, exception()}, out)
			require.Contains(t, signals.events, "open:resource")
			_, err = u.Execute(t.Context(), b)
			require.ErrorIs(t, err, ErrCircuitOpen)
		})
	}
}

func TestBreakerLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cs := newCircuits(clock.Real(), testBreaker(), &signals{})
		key := batch(1).Key
		a, err := cs.begin(key, Decode)
		require.NoError(t, err)
		require.NoError(t, a.complete(Result{Status: OK}))
		assert.Empty(t, cs.entries)
		require.NoError(t, a.complete(exception()))
		require.Len(t, cs.entries, 1)
		<-time.After(10 * time.Minute)
		require.NoError(t, cs.check(key))
		assert.Empty(t, cs.entries)
		for range 5 {
			_ = a.complete(failure())
		}
		key.Version++
		next, err := cs.begin(key, Decode)
		require.NoError(t, err)
		require.NoError(t, next.complete(exception()))
		cs.evict()
		assert.Len(t, cs.entries, 1)
		assert.NotContains(t, cs.entries, key)
	})
}

func TestConcurrentExecute(t *testing.T) {
	u, _ := setup(nil)
	u.engine = engineFunc(func(_ context.Context, _ Key, _ Function) (Session, error) {
		return &scriptSession{run: func(context.Context, int) (Result, error) { return failure(), nil }}, nil
	})
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Go(func() {
			b := batch(2)
			b.Key.Version = int64(i%3) + 1
			_, err := u.Execute(t.Context(), b)
			if err != nil {
				assert.ErrorIs(t, err, ErrCircuitOpen)
			}
		})
	}
	wg.Wait()
	assert.Len(t, u.breakers.entries, 3)
	assert.Empty(t, u.admission.tenants)
}
