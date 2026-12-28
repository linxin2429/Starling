package ingest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type sinkFn func(Batch) (Rejected, error)

func (s sinkFn) Write(_ context.Context, b Batch) (Rejected, error) { return s(b) }

type repairFn func(schema.Target) error

func (r repairFn) Compensate(_ context.Context, target schema.Target) error { return r(target) }

type filterFn func([]Row) ([]Row, error)

func (f filterFn) Filter(_ context.Context, rows []Row) ([]Row, error) { return f(rows) }

func writeFixture(n int) (*Writer, []Message) {
	p, m, _ := fixture()
	writer := &Writer{
		Planner: p, Gate: new(circuit.Gate), Timeout: time.Second,
		Breaker: circuit.New(circuit.Options{Failures: 3, Clock: p.Clock}),
	}
	messages := make([]Message, n)
	for i := range messages {
		messages[i] = m
		messages[i].Mid = idgen.New()
		messages[i].Points = []Point{{ID: "count", Time: m.At.Add(time.Second * time.Duration(i)), Value: int64(i)}}
	}
	return writer, messages
}

func dispositions(got []Result) []Outcome {
	values := make([]Outcome, len(got))
	for i, r := range got {
		values[i] = r.Outcome
	}
	return values
}

func TestBisection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		bad  error
		want Outcome
	}{
		{"poison", ErrInvalid, Invalid},
		{"expired", ErrExpired, Expired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, msg := writeFixture(8)
			var writes int
			w.Sink = sinkFn(func(b Batch) (Rejected, error) {
				writes++
				for i := range b.Rows {
					if b.Rows[i].Values["c_count"] == int64(5) {
						return nil, tc.bad
					}
				}
				return nil, nil
			})
			r := w.Write(t.Context(), msg)
			assert.Equal(t, []Outcome{Written, Written, Written, Written, Written, tc.want, Written, Written}, dispositions(r))
			assert.Equal(t, 7, writes)
		})
	}
}

func TestSplitMerged(t *testing.T) {
	t.Parallel()
	for _, whole := range []bool{true, false} {
		w, msg := writeFixture(3)
		for i := range msg {
			msg[i].Points[0].Time = msg[0].At
		}
		var counts []int64
		w.Sink = sinkFn(func(b Batch) (Rejected, error) {
			r := &b.Rows[0]
			n, ok := r.Values["c_count"].(int64)
			assert.True(t, ok)
			if len(r.Parts) > 1 || n == int64(1) {
				if whole {
					return nil, ErrInvalid
				}
				return Rejected{0: ErrInvalid}, nil
			}
			counts = append(counts, n)
			return nil, nil
		})
		got := w.Write(t.Context(), msg)
		assert.Equal(t, []Outcome{Written, Invalid, Written}, dispositions(got))
		assert.Equal(t, []int64{0, 2}, counts)
	}
}

func TestCompensation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		repaired, second error
		want             Outcome
		retries          int
	}{
		{"schema_ok", nil, nil, Written, 1},
		{"unchanged", nil, ErrMismatch, Retry, 1},
		{"now_expired", nil, ErrExpired, Expired, 1},
		{"no_product", schema.ErrProductNotFound, nil, Invalid, 0},
		{"deployment", schema.ErrDatabaseMissing, nil, Retry, 0},
		{"temporary", context.DeadlineExceeded, nil, Retry, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, msg := writeFixture(2)
			calls, repairs := 0, 0
			w.Sink = sinkFn(func(b Batch) (Rejected, error) {
				calls++
				if calls == 1 {
					return Rejected{1: ErrMismatch}, nil
				}
				assert.Len(t, b.Rows, 1)
				assert.Equal(t, msg[1].Device, b.Rows[0].Device)
				assert.Equal(t, msg[1].Points[0].Time, b.Rows[0].At)
				return nil, tc.second
			})
			w.Repair = repairFn(func(target schema.Target) error {
				repairs++
				assert.Equal(t, "iot_d30", target.Database)
				return tc.repaired
			})
			r := w.Write(t.Context(), msg)
			assert.Equal(t, []Outcome{Written, tc.want}, dispositions(r))
			assert.Equal(t, 1+tc.retries, calls)
			assert.Equal(t, 1, repairs)
		})
	}
}

func TestSameTableRepairOnce(t *testing.T) {
	t.Parallel()
	w, msg := writeFixture(3)
	msg[1].Points[0] = Point{ID: "Temp", Time: msg[1].Points[0].Time, Value: 7.5}
	msg[2].Points[0] = Point{ID: "flag", Time: msg[2].Points[0].Time, Value: true}
	var mu sync.Mutex
	var repairs atomic.Int32
	perColumn := map[string]int{}
	w.Sink = sinkFn(func(b Batch) (Rejected, error) {
		mu.Lock()
		defer mu.Unlock()
		col := b.Columns[1]
		perColumn[col]++
		if perColumn[col] == 1 {
			return nil, ErrMismatch
		}
		if col == "c_flag" {
			return nil, ErrInvalid
		}
		return nil, nil
	})
	w.Repair = repairFn(func(schema.Target) error { repairs.Add(1); return nil })
	assert.Equal(t, []Outcome{Written, Written, Invalid}, dispositions(w.Write(t.Context(), msg)))
	assert.Equal(t, int32(1), repairs.Load())
	assert.Equal(t, map[string]int{"c_temp": 2, "c_count": 2, "c_flag": 2}, perColumn)
}

func TestBreakerGroupAndHold(t *testing.T) {
	t.Parallel()
	w, msg := writeFixture(2)
	msg[0].Points = append(msg[0].Points, Point{ID: "array", Time: msg[0].At, Value: JSON("[]")})
	msg[1].Points[0] = Point{ID: "Temp", Time: msg[1].Points[0].Time, Value: 2.5}
	w.Sink = sinkFn(func(b Batch) (Rejected, error) {
		if b.Target.Stable == schema.Extension {
			return nil, nil
		}
		return nil, ErrUnavailable
	})
	for _, outcome := range []Outcome{Retry, Retry, Held} {
		results := w.Write(t.Context(), msg)
		assert.Equal(t, []Outcome{outcome, outcome}, dispositions(results))
		require.ErrorIs(t, results[0].Err, ErrUnavailable)
	}
	assert.True(t, w.Breaker.IsOpen())
	w, msg = writeFixture(2)
	w.Filter = filterFn(func([]Row) ([]Row, error) { return nil, errors.New("fence") })
	require.Equal(t, []Outcome{Retry, Retry}, dispositions(w.Write(t.Context(), msg)))
	w.Gate.Set("schema", true)
	require.Equal(t, []Outcome{Held, Held}, dispositions(w.Write(t.Context(), msg)))
	w.Filter = filterFn(func([]Row) ([]Row, error) { return nil, nil })
	require.Equal(t, []Outcome{Skipped, Skipped}, dispositions(w.Write(t.Context(), msg)))
}

func TestInsufficientTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, msg := writeFixture(2)
		w.Planner.Clock = clock.Real()
		ctx, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
		w.Sink = sinkFn(func(Batch) (Rejected, error) { return nil, ErrInvalid })
		got := w.Write(ctx, msg)
		assert.Equal(t, []Outcome{Retry, Retry}, dispositions(got))
		require.ErrorIs(t, got[1].Err, context.DeadlineExceeded)
		cancel()
		got = w.Write(ctx, msg)
		assert.Equal(t, []Outcome{Retry, Retry}, dispositions(got))
		require.ErrorIs(t, got[0].Err, context.Canceled)
	})
}

func TestCoalescer(t *testing.T) {
	for _, reason := range []error{nil, ErrInvalid, ErrMismatch, ErrExpired, ErrUnavailable} {
		synctest.Test(t, func(t *testing.T) {
			block := make(chan struct{})
			var mu sync.Mutex
			var calls []int
			c := &Coalescer{Sink: sinkFn(func(b Batch) (Rejected, error) {
				mu.Lock()
				calls = append(calls, len(b.Rows))
				n := len(calls)
				mu.Unlock()
				if n == 1 {
					<-block
					return nil, nil
				}
				if len(b.Rows) == 2 {
					if reason != nil {
						return nil, reason
					}
					return Rejected{1: ErrInvalid}, nil
				}
				return nil, nil
			})}
			b := Group([]Row{{Values: map[string]any{"count": int64(2)}}})[0]
			results := make([]response, 4)
			start := func(ctx context.Context, index int) {
				go func() { results[index].rejected, results[index].err = c.Write(ctx, b) }()
				synctest.Wait()
			}
			start(t.Context(), 0)
			ctx, cancel := context.WithCancel(t.Context())
			start(ctx, 1)
			start(t.Context(), 2)
			start(t.Context(), 3)
			cancel()
			synctest.Wait()
			close(block)
			synctest.Wait()
			require.NoError(t, results[0].err)
			require.ErrorIs(t, results[1].err, context.Canceled)
			switch {
			case reason == nil:
				assert.Equal(t, []int{1, 2}, calls)
				assert.Empty(t, results[2].rejected)
				require.ErrorIs(t, results[3].rejected[0], ErrInvalid)
			case errors.Is(reason, ErrUnavailable):
				assert.Equal(t, []int{1, 2}, calls)
				require.ErrorIs(t, results[2].err, reason)
				require.ErrorIs(t, results[3].err, reason)
			default:
				assert.Equal(t, []int{1, 2, 1, 1}, calls)
				require.NoError(t, results[2].err)
				require.NoError(t, results[3].err)
			}
			assert.Empty(t, c.queues)
		})
	}
}
