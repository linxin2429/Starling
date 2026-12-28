package biz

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
	"github.com/linxin2429/Starling/pkg/errorx"
)

type sourceFunc func(context.Context, Key) (Source, error)

func (f sourceFunc) Load(ctx context.Context, k Key, _ Function) (Source, error) { return f(ctx, k) }

type engineFunc func(context.Context, Key, Function) (Session, error)

func (f engineFunc) Acquire(ctx context.Context, k Key, fn Function) (Session, error) {
	return f(ctx, k, fn)
}

type scriptSession struct {
	loadErr  error
	run      func(context.Context, int) (Result, error)
	used     time.Duration
	calls    int
	next     []int
	key      *Key
	src      Source
	released bool
}

func (s *scriptSession) Load(_ context.Context, key *Key, src Source) error {
	s.key = key
	s.src = src
	return s.loadErr
}

func (s *scriptSession) Run(ctx context.Context, _ Function, _ Input, next []Input) (Result, error) {
	s.calls++
	s.next = append(s.next, len(next))
	if s.run == nil {
		return Result{Status: OK}, nil
	}
	return s.run(ctx, s.calls)
}
func (s *scriptSession) Used() time.Duration { return s.used }
func (s *scriptSession) Release(done func()) { s.released = true; done() }

type signals struct {
	mu     sync.Mutex
	events []string
}

func (s *signals) mark(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, name)
}
func (s *signals) QueueWait(context.Context, time.Duration)   { s.mark("wait") }
func (s *signals) Rejection(_ Key, _ Function, reason string) { s.mark(reason) }
func (s *signals) Execution(_ context.Context, r Result)      { s.mark("run:" + r.Reason) }
func (s *signals) Circuit(_ Key, _ Function, open bool, category, _ string) {
	if open {
		s.mark("open:" + category)
	} else {
		s.mark("closed")
	}
}
func (s *signals) Draft(r string) { s.mark("draft:" + r) }

func testBreaker() BreakerOptions {
	return BreakerOptions{
		ResourceConsecutive: 5, ResourceMinSamples: 20, ResourceRatio: 0.5,
		FailureConsecutive: 100, Window: time.Minute, OpenTimeout: 30 * time.Second,
	}
}

func testLimits() Limits {
	return Limits{Slots: 4, PendingBatches: 256, PendingBytes: 128 << 20, TenantConcurrency: 2, TenantQueued: 32, TenantBytes: 48 << 20}
}

func setup(s *scriptSession) (*UseCase, *signals) {
	m := &signals{}
	u := New(clock.Real(), sourceFunc(func(context.Context, Key) (Source, error) { return Source{"published"}, nil }),
		engineFunc(func(context.Context, Key, Function) (Session, error) { return s, nil }), m, testLimits(), testBreaker())
	return u, m
}

func batch(n int) Batch {
	return Batch{Key: Key{TenantID: uuid.UUID{1}, ProductID: uuid.UUID{2}, Version: 1}, Function: Decode, Inputs: make([]Input, n), Bytes: 100}
}

func failure() Result   { return Result{Status: Timeout, Reason: ReasonTimeout} }
func exception() Result { return Result{Status: Exception, Reason: ReasonException} }

func TestExecute(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result Result
		want   error
		extra  string
	}{
		{"成功", Result{Status: OK}, nil, "run:"},
		{"脚本异常", exception(), nil, "run:exception"},
		{"缺少入口", Result{Status: CompileFailed}, ErrCompileFailed, "compile_failed"},
		{"执行超时", failure(), nil, "run:timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &scriptSession{run: func(context.Context, int) (Result, error) { return tc.result, nil }}
			u, m := setup(s)
			b := batch(3)
			got, err := u.Execute(t.Context(), b)
			require.ErrorIs(t, err, tc.want)
			if err == nil {
				require.Equal(t, []Result{tc.result, tc.result, tc.result}, got)
				require.Equal(t, []int{2, 1, 0}, s.next)
			}
			assert.Contains(t, m.events, tc.extra)
			assert.True(t, s.released)
			assert.Equal(t, &b.Key, s.key)
			assert.Equal(t, Source{"published"}, s.src)
			assert.Empty(t, u.admission.tenants)
		})
	}
}

func TestPreparationFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"不存在", ErrScriptNotFound}, {"超限", ErrCompileFailed}, {"摘要不符", ErrSourceMismatch}, {"依赖故障", ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u, m := setup(&scriptSession{})
			u.source = sourceFunc(func(context.Context, Key) (Source, error) { return Source{}, tc.err })
			_, err := u.Execute(t.Context(), batch(1))
			require.ErrorIs(t, err, tc.err)
			assert.Empty(t, u.admission.tenants)
			assert.Empty(t, m.events)
		})
	}
	synctest.Test(t, func(t *testing.T) {
		u, m := setup(&scriptSession{})
		u.source = sourceFunc(func(ctx context.Context, _ Key) (Source, error) { <-ctx.Done(); return Source{}, ctx.Err() })
		start := time.Now()
		_, err := u.Execute(t.Context(), batch(16))
		require.ErrorIs(t, err, ErrUnavailable)
		assert.Equal(t, 550*time.Millisecond, time.Since(start))
		assert.Empty(t, m.events)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start = time.Now()
		_, err = u.Execute(ctx, batch(16))
		require.ErrorIs(t, err, ErrUnavailable)
		assert.Zero(t, time.Since(start))
		assert.Equal(t, []string{"overloaded"}, m.events)
	})
}

func TestPlatformFailures(t *testing.T) {
	u, m := setup(&scriptSession{})
	_, err := u.Execute(t.Context(), batch(0))
	require.ErrorIs(t, err, ErrInvalidInput)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = u.Execute(ctx, batch(1))
	require.ErrorIs(t, err, context.Canceled)
	u.engine = engineFunc(func(context.Context, Key, Function) (Session, error) { return nil, errors.New("no worker") })
	_, err = u.Execute(t.Context(), batch(1))
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Empty(t, u.admission.tenants)
	assert.Contains(t, m.events, "overloaded")
	u, _ = setup(&scriptSession{loadErr: context.DeadlineExceeded})
	_, err = u.Execute(t.Context(), batch(1))
	require.ErrorIs(t, err, ErrUnavailable)
	u, _ = setup(&scriptSession{run: func(context.Context, int) (Result, error) { return Result{}, ErrBudget }})
	_, err = u.Execute(t.Context(), batch(1))
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestCircuitStopAndPreserve(t *testing.T) {
	for _, success := range []bool{false, true} {
		s := &scriptSession{run: func(_ context.Context, i int) (Result, error) {
			if success && i == 1 {
				return Result{Status: OK}, nil
			}
			return failure(), nil
		}}
		u, m := setup(s)
		res, err := u.Execute(t.Context(), batch(256))
		if success {
			require.NoError(t, err)
			require.Len(t, res, 256)
			assert.Equal(t, OK, res[0].Status)
			assert.Equal(t, 256, s.calls)
		} else {
			require.ErrorIs(t, err, ErrCircuitOpen)
			assert.Nil(t, res)
			assert.Equal(t, 5, s.calls)
		}
		assert.Contains(t, m.events, "open:resource")
		b := batch(1)
		_, err = u.Execute(t.Context(), b)
		require.ErrorIs(t, err, ErrCircuitOpen)
		meta := errorx.From(err).Metadata()
		require.Equal(t, b.Key.ProductID.String(), meta["product_id"])
		assert.Equal(t, "1", meta["version"])
		assert.NotEmpty(t, meta["retry_after_ms"])
		b.Key.ProductID[0]++
		_, err = u.Execute(t.Context(), b)
		require.NoError(t, err)
	}
}

func TestCompileError(t *testing.T) {
	for _, resource := range []bool{false, true} {
		s := &scriptSession{loadErr: &CompileError{Resource: resource, Message: "编译失败", Reason: ReasonMemory}}
		u, _ := setup(s)
		for range 5 {
			_, err := u.Execute(t.Context(), batch(3))
			require.ErrorIs(t, err, ErrCompileFailed)
		}
		_, err := u.Execute(t.Context(), batch(3))
		if resource {
			require.ErrorIs(t, err, ErrCircuitOpen)
		} else {
			require.ErrorIs(t, err, ErrCompileFailed)
		}
	}
	s := &scriptSession{run: func(_ context.Context, i int) (Result, error) {
		if i == 1 {
			return Result{Status: OK}, nil
		}
		return Result{}, &CompileError{Resource: true, Reason: ReasonCrash}
	}}
	u, _ := setup(s)
	out, err := u.Execute(t.Context(), batch(3))
	require.NoError(t, err)
	assert.Equal(t, OK, out[0].Status)
	assert.Equal(t, Exception, out[1].Status)
	assert.Equal(t, Exception, out[2].Status)
	assert.Equal(t, 2, s.calls)
}

func TestDraft(t *testing.T) {
	s := &scriptSession{}
	u, m := setup(s)
	u.source = sourceFunc(func(context.Context, Key) (Source, error) { t.Fatal("草稿不应回源"); return Source{}, nil })
	b := batch(1)
	b.Draft = &Source{"draft"}
	res, err := u.Execute(t.Context(), b)
	require.NoError(t, err)
	assert.Equal(t, OK, res[0].Status)
	assert.Nil(t, s.key)
	assert.Equal(t, *b.Draft, s.src)
	s.loadErr = &CompileError{Message: "语法错误", Resource: true}
	for range 6 {
		res, err = u.Execute(t.Context(), b)
		require.NoError(t, err)
		assert.Equal(t, CompileFailed, res[0].Status)
	}
	s.loadErr = nil
	s.run = func(context.Context, int) (Result, error) { return failure(), nil }
	res, err = u.Execute(t.Context(), b)
	require.NoError(t, err)
	assert.Equal(t, Timeout, res[0].Status)
	ticket, err := u.admission.admit(b.Key.TenantID, 1, true)
	require.NoError(t, err)
	defer ticket.finish()
	_, err = u.Execute(t.Context(), b)
	require.ErrorIs(t, err, ErrTenantBusy)
	assert.Empty(t, u.breakers.entries)
	for _, want := range []string{"draft:ok", "draft:failed", "draft:compile_error", "draft:rejected"} {
		assert.Contains(t, m.events, want)
	}
}

func TestOutputLimit(t *testing.T) {
	data := make([]byte, MaxPayload+1)
	s := &scriptSession{run: func(_ context.Context, i int) (Result, error) {
		if i == 1 {
			return Result{Status: OK, Data: data}, nil
		}
		return Result{Status: OK, Data: data[:MaxPayload]}, nil
	}}
	u, _ := setup(s)
	out, err := u.Execute(t.Context(), batch(66))
	require.NoError(t, err)
	require.Len(t, out, 66)
	assert.Equal(t, ReasonTooLarge, out[0].Reason)
	assert.Equal(t, OK, out[64].Status)
	assert.Equal(t, ReasonBatchOutput, out[65].Reason)
	assert.Empty(t, out[65].Data)
}

func TestBudgetAttribution(t *testing.T) {
	for _, cause := range []string{"争用", "平台中止", "脚本超时"} {
		t.Run(cause, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &scriptSession{}
				s.run = func(_ context.Context, i int) (Result, error) {
					if cause == "脚本超时" {
						<-time.After(100 * time.Millisecond)
						s.used += 100 * time.Millisecond
						if i == 2 || i == 3 {
							return failure(), nil
						}
						return Result{Status: OK}, nil
					}
					if cause == "平台中止" && i == 10 {
						return Result{}, ErrUnavailable
					}
					<-time.After(80 * time.Millisecond)
					s.used += 40 * time.Millisecond
					return Result{Status: OK}, nil
				}
				u, _ := setup(s)
				u.source = sourceFunc(func(context.Context, Key) (Source, error) {
					<-time.After(540 * time.Millisecond)
					return Source{"published"}, nil
				})
				out, err := u.Execute(t.Context(), batch(16))
				if cause != "脚本超时" {
					require.ErrorIs(t, err, ErrUnavailable)
					assert.Nil(t, out)
					return
				}
				require.NoError(t, err)
				require.Len(t, out, 16)
				assert.Equal(t, OK, out[0].Status)
				assert.Equal(t, ReasonBatchBudget, out[15].Reason)
			})
		})
	}
}

func TestRuleCircuitIsolation(t *testing.T) {
	s := &scriptSession{run: func(context.Context, int) (Result, error) { return failure(), nil }}
	u, m := setup(s)
	b := batch(1)
	b.Key = bizRuleKey()
	b.Function = RuleTransform
	require.Equal(t, "transform", b.Function.String())
	for range 4 {
		_, err := u.Execute(t.Context(), b)
		require.NoError(t, err)
	}
	_, err := u.Execute(t.Context(), b)
	require.ErrorIs(t, err, ErrCircuitOpen)
	require.Contains(t, m.events, "open:resource")
	s.run = nil
	_, err = u.Execute(t.Context(), b)
	require.ErrorIs(t, err, ErrCircuitOpen)
	for _, change := range []func(*Batch){
		func(q *Batch) { q.Key.NodeID = "other" },
		func(q *Batch) { q.Key.RuleID[0]++ },
		func(q *Batch) { q.Key.VersionID[0]++ },
		func(q *Batch) { q.Key.SourceSHA256[1]++ },
		func(q *Batch) { q.Key.TenantID[0]++ },
		func(q *Batch) { q.Key = Key{TenantID: q.Key.TenantID, ProductID: q.Key.RuleID, Version: 1} },
		func(q *Batch) {
			q.Draft = &Source{"draft"}
			q.Key.VersionID = uuid.Nil
			q.Key.SourceSHA256 = [32]byte{}
		},
	} {
		q := b
		change(&q)
		if !q.Key.IsRule() {
			q.Function = Decode
		}
		_, err := u.Execute(t.Context(), q)
		require.NoError(t, err)
	}
	for _, change := range []func(*Batch){
		func(q *Batch) { q.Key.SourceSHA256 = [32]byte{} },
		func(q *Batch) { q.Key.ProductID[0]++ },
		func(q *Batch) { q.Key.Version++ },
		func(q *Batch) { q.Key.VersionID = uuid.Nil },
		func(q *Batch) { q.Key.NodeID = "" },
		func(q *Batch) { q.Function = Decode },
		func(q *Batch) { q.Draft = &Source{"draft"} },
		func(q *Batch) { q.Inputs = make([]Input, 17) },
	} {
		q := b
		change(&q)
		_, err := u.Execute(t.Context(), q)
		require.ErrorIs(t, err, ErrInvalidInput)
	}
}

func bizRuleKey() Key {
	return Key{TenantID: uuid.UUID{1}, RuleID: uuid.UUID{2}, VersionID: uuid.UUID{3}, NodeID: "a", SourceSHA256: [32]byte{9}}
}
