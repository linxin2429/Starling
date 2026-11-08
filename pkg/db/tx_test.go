package db

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

const (
	tenantA = "0190f5a0-0000-7000-8000-000000000001"
	tenantB = "0190f5a0-0000-7000-8000-000000000002"
)

var testStart = time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)

// newTestDB 构造使用假连接池与假时钟的 DB；抖动取最大值，便于断言退避时长。
func newTestDB(p *fakePool, allowPlatform bool) (*DB, *clock.Fake) {
	cfg := validConfig()
	cfg.AllowPlatform = allowPlatform
	clk := clock.NewFake(testStart)
	d := newDB(p, "test", cfg, clk)
	d.jitter = func(n int64) int64 { return n - 1 }
	return d, clk
}

// tenantCtx 返回带租户 A 的 ctx（InTx 默认要求租户）。
func tenantCtx(t *testing.T) context.Context { return WithTenant(t.Context(), tenantA) }

func withPrincipalTenant(ctx context.Context, tenant string) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenant})
}

func TestInTxScope(t *testing.T) {
	tests := []struct {
		name       string
		ctx        func(ctx context.Context) context.Context
		opts       []TxOption
		allow      bool
		wantArgs   []any // set_config 参数
		wantReason string
		wantErr    func(error) bool
	}{
		{
			name:     "principal tenant",
			ctx:      func(ctx context.Context) context.Context { return withPrincipalTenant(ctx, tenantA) },
			wantArgs: []any{tenantA, "off"},
		},
		{
			name: "explicit tenant overrides principal",
			ctx: func(ctx context.Context) context.Context {
				return WithTenant(withPrincipalTenant(ctx, tenantA), tenantB)
			},
			wantArgs: []any{tenantB, "off"},
		},
		{
			name:     "empty explicit tenant keeps principal",
			ctx:      func(ctx context.Context) context.Context { return WithTenant(withPrincipalTenant(ctx, tenantA), "") },
			wantArgs: []any{tenantA, "off"},
		},
		{
			name:       "no tenant",
			ctx:        func(ctx context.Context) context.Context { return ctx },
			wantReason: errorx.ReasonInternal,
			wantErr:    IsTenantRequired,
		},
		{
			name:     "no tenant but optional",
			ctx:      func(ctx context.Context) context.Context { return ctx },
			opts:     []TxOption{TenantOptional()},
			wantArgs: []any{PlatformTenantID, "off"},
		},
		{
			name:     "tenant optional keeps tenant",
			ctx:      func(ctx context.Context) context.Context { return WithTenant(ctx, tenantB) },
			opts:     []TxOption{TenantOptional()},
			wantArgs: []any{tenantB, "off"},
		},
		{
			name:       "invalid tenant",
			ctx:        func(ctx context.Context) context.Context { return WithTenant(ctx, "not-a-uuid") },
			wantReason: errorx.ReasonInvalidArgument,
		},
		{
			name:       "platform not allowed",
			ctx:        AsPlatform,
			wantReason: errorx.ReasonPermissionDenied,
		},
		{
			name:     "platform without tenant",
			ctx:      AsPlatform,
			allow:    true,
			wantArgs: []any{PlatformTenantID, "on"},
		},
		{
			name:     "platform with tenant",
			ctx:      func(ctx context.Context) context.Context { return AsPlatform(WithTenant(ctx, tenantA)) },
			allow:    true,
			wantArgs: []any{tenantA, "on"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pool := &fakePool{}
			d, _ := newTestDB(pool, tt.allow)
			ran := false
			err := d.InTx(tt.ctx(t.Context()), func(context.Context) error {
				ran = true
				return nil
			}, tt.opts...)
			if tt.wantReason != "" {
				require.Error(t, err)
				assert.Equal(t, tt.wantReason, errorx.ReasonOf(err))
				if tt.wantErr != nil {
					assert.True(t, tt.wantErr(err), err)
				}
				assert.False(t, ran)
				assert.Equal(t, 0, pool.begins())
				return
			}
			require.NoError(t, err)
			assert.True(t, ran)
			require.Len(t, pool.txs, 1)
			assert.True(t, pool.txs[0].committed)
			calls := pool.rec.all()
			require.Len(t, calls, 1)
			assert.Equal(t, setScopeSQL, calls[0].sql)
			assert.Equal(t, tt.wantArgs, calls[0].args)
		})
	}
}

func TestInTxFnErrorRollsBack(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	want := errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")
	err := d.InTx(tenantCtx(t), func(context.Context) error { return want })
	require.ErrorIs(t, err, want)
	require.Len(t, pool.txs, 1)
	assert.True(t, pool.txs[0].rolledBack)
	assert.False(t, pool.txs[0].committed)
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.txTotal.WithLabelValues("error")), 0)
}

func TestInTxRollbackErrorJoined(t *testing.T) {
	t.Parallel()
	rbErr := errors.New("rollback failed")
	pool := &fakePool{newTx: func(int) *fakeTx { return &fakeTx{rollbackErr: rbErr} }}
	d, _ := newTestDB(pool, false)
	fnErr := errors.New("fn failed")
	err := d.InTx(tenantCtx(t), func(context.Context) error { return fnErr })
	require.ErrorIs(t, err, fnErr)
	require.ErrorIs(t, err, rbErr)
}

func TestInTxBeginError(t *testing.T) {
	t.Parallel()
	pool := &fakePool{beginErr: pgErr("57P03")}
	d, _ := newTestDB(pool, false)
	err := d.InTx(tenantCtx(t), func(context.Context) error { return nil })
	require.Error(t, err)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
}

func TestInTxSetScopeError(t *testing.T) {
	t.Parallel()
	pool := &fakePool{newTx: func(int) *fakeTx { return &fakeTx{execErr: pgErr("22P02")} }}
	d, _ := newTestDB(pool, false)
	ran := false
	err := d.InTx(WithTenant(t.Context(), tenantA), func(context.Context) error {
		ran = true
		return nil
	})
	require.Error(t, err)
	assert.False(t, ran)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	assert.True(t, pool.txs[0].rolledBack)
}

func TestInTxOptions(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	require.NoError(t, d.InTx(tenantCtx(t), func(context.Context) error { return nil },
		WithIsolation(Serializable), ReadOnly()))
	require.Len(t, pool.txOpts, 1)
	assert.Equal(t, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly}, pool.txOpts[0])
}

// runAsync 在后台执行 InTx，并返回结果通道。
func runAsync(ctx context.Context, d *DB, fn func(ctx context.Context) error, opts ...TxOption) <-chan error {
	done := make(chan error, 1)
	go func() { done <- d.InTx(ctx, fn, opts...) }()
	return done
}

// advanceWhenWaiting 等待被测代码注册退避定时器后推进时钟。
func advanceWhenWaiting(t *testing.T, clk *clock.Fake, d time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	clk.Advance(d)
}

func TestInTxRetriesSerializationFailure(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, clk := newTestDB(pool, false)
	attempts := 0
	done := runAsync(tenantCtx(t), d, func(context.Context) error {
		attempts++
		if attempts < 3 {
			return fmt.Errorf("update: %w", MapError(pgErr(SQLStateSerializationFailure)))
		}
		return nil
	}, WithIsolation(Serializable))
	advanceWhenWaiting(t, clk, 10*time.Millisecond)
	advanceWhenWaiting(t, clk, 20*time.Millisecond)
	require.NoError(t, <-done)
	assert.Equal(t, 3, attempts)
	assert.Equal(t, 3, pool.begins())
	assert.True(t, pool.txs[0].rolledBack)
	assert.True(t, pool.txs[2].committed)
	assert.InDelta(t, 2, testutil.ToFloat64(d.metrics.retries.WithLabelValues(SQLStateSerializationFailure)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.txTotal.WithLabelValues("ok")), 0)
}

func TestInTxRetriesCommitDeadlock(t *testing.T) {
	t.Parallel()
	pool := &fakePool{newTx: func(attempt int) *fakeTx {
		if attempt == 0 {
			return &fakeTx{commitErr: pgErr(SQLStateDeadlockDetected)}
		}
		return &fakeTx{}
	}}
	d, clk := newTestDB(pool, false)
	done := runAsync(tenantCtx(t), d, func(context.Context) error { return nil })
	advanceWhenWaiting(t, clk, 10*time.Millisecond)
	require.NoError(t, <-done)
	assert.Equal(t, 2, pool.begins())
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.retries.WithLabelValues(SQLStateDeadlockDetected)), 0)
}

func TestInTxRetriesExhausted(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, clk := newTestDB(pool, false)
	d.retry.maxRetries = 2
	done := runAsync(tenantCtx(t), d, func(context.Context) error { return pgErr(SQLStateSerializationFailure) })
	advanceWhenWaiting(t, clk, 10*time.Millisecond)
	advanceWhenWaiting(t, clk, 20*time.Millisecond)
	err := <-done
	require.Error(t, err)
	assert.True(t, IsRetryable(err))
	assert.Equal(t, 3, pool.begins())
}

func TestInTxNoRetryOption(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	err := d.InTx(tenantCtx(t), func(context.Context) error { return pgErr(SQLStateSerializationFailure) },
		WithMaxRetries(-1))
	require.Error(t, err)
	assert.Equal(t, 1, pool.begins())
}

func TestInTxCanceledDuringBackoff(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, clk := newTestDB(pool, false)
	ctx, cancel := context.WithCancel(tenantCtx(t))
	done := runAsync(ctx, d, func(context.Context) error { return pgErr(SQLStateSerializationFailure) })
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	cancel()
	err := <-done
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, IsRetryable(err), "应保留最后一次的冲突错误")
	assert.Equal(t, 1, pool.begins())
}

func TestInTxPanicRollsBack(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	assert.PanicsWithValue(t, "boom", func() {
		_ = d.InTx(tenantCtx(t), func(context.Context) error { panic("boom") })
	})
	require.Len(t, pool.txs, 1)
	assert.True(t, pool.txs[0].rolledBack)
}

func TestInTxNested(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	ctx := WithTenant(t.Context(), tenantA)
	err := d.InTx(ctx, func(ctx context.Context) error {
		if err := d.InTx(ctx, func(ctx context.Context) error {
			_, err := d.Exec(ctx, "UPDATE device SET name = $1", "x")
			return err
		}); err != nil {
			return err
		}
		return d.InTx(WithTenant(ctx, tenantB), func(context.Context) error { return nil })
	})
	require.ErrorIs(t, err, ErrTenantMismatch)
	assert.Equal(t, 1, pool.begins(), "嵌套调用应加入外层事务")
	calls := pool.rec.all()
	require.Len(t, calls, 2)
	assert.Equal(t, "tx", calls[1].target)
}

func TestInTxOtherDBDoesNotJoin(t *testing.T) {
	t.Parallel()
	p1, p2 := &fakePool{}, &fakePool{}
	d1, _ := newTestDB(p1, false)
	d2, _ := newTestDB(p2, false)
	err := d1.InTx(tenantCtx(t), func(ctx context.Context) error {
		return d2.InTx(ctx, func(ctx context.Context) error {
			_, err := d1.Exec(ctx, "SELECT 1")
			return err
		})
	})
	require.NoError(t, err)
	assert.Equal(t, 1, p1.begins())
	assert.Equal(t, 1, p2.begins())
	calls := p1.rec.all()
	require.Len(t, calls, 2)
	assert.Equal(t, setScopeSQL, calls[0].sql)
	assert.Equal(t, "tx", calls[1].target, "d1 的语句应进入 d1 的事务")
}

// 两个 DB 的事务并存时，(*DB).Tx 按库取事务，TxFromContext 只返回最内层的事务。
func TestDBTxPerDB(t *testing.T) {
	t.Parallel()
	p1, p2 := &fakePool{}, &fakePool{}
	d1, _ := newTestDB(p1, false)
	d2, _ := newTestDB(p2, false)
	_, ok := d1.Tx(t.Context())
	assert.False(t, ok)
	err := d1.InTx(tenantCtx(t), func(ctx context.Context) error {
		return d2.InTx(ctx, func(ctx context.Context) error {
			tx1, ok := d1.Tx(ctx)
			require.True(t, ok)
			assert.Same(t, p1.txs[0], tx1)
			tx2, ok := d2.Tx(ctx)
			require.True(t, ok)
			assert.Same(t, p2.txs[0], tx2)
			inner, ok := TxFromContext(ctx)
			require.True(t, ok)
			assert.Same(t, p2.txs[0], inner, "TxFromContext 返回最内层（d2）的事务")
			return nil
		})
	})
	require.NoError(t, err)
}

func TestInTxNestedOptions(t *testing.T) {
	tests := []struct {
		name    string
		outer   []TxOption
		inner   []TxOption
		wantErr bool
	}{
		{name: "same default", outer: nil, inner: nil},
		{name: "weaker isolation", outer: []TxOption{WithIsolation(Serializable)}, inner: []TxOption{WithIsolation(RepeatableRead)}},
		{name: "explicit read committed", outer: nil, inner: []TxOption{WithIsolation(ReadCommitted)}},
		{name: "read uncommitted equals read committed", outer: nil, inner: []TxOption{WithIsolation(pgx.ReadUncommitted)}},
		{name: "stricter isolation", outer: nil, inner: []TxOption{WithIsolation(Serializable)}, wantErr: true},
		{
			name:    "repeatable read under serializable required",
			outer:   []TxOption{WithIsolation(RepeatableRead)},
			inner:   []TxOption{WithIsolation(Serializable)},
			wantErr: true,
		},
		{name: "read only under read write", outer: nil, inner: []TxOption{ReadOnly()}, wantErr: true},
		{name: "read only under read only", outer: []TxOption{ReadOnly()}, inner: []TxOption{ReadOnly()}},
		{name: "read write under read only joins", outer: []TxOption{ReadOnly()}, inner: nil},
		{name: "inner retries ignored", outer: nil, inner: []TxOption{WithMaxRetries(5)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pool := &fakePool{}
			d, _ := newTestDB(pool, false)
			ran := false
			err := d.InTx(tenantCtx(t), func(ctx context.Context) error {
				return d.InTx(ctx, func(context.Context) error {
					ran = true
					return nil
				}, tt.inner...)
			}, tt.outer...)
			assert.Equal(t, 1, pool.begins())
			if tt.wantErr {
				require.Error(t, err)
				assert.True(t, IsNestedTxOptions(err), err)
				assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
				assert.False(t, ran)
				return
			}
			require.NoError(t, err)
			assert.True(t, ran)
		})
	}
}

func TestSentinelHelpers(t *testing.T) {
	t.Parallel()
	assert.False(t, IsTenantRequired(errors.New("x")))
	assert.False(t, IsTenantRequired(errorx.Internal(errorx.ReasonInternal, "其他内部错误")))
	assert.True(t, IsTenantRequired(fmt.Errorf("wrap: %w", ErrTenantRequired)))
	assert.False(t, IsNestedTxOptions(ErrTenantRequired))
}

func TestQuerierRouting(t *testing.T) {
	t.Parallel()
	pool := &fakePool{}
	d, _ := newTestDB(pool, false)
	ctx := tenantCtx(t)
	use := func(ctx context.Context) {
		_, _ = d.Exec(ctx, "E")
		rows, _ := d.Query(ctx, "Q")
		rows.Close()
		_ = d.QueryRow(ctx, "R")
		_, _ = d.CopyFrom(ctx, pgx.Identifier{"t"}, []string{"a"}, pgx.CopyFromRows(nil))
		_ = d.SendBatch(ctx, &pgx.Batch{})
	}
	use(ctx)
	_, inTx := TxFromContext(ctx)
	assert.False(t, inTx)
	require.NoError(t, d.InTx(ctx, func(ctx context.Context) error {
		tx, ok := TxFromContext(ctx)
		assert.True(t, ok)
		assert.Same(t, pool.txs[0], tx)
		own, ok := d.Tx(ctx)
		assert.True(t, ok)
		assert.Same(t, pool.txs[0], own)
		use(ctx)
		return nil
	}))
	calls := pool.rec.all()
	require.Len(t, calls, 11, "5 次直连 + 设置租户 + 5 次事务内")
	for i, c := range calls {
		want := "pool"
		if i >= 5 {
			want = "tx"
		}
		assert.Equal(t, want, c.target, c.sql)
	}
	assert.Equal(t, setScopeSQL, calls[5].sql)
}

func TestBackoff(t *testing.T) {
	t.Parallel()
	d, _ := newTestDB(&fakePool{}, false)
	d.retry = retryPolicy{maxRetries: 5, baseDelay: 10 * time.Millisecond, maxDelay: 50 * time.Millisecond}
	assert.Equal(t, 10*time.Millisecond, d.backoff(0))
	assert.Equal(t, 20*time.Millisecond, d.backoff(1))
	assert.Equal(t, 40*time.Millisecond, d.backoff(2))
	assert.Equal(t, 50*time.Millisecond, d.backoff(3))
	assert.Equal(t, 50*time.Millisecond, d.backoff(9))
	d.jitter = func(int64) int64 { return 0 }
	assert.Equal(t, 5*time.Millisecond, d.backoff(0), "抖动下界为一半")
	d.retry.baseDelay, d.retry.maxDelay = 1, 1
	assert.Equal(t, time.Duration(1), d.backoff(0))
}

func TestWaitZeroDelay(t *testing.T) {
	t.Parallel()
	d, _ := newTestDB(&fakePool{}, false)
	require.NoError(t, d.wait(t.Context(), 0))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, d.wait(ctx, 0), context.Canceled)
}

func TestTenantFromAndPlatform(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, ok := TenantFrom(ctx)
	assert.False(t, ok)
	assert.False(t, IsPlatform(ctx))
	got, ok := TenantFrom(withPrincipalTenant(ctx, tenantA))
	assert.True(t, ok)
	assert.Equal(t, tenantA, got)
	_, ok = TenantFrom(withPrincipalTenant(ctx, ""))
	assert.False(t, ok)
	assert.True(t, IsPlatform(AsPlatform(ctx)))
}

func TestPlatformMetric(t *testing.T) {
	t.Parallel()
	d, _ := newTestDB(&fakePool{}, true)
	require.NoError(t, d.InTx(AsPlatform(t.Context()), func(context.Context) error { return nil }))
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.platformTx), 0)
}
