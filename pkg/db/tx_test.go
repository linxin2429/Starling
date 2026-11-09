package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/db/dbtest"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

const (
	tenantA = "0190f5a0-0000-7000-8000-000000000001"
	tenantB = "0190f5a0-0000-7000-8000-000000000002"
)

var testStart = time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)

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
			d, fake, _ := newTestDB(t, tt.allow)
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
				assert.Empty(t, fake.Txs())
				return
			}
			require.NoError(t, err)
			assert.True(t, ran)
			txs := fake.Txs()
			require.Len(t, txs, 1)
			assert.True(t, txs[0].Committed)
			calls := fake.Calls()
			require.Len(t, calls, 1)
			assert.True(t, isScope(calls[0].SQL), calls[0].SQL)
			assert.Equal(t, 1, calls[0].Tx)
			assert.Equal(t, tt.wantArgs, calls[0].Args)
		})
	}
}

func TestInTxFnErrorRollsBack(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	want := errorx.NotFound("DEVICE_NOT_FOUND", "设备不存在")
	err := d.InTx(tenantCtx(t), func(context.Context) error { return want })
	require.ErrorIs(t, err, want)
	txs := fake.Txs()
	require.Len(t, txs, 1)
	assert.True(t, txs[0].RolledBack)
	assert.False(t, txs[0].Committed)
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.txTotal.WithLabelValues("error")), 0)
}

func TestInTxRollbackErrorJoined(t *testing.T) {
	t.Parallel()
	rbErr := errors.New("rollback failed")
	d, fake, _ := newTestDB(t, false)
	fake.FailRollback(rbErr)
	fnErr := errors.New("fn failed")
	err := d.InTx(tenantCtx(t), func(context.Context) error { return fnErr })
	require.ErrorIs(t, err, fnErr)
	require.ErrorIs(t, err, rbErr)
}

func TestInTxBeginError(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	fake.FailBegin(pgErr("57P03"))
	err := d.InTx(tenantCtx(t), func(context.Context) error { return nil })
	require.Error(t, err)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
}

func TestInTxSetScopeError(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	fake.On(`set_config`).Fail(pgErr("22P02"))
	ran := false
	err := d.InTx(WithTenant(t.Context(), tenantA), func(context.Context) error {
		ran = true
		return nil
	})
	require.Error(t, err)
	assert.False(t, ran)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	assert.True(t, fake.Txs()[0].RolledBack)
}

// ctx 在事务中途结束时 database/sql 已自动回滚：提交返回 ctx 的错误，回滚的 ErrTxDone 不视为错误。
func TestInTxContextCanceledBeforeCommit(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	rolledBack := func(i int) func() bool {
		return func() bool { txs := fake.Txs(); return len(txs) > i && txs[i].RolledBack }
	}
	ctx, cancel := context.WithCancel(tenantCtx(t))
	err := d.InTx(ctx, func(context.Context) error {
		cancel()
		require.Eventually(t, rolledBack(0), 5*time.Second, time.Millisecond, "等待 database/sql 自动回滚")
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, errorx.CodeCanceled, errorx.CodeOf(err))

	ctx, cancel = context.WithCancel(tenantCtx(t))
	fnErr := errors.New("fn failed")
	err = d.InTx(ctx, func(context.Context) error {
		cancel()
		require.Eventually(t, rolledBack(1), 5*time.Second, time.Millisecond)
		return fnErr
	})
	require.ErrorIs(t, err, fnErr)
	assert.NotErrorIs(t, err, sql.ErrTxDone, "已自动回滚的事务不再报告回滚错误")
}

func TestInTxOptions(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	require.NoError(t, d.InTx(tenantCtx(t), func(context.Context) error { return nil },
		WithIsolation(Serializable), ReadOnly()))
	txs := fake.Txs()
	require.Len(t, txs, 1)
	assert.Equal(t, sql.LevelSerializable, txs[0].Isolation)
	assert.True(t, txs[0].ReadOnly)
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
	d, fake, clk := newTestDB(t, false)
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
	txs := fake.Txs()
	require.Len(t, txs, 3)
	assert.True(t, txs[0].RolledBack)
	assert.True(t, txs[2].Committed)
	assert.InDelta(t, 2, testutil.ToFloat64(d.metrics.retries.WithLabelValues(SQLStateSerializationFailure)), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.txTotal.WithLabelValues("ok")), 0)
}

func TestInTxRetriesCommitDeadlock(t *testing.T) {
	t.Parallel()
	d, fake, clk := newTestDB(t, false)
	fake.FailCommit(pgErr(SQLStateDeadlockDetected))
	done := runAsync(tenantCtx(t), d, func(context.Context) error { return nil })
	advanceWhenWaiting(t, clk, 10*time.Millisecond)
	require.NoError(t, <-done)
	assert.Len(t, fake.Txs(), 2)
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.retries.WithLabelValues(SQLStateDeadlockDetected)), 0)
}

func TestInTxRetriesExhausted(t *testing.T) {
	t.Parallel()
	d, fake, clk := newTestDB(t, false)
	d.retry.maxRetries = 2
	done := runAsync(tenantCtx(t), d, func(context.Context) error { return pgErr(SQLStateSerializationFailure) })
	advanceWhenWaiting(t, clk, 10*time.Millisecond)
	advanceWhenWaiting(t, clk, 20*time.Millisecond)
	err := <-done
	require.Error(t, err)
	assert.True(t, IsRetryable(err))
	assert.Len(t, fake.Txs(), 3)
}

func TestInTxNoRetryOption(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	err := d.InTx(tenantCtx(t), func(context.Context) error { return pgErr(SQLStateSerializationFailure) },
		WithMaxRetries(-1))
	require.Error(t, err)
	assert.Len(t, fake.Txs(), 1)
}

func TestInTxCanceledDuringBackoff(t *testing.T) {
	t.Parallel()
	d, fake, clk := newTestDB(t, false)
	ctx, cancel := context.WithCancel(tenantCtx(t))
	done := runAsync(ctx, d, func(context.Context) error { return pgErr(SQLStateSerializationFailure) })
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	cancel()
	err := <-done
	require.ErrorIs(t, err, context.Canceled)
	assert.True(t, IsRetryable(err), "应保留最后一次的冲突错误")
	assert.Len(t, fake.Txs(), 1)
}

func TestInTxPanicRollsBack(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	assert.PanicsWithValue(t, "boom", func() {
		_ = d.InTx(tenantCtx(t), func(context.Context) error { panic("boom") })
	})
	txs := fake.Txs()
	require.Len(t, txs, 1)
	assert.True(t, txs[0].RolledBack)
}

func TestInTxNested(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	ctx := WithTenant(t.Context(), tenantA)
	err := d.InTx(ctx, func(ctx context.Context) error {
		if err := d.InTx(ctx, func(ctx context.Context) error {
			return d.Conn(ctx).Exec("UPDATE device SET name = ?", "x").Error
		}); err != nil {
			return err
		}
		return d.InTx(WithTenant(ctx, tenantB), func(context.Context) error { return nil })
	})
	require.ErrorIs(t, err, ErrTenantMismatch)
	assert.Len(t, fake.Txs(), 1, "嵌套调用应加入外层事务")
	calls := fake.Calls()
	require.Len(t, calls, 2)
	assert.Equal(t, "UPDATE device SET name = $1", calls[1].SQL)
	assert.Equal(t, 1, calls[1].Tx)
}

func TestInTxOtherDBDoesNotJoin(t *testing.T) {
	t.Parallel()
	d1, f1, _ := newTestDB(t, false)
	d2, f2, _ := newTestDB(t, false)
	err := d1.InTx(tenantCtx(t), func(ctx context.Context) error {
		return d2.InTx(ctx, func(ctx context.Context) error {
			return d1.Conn(ctx).Exec("SELECT 1").Error
		})
	})
	require.NoError(t, err)
	assert.Len(t, f1.Txs(), 1)
	assert.Len(t, f2.Txs(), 1)
	calls := f1.Calls()
	require.Len(t, calls, 2)
	assert.True(t, isScope(calls[0].SQL))
	assert.Equal(t, 1, calls[1].Tx, "d1 的语句应进入 d1 的事务")
}

// 两个 DB 的事务并存时，(*DB).Tx 按库取事务，TxFromContext 只返回最内层的事务。
func TestDBTxPerDB(t *testing.T) {
	t.Parallel()
	d1, f1, _ := newTestDB(t, false)
	d2, f2, _ := newTestDB(t, false)
	_, ok := d1.Tx(t.Context())
	assert.False(t, ok)
	err := d1.InTx(tenantCtx(t), func(ctx context.Context) error {
		return d2.InTx(ctx, func(ctx context.Context) error {
			tx1, ok := d1.Tx(ctx)
			require.True(t, ok)
			require.NoError(t, tx1.Exec("SELECT 'd1'").Error)
			tx2, ok := d2.Tx(ctx)
			require.True(t, ok)
			require.NoError(t, tx2.Exec("SELECT 'd2'").Error)
			inner, ok := TxFromContext(ctx)
			require.True(t, ok)
			return inner.Exec("SELECT 'inner'").Error
		})
	})
	require.NoError(t, err)
	assert.Equal(t, []dbtest.Call{{SQL: "SELECT 'd1'", Args: []any{}, Tx: 1}}, f1.Calls()[1:])
	assert.Equal(t, []dbtest.Call{
		{SQL: "SELECT 'd2'", Args: []any{}, Tx: 1},
		{SQL: "SELECT 'inner'", Args: []any{}, Tx: 1},
	}, f2.Calls()[1:], "TxFromContext 返回最内层（d2）的事务")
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
		{name: "read uncommitted equals read committed", outer: nil, inner: []TxOption{WithIsolation(sql.LevelReadUncommitted)}},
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
			d, fake, _ := newTestDB(t, false)
			ran := false
			err := d.InTx(tenantCtx(t), func(ctx context.Context) error {
				return d.InTx(ctx, func(context.Context) error {
					ran = true
					return nil
				}, tt.inner...)
			}, tt.outer...)
			assert.Len(t, fake.Txs(), 1)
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

func TestConnRouting(t *testing.T) {
	t.Parallel()
	d, fake, _ := newTestDB(t, false)
	ctx := tenantCtx(t)
	use := func(ctx context.Context) {
		require.NoError(t, d.Conn(ctx).Exec("E").Error)
		var n int
		require.ErrorIs(t, d.Conn(ctx).Raw("Q").Row().Scan(&n), sql.ErrNoRows)
	}
	use(ctx)
	_, inTx := TxFromContext(ctx)
	assert.False(t, inTx)
	require.NoError(t, d.InTx(ctx, func(ctx context.Context) error {
		_, ok := TxFromContext(ctx)
		assert.True(t, ok)
		_, ok = d.Tx(ctx)
		assert.True(t, ok)
		use(ctx)
		return nil
	}))
	calls := fake.Calls()
	require.Len(t, calls, 5, "2 次直连 + 设置租户 + 2 次事务内")
	for i, c := range calls {
		want := 0
		if i >= 2 {
			want = 1
		}
		assert.Equal(t, want, c.Tx, c.SQL)
	}
	assert.True(t, isScope(calls[2].SQL))
}

func TestBackoff(t *testing.T) {
	t.Parallel()
	d, _, _ := newTestDB(t, false)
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
	d, _, _ := newTestDB(t, false)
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
	d, _, _ := newTestDB(t, true)
	require.NoError(t, d.InTx(AsPlatform(t.Context()), func(context.Context) error { return nil }))
	assert.InDelta(t, 1, testutil.ToFloat64(d.metrics.platformTx), 0)
}
