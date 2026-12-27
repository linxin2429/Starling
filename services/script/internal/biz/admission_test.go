package biz

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestTenantAndReplicaAdmission(t *testing.T) {
	l := testLimits()
	l.TenantConcurrency, l.TenantQueued = 1, 1
	l.TenantBytes, l.PendingBytes, l.PendingBatches = 10, 15, 3
	a := newAdmission(clock.Real(), l)
	t1, err := a.admit(uuid.UUID{1}, 10, false)
	require.NoError(t, err)
	_, err = a.admit(uuid.UUID{1}, 1, false)
	require.ErrorIs(t, err, ErrTenantBusy)
	t2, err := a.admit(uuid.UUID{2}, 1, false)
	require.NoError(t, err)
	t3, err := a.admit(uuid.UUID{2}, 1, false)
	require.NoError(t, err)
	_, err = a.admit(uuid.UUID{2}, 0, false)
	require.ErrorIs(t, err, ErrTenantBusy)
	_, err = a.admit(uuid.UUID{3}, 0, false)
	require.ErrorIs(t, err, ErrUnavailable)
	t2.finish()
	_, err = a.admit(uuid.UUID{3}, 6, false)
	require.ErrorIs(t, err, ErrUnavailable)
	t1.finish()
	t3.finish()
	assert.Empty(t, a.tenants)
	assert.Zero(t, a.bytes)
}

func TestDispatchFairness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAdmission(clock.Real(), testLimits())
		book := func(id byte) *ticket {
			t.Helper()
			tk, err := a.admit(uuid.UUID{id}, 10, false)
			require.NoError(t, err)
			return tk
		}
		start := func(id byte) *ticket {
			t.Helper()
			tk := book(id)
			require.NoError(t, tk.wait(t.Context(), time.Second))
			return tk
		}
		wait := func(tk *ticket) <-chan error {
			ch := make(chan error, 1)
			go func() { ch <- tk.wait(t.Context(), time.Second) }()
			synctest.Wait()
			return ch
		}
		first, second, third := start(1), start(1), start(2)
		queued := book(2)
		pending := wait(queued)
		assert.Empty(t, pending)
		fourth := start(3)
		newA, newB := book(4), book(5)
		next, last := wait(newA), wait(newB)
		fourth.release()
		require.NoError(t, <-next)
		assert.Empty(t, pending)
		first.release()
		require.NoError(t, <-last)
		assert.Empty(t, pending)
		second.release()
		assert.Empty(t, pending)
		newA.release()
		require.NoError(t, <-pending)
		newB.release()
		third.release()
		queued.release()
		for _, tk := range []*ticket{first, second, third, fourth, queued, newA, newB} {
			tk.finish()
		}
		assert.Empty(t, a.tenants)
		assert.Empty(t, a.queue)
	})
}

func TestAdmissionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := testLimits()
		l.Slots, l.TenantConcurrency = 2, 1
		a := newAdmission(clock.Real(), l)
		held := make([]*ticket, 0, 2)
		for _, tenant := range []uuid.UUID{{1}, {2}} {
			tk, err := a.admit(tenant, 1, false)
			require.NoError(t, err)
			require.NoError(t, tk.wait(t.Context(), time.Second))
			held = append(held, tk)
		}
		for _, tc := range []struct {
			id        byte
			remaining time.Duration
			expected  error
		}{
			{1, time.Second, ErrTenantBusy},
			{1, 400 * time.Millisecond, ErrUnavailable},
			{3, time.Second, ErrUnavailable},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), tc.remaining)
			tk, err := a.admit(uuid.UUID{tc.id}, 1, false)
			require.NoError(t, err)
			require.ErrorIs(t, tk.wait(ctx, time.Second), tc.expected)
			cancel()
			tk.finish()
		}
		for _, tk := range held {
			tk.release()
			tk.finish()
		}
		assert.Empty(t, a.tenants)
		assert.Empty(t, a.queue)
	})
}

func TestReserveForSingleBatch(t *testing.T) {
	for _, drop := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			a := newAdmission(clock.Real(), testLimits())
			book := func(id byte) *ticket {
				t.Helper()
				tk, err := a.admit(uuid.UUID{id}, 10, false)
				require.NoError(t, err)
				return tk
			}
			first, second, third := book(1), book(1), book(2)
			for _, active := range []*ticket{first, second, third} {
				require.NoError(t, active.wait(t.Context(), time.Second))
			}
			backlog, pending := book(3), book(3)
			result := make(chan error, 1)
			go func() { result <- backlog.wait(t.Context(), time.Second) }()
			synctest.Wait()
			require.Empty(t, result)
			if drop {
				// 同租户另一批在回源时取消，剩余一个等待者应立即获准。
				pending.finish()
				synctest.Wait()
				require.NotEmpty(t, result)
			} else {
				regular := book(4)
				require.NoError(t, regular.wait(t.Context(), time.Second))
				first.release()
				synctest.Wait()
				require.NotEmpty(t, result)
				regular.release()
				regular.finish()
				pending.finish()
			}
			require.NoError(t, <-result)
			if drop {
				first.release()
			}
			first.finish()
			for _, active := range []*ticket{second, third, backlog} {
				active.release()
				active.finish()
			}
			require.Zero(t, a.activeTenants)
			require.Empty(t, a.tenants)
		})
	}
}

func TestSecondTenantCanAlwaysStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := testLimits()
		l.Slots = 3
		a := newAdmission(clock.Real(), l)
		// 仅有 A 在执行时，B 即使有两批等待也应能立即使用最后一槽。
		var batch [4]*ticket
		for i, id := range []byte{1, 1, 2, 2} {
			tk, err := a.admit(uuid.UUID{id}, 1, false)
			require.NoError(t, err)
			batch[i] = tk
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for _, tk := range batch[:3] {
			require.NoError(t, tk.wait(ctx, time.Second))
		}
		require.Equal(t, 2, a.activeTenants)
		for _, tk := range batch[:3] {
			tk.release()
			tk.finish()
		}
		batch[3].finish()
		require.Zero(t, a.activeTenants)
		require.Empty(t, a.tenants)
	})
}

// TestBackloggedTenants 在可控时钟下复现同一副本中多个租户同时追赶积压。
// 用已知的单条耗时分离调度延迟与宿主机 CPU 抖动，真实进程另由 BenchmarkReplica 测量。
func TestBackloggedTenants(t *testing.T) {
	for _, n := range []int{2, 3} {
		t.Run(fmt.Sprintf("%d个慢租户", n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				checkBacklog(t, n)
			})
		})
	}
}

func checkBacklog(t *testing.T, slow int) {
	t.Helper()
	u, _ := setup(nil)
	u.source = sourceFunc(func(context.Context, Key) (Source, error) {
		<-u.clk.After(time.Millisecond)
		return Source{Code: "published"}, nil
	})
	u.engine = engineFunc(func(_ context.Context, key Key, _ Function) (Session, error) {
		item := 1200 * time.Microsecond
		if key.TenantID[0] < 100 {
			item = 45 * time.Millisecond
		}
		return &scriptSession{run: func(ctx context.Context, _ int) (Result, error) {
			select {
			case <-ctx.Done():
				return Result{}, ctx.Err()
			case <-u.clk.After(item):
				return Result{Status: OK}, nil
			}
		}}, nil
	})
	const duration = 10 * time.Second
	stop := u.clk.Now().Add(duration)
	var g errgroup.Group
	completed := make([]atomic.Int32, slow)
	for i := range slow {
		for range 4 {
			g.Go(func() error {
				b := batch(16)
				b.Key.TenantID[0] = byte(i + 1)
				for u.clk.Now().Before(stop) {
					out, err := u.Execute(t.Context(), b)
					if err != nil && !errors.Is(err, ErrTenantBusy) && !errors.Is(err, ErrUnavailable) {
						return err
					}
					if len(out) == len(b.Inputs) {
						completed[i].Add(1)
					}
				}
				return nil
			})
		}
	}
	// 50 个其他租户轮流发送，每秒合计 20 批。
	for i := range 200 {
		g.Go(func() error {
			<-u.clk.After(time.Duration(i) * 50 * time.Millisecond)
			b := batch(16)
			b.Key.TenantID[0] = byte(100 + i%50)
			out, err := u.Execute(t.Context(), b)
			if err != nil {
				return fmt.Errorf("普通租户第 %d 批: %w", i, err)
			}
			if len(out) != len(b.Inputs) {
				return fmt.Errorf("普通租户第 %d 批只返回 %d 条", i, len(out))
			}
			for _, r := range out {
				if r.Status != OK {
					return fmt.Errorf("普通租户第 %d 批的状态为 %d", i, r.Status)
				}
			}
			return nil
		})
	}
	require.NoError(t, g.Wait())
	for i := range completed {
		require.Positive(t, completed[i].Load())
	}
	require.Empty(t, u.admission.tenants)
}
