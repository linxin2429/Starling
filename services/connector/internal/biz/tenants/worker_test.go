package tenants

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestDemandTimeoutAndJoin(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setup()
		id := f.tenant.ID
		f.reg.rows[id] = f.tenant // 缺 _synced，不能放行。
		count := 0
		release := make(chan struct{})
		f.source = source(func(ctx context.Context, _ string) ([]biz.Tenant, string, error) {
			count++
			select {
			case <-ctx.Done():
				return nil, "", ctx.Err()
			case <-release:
				return []biz.Tenant{f.tenant}, "", nil
			}
		})
		defer f.start(t)()
		const n = 17
		results := make(chan biz.Result, n)
		for range n {
			go func() { results <- f.Check(t.Context(), id) }()
		}
		synctest.Wait()
		require.Equal(t, 1, count, "相同节点并发上线只能有一次对账")
		short, cancel := context.WithCancel(t.Context())
		canceled := make(chan biz.Result, 1)
		go func() { canceled <- f.Check(short, id) }()
		synctest.Wait()
		cancel()
		require.Equal(t, biz.DependencyUnavailable, <-canceled)
		f.clk.Advance(3*time.Second - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, results)
		f.clk.Advance(time.Nanosecond)
		for range n {
			require.Equal(t, biz.DependencyUnavailable, <-results)
		}
		close(release)
		synctest.Wait()
		require.Equal(t, biz.Accepted, f.Check(t.Context(), id))
		require.Equal(t, 1, count)
	})
}

func TestDemandCooldownAndForcedGap(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		f := setup()
		count := 0
		f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
			count++
			if count < 3 {
				return nil, "", nil
			}
			return []biz.Tenant{f.tenant}, "", nil
		})
		defer f.start(t)()
		id := f.tenant.ID
		require.Equal(t, biz.DependencyUnavailable, f.Check(ctx, id))
		f.clk.Advance(5*time.Second - time.Nanosecond)
		require.Equal(t, biz.DependencyUnavailable, f.Check(ctx, id))
		require.Equal(t, 1, count)
		require.NoError(t, f.OnGap(ctx), "缺口不受按需触发最小间隔限制")
		require.Equal(t, 2, count)
		f.clk.Advance(time.Nanosecond)
		require.Equal(t, biz.Accepted, f.Check(ctx, id))
		require.Equal(t, 3, count)
	})
}

func TestGapAfterSnapshotStarted(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setup()
		ctx := t.Context()
		release := make(chan struct{})
		count := 0
		f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
			count++
			if count == 1 {
				<-release
				return []biz.Tenant{f.tenant}, "", nil
			}
			return []biz.Tenant{{ID: f.tenant.ID, Version: 3}}, "", nil
		})
		defer f.start(t)()
		r := f.request(periodic)
		synctest.Wait()
		require.Equal(t, 1, count)
		gaps := make(chan error, 2)
		for range 2 {
			go func() { gaps <- f.OnGap(ctx) }()
		}
		synctest.Wait()
		require.Empty(t, gaps)
		require.Equal(t, 1, count)
		close(release)
		<-r.done
		require.NoError(t, r.err)
		require.NoError(t, <-gaps)
		require.NoError(t, <-gaps)
		require.Equal(t, 2, count, "缺口必须由稍后启动的一轮对账覆盖")
		require.Equal(t, kick{f.tenant.ID, true}, <-f.kicks)
		require.Equal(t, biz.TenantSuspended, f.Check(ctx, f.tenant.ID))
	})
}

func TestRepairRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setup()
		ctx := t.Context()
		f.seed()
		original := f.reg.synced
		count := 0
		f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
			count++
			if count < 8 {
				return nil, "", errors.New("iam failed")
			}
			return []biz.Tenant{{ID: f.tenant.ID, Version: 3000}}, "", nil
		})
		defer f.start(t)()
		forged := biz.Tenant{ID: f.tenant.ID, Enabled: true, Version: 1 << 62}
		require.NoError(t, f.Apply(ctx, forged))
		synctest.Wait()
		require.Equal(t, 1.0, testutil.ToFloat64(f.metrics.Tenant.WithLabelValues(biz.RejectedJump)))
		require.Equal(t, f.tenant, f.reg.rows[f.tenant.ID])
		require.Empty(t, f.kicks)
		for i, seconds := range []int{1, 2, 4, 8, 16, 30, 30} {
			f.OnDeadLetter(ctx, "invalid")
			f.OnDeadLetter(ctx, "invalid")
			f.clk.Advance(time.Duration(seconds)*time.Second - time.Nanosecond)
			synctest.Wait()
			require.Equal(t, i+1, count, "新死信不能跳过退避")
			require.Equal(t, original, f.reg.synced)
			require.Equal(t, biz.Accepted, f.Check(ctx, f.tenant.ID))
			f.clk.Advance(time.Nanosecond)
			synctest.Wait()
		}
		require.Equal(t, 8, count)
		require.Equal(t, kick{f.tenant.ID, true}, <-f.kicks)
		require.Equal(t, biz.TenantSuspended, f.Check(ctx, f.tenant.ID))
		f.clk.Advance(time.Minute)
		synctest.Wait()
		require.Equal(t, 8, count, "成功后应停止失败重试")
		f.OnDeadLetter(ctx, "permanent")
		synctest.Wait()
		require.Equal(t, 9, count)
		require.Equal(t, kick{f.tenant.ID, true}, <-f.kicks)
	})
}

func TestPeriodicAndAge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setup()
		ctx := t.Context()
		f.seed()
		counter := 0
		f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
			counter++
			if counter > 1 {
				return nil, "", errors.New("iam down")
			}
			return []biz.Tenant{{ID: f.tenant.ID, Version: 3}}, "", nil
		})
		defer f.start(t)()
		f.clk.Advance(270*time.Second - time.Nanosecond)
		synctest.Wait()
		require.Zero(t, counter)
		f.clk.Advance(60*time.Second + time.Nanosecond)
		synctest.Wait()
		require.Equal(t, 1, counter)
		require.Equal(t, kick{f.tenant.ID, false}, <-f.kicks)
		require.Equal(t, biz.TenantSuspended, f.Check(ctx, f.tenant.ID))
		require.Zero(t, testutil.ToFloat64(f.metrics.SyncAge))
		f.clk.Advance(16 * time.Minute)
		synctest.Wait()
		require.Equal(t, 2, counter)
		require.Equal(t, 960.0, testutil.ToFloat64(f.metrics.SyncAge), "失败不能刷新最近成功时间")
	})
}

func TestWorkerStops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setup()
		pending := make(chan error, 1)
		go func() { pending <- f.OnGap(t.Context()) }()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, f.OnGap(ctx), context.Canceled)
		require.NoError(t, f.Run(ctx))
		require.ErrorIs(t, <-pending, context.Canceled)
		require.ErrorIs(t, f.OnGap(t.Context()), context.Canceled)
	})
}

func TestGapFailure(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"page", "empty", "token", "order", "merge", "partial", "mark", "kick"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup()
				f.seed()
				before := f.reg.synced
				f.clk.Advance(time.Minute)
				failure := errors.New("dependency unavailable")
				f.source = source(func(_ context.Context, token string) ([]biz.Tenant, string, error) {
					if token == "" {
						return []biz.Tenant{f.tenant}, "cursor", nil
					}
					switch stage {
					case "page":
						return nil, "", failure
					case "empty":
						return nil, "next", nil
					case "token":
						return []biz.Tenant{f.tenant}, token, nil
					case "order":
						return []biz.Tenant{f.tenant}, "", nil
					default:
						return []biz.Tenant{{ID: idgen.NewV7At(f.clk.Now()), Version: 2}}, "", nil
					}
				})
				switch stage {
				case "merge":
					f.reg.mergeErr = failure
				case "partial":
					f.reg.put = func([]biz.Tenant, int64) []biz.Merge { return nil }
				case "mark":
					f.reg.markErr = failure
				case "kick":
					f.kick = func(context.Context, uuid.UUID, bool) error { return failure }
				}
				defer f.start(t)()
				err := f.OnGap(t.Context())
				require.Error(t, err)
				switch stage {
				case "kick":
					require.ErrorIs(t, err, failure)
					require.Equal(t, f.clk.Now(), f.reg.synced)
				default:
					require.Empty(t, f.kicks)
					require.Equal(t, before, f.reg.synced)
				}
			})
		})
	}
}

func TestMergeUsesActualState(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := setup()
	first, second := f.tenant.ID, idgen.NewV7At(f.clk.Now().Add(time.Second))
	f.reg.rows[first] = biz.Tenant{ID: first, Version: 5, Enabled: true}
	f.reg.rows[second] = biz.Tenant{ID: second, Version: 5}
	f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
		return []biz.Tenant{{ID: first, Version: 4}, {ID: second, Version: 4, Enabled: true}}, "", nil
	})
	require.NoError(t, f.reconcile(ctx, true))
	require.Len(t, f.kicks, 1)
	require.Equal(t, kick{second, true}, <-f.kicks)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, f.disconnect(canceled, []uuid.UUID{first}, true), context.Canceled)
	require.Empty(t, f.kicks)
}

func TestStopDuringBackoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setup()
		f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
			return nil, "", errors.New("iam unavailable")
		})
		stop := f.start(t)
		f.OnDeadLetter(t.Context(), "invalid")
		synctest.Wait()
		require.Equal(t, 3, f.clk.Waiters(), "周期、年龄与第一次退避均在等待")
		f.clk.Advance(time.Second)
		synctest.Wait()
		stop()
	})
}
