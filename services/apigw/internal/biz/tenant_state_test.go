package biz_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// tenantN 返回第 n 个测试租户。
func tenantN(n byte) uuid.UUID {
	id := uuid.MustParse("0190a6b2-6c1e-7cc0-8000-000000000000")
	id[15] = n
	return id
}

func TestTenantStateApplyEvent(t *testing.T) {
	t.Parallel()
	ev := func(id uuid.UUID, e biz.TenantEntry) biz.TenantEvent {
		return biz.TenantEvent{Record: biz.TenantRecord{TenantID: id, Entry: e}, OccurTime: t0.Add(-time.Second)}
	}
	cases := []struct {
		name       string
		existing   map[uuid.UUID]biz.TenantEntry
		event      biz.TenantEvent
		writeErr   error
		wantErr    error
		wantResult string
		want       *biz.TenantEntry
	}{
		{
			name: "新租户写入正常", event: ev(tenantN(1), active(1)), wantResult: biz.TenantEventApplied,
			want: &biz.TenantEntry{Status: biz.TenantActive, Version: 1},
		},
		{
			name: "停用", existing: map[uuid.UUID]biz.TenantEntry{tenantN(1): active(1)}, event: ev(tenantN(1), disabled(2)),
			wantResult: biz.TenantEventApplied, want: &biz.TenantEntry{Status: biz.TenantDisabled, Version: 2},
		},
		{
			name: "旧的 disabled 晚到", existing: map[uuid.UUID]biz.TenantEntry{tenantN(1): active(3)},
			event: ev(tenantN(1), disabled(2)), wantResult: biz.TenantEventStale,
			want: &biz.TenantEntry{Status: biz.TenantActive, Version: 3},
		},
		{
			name: "重复投递", existing: map[uuid.UUID]biz.TenantEntry{tenantN(1): disabled(2)},
			event: ev(tenantN(1), disabled(2)), wantResult: biz.TenantEventStale,
		},
		{
			name: "跳变等于上限", existing: map[uuid.UUID]biz.TenantEntry{tenantN(1): active(10)},
			event: ev(tenantN(1), disabled(1010)), wantResult: biz.TenantEventApplied,
		},
		{
			name: "跳变超过上限", existing: map[uuid.UUID]biz.TenantEntry{tenantN(1): disabled(10)},
			event: ev(tenantN(1), active(1011)), wantResult: biz.TenantEventRejectedJump,
			want: &biz.TenantEntry{Status: biz.TenantDisabled, Version: 10},
		},
		{name: "无基准时以 0 为基准：等于上限", event: ev(tenantN(1), active(1000)), wantResult: biz.TenantEventApplied},
		{name: "无基准时以 0 为基准：超过上限", event: ev(tenantN(1), active(1001)), wantResult: biz.TenantEventRejectedJump},
		{
			name: "版本为 0", event: ev(tenantN(1), active(0)), wantErr: biz.ErrInvalidEvent,
			wantResult: biz.TenantEventInvalid,
		},
		{
			name: "状态非法", event: ev(tenantN(1), biz.TenantEntry{Version: 1}), wantErr: biz.ErrInvalidEvent,
			wantResult: biz.TenantEventInvalid,
		},
		{
			name: "缺少租户", event: ev(uuid.Nil, active(1)), wantErr: biz.ErrInvalidEvent,
			wantResult: biz.TenantEventInvalid,
		},
		{
			name: "缺少发生时间", event: biz.TenantEvent{Record: biz.TenantRecord{TenantID: tenantN(1), Entry: active(1)}},
			wantErr: biz.ErrInvalidEvent, wantResult: biz.TenantEventInvalid,
		},
		{
			name: "写入失败", event: ev(tenantN(1), active(1)), writeErr: biz.ErrStateUnavailable,
			wantErr: biz.ErrStateUnavailable, wantResult: biz.TenantEventError,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newStateEnv(t)
			e.syncedWith(c.existing)
			e.state.set(func(m *memState) { m.writeErr = c.writeErr })
			err := e.tenants.ApplyEvent(context.Background(), c.event)
			if c.wantErr != nil {
				require.ErrorIs(t, err, c.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, 1, e.metrics.count("tenant", c.wantResult))
			if c.want != nil {
				got, ok := e.state.entry(c.event.Record.TenantID)
				require.True(t, ok)
				assert.Equal(t, *c.want, got)
			}
			if c.wantResult == biz.TenantEventApplied {
				assert.Equal(t, []float64{1}, e.metrics.lags, "只对写入成功的事件观测生效延迟")
			}
			if c.wantResult == biz.TenantEventRejectedJump {
				require.Eventually(t, func() bool {
					return e.metrics.count("rebuild", biz.RebuildVersionJump, "ok") == 1
				}, 5*time.Second, time.Millisecond, "跳变被拒后触发全量重建")
			}
		})
	}
	t.Run("无法解码", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		require.ErrorIs(t, e.tenants.Reject(errors.New("坏消息")), biz.ErrInvalidEvent)
		assert.Equal(t, 1, e.metrics.count("tenant", biz.TenantEventInvalid))
	})
}

func TestTenantStateRebuild(t *testing.T) {
	t.Parallel()
	records := []biz.TenantRecord{
		{TenantID: tenantN(1), Entry: active(1)},
		{TenantID: tenantN(2), Entry: disabled(5)},
		{TenantID: tenantN(3), Entry: active(2)},
		{TenantID: tenantN(4), Entry: active(9)},
		{TenantID: tenantN(5), Entry: disabled(3)},
	}
	t.Run("分页合并并标记已同步", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.state.set(func(m *memState) { m.tenants[tenantN(4)] = disabled(10) }) // 表中更新的版本不被列表覆盖
		e.source.set(func(s *memSource) { s.records = records })
		require.NoError(t, e.tenants.RebuildNow(context.Background(), biz.RebuildStartup))
		assert.True(t, e.state.isSynced())
		assert.Equal(t, 3, e.source.callCount(), "5 个租户、每页 2 个")
		got, _ := e.state.entry(tenantN(2))
		assert.Equal(t, disabled(5), got)
		got, _ = e.state.entry(tenantN(4))
		assert.Equal(t, disabled(10), got)
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildStartup, "ok"))
	})
	t.Run("游标失效从第一页重来", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		failed := false
		e.source.set(func(s *memSource) {
			s.records = records
			s.hook = func(_ context.Context, token string) error {
				if token == "p4" && !failed {
					failed = true
					return biz.ErrPageTokenInvalid
				}
				return nil
			}
		})
		require.NoError(t, e.tenants.RebuildNow(context.Background(), biz.RebuildResync))
		assert.Equal(t, 6, e.source.callCount(), "两页之后失效，重来 3 页")
		assert.True(t, e.state.isSynced())
	})
	t.Run("游标反复失效时放弃", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.source.set(func(s *memSource) {
			s.records = records
			s.hook = func(_ context.Context, token string) error {
				if token != "" {
					return biz.ErrPageTokenInvalid
				}
				return nil
			}
		})
		err := e.tenants.RebuildNow(context.Background(), biz.RebuildResync)
		require.ErrorIs(t, err, biz.ErrPageTokenInvalid)
		assert.False(t, e.state.isSynced())
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildResync, "error"))
	})
	t.Run("中途丢失得到 lost 不标记完成", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.source.set(func(s *memSource) {
			s.records = records
			s.hook = func(_ context.Context, token string) error {
				if token == "p2" {
					e.state.lose()
				}
				return nil
			}
		})
		err := e.tenants.RebuildNow(context.Background(), biz.RebuildDLQ)
		require.ErrorIs(t, err, biz.ErrRebuildLost)
		assert.False(t, e.state.isSynced())
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildDLQ, "lost"))
	})
	t.Run("列表中的条目非法", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.source.set(func(s *memSource) {
			s.records = []biz.TenantRecord{{TenantID: tenantN(1), Entry: biz.TenantEntry{Version: 1}}}
		})
		require.Error(t, e.tenants.RebuildNow(context.Background(), biz.RebuildStartup))
	})
	t.Run("存储失败", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.state.set(func(m *memState) { m.writeErr = biz.ErrStateUnavailable })
		require.ErrorIs(t, e.tenants.RebuildNow(context.Background(), biz.RebuildStartup), biz.ErrStateUnavailable)
	})
	t.Run("并发重建共用 _gen", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.source.set(func(s *memSource) { s.records = records[:1] })
		gen, err := e.state.BeginRebuild(context.Background()) // 另一个副本的重建已经开始
		require.NoError(t, err)
		require.NoError(t, e.tenants.RebuildNow(context.Background(), biz.RebuildStartup))
		finished, err := e.state.FinishRebuild(context.Background(), gen)
		require.NoError(t, err)
		assert.True(t, finished, "两个重建互不作废")
	})
}

func TestTenantStateRebuilderMergesRequests(t *testing.T) {
	t.Parallel()
	// 在 synctest bubble 中运行：synctest.Wait 确认 RebuildNow 已并入下一次重建后再放行第一次重建，
	// 否则它可能晚于工作器取走下一次重建，落到第三次重建而一直等待最小间隔
	synctest.Test(t, func(t *testing.T) {
		e := newStateEnv(t)
		release, entered := make(chan struct{}), make(chan struct{}, 4)
		e.source.set(func(s *memSource) {
			s.hook = func(context.Context, string) error {
				entered <- struct{}{}
				<-release
				return nil
			}
		})
		e.tenants.Trigger(biz.RebuildStartup)
		<-entered
		// 第一次重建进行中：之后的请求合并为下一次重建
		for range 3 {
			e.tenants.Trigger(biz.RebuildUnsynced)
		}
		done := make(chan error, 1)
		go func() { done <- e.tenants.RebuildNow(context.Background(), biz.RebuildUnsynced) }()
		synctest.Wait()
		release <- struct{}{}
		e.waitTimers(t, 1) // 下一次重建等待最小间隔
		e.clk.Advance(5 * time.Second)
		<-entered
		close(release)
		require.NoError(t, <-done)
		assert.Equal(t, 2, e.source.callCount())
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildStartup, "ok"))
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnsynced, "ok"))
	})
}

func TestTenantStateInvalidate(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	e.syncedWith(nil)
	require.NoError(t, e.tenants.Invalidate(context.Background()))
	assert.False(t, e.state.isSynced())
	require.Eventually(t, e.state.isSynced, 5*time.Second, time.Millisecond, "失效后触发重建")
	e.waitRebuilds(t, biz.RebuildUnsynced, "ok", 1)
	assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnsynced, "ok"))

	e.state.set(func(m *memState) { m.writeErr = biz.ErrStateUnavailable })
	require.ErrorIs(t, e.tenants.Invalidate(context.Background()), biz.ErrStateUnavailable)
}

func TestTenantStateResync(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.tenants.RunResync(ctx, 10*time.Minute) }()
	e.waitTimers(t, 1)
	e.clk.Advance(10 * time.Minute)
	require.Eventually(t, func() bool { return e.metrics.count("rebuild", biz.RebuildResync, "ok") == 1 },
		5*time.Second, time.Millisecond)
	cancel()
	require.NoError(t, <-done)
}

func TestTenantStateRebuilderExit(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	newRebuilder := func() *biz.TenantStates {
		t.Helper()
		ts, err := biz.NewTenantStates(e.state, e.source, e.state, e.metrics, e.clk,
			slog.New(slog.NewTextHandler(io.Discard, nil)),
			biz.TenantStateConfig{
				PageSize: 10, MinInterval: time.Second, MaxVersionJump: 1, RetryBackoff: biz.DefaultRecoveryBackoff,
			})
		require.NoError(t, err)
		return ts
	}
	// 取消等待后请求仍留在队列里，不能让它占用下一场景的首次重建机会。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, newRebuilder().RebuildNow(ctx, biz.RebuildDLQ), context.Canceled)
	// 工作器在最小间隔的等待中退出时，结束尚未开始的重建
	ts := newRebuilder()
	wctx, wcancel := context.WithCancel(context.Background())
	defer wcancel()
	exited := make(chan error, 1)
	go func() { exited <- ts.RunRebuilder(wctx) }()
	require.NoError(t, ts.RebuildNow(context.Background(), biz.RebuildStartup))
	errc := make(chan error, 1)
	go func() { errc <- ts.RebuildNow(context.Background(), biz.RebuildDLQ) }()
	e.waitTimers(t, 1)
	wcancel()
	require.NoError(t, <-exited)
	require.ErrorIs(t, <-errc, context.Canceled)
}

func TestNewTenantStatesValidation(t *testing.T) {
	t.Parallel()
	e := newStateEnv(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	valid := biz.TenantStateConfig{
		PageSize: 1, MinInterval: time.Second, MaxVersionJump: 1, RetryBackoff: biz.DefaultRecoveryBackoff,
	}
	_, err := biz.NewTenantStates(nil, e.source, e.state, e.metrics, e.clk, logger, valid)
	require.Error(t, err)
	for name, mutate := range map[string]func(c *biz.TenantStateConfig){
		"页大小为 0":   func(c *biz.TenantStateConfig) { c.PageSize = 0 },
		"退避起点为 0":  func(c *biz.TenantStateConfig) { c.RetryBackoff.Base = 0 },
		"退避上限小于起点": func(c *biz.TenantStateConfig) { c.RetryBackoff.Max = c.RetryBackoff.Base / 2 },
	} {
		cfg := valid
		mutate(&cfg)
		_, err = biz.NewTenantStates(e.state, e.source, e.state, e.metrics, e.clk, logger, cfg)
		require.Error(t, err, name)
	}
}

func TestTenantStateRebuildRetry(t *testing.T) {
	t.Parallel()
	// 工作器在失败后按 1s、2s 退避重新排队，开始时刻仍受 5s 最小间隔约束：每一步先等退避定时器，再等最小间隔的剩余部分
	t.Run("失败（error）后退避重试直到成功", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		var fails atomic.Int32
		fails.Store(2)
		e.source.set(func(s *memSource) {
			s.records = []biz.TenantRecord{{TenantID: tenantN(1), Entry: active(1)}}
			s.hook = func(_ context.Context, token string) error {
				if token == "" && fails.Add(-1) >= 0 {
					return errors.New("iam 不可用")
				}
				return nil
			}
		})
		e.tenants.Trigger(biz.RebuildUnsynced)
		e.waitRebuilds(t, biz.RebuildUnsynced, "error", 1)
		e.waitTimers(t, 1)
		e.clk.Advance(time.Second) // 第 1 次失败后的退避
		e.waitTimers(t, 1)
		e.clk.Advance(4 * time.Second) // 最小间隔的剩余部分
		e.waitRebuilds(t, biz.RebuildUnsynced, "error", 2)
		e.waitTimers(t, 1)
		e.clk.Advance(2 * time.Second) // 第 2 次失败后的退避
		e.waitTimers(t, 1)
		e.clk.Advance(3 * time.Second)
		require.Eventually(t, e.state.isSynced, 5*time.Second, time.Millisecond, "第 3 次重建写入 _synced")
		// 重建结果指标在 finish 写入 _synced 之后才记录，先等指标再核对次数
		e.waitRebuilds(t, biz.RebuildUnsynced, "ok", 1)
		assert.Equal(t, 2, e.metrics.count("rebuild", biz.RebuildUnsynced, "error"))
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnsynced, "ok"))

		// 成功后不再排队新的重建
		e.clk.Advance(time.Hour)
		require.Never(t, func() bool { return e.source.callCount() != 3 }, 50*time.Millisecond, time.Millisecond)
		assert.Zero(t, e.clk.Waiters())
	})
	t.Run("中途丢失（lost）后退避重试", func(t *testing.T) {
		t.Parallel()
		e := newStateEnv(t)
		e.syncedWith(nil)
		var lost atomic.Bool
		e.source.set(func(s *memSource) {
			s.hook = func(context.Context, string) error {
				if lost.CompareAndSwap(false, true) {
					e.state.lose() // 第 1 次重建 finish 时 _gen 已变
				}
				return nil
			}
		})
		require.NoError(t, e.tenants.Invalidate(context.Background()))
		e.waitRebuilds(t, biz.RebuildUnsynced, "lost", 1)
		e.waitTimers(t, 1)
		e.clk.Advance(time.Second)
		e.waitTimers(t, 1)
		e.clk.Advance(4 * time.Second)
		require.Eventually(t, e.state.isSynced, 5*time.Second, time.Millisecond)
		e.waitRebuilds(t, biz.RebuildUnsynced, "ok", 1)
		assert.Equal(t, 1, e.metrics.count("rebuild", biz.RebuildUnsynced, "ok"))
	})
}
