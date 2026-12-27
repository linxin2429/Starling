package productclient

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestRecheck(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		revision int64
		model    int64
		changed  bool
		result   string
	}{
		{"配置更新", 3, 1, true, recheckChanged},
		{"物模型更新", 2, 2, true, recheckChanged},
		{"版本相同", 2, 1, false, recheckUnchanged},
		{"版本回退", 1, 1, false, recheckUnchanged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newCacheEnv(t)
			before, after := cfgAt(2), cfgAt(tc.revision)
			before.ThingModelVersion, after.ThingModelVersion = 1, tc.model
			e.res.returns(keyA, before, after, cfgAt(5))
			require.Equal(t, int64(2), e.revision(t, keyA))
			ctx := t.Context()
			cfg, changed, err := e.cache.Recheck(ctx, keyA)
			require.NoError(t, err)
			assert.Same(t, after, cfg)
			assert.Equal(t, tc.changed, changed)
			assert.Equal(t, tc.revision, e.revision(t, keyA), "调用方后续读取命中新版本")
			e.clk.Advance(10*time.Second - time.Nanosecond)
			cfg, changed, err = e.cache.Recheck(ctx, keyA)
			require.NoError(t, err)
			assert.Same(t, after, cfg)
			assert.False(t, changed, "限速返回当前结果")
			assert.Equal(t, 2, e.res.count(keyA))
			assert.InDelta(t, 1, testutil.ToFloat64(e.cache.rechecks.WithLabelValues(tc.result)), 0)
			e.clk.Advance(time.Nanosecond)
			cfg, changed, err = e.cache.Recheck(ctx, keyA)
			require.NoError(t, err)
			assert.True(t, changed)
			assert.Equal(t, int64(5), cfg.GetRevision())
			assert.Equal(t, 3, e.res.count(keyA))
		})
	}
}

func TestRecheckLimitAndFailure(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	ctx := t.Context()
	_, changed, err := e.cache.Recheck(ctx, Key{})
	require.Error(t, err)
	assert.False(t, changed)

	e.res.returns(keyA, cfgAt(1), errDown, cfgAt(2))
	e.res.returns(idKeyA, cfgAt(1))
	e.revision(t, keyA)
	e.revision(t, idKeyA)
	_, changed, err = e.cache.Recheck(ctx, keyA)
	require.ErrorIs(t, err, errDown)
	assert.False(t, changed)
	assert.InDelta(t, 1, testutil.ToFloat64(e.cache.rechecks.WithLabelValues(refreshError)), 0)
	for _, k := range []Key{keyA, idKeyA} {
		got, updated, err := e.cache.Recheck(ctx, k)
		require.NoError(t, err)
		assert.False(t, updated)
		assert.Equal(t, int64(1), got.GetRevision())
	}
	assert.Equal(t, 2, e.res.count(keyA), "错误同样限速")
	assert.Equal(t, 1, e.res.count(idKeyA), "同一产品按 ID 查询也受限")
	require.True(t, e.observe(2, changeUpdated))
	cfg, changed, err := e.cache.Recheck(ctx, keyA)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Nil(t, cfg, "失效后复核不得返回旧值")
	assert.Equal(t, int64(2), e.revision(t, keyA), "正常的未命中回源不受限")
	k := ByProductKey("other000001")
	other := cfgAt(1)
	other.ProductKey = k.ProductKey
	e.res.returns(k, other, other)
	e.revision(t, k)
	_, changed, err = e.cache.Recheck(ctx, k)
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, 2, e.res.count(k), "不同产品独立限速")
}

func TestRecheckSingleflight(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(1), cfgAt(2), cfgAt(3))
	e.revision(t, keyA)
	started, release := e.res.hold()
	ctx, cancel := context.WithCancel(t.Context())
	fail := make(chan error, 1)
	go func() {
		_, _, err := e.cache.Recheck(ctx, keyA)
		fail <- err
	}()
	require.Equal(t, keyA, <-started)
	cancel()
	require.ErrorIs(t, <-fail, context.Canceled)
	require.True(t, e.observe(3, changeUpdated))
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			cfg, _, err := e.cache.Recheck(t.Context(), keyA)
			if assert.NoError(t, err) {
				assert.Equal(t, int64(3), cfg.GetRevision())
			}
		})
	}
	release()
	wg.Wait()
	assert.Equal(t, int64(3), e.revision(t, keyA), "等待方取消，仍按已观测版本重取并写入")
	assert.Equal(t, 3, e.res.count(keyA), "并发复核只触发一次，另一次回源因旧值被拒")
	assert.InDelta(t, 1, testutil.ToFloat64(e.cache.rechecks.WithLabelValues(recheckChanged)), 0)
	assert.InDelta(t, 0, testutil.ToFloat64(e.cache.rechecks.WithLabelValues(recheckUnchanged)), 0)
}

func TestRecheckBroadcastDuringFetch(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(1), cfgAt(3), cfgAt(3))
	e.revision(t, keyA)
	require.True(t, e.observe(99, changeUpdated))
	cfg, _, err := e.cache.Recheck(t.Context(), keyA)
	require.NoError(t, err)
	assert.Equal(t, int64(3), cfg.GetRevision())
	assert.InDelta(t, 1, e.regressions(t), 0)
	assert.Equal(t, 3, e.res.count(keyA))
}

func TestRecheckByIDAffectsProductKeyBudget(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(idKeyA, cfgAt(1), cfgAt(1))
	e.res.returns(keyA, cfgAt(1))
	e.revision(t, idKeyA)
	e.revision(t, keyA)
	for _, key := range []Key{idKeyA, keyA, idKeyA} {
		got, changed, err := e.cache.Recheck(t.Context(), key)
		require.NoError(t, err)
		assert.False(t, changed)
		assert.Equal(t, int64(1), got.GetRevision())
	}
	assert.Equal(t, 2, e.res.count(idKeyA))
	assert.Equal(t, 1, e.res.count(keyA))
}

func TestRecheckUpstreamRateLimited(t *testing.T) {
	t.Parallel()
	e := newCacheEnv(t)
	e.res.returns(keyA, cfgAt(1), errorx.ResourceExhausted(errorx.ReasonRateLimited, "产品服务限速"))
	e.revision(t, keyA)
	cfg, changed, err := e.cache.Recheck(t.Context(), keyA)
	require.Error(t, err)
	assert.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))
	assert.False(t, changed)
	assert.Nil(t, cfg)
}
