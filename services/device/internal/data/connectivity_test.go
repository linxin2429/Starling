package data

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func TestConnectivityMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewConnectivityMetrics(reg)
	require.NoError(t, err)
	_, err = NewConnectivityMetrics(reg)
	require.Error(t, err, "重复注册")
	assert.Equal(t, 10, testutil.CollectAndCount(m.events), "预置全部结果")
	m.StatusEvent(biz.StatusStale, biz.ConnOnline)
	assert.InDelta(t, 1, testutil.ToFloat64(m.events.WithLabelValues(biz.StatusStale, "online")), 0)
	assert.InDelta(t, 0, testutil.ToFloat64(m.events.WithLabelValues(biz.StatusStale, "offline")), 0)
	m.StatusEvent(biz.StatusInvalid, biz.ConnSleeping)
	assert.InDelta(t, 1, testutil.ToFloat64(m.events.WithLabelValues(biz.StatusInvalid, "unknown")), 0)
	assert.Equal(t, 10, testutil.CollectAndCount(m.events), "非法事件不能引入新组合")

	var none *ConnectivityMetrics
	none.StatusEvent(biz.StatusApplied, biz.ConnOffline) // nil 接收者安全
	unregistered, err := NewConnectivityMetrics(nil)
	require.NoError(t, err)
	unregistered.StatusEvent(biz.StatusApplied, biz.ConnOffline)
}

// TestConnRankSQLMatchesBiz 校验 SQL 中的秩表达式与 biz.ConnState.Rank 一致（真实库上的合并结果由集成测试覆盖）。
func TestConnRankSQLMatchesBiz(t *testing.T) {
	t.Parallel()
	got := connRankSQL("s")
	for _, s := range []biz.ConnState{biz.ConnOnline, biz.ConnSleeping, biz.ConnOffline} {
		assert.Contains(t, got, "WHEN '"+string(s)+"' THEN "+string(rune('0'+s.Rank())))
	}
	assert.Contains(t, mergeConnectivitySQL, "ON CONFLICT (tenant_id, device_id) DO UPDATE")
	assert.Contains(t, mergeConnectivitySQL, "device_connectivity.epoch < EXCLUDED.epoch")
}

// TestConnectivityRepoOutsideTx 校验仓储方法只能在事务内调用。
func TestConnectivityRepoOutsideTx(t *testing.T) {
	t.Parallel()
	r := NewConnectivityRepo(New(nil, clock.Real(), idgen.V7{}))
	ctx, id := context.Background(), idgen.New()
	_, err := r.LockDevices(ctx, id, []uuid.UUID{id}, nil)
	require.ErrorIs(t, err, errNotInTx)
	_, err = r.MergeConnectivity(ctx, id, []biz.StatusEvent{{}})
	require.ErrorIs(t, err, errNotInTx)
	require.ErrorIs(t, r.SetActivateTimes(ctx, id, []biz.Activation{{DeviceID: id}}), errNotInTx)
}
