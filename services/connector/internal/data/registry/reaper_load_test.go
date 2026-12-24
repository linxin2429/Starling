//go:build integration && load

package registry

import (
	"context"
	"testing"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/services/connector/conf"
)

// 测量从首次扫描至最后一个索引成员清理完成的时间，不含建流、观察期和参与选举。
type timedReaping struct {
	*Registry
	started time.Time
	elapsed chan time.Duration
}

func (r *timedReaping) Scan(ctx context.Context, node string, cursor uint64) ([]string, uint64, error) {
	if r.started.IsZero() {
		r.started = r.clock.Now()
	}
	return r.Registry.Scan(ctx, node, cursor)
}

func (r *timedReaping) FinishReaping(ctx context.Context, node string) (int64, error) {
	n, err := r.Registry.FinishReaping(ctx, node)
	if err == nil && n == 0 {
		select {
		case r.elapsed <- r.clock.Since(r.started):
		default:
		}
	}
	return n, err
}

// TestReaperCapacity 以单个宕机节点的五万条完整会话验证 G4，不依赖设备与产品服务。
func TestReaperCapacity(t *testing.T) {
	const (
		count = 50_000
		page  = 500
	)
	ctx := t.Context()
	reg, _ := openRegistry(t, false)
	node := "connector-lost"
	for offset := 0; offset < count; offset += page {
		pipe := reg.client.Pipeline()
		members := make([]any, 0, page)
		for i := range page {
			s := freshSession(t)
			s.Node = node
			s.Epoch = int64(offset + i + 1)
			pipe.HSet(ctx, key(s.Key), encodeReaperSession(s))
			members = append(members, s.ClientID())
		}
		pipe.SAdd(ctx, session.NodeSessionsKey(node), members...)
		_, err := pipe.Exec(ctx)
		require.NoError(t, err)
	}
	n, err := reg.client.SCard(ctx, session.NodeSessionsKey(node)).Result()
	require.NoError(t, err)
	require.EqualValues(t, count, n)
	score := clock.Real().Now().Add(-time.Second).UnixMilli()
	require.NoError(t, reg.client.ZAdd(ctx, session.NodeIndexKey(), redis.Z{Member: node, Score: float64(score)}).Err())
	written, err := reg.Tombstone(ctx, node)
	require.NoError(t, err)
	require.True(t, written)
	cfg := conf.DefaultConfig()
	timed := &timedReaping{Registry: reg, elapsed: make(chan time.Duration, 1)}
	stream, metrics := startReaper(t, timed, cfg.Reaper, cfg.Node.LeaseTTL)
	select {
	case elapsed := <-timed.elapsed:
		t.Logf("回收 %d 条，耗时 %s，平均 %.1f 条每秒", count, elapsed, count/elapsed.Seconds())
		info, err := stream.Info(ctx)
		require.NoError(t, err)
		require.EqualValues(t, count, info.State.Msgs)
		require.Equal(t, float64(count), promtest.ToFloat64(metrics.Reaped))
		require.LessOrEqual(t, elapsed, 30*time.Second)
	case <-time.After(90 * time.Second):
		t.Fatalf("回收超时，已确认 %v 条", promtest.ToFloat64(metrics.Reaped))
	}
}
