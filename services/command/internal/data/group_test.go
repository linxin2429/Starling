package data

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func (g *writeGroups) length(tenant uuid.UUID) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiting[tenant])
}

func TestWriteGroups(t *testing.T) {
	tenant := idgen.New()
	g := &writeGroups{waiting: make(map[uuid.UUID][]*write)}
	add := func() *write { return &write{turn: make(chan bool, 1)} }
	first := add()
	require.True(t, g.join(tenant, first))
	require.True(t, g.join(idgen.New(), add()), "租户之间互不等待")
	writes := make([]*write, maxGroup+2)
	for i := range writes {
		writes[i] = add()
		require.False(t, g.join(tenant, writes[i]))
	}
	require.True(t, g.leave(tenant, writes[0]))
	require.False(t, g.leave(tenant, writes[0]), "已经撤回")
	g.finish(tenant, []*write{first})
	require.True(t, <-writes[1].turn, "由最早的等待者执行下一个事务")
	require.False(t, g.leave(tenant, writes[1]), "已经轮到执行")
	group := g.take(tenant, writes[1])
	require.Len(t, group, maxGroup)
	require.Same(t, writes[1], group[0])
	require.Same(t, writes[maxGroup], group[maxGroup-1])
	require.Equal(t, 1, g.length(tenant), "超过上限的写入留给下一个事务")
	g.finish(tenant, group)
	require.False(t, <-writes[maxGroup].turn, "同组的调用方得到结果")
	require.True(t, <-writes[maxGroup+1].turn)
	g.finish(tenant, g.take(tenant, writes[maxGroup+1]))
	require.True(t, g.join(tenant, add()), "没有等待者时释放租户")
}

// 等待期间 ctx 结束的写入被撤回，执行者发生 panic 时同组的其他写入得到错误，之后的写入照常执行。
func TestSubmitInterrupted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		metrics, err := NewMetrics(prometheus.NewRegistry(), slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		r := NewRepository(Pools{}, clock.Real(), idgen.V7{}, &Events{metrics: metrics})
		tenant := idgen.New()
		holder := &write{}
		require.True(t, r.groups.join(tenant, holder))

		ctx, cancel := context.WithCancel(t.Context())
		canceled := make(chan error, 1)
		go func() { canceled <- r.submit(ctx, tenant, &write{}) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)

		// 没有配置连接池，执行事务时发生 panic。
		panicked := make(chan any, 1)
		go func() {
			defer func() { panicked <- recover() }()
			_ = r.submit(t.Context(), tenant, &write{})
		}()
		synctest.Wait()
		follower := make(chan error, 1)
		go func() { follower <- r.submit(t.Context(), tenant, &write{}) }()
		synctest.Wait()
		r.groups.finish(tenant, []*write{holder})
		require.NotNil(t, <-panicked)
		require.ErrorIs(t, <-follower, errInterrupted)
		require.True(t, r.groups.join(tenant, holder), "租户已释放")
	})
}
