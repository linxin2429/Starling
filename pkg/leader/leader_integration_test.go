//go:build integration

package leader

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/testutil/mqtest"
)

// TestIntegrationElection 在真实的 nats:2.15.2（-js）上验证选主互斥、接任、fencing 单调递增与断网失主。
func TestIntegrationElection(t *testing.T) {
	url := mqtest.StartNATS(t)
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://"))
	jsA := connect(t, "nats://"+proxy.Addr()) // a 经可切断的代理连接
	jsB := connect(t, url)
	jsC := connect(t, url)
	m := NewMetrics(nil)
	tr := newTracker()
	a := newElector(t, jsA, "a", m)
	b := newElector(t, jsB, "b", m)
	c := newElector(t, jsC, "c", m)

	aLost := make(chan struct{})
	runElector(t, a, func(ctx context.Context) error {
		err := tr.onElected(a, "a")(ctx)
		close(aLost)
		return err
	})
	require.Equal(t, "a", tr.waitElected(t))
	cancelB, resB := runElector(t, b, tr.onElected(b, "b"))
	cancelC, resC := runElector(t, c, tr.onElected(c, "c"))
	stop := map[string]func() error{
		"b": func() error { cancelB(); return <-resB },
		"c": func() error { cancelC(); return <-resC },
	}

	// 互斥：a 持有租约期间 b、c 不会当选（续约多次）。
	tokA, err := a.FencingToken(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		tok, err := a.FencingToken(t.Context())
		return err == nil && tok >= tokA+3
	}, 10*time.Second, 20*time.Millisecond)
	assert.False(t, b.IsLeader())
	assert.False(t, c.IsLeader())

	// 断网：a 续约失败后在租约过期前放弃，租约过期后 b 或 c 接任。
	proxy.Cut()
	select {
	case <-aLost:
	case <-time.After(10 * time.Second):
		t.Fatal("断网后 a 未放弃 leadership")
	}
	second := tr.waitElected(t)
	require.Contains(t, []string{"b", "c"}, second)

	// 接任：当前 leader 退出时按 revision 让出，剩余实例立即接任；网络恢复后的 a 也参与竞选。
	proxy.Restore()
	require.NoError(t, stop[second]())
	third := tr.waitElected(t)
	assert.NotEqual(t, second, third)

	tr.mu.Lock()
	defer tr.mu.Unlock()
	assert.False(t, tr.overlap, "任意时刻至多一个 leader")
	for i := 1; i < len(tr.tokens); i++ {
		assert.Greater(t, tr.tokens[i], tr.tokens[i-1], "fencing token 单调递增")
	}
	assert.GreaterOrEqual(t, len(tr.tokens), 2)
}
