package biz

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOutboundBudgetBroadcast(t *testing.T) {
	var budget OutboundBudget
	var gauge float64
	add := func(n float64) { gauge += n }
	m := &Outbound{Topic: "/broadcast/p/all", Payload: []byte("data")}
	cost := int64(outboundOverhead + len(m.Topic) + 10)
	body := int64(len(m.Payload))
	end := m.PrepareBroadcast()
	// 初次准入失败不会复制正文或消耗额度。
	_, _, ok := budget.Retain(m, outboundLimit, add)
	require.False(t, ok)
	require.Nil(t, m.shared.payload)
	require.Zero(t, gauge)
	first, release, ok := budget.Retain(m, 10, add)
	require.True(t, ok)
	require.NotSame(t, &first[0], &m.Payload[0])
	require.Equal(t, body+cost, budget.used.Load())
	release()
	require.Equal(t, body, budget.used.Load())
	require.Equal(t, float64(body), gauge)
	second, releaseSecond, ok := budget.Retain(m, 10, add)
	require.True(t, ok)
	require.Same(t, &first[0], &second[0])
	third, releaseThird, ok := budget.Retain(m, 10, add)
	require.True(t, ok)
	require.Same(t, &first[0], &third[0])
	end()
	require.Equal(t, body+2*cost, budget.used.Load())
	releaseThird()
	require.Equal(t, body+cost, budget.used.Load())
	releaseSecond()
	require.Zero(t, budget.used.Load())
	require.Zero(t, gauge)
	require.Nil(t, m.shared)
	end = m.PrepareBroadcast()
	end()
	require.Zero(t, gauge)
}

func TestOutboundBudgetLimit(t *testing.T) {
	var budget OutboundBudget
	var gauge atomic.Int64
	add := func(n float64) { gauge.Add(int64(n)) }
	m := &Outbound{Payload: []byte("private")}
	const attempts = 32
	held := make(chan func(), attempts)
	var wg sync.WaitGroup
	for range attempts {
		wg.Go(func() {
			_, done, ok := budget.Retain(m, outboundLimit/2-outboundOverhead-len(m.Payload), add)
			if ok {
				held <- done
			}
		})
	}
	wg.Wait()
	close(held)
	require.Len(t, held, 2)
	require.Equal(t, int64(outboundLimit), budget.used.Load())
	require.Equal(t, budget.used.Load(), gauge.Load())
	for done := range held {
		done()
	}
	payload, release, ok := budget.Retain(m, 0, add)
	require.True(t, ok)
	m.Payload[0] = '!'
	require.Equal(t, "private", string(payload))
	release()
	require.Zero(t, budget.used.Load())
	require.Zero(t, gauge.Load())
}

func BenchmarkOutboundBroadcast(b *testing.B) {
	for _, mode := range []string{"independent", "shared"} {
		b.Run(mode, func(b *testing.B) {
			var budget OutboundBudget
			m := &Outbound{Topic: "/broadcast/p/all", Payload: make([]byte, 64<<10)}
			var payloads [1024][]byte
			var releases [1024]func()
			b.ReportAllocs()
			for b.Loop() {
				var end func()
				if mode == "shared" {
					end = m.PrepareBroadcast()
				}
				for i := range payloads {
					payload, done, ok := budget.Retain(m, 0, func(float64) {})
					if !ok {
						b.Fatal("额度不足")
					}
					payloads[i], releases[i] = payload, done
				}
				if end != nil {
					end()
				}
				for i := range releases {
					payloads[i] = nil
					releases[i]()
				}
			}
			require.Zero(b, budget.used.Load())
		})
	}
}
