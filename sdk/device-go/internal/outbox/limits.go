// Package outbox 管理保序待发队列，隔离下行应答名额、上报配额与两级确认状态。
package outbox

import (
	"math"
	"time"
)

// bucket 使用单调时钟按需补充令牌，断线不重置突发额度。
type bucket struct {
	rate, burst, tokens float64
	at                  time.Time
}

func newBucket(rate, burst int) bucket {
	return bucket{rate: float64(rate), burst: float64(burst), tokens: float64(burst)}
}

func (b *bucket) delay(now time.Time, n int) time.Duration {
	b.tokens = min(b.burst, b.tokens+now.Sub(b.at).Seconds()*b.rate)
	b.at = now
	if missing := float64(n) - b.tokens; missing > 0 {
		return time.Duration(math.Ceil(missing * float64(time.Second) / b.rate))
	}
	return 0
}

func (q *Queue) take(now time.Time, size int) time.Duration {
	wait := max(q.count.delay(now, 1), q.bytes.delay(now, size))
	if wait == 0 {
		q.count.tokens--
		q.bytes.tokens -= float64(size)
	}
	return wait
}
