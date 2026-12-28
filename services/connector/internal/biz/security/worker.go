package security

import (
	"context"
	"sync"
	"time"
)

// Run 在 UTC 分钟边界封桶。采集器与上报池的生命周期均受节点上下文约束。
func (c *Collector) Run(ctx context.Context) error {
	var workers sync.WaitGroup
	for range workerCount {
		workers.Go(func() {
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case w := <-c.queue:
					c.send(ctx, w)
				}
			}
		})
	}
	defer workers.Wait()
	for ctx.Err() == nil {
		now := c.clock.Now().UTC()
		next := now.Truncate(time.Minute).Add(time.Minute)
		timer := c.clock.NewTimer(next.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C():
			c.seal(c.clock.Now().UTC().Truncate(time.Minute))
		}
	}
	return nil
}

func (c *Collector) send(ctx context.Context, w Window) {
	deadline := w.End.Add(30 * time.Second)
	delay := 100 * time.Millisecond
	for attempt := range 5 {
		left := c.clock.Until(deadline)
		if left <= 0 || ctx.Err() != nil {
			break
		}
		req, cancel := context.WithTimeout(ctx, min(2*time.Second, left))
		err := c.sink.Report(req, w)
		cancel()
		if err == nil {
			c.metrics.SecurityReport("sent")
			c.ack(w)
			return
		}
		if attempt == 4 || c.clock.Until(deadline) <= delay {
			break
		}
		c.metrics.SecurityReport("retry")
		timer := c.clock.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C():
		}
		delay *= 2
	}
	// 不伪造成功。下一轮需要上一窗口的确认记录，否则发不完整样本。
	c.metrics.SecurityReport("dropped")
}

func (c *Collector) ack(w Window) {
	p := c.partition(w.TenantID)
	p.mu.Lock()
	defer p.mu.Unlock()
	lane := p.tenants[w.TenantID]
	if lane == nil || !lane.last.Equal(w.End) {
		return
	}
	lane.acked = w.End
	if w.Retired {
		if lane.quiet() {
			delete(p.tenants, w.TenantID)
		} else {
			// 退场请求在途时重入。保留下一桶的计数，但不能越过原退场沿用覆盖基线。
			lane.idle = 0
			lane.lost = true
		}
		return
	}
	if w.quiet && lane.quiet() {
		lane.idle++
	} else {
		lane.idle = 0
	}
}
