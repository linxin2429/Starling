package tenants

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type trigger uint8

const (
	demand trigger = iota
	periodic
	durable
)

type flight struct {
	allNodes bool
	done     chan struct{}
	err      error
}

// Name 返回接入节点中负责租户对账的后台组件名。
func (*Cache) Name() string { return "tenant-state" }

// OnGap 等待在缺口被发现之后开始的完整对账，失败交给消费者重试。
func (c *Cache) OnGap(ctx context.Context) error {
	r := c.request(durable)
	if r == nil {
		return context.Canceled
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return r.err
	}
}

// 同一节点至多一轮执行、一轮排队。连接可以加入在途对账，但缺口和死信必须
// 排入下一轮，在途分页可能已读过该租户，不能交给它覆盖新发现的缺口。
func (c *Cache) request(kind trigger) *flight {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped {
		return nil
	}
	if c.active != nil && kind != durable {
		return c.active
	}
	if c.next == nil {
		if kind == demand {
			now := c.clock.Now()
			if now.Before(c.nextDemand) {
				return nil
			}
			c.nextDemand = now.Add(demandInterval)
		}
		c.next = &flight{done: make(chan struct{})}
		c.wake <- struct{}{}
	}
	c.next.allNodes = c.next.allNodes || kind == durable
	return c.next
}

// Run 串行执行对账，调度和重试独立于分页读取。取消时通知仍在排队的调用方并回收后台任务。
func (c *Cache) Run(ctx context.Context) error {
	var workers sync.WaitGroup
	workers.Go(func() { c.schedule(ctx) })
	workers.Go(func() { c.recoverEvents(ctx) })
	defer workers.Wait()
	defer c.stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case <-c.wake:
		}
		c.mu.Lock()
		r := c.next
		c.active, c.next = r, nil
		c.mu.Unlock()

		r.err = c.reconcile(ctx, r.allNodes)
		if r.err != nil && ctx.Err() == nil {
			c.log.Failure(ctx, "tenant_sync", r.err)
		}
		c.mu.Lock()
		if r.err == nil {
			c.lastSuccess = c.clock.Now()
			c.metrics.SyncAge.Set(0)
		}
		c.active = nil
		close(r.done)
		c.mu.Unlock()
	}
	return nil
}

func (c *Cache) stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopped = true
	if c.next != nil {
		c.next.err = context.Canceled
		close(c.next.done)
		c.next = nil
	}
}

func (c *Cache) interval() time.Duration {
	d := c.cfg.ResyncInterval
	return d - d/10 + rand.N(d/5+1) //nolint:gosec // 仅用于错开各节点的对账时间。
}

func (c *Cache) schedule(ctx context.Context) {
	timer := c.clock.NewTimer(c.interval())
	defer timer.Stop()
	age := c.clock.NewTicker(5 * time.Second)
	defer age.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C():
			c.request(periodic)
			timer.Reset(c.interval())
		case <-age.C():
			c.mu.Lock()
			c.metrics.SyncAge.Set(max(0, c.clock.Since(c.lastSuccess).Seconds()))
			c.mu.Unlock()
		}
	}
}

// recoverEvents 先立即修复，失败后按 1、2、4、8、16、30 秒退避。
// 等待期间的新死信可并入下一次尝试，不能因持续收到异常版本而跳过退避。
func (c *Cache) recoverEvents(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.repair:
		}
		backoff := time.Second
		for c.OnGap(ctx) != nil {
			if !biz.Delay(ctx, c.clock, backoff, nil) {
				return
			}
			backoff = min(2*backoff, 30*time.Second)
			select {
			case <-c.repair:
			default:
			}
		}
	}
}
