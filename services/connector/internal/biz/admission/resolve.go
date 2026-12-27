package admission

import (
	"context"
	"time"

	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/clock"
)

// 每个产品、整个节点各自只让队首等待下一个令牌。重连尖峰时，令牌补充无需同时唤醒数千个请求。
type sourceBucket struct {
	tokens *rate.Limiter
	front  chan struct{}
}

func newSourceBucket(l Limit) *sourceBucket {
	return &sourceBucket{tokens: l.bucket(), front: make(chan struct{}, 1)}
}

// acquire 持有队首直至调用者释放。等待中不扣减令牌，取消也不会在后续时隙留下预约。
func (b *sourceBucket) acquire(ctx context.Context, clk clock.Clock) bool {
	select {
	case <-ctx.Done():
		return false
	case b.front <- struct{}{}:
	}
	for ctx.Err() == nil {
		now := clk.Now()
		if b.tokens.TokensAt(now) >= 1 {
			return true
		}
		slot := b.tokens.ReserveN(now, 1)
		delay := slot.DelayFrom(now)
		slot.CancelAt(now)
		timer := clk.NewTimer(max(delay, time.Nanosecond))
		select {
		case <-timer.C():
		case <-ctx.Done():
			timer.Stop()
		}
	}
	b.release()
	return false
}

func (b *sourceBucket) release() { <-b.front }

func (g *Gate) productBucket(key string) *sourceBucket {
	g.resolveMu.Lock()
	defer g.resolveMu.Unlock()
	product, ok := g.products.get(key)
	if !ok {
		product = newSourceBucket(g.limits.ResolvePerProduct)
		g.products.add(key, product)
	}
	return product
}

// Resolve 在调用方给定的建会话预算内等待回源名额。先按产品排队，避免单个产品耗尽节点名额。
func (g *Gate) Resolve(ctx context.Context, productKey string) bool {
	product := g.productBucket(productKey)
	if !product.acquire(ctx, g.clk) {
		return false
	}
	defer product.release()
	if !g.global.acquire(ctx, g.clk) {
		return false
	}
	defer g.global.release()
	now := g.clk.Now()
	return product.tokens.AllowN(now, 1) && g.global.tokens.AllowN(now, 1)
}
