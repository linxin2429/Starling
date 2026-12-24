package schema

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
)

// Requests 是普通 writer 在写入路径上使用的唯一补偿通道，不持有 DDL 能力。
type Requests interface {
	Enqueue(ctx context.Context, t Target) (int64, error)
	Status(ctx context.Context, t Target) (handled int64, state, code string, err error)
	Probe(ctx context.Context) error
}

type failure struct {
	at  time.Time
	err error
}

// Compensator 按超级表合并同一副本的并发补偿，并短时缓存确定性失败。
type Compensator struct {
	Clock    clock.Clock
	Wait     time.Duration
	Requests Requests
	Cache    *Cache
	Breaker  *circuit.Breaker
	flight   singleflight.Group
	mu       sync.Mutex
	failed   map[Target]failure
}

// Compensate 在总等待时限内提交一次请求，读取到不早于本次请求的处理结果后才允许重写。
func (c *Compensator) Compensate(ctx context.Context, t Target) error {
	if c.Breaker.IsOpen() {
		return biz.ErrUnavailable
	}
	_, err, _ := c.flight.Do(t.Database+"/"+t.Stable, func() (any, error) {
		if err := c.cached(t); err != nil {
			return nil, err
		}
		call, cancel := context.WithTimeout(ctx, c.Wait)
		defer cancel()
		n, err := c.Requests.Enqueue(call, t)
		if c.failedCall(err) {
			return nil, fmt.Errorf("提交结构补偿: %w", err)
		}
		if err := c.await(call, t, n); err != nil {
			return nil, err
		}
		if t.Product != (Key{}) {
			_, err = c.Cache.Refresh(call, t.Product)
		}
		return nil, err
	})
	if err != nil {
		return fmt.Errorf("结构补偿: %w", err)
	}
	return nil
}

func (c *Compensator) cached(t Target) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.failed[t]; ok {
		if c.Clock.Since(f.at) < 30*time.Second {
			return f.err
		}
		delete(c.failed, t)
	}
	return nil
}

func (c *Compensator) remember(t Target, code string) error {
	var err error
	switch code {
	case "PRODUCT_NOT_FOUND":
		err = ErrProductNotFound
	case "DATABASE_MISSING":
		err = ErrDatabaseMissing
	case "SCHEMA_CONFLICT":
		err = ErrConflict
	case "ROW_BUDGET_EXCEEDED":
		err = ErrBudget
	default:
		return ErrInvalidSchema
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed == nil {
		c.failed = make(map[Target]failure)
	}
	c.failed[t] = failure{at: c.Clock.Now(), err: err}
	return err
}

func (c *Compensator) failedCall(err error) bool {
	if err == nil {
		c.Breaker.Success(circuit.Read)
		return false
	}
	if !errors.Is(err, context.Canceled) {
		c.Breaker.Failure(circuit.Read, circuit.Target{})
	}
	return true
}

func (c *Compensator) await(ctx context.Context, t Target, n int64) error {
	ticker := c.Clock.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C():
			handled, state, code, err := c.Requests.Status(ctx, t)
			if c.failedCall(err) {
				return fmt.Errorf("读取补偿进度: %w", err)
			}
			if handled < n || state == "pending" {
				continue
			}
			if state == "done" {
				return nil
			}
			return c.remember(t, code)
		}
	}
}
