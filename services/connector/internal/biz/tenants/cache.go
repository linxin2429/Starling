// Package tenants 处理接入时的租户启停判定和状态对账（connector 设计第 6.6 节）。
package tenants

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const (
	cacheTTL       = 5 * time.Second
	demandInterval = 5 * time.Second
	demandWait     = 3 * time.Second
)

// Registry 读取租户和首次对账标志，写操作须等持久化确认后才返回。
type Registry interface {
	Tenant(ctx context.Context, id uuid.UUID) (biz.Tenant, bool, error)
	MergeTenants(ctx context.Context, list []biz.Tenant, maxJump int64) ([]biz.Merge, error)
	MarkSynced(ctx context.Context, at time.Time) error
	LastSync(ctx context.Context) (time.Time, error)
}

// Source 是按租户 ID 升序分页的 iam 权威快照来源。
type Source interface {
	List(ctx context.Context, token string) (tenants []biz.Tenant, next string, err error)
}

// Config 使用已经过启动校验的对账间隔和单次版本跳变上限。
type Config struct {
	ResyncInterval time.Duration
	MaxVersionJump int64
}

type entry struct {
	expires time.Time
	result  biz.Result
}

// Cache 由本节点所有连接、域事件消费者和周期对账共用。先启动 Run，再启动消费者。
type Cache struct {
	cfg      Config
	registry Registry
	source   Source
	kick     func(context.Context, uuid.UUID, bool) error
	clock    clock.Clock
	metrics  *telemetry.Metrics
	log      *telemetry.Logger

	mu          sync.Mutex
	entries     map[uuid.UUID]entry
	generation  uint64
	lastSuccess time.Time

	wake         chan struct{}
	repair       chan struct{}
	next, active *flight
	nextDemand   time.Time
	stopped      bool
}

// New 构造节点缓存。kick 负责按租户断开本地会话，第三个参数为真时同步通知其他存活节点。
func New(cfg Config, registry Registry, source Source, kick func(context.Context, uuid.UUID, bool) error,
	clk clock.Clock, m *telemetry.Metrics, logger *telemetry.Logger,
) *Cache {
	for _, result := range []string{biz.Applied, biz.Older, biz.RejectedJump} {
		m.Tenant.WithLabelValues(result)
	}
	return &Cache{
		cfg: cfg, registry: registry, source: source, kick: kick, clock: clk, metrics: m, log: logger,
		entries: make(map[uuid.UUID]entry), lastSuccess: clk.Now(),
		wake: make(chan struct{}, 1), repair: make(chan struct{}, 1),
	}
}

// Check 遇到未知状态时等待一次节点级对账，不能确定状态时拒绝本次连接。
// 对账由 Run 托管，单个连接的超时或断开不影响其他等待者。
func (c *Cache) Check(ctx context.Context, id uuid.UUID) biz.Result {
	if result := c.lookup(ctx, id); result != "" {
		return result
	}
	if r := c.request(demand); r != nil {
		timer := c.clock.NewTimer(demandWait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return biz.DependencyUnavailable
		case <-timer.C():
		case <-r.done:
		}
		// 等待期间事件或其他节点也可能已经写入，不能只依据本节点对账的成败。
		if result := c.lookup(ctx, id); result != "" {
			return result
		}
	}
	return biz.DependencyUnavailable
}

// lookup 返回空值表示租户或首次对账标志缺失。读错误不等同于缺失，避免故障时放大流量。
func (c *Cache) lookup(ctx context.Context, id uuid.UUID) biz.Result {
	for ctx.Err() == nil {
		c.mu.Lock()
		now := c.clock.Now()
		item, ok := c.entries[id]
		gen := c.generation
		c.mu.Unlock()
		if ok && now.Before(item.expires) {
			return item.result
		}

		tenant, known, err := c.registry.Tenant(ctx, id)
		c.mu.Lock()
		if c.generation != gen {
			// 读出后已经踢线或对账。旧值既不能回填，也不能用于当前待定会话。
			c.mu.Unlock()
			continue
		}
		if err != nil || ctx.Err() != nil {
			c.mu.Unlock()
			if ctx.Err() == nil {
				c.log.Failure(ctx, "tenant_read", err)
			}
			return biz.DependencyUnavailable
		}
		if !known {
			c.mu.Unlock()
			return ""
		}
		result := biz.TenantSuspended
		if tenant.Enabled {
			result = biz.Accepted
		}
		c.entries[id] = entry{result: result, expires: now.Add(cacheTTL)}
		c.mu.Unlock()
		return result
	}
	return biz.DependencyUnavailable
}

// Invalidate 先废弃所有在途读，再允许本节点断开会话。
func (c *Cache) Invalidate() {
	c.mu.Lock()
	c.generation++
	clear(c.entries)
	c.mu.Unlock()
}

// Apply 按事件版本合并。即使收到的是旧事件，也按实际合并结果重试未完成的踢线。
func (c *Cache) Apply(ctx context.Context, t biz.Tenant) error {
	merged, err := c.registry.MergeTenants(ctx, []biz.Tenant{t}, c.cfg.MaxVersionJump)
	if err != nil {
		return fmt.Errorf("合并租户事件: %w", err)
	}
	if len(merged) != 1 {
		return errors.New("合并租户事件返回条数异常")
	}
	m := merged[0]
	metrics.AddCtx(ctx, c.metrics.Tenant.WithLabelValues(m.Result), 1)
	if m.Result == biz.RejectedJump {
		c.triggerRepair()
		return nil
	}
	if m.Result == biz.Applied || !m.Enabled {
		c.Invalidate()
	}
	if !m.Enabled {
		return c.kick(ctx, m.ID, true)
	}
	return nil
}

// OnDeadLetter 只排队，不阻塞死信处置，也不清除其他租户共享的首次对账标志。
func (c *Cache) OnDeadLetter(context.Context, string) {
	c.triggerRepair()
}

func (c *Cache) triggerRepair() {
	select {
	case c.repair <- struct{}{}:
	default:
	}
}

// CoveredUntil 为对账留出一小时的时钟、分页和发布延迟余量。
func (c *Cache) CoveredUntil(ctx context.Context) (time.Time, error) {
	last, err := c.registry.LastSync(ctx)
	if err != nil || last.IsZero() {
		return time.Time{}, err
	}
	return last.Add(-time.Hour), nil
}
