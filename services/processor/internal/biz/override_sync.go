package biz

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
)

const (
	cleanupBatch   = 50
	cleanupWorkers = 10
	cleanupTimeout = 500 * time.Millisecond
)

// makeRoom 只在新增且已满时调用。核实后只删除仍然匹配的记录，避免覆盖并发重置。
func (u *Overrides) makeRoom(ctx context.Context) error {
	read, done := context.WithTimeout(ctx, overrideStoreTimeout)
	entries, err := u.store.List(read)
	done()
	if err != nil {
		return ErrOverrideUnavailable.WithCause(err)
	}
	if len(entries) < MaxOverrides {
		return nil
	}
	open := slices.DeleteFunc(entries, func(o Override) bool { return o.Action != OverrideOpen })
	slices.SortFunc(open, func(a, b Override) int {
		return cmp.Or(a.UpdateTime.Compare(b.UpdateTime), cmp.Compare(a.Sequence, b.Sequence))
	})
	stale := u.staleOverrides(ctx, open[:min(len(open), cleanupBatch)])
	call, cancel := context.WithTimeout(ctx, overrideStoreTimeout)
	defer cancel()
	left, err := u.store.Prune(call, stale)
	if err != nil {
		return ErrOverrideUnavailable.WithCause(err)
	}
	if left >= MaxOverrides {
		return ErrOverrideQuota
	}
	return nil
}

// staleOverrides 全部候选共用一次 500 ms 时限。超时、网络故障等无法确认的记录继续保留。
func (u *Overrides) staleOverrides(ctx context.Context, entries []Override) []Override {
	check, cancel := context.WithTimeout(ctx, cleanupTimeout)
	defer cancel()
	jobs := make(chan Override, len(entries))
	for _, entry := range entries {
		jobs <- entry
	}
	close(jobs)
	stale := make(chan Override, len(entries))
	var workers sync.WaitGroup
	for range min(len(entries), cleanupWorkers) {
		workers.Go(func() {
			for entry := range jobs {
				if check.Err() != nil {
					return
				}
				version, err := u.products.ScriptVersion(check, entry.OverrideKey)
				if check.Err() != nil {
					return
				}
				if errors.Is(err, ErrOverrideProductNotFound) || (err == nil && version != entry.ScriptVersion) {
					stale <- entry
				}
			}
		})
	}
	workers.Wait()
	close(stale)
	out := make([]Override, 0, len(stale))
	for entry := range stale {
		out = append(out, entry)
	}
	return out
}

// OverrideCircuits 把人工干预应用到本副本的脚本客户端。
type OverrideCircuits interface {
	OpenCircuit(tenantID, productID uuid.UUID, version int64)
	ResetCircuit(tenantID, productID uuid.UUID, version int64)
}

// OverrideSync 在启动及运行期间读取控制表，仅应用新的干预。读不到记录不能视为重置。
type OverrideSync struct {
	store    OverrideStore
	circuits OverrideCircuits
	metrics  OverrideMetrics
	logger   *slog.Logger
	clock    clock.Clock
	interval time.Duration
	through  int64
}

// NewOverrideSync 创建本副本的干预同步组件。interval 由服务配置校验。
func NewOverrideSync(store OverrideStore, circuits OverrideCircuits, metrics OverrideMetrics,
	logger *slog.Logger, clk clock.Clock, interval time.Duration,
) *OverrideSync {
	return &OverrideSync{
		store: store, circuits: circuits, metrics: metrics,
		logger: logger, clock: clk, interval: interval,
	}
}

// Name 返回组件名。
func (*OverrideSync) Name() string { return "processor-script-overrides" }

// Load 在启动消费及 Run 前调用，首次加载最多等待 2 s，失败由 Run 重试。
func (s *OverrideSync) Load(ctx context.Context) { s.poll(ctx, 2*time.Second) }

// Run 定时同步所有租户的干预，退出时不再发起新查询。
func (s *OverrideSync) Run(ctx context.Context) error {
	ticker := s.clock.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			s.poll(ctx, overrideStoreTimeout)
		}
	}
}

func (s *OverrideSync) poll(ctx context.Context, budget time.Duration) {
	call, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	rows, err := s.store.List(call)
	if err != nil {
		if ctx.Err() == nil {
			s.metrics.OverrideSyncFailure()
			s.logger.WarnContext(ctx, "脚本熔断控制表同步失败，保留上次干预", log.Err(err))
		}
		return
	}
	// 单个哈希的原子快照。每次写入都分配全表递增序号，用已经应用的最大值避免重复清除自动熔断。
	slices.SortFunc(rows, func(a, b Override) int { return cmp.Compare(a.Sequence, b.Sequence) })
	now := s.clock.Now()
	opened := 0
	for _, row := range rows {
		if row.Action == OverrideOpen {
			opened++
		}
		if row.Sequence <= s.through || row.expired(now) {
			continue
		}
		switch row.Action {
		case OverrideOpen:
			s.circuits.OpenCircuit(row.TenantID, row.ProductID, row.ScriptVersion)
		case OverrideReset:
			s.circuits.ResetCircuit(row.TenantID, row.ProductID, row.ScriptVersion)
		}
		s.through = row.Sequence
	}
	s.metrics.SetOverrides(opened)
}
