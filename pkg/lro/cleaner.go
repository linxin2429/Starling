package lro

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
)

// Cleaner 默认参数（device 设计第 7.2、8.3 节）。
const (
	DefaultRetention       = 30 * 24 * time.Hour
	DefaultStuckAfter      = time.Hour
	DefaultCleanupInterval = time.Hour
	DefaultCleanupBatch    = 500
	// maxCleanupRounds 限制单次运行的批次数，积压更多时留给下一轮，避免长时间占用 leader 循环。
	maxCleanupRounds = 20
)

// ErrStuck 是清理任务把卡住的任务置为失败时写入的原因（DEADLINE_EXCEEDED / TIMEOUT）。
var ErrStuck = errorx.DeadlineExceeded(errorx.ReasonTimeout, "任务超过时限未推进，已由清理任务置为失败")

// Elector 是 Cleaner 依赖的选主能力，*leader.Elector 满足该接口。
type Elector interface {
	// Run 参与选举，当选后调用 onElected，失去 leadership 时取消其 ctx。
	Run(ctx context.Context, onElected func(ctx context.Context) error) error
	// FencingToken 向服务端确认租约仍由本实例持有。
	FencingToken(ctx context.Context) (uint64, error)
}

// ExpiredTask 是从任务表实际删除的终态任务，不含参数、游标或业务结果。
type ExpiredTask struct {
	// ID 是过期任务标识。
	ID uuid.UUID
	// Kind 区分共享任务表的业务类型。
	Kind string
}

// CleanerOptions 定制 Cleaner。
type CleanerOptions struct {
	// Retention 为终态任务的保留期（从 end_time 起算），默认 30 天。
	Retention time.Duration
	// StuckAfter 为排队中、运行中任务未推进（progress_time）的时限，超过后置为失败，默认 1 小时；
	// 必须大于步骤消息的最长重投周期。
	StuckAfter time.Duration
	// Interval 为运行周期，默认 1 小时。
	Interval time.Duration
	// BatchSize 为每批列出的两类任务各自的上限，默认 500。
	BatchSize int
	// Elector 为选主（通常为 leader.New(..., "task-cleanup."+svc, instanceID)）；必填。
	Elector Elector
	// Audit 在每次运行结束时调用一次，写平台审计（删除数、置失败数；PG-28）；必填。
	Audit func(ctx context.Context, deleted, failed int) error
	// OnDeleteExpired 在租户写事务中按批次同步清理任务附表。只传入 DELETE RETURNING 实际删除的记录。
	// 失败将回滚该租户本批次的全部改动。事务可能重试，禁止在此发起外部请求。
	OnDeleteExpired func(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID, tasks []ExpiredTask) error
	// Logger 为日志器，默认 slog.Default()。
	Logger *slog.Logger
}

// CleanupStats 是一次清理的结果。
type CleanupStats struct {
	// Deleted 为删除的过期任务数，Failed 为置为失败的卡住任务数。
	Deleted, Failed int
	// FailedTenants 为处理失败的租户数（下一轮重试）。
	FailedTenants int
}

// Cleaner 是任务清理组件（实现 app.Component，leader 运行）：平台账号在只读事务中列出两类任务的 (tenant_id, id)
// ——结束超过保留期的任务与超过 StuckAfter 未推进的排队中、运行中任务；之后逐个租户在应用账号的事务中复核条件后
// 删除前者、把后者置为失败（经终态钩子，提交后调用 AfterTerminal）。平台账号不写任何租户表。
type Cleaner struct {
	store    *Store
	platform PlatformLister
	tx       Transactor
	opts     CleanerOptions
	logger   *slog.Logger
}

// NewCleaner 创建清理组件；置失败经 store 的两个钩子。
func NewCleaner(store *Store, platform PlatformLister, tx Transactor, opts CleanerOptions) (*Cleaner, error) {
	if store == nil || platform == nil || tx == nil || opts.Elector == nil || opts.Audit == nil {
		return nil, errors.New("lro: 清理组件的 Store、平台读取、Transactor、Elector 与 Audit 均不能为空")
	}
	if opts.Retention < 0 || opts.StuckAfter < 0 || opts.Interval < 0 || opts.BatchSize < 0 {
		return nil, errors.New("lro: 清理组件的时长与批量不能为负")
	}
	if opts.Retention == 0 {
		opts.Retention = DefaultRetention
	}
	if opts.StuckAfter == 0 {
		opts.StuckAfter = DefaultStuckAfter
	}
	if opts.Interval == 0 {
		opts.Interval = DefaultCleanupInterval
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = DefaultCleanupBatch
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Cleaner{
		store: store, platform: platform, tx: tx, opts: opts,
		logger: logger.With("component", "lro-cleaner", "table", store.table),
	}, nil
}

// Name 返回组件名。
func (c *Cleaner) Name() string { return "task-cleanup-" + c.store.table }

// Run 参与选主，当选后立即清理一次，之后每 Interval 清理一次，直到 ctx 取消。
func (c *Cleaner) Run(ctx context.Context) error {
	err := c.opts.Elector.Run(ctx, func(ctx context.Context) error {
		for {
			st, err := c.RunOnce(ctx)
			if err != nil && ctx.Err() == nil {
				c.logger.WarnContext(ctx, "任务清理部分失败", "failed_tenants", st.FailedTenants, log.Err(err))
			}
			if st.Deleted > 0 || st.Failed > 0 {
				c.logger.InfoContext(ctx, "任务清理完成", "deleted", st.Deleted, "failed", st.Failed)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-c.store.clock.After(c.opts.Interval):
			}
		}
	})
	if err != nil {
		return fmt.Errorf("lro: 任务清理: %w", err)
	}
	return nil
}

// RunOnce 执行一轮清理并写一条平台审计。处理某个租户失败时继续处理其他租户，错误汇总返回；
// 每个租户的写事务之前校验 leader 租约，失去租约时停止。
func (c *Cleaner) RunOnce(ctx context.Context) (CleanupStats, error) {
	var (
		st   CleanupStats
		errs []error
	)
	now := c.store.clock.Now().UTC()
	expiredBefore, stuckBefore := now.Add(-c.opts.Retention), now.Add(-c.opts.StuckAfter)
	for range maxCleanupRounds {
		var expired, stuck []taskRef
		err := c.platform.InReadOnly(ctx, func(ctx context.Context, tx *gorm.DB) error {
			var lerr error
			if expired, lerr = c.store.repo.listExpired(ctx, tx, expiredBefore, c.opts.BatchSize); lerr != nil {
				return lerr
			}
			stuck, lerr = c.store.repo.listStuck(ctx, tx, stuckBefore, c.opts.BatchSize)
			return lerr
		})
		if err != nil {
			errs = append(errs, err)
			break
		}
		err = c.cleanTenants(ctx, expired, stuck, expiredBefore, stuckBefore, &st)
		if err != nil {
			errs = append(errs, err)
		}
		// 不足一批说明已处理完；有错误（失去租约、ctx 结束或租户失败）时留给下一轮，避免重复列出同一批。
		if err != nil || len(expired) < c.opts.BatchSize && len(stuck) < c.opts.BatchSize {
			break
		}
	}
	if err := c.opts.Audit(ctx, st.Deleted, st.Failed); err != nil {
		errs = append(errs, fmt.Errorf("lro: 写任务清理审计: %w", err))
	}
	return st, errors.Join(errs...)
}

// tenantWork 是一个租户内待清理的任务。
type tenantWork struct {
	expired, stuck []uuid.UUID
}

// cleanTenants 按租户分组后逐个处理。租约校验失败时立即停止；单个租户失败计入 FailedTenants 并继续处理其他租户。
func (c *Cleaner) cleanTenants(ctx context.Context, expired, stuck []taskRef, expiredBefore, stuckBefore time.Time,
	st *CleanupStats,
) error {
	order := make([]uuid.UUID, 0)
	work := make(map[uuid.UUID]*tenantWork)
	get := func(tenant uuid.UUID) *tenantWork {
		w, ok := work[tenant]
		if !ok {
			w = &tenantWork{}
			work[tenant] = w
			order = append(order, tenant)
		}
		return w
	}
	for _, r := range expired {
		get(r.tenantID).expired = append(get(r.tenantID).expired, r.id)
	}
	for _, r := range stuck {
		get(r.tenantID).stuck = append(get(r.tenantID).stuck, r.id)
	}
	var errs []error
	for _, tenant := range order {
		if _, err := c.opts.Elector.FencingToken(ctx); err != nil {
			return errors.Join(append(errs, fmt.Errorf("lro: 校验清理租约: %w", err))...)
		}
		deleted, ended, err := c.cleanTenant(ctx, tenant, work[tenant], expiredBefore, stuckBefore)
		if err != nil {
			st.FailedTenants++
			errs = append(errs, fmt.Errorf("lro: 清理租户 %s 的任务: %w", tenant, err))
			continue
		}
		st.Deleted += int(deleted)
		st.Failed += len(ended)
		c.store.metrics.cleaned.WithLabelValues(c.store.svc, cleanupDeleted).Add(float64(deleted))
		c.store.metrics.cleaned.WithLabelValues(c.store.svc, cleanupFailed).Add(float64(len(ended)))
		for _, t := range ended {
			c.store.Committed(ctx, t)
		}
	}
	return errors.Join(errs...)
}

// cleanTenant 在租户事务中删除过期任务、把卡住的任务置为失败（逐个加锁复核，期间被推进或结束的任务跳过）。
func (c *Cleaner) cleanTenant(ctx context.Context, tenant uuid.UUID, w *tenantWork, expiredBefore,
	stuckBefore time.Time,
) (int64, []*Task, error) {
	var (
		deleted int64
		ended   []*Task
	)
	s := c.store
	err := c.tx.InTx(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		deleted, ended = 0, nil // 事务重试时从头计算
		if len(w.expired) > 0 {
			tasks, err := s.repo.deleteExpired(ctx, tx, tenant, w.expired, expiredBefore)
			if err != nil {
				return err
			}
			deleted = int64(len(tasks))
			if deleted != 0 && c.opts.OnDeleteExpired != nil {
				if err := c.opts.OnDeleteExpired(ctx, tx, tenant, tasks); err != nil {
					return fmt.Errorf("lro: 清理过期任务的关联数据: %w", err)
				}
			}
		}
		var err error
		ended, err = c.failStuck(ctx, tx, tenant, w.stuck, stuckBefore)
		return err
	})
	if err != nil {
		return 0, nil, err
	}
	return deleted, ended, nil
}

// failStuck 逐个锁住卡住的任务并复核：仍未结束且 progress_time 早于 before 的置为失败（经终态钩子）。
func (c *Cleaner) failStuck(ctx context.Context, tx *gorm.DB, tenant uuid.UUID, ids []uuid.UUID, before time.Time,
) ([]*Task, error) {
	s := c.store
	var ended []*Task
	for _, id := range ids {
		t, err := s.repo.load(ctx, tx, tenant, id, true)
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if t.State.Terminal() || !t.ProgressTime.Before(before) {
			continue
		}
		if err := s.end(ctx, tx, t, StateFailed, s.status(ErrStuck), PathCleanup, s.actor); err != nil {
			return nil, err
		}
		ended = append(ended, t)
	}
	return ended, nil
}
