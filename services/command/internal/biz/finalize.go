package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// 后台任务类型。各自使用独立游标。
const (
	SweepResend      = "resend_cursor"
	SweepRule        = "rule_review"
	SweepRuleCleanup = "rule_cleanup"
	SweepDeadline    = "deadline"
	SweepCreated     = "created"
	SweepBroadcast   = "broadcast"
	SweepRequests    = "requests"
	batchLimit       = 500
)

// Pending 是跨租户扫描得到的最小定位信息。
type Pending struct {
	Ref
	Mode Mode
	At   time.Time
}

// Stats 是只在成功采样之后、且仍持有租约期间公开的运行统计。
type Stats struct {
	Queued, Overdue, Pending, Quarantined int64
	Lag                                   map[string]time.Duration
	Backlog                               []Backlog
}

// Backlog 供每分钟一次的重试积压告警使用。
type Backlog struct {
	TenantID uuid.UUID
	Count    int64
	Oldest   time.Time
}

// Platform 只允许登记的平台任务调用。指令和广播的所有写入仍须在租户事务中完成。
type Platform interface {
	Scan(context.Context, string, Pending, time.Time, time.Time, int) ([]Pending, error)
	Purge(context.Context, time.Time, int) (int64, error)
	DueIntents(context.Context, IntentFilter) ([]Intent, error)
	RetryTenants(context.Context, time.Time, uuid.UUID, int) ([]uuid.UUID, error)
	ResolveIntents(context.Context, []Resolution) error
	QueuePage(context.Context, Ref, int) ([]Command, error)
	RepairTrigger(context.Context, Command, time.Time, time.Time) (bool, error)
	Stats(context.Context, time.Time) (Stats, error)
}

// Markers 在每个键槽独立维护队列索引的重建进度。
type Markers interface {
	Unready(context.Context) ([]int, error)
	Mark(context.Context, []int, uuid.UUID, bool) error
}

// BackgroundObserver 记录后台任务的有界指标。
type BackgroundObserver interface {
	QuotaExceeded()
	MarkersMissing(int)
	Repaired(string)
	Rebuilt(string, bool)
}

// Work 用于汇总租约期间的审计计数。
type Work struct {
	Processed, Failed int64
}

// Add 汇总单批结果。
func (w *Work) Add(other Work) {
	w.Processed += other.Processed
	w.Failed += other.Failed
}

// Maintenance 每次取得租约时创建。Guard 在每批操作前检查当前 fencing token。
type Maintenance struct {
	UseCase                                                  *UseCase
	Platform                                                 Platform
	Markers                                                  Markers
	Observer                                                 BackgroundObserver
	Guard                                                    func(context.Context) error
	Grace, ReconcileInterval                                 time.Duration
	RedispatchRate, DevicesPerSecond, IntentBatch, RetryRate int
	quotas                                                   backoff
	lastRebuild                                              time.Time
}

// Sweep 到期终结、重投、广播收尾或清理幂等记录，按固定水位分页。
func (m *Maintenance) Sweep(ctx context.Context, kind string) (Work, error) {
	now := m.UseCase.Clock.Now()
	var out Work
	if kind == SweepRequests {
		return m.purge(ctx, now.Add(-24*time.Hour))
	}
	var after Pending
	pace := pacer{rate: m.RedispatchRate}
	for {
		if err := m.Guard(ctx); err != nil {
			return out, err
		}
		rows, err := m.Platform.Scan(ctx, kind, after, m.cutoff(kind, now), now, batchLimit)
		if err != nil {
			return out, err
		}
		for _, row := range rows {
			if err := pace.wait(ctx, m.UseCase, kind); err != nil {
				return out, err
			}
			if err := m.advance(ctx, kind, row); err != nil {
				out.Failed++
				m.UseCase.Metrics.Degraded(ctx, kind, err)
			} else {
				out.Processed++
			}
			after = row
		}
		if len(rows) < batchLimit {
			return out, nil
		}
	}
}

func (m *Maintenance) cutoff(kind string, now time.Time) time.Time {
	switch kind {
	case SweepRule, SweepResend:
		return now
	case SweepRuleCleanup:
		return now.Add(-m.UseCase.opts.RuleRetention)
	case SweepDeadline:
		return now.Add(-m.Grace)
	case SweepCreated:
		return now.Add(-5 * time.Second)
	default:
		return now.Add(-time.Minute)
	}
}

func (m *Maintenance) advance(ctx context.Context, kind string, p Pending) error {
	u := m.UseCase
	switch kind {
	case SweepDeadline:
		return u.Expire(ctx, p.Ref, p.Mode)
	case SweepResend:
		return u.ReviewResend(ctx, p.Ref)
	case SweepRule:
		ctx, cancel := context.WithTimeout(ctx, lease)
		defer cancel()
		return u.ReviewRule(ctx, p.Ref)
	case SweepRuleCleanup:
		return u.Store.PurgeRuleAction(ctx, p.Ref, u.Clock.Now().Add(-u.opts.RuleRetention))
	case SweepCreated:
		ctx, cancel := context.WithTimeout(ctx, lease)
		defer cancel()
		err := u.Redispatch(ctx, p.Ref)
		if _, ok := errors.AsType[*Deferred](err); ok {
			return nil
		}
		return err
	default:
		b, err := u.Store.FinishBroadcast(ctx, Broadcast{Key: Key{TenantID: p.TenantID, ID: p.ID}})
		if err == nil && b.FinishedAt.IsZero() {
			u.Metrics.Broadcast("unknown")
		}
		return err
	}
}

type pacer struct {
	start   time.Time
	n, rate int
}

func (p *pacer) take(ctx context.Context, u *UseCase) error {
	if p.n == 0 || u.Clock.Since(p.start) >= time.Second {
		p.start, p.n = u.Clock.Now(), 0
	}
	if p.n >= p.rate {
		timer := u.Clock.NewTimer(time.Second - u.Clock.Since(p.start))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C():
			p.start, p.n = u.Clock.Now(), 0
		}
	}
	p.n++
	return ctx.Err()
}

func (m *Maintenance) purge(ctx context.Context, cutoff time.Time) (Work, error) {
	var out Work
	for {
		if err := m.Guard(ctx); err != nil {
			return out, err
		}
		count, err := m.Platform.Purge(ctx, cutoff, batchLimit)
		out.Processed += count
		if err != nil || count < batchLimit {
			return out, err
		}
	}
}

func (p *pacer) wait(ctx context.Context, u *UseCase, kind string) error {
	if kind != SweepCreated && kind != SweepRule && kind != SweepResend {
		return ctx.Err()
	}
	return p.take(ctx, u)
}
