package biz

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// IntentFilter 在普通批中过滤退避中的租户，但允许该租户的取消意图通过。
// 非零 TenantID 限定为该租户的 retry 意图。
type IntentFilter struct {
	At       time.Time
	TenantID uuid.UUID
	Paused   []uuid.UUID
	Limit    int
}

// Resolution 没有 Reason 表示操作成功，删除登记意图。
type Resolution struct {
	Intent
	Reason     string
	RetryAt    time.Time
	Quarantine bool
}

// InvalidTimer 表示 scheduler 已指明本批第几项参数错误，从 0 计数。
type InvalidTimer struct{ Index int }

func (e *InvalidTimer) Error() string { return "scheduler 拒绝定时器参数" }

type pause struct {
	until time.Time
	delay time.Duration
}

type backoff struct {
	mu     sync.Mutex
	pauses map[uuid.UUID]pause
}

func (b *backoff) suspend(tid uuid.UUID, now time.Time) time.Time {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pauses == nil {
		b.pauses = make(map[uuid.UUID]pause)
	}
	p := b.pauses[tid]
	if !p.until.After(now) {
		p.delay = min(10*time.Minute, max(time.Minute, p.delay*2))
		p.until = now.Add(p.delay)
		b.pauses[tid] = p
	}
	return p.until
}

func (b *backoff) paused(now time.Time) []uuid.UUID {
	b.mu.Lock()
	defer b.mu.Unlock()
	var excluded []uuid.UUID
	for tid, p := range b.pauses {
		if p.until.After(now) {
			excluded = append(excluded, tid)
		}
		if now.Sub(p.until) > 10*time.Minute {
			delete(b.pauses, tid)
		}
	}
	return excluded
}

func (b *backoff) resume(tid uuid.UUID, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.pauses[tid].until.After(now) {
		delete(b.pauses, tid)
	}
}

// Register 处理一批 rrpc、expire、resend 意图，登记在前、取消在后。
func (m *Maintenance) Register(ctx context.Context) (Work, error) {
	if err := m.Guard(ctx); err != nil {
		return Work{}, err
	}
	now := m.UseCase.Clock.Now()
	filter := IntentFilter{At: now, Limit: m.IntentBatch, Paused: m.quotas.paused(now)}
	intents, err := m.Platform.DueIntents(ctx, filter)
	if err != nil {
		return Work{}, err
	}
	// 两类操作分别组批，保留同类的原始到期顺序。
	registrations := make([]Intent, 0, len(intents))
	cancellations := make([]Intent, 0, len(intents))
	for i := range intents {
		if intents[i].Cancel {
			cancellations = append(cancellations, intents[i])
		} else {
			registrations = append(registrations, intents[i])
		}
	}
	w, err := m.applyBatch(ctx, registrations)
	if err != nil {
		return w, err
	}
	canceled, err := m.applyBatch(ctx, cancellations)
	w.Add(canceled)
	return w, err
}

// RegisterRetries 每秒启动一次。同一轮只读取每个租户最早的限额条意图，按 scheduler 上限跨租户组批。
func (m *Maintenance) RegisterRetries(ctx context.Context) (Work, error) {
	now := m.UseCase.Clock.Now()
	var after uuid.UUID
	var w Work
	for {
		if err := m.Guard(ctx); err != nil {
			return w, err
		}
		ids, err := m.Platform.RetryTenants(ctx, now, after, batchLimit)
		if err != nil {
			return w, err
		}
		part, err := m.tenantBatches(ctx, ids, now)
		w.Add(part)
		if err != nil || len(ids) < batchLimit {
			return w, err
		}
		after = ids[len(ids)-1]
	}
}

func (m *Maintenance) tenantBatches(ctx context.Context, ids []uuid.UUID, now time.Time) (Work, error) {
	excluded := m.quotas.paused(now)
	var w Work
	var pending []Intent
	for _, id := range ids {
		if slices.Contains(excluded, id) {
			continue
		}
		items, err := m.Platform.DueIntents(ctx, IntentFilter{At: now, TenantID: id, Limit: m.RetryRate})
		if err != nil {
			return w, err
		}
		pending = append(pending, items...)
		for len(pending) >= m.IntentBatch {
			part, e := m.applyBatch(ctx, pending[:m.IntentBatch])
			w.Add(part)
			if e != nil {
				return w, e
			}
			pending = pending[m.IntentBatch:]
		}
	}
	part, err := m.applyBatch(ctx, pending)
	w.Add(part)
	return w, err
}

func (m *Maintenance) applyBatch(ctx context.Context, items []Intent) (Work, error) {
	var w Work
	if len(items) == 0 {
		return w, nil
	}
	if err := m.Guard(ctx); err != nil {
		return w, err
	}
	results, err := m.UseCase.Scheduler.Apply(ctx, items)
	if err == nil && len(items) != len(results) {
		err = ErrUnavailable
	}
	if bad, ok := errors.AsType[*InvalidTimer](err); ok && bad.Index >= 0 && bad.Index < len(items) {
		r := Resolution{Intent: items[bad.Index], Reason: errorx.ReasonInvalidArgument, Quarantine: true}
		m.UseCase.Metrics.Degraded(ctx, "quarantine", err)
		// 其余意图仍可立即读取。避免一条坏数据阻塞整批。
		return Work{Failed: 1}, m.Platform.ResolveIntents(ctx, []Resolution{r})
	}
	now := m.UseCase.Clock.Now()
	resolved := make([]Resolution, len(items))
	for i := range items {
		item := &items[i]
		r := Resolution{Intent: *item}
		switch {
		case err != nil:
			r.RetryAt = now.Add(min(30*time.Second, time.Second<<min(item.Attempts, 5)))
			r.Reason = errorx.ReasonUnavailable
			w.Failed++
		case results[i] == TimerQuota:
			m.Observer.QuotaExceeded()
			r.RetryAt = m.quotas.suspend(item.TenantID, now)
			r.Reason = "QUOTA_EXCEEDED"
			w.Failed++
		default:
			if !item.Cancel {
				m.quotas.resume(item.TenantID, now)
			}
			w.Processed++
		}
		resolved[i] = r
	}
	if err != nil {
		m.UseCase.Metrics.Degraded(ctx, "timer_batch", err)
	}
	return w, m.Platform.ResolveIntents(ctx, resolved)
}
