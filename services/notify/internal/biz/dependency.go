package biz

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

// 一次实际业务核验只汇报本次成功的依赖。并发复核中任一临时错误优先于成功，
// 同一依赖的探测不能越过派发许可，也不会把上次失败的缓存结果当作健康信号。
type observations struct {
	mu       sync.Mutex
	healthy  map[string]bool
	failed   string
	deadline time.Time
}

type dependencyKey struct{}

func trackDependencies(ctx context.Context) (context.Context, *observations) {
	o := &observations{healthy: make(map[string]bool, 4)}
	return context.WithValue(ctx, dependencyKey{}, o), o
}

func deadline(ctx context.Context, at time.Time) {
	o, ok := ctx.Value(dependencyKey{}).(*observations)
	if ok && !at.IsZero() && (o.deadline.IsZero() || at.Before(o.deadline)) {
		o.deadline = at
	}
}

func (o *observations) retry(now time.Time, delay time.Duration) time.Time {
	next := now.Add(delay)
	if o.deadline.After(now) && o.deadline.Before(next) {
		return o.deadline
	}
	return next
}

func observeDependency(ctx context.Context, name string, err error) {
	o, ok := ctx.Value(dependencyKey{}).(*observations)
	if !ok {
		return
	}
	if err != nil && (errors.Is(err, ErrDenied) || errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrIntegrity) || errors.Is(err, ErrSelector)) {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		if o.failed == "" {
			o.failed = name
		}
		o.healthy[name] = false
	} else if _, seen := o.healthy[name]; !seen {
		o.healthy[name] = true
	}
}

// ObserveKeyAccess 记录本轮密钥服务访问结果。调用方需排除永久密文格式问题。
func ObserveKeyAccess(ctx context.Context, err error) { observeDependency(ctx, "KMS", err) }

// HealthyDependencies 提供工作事务内可用于唤醒同租户待办的受控依赖名。
func HealthyDependencies(ctx context.Context) []string {
	o, ok := ctx.Value(dependencyKey{}).(*observations)
	if !ok {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []string
	for k, v := range o.healthy {
		if v {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

type monitoredAuthority struct{ Authority }

func (a monitoredAuthority) Check(ctx context.Context, t uuid.UUID, g []Grant) ([]Grant, error) {
	v, err := a.Authority.Check(ctx, t, g)
	observeDependency(ctx, "IAM", err)
	return v, err
}

func (a monitoredAuthority) Recipients(ctx context.Context, t uuid.UUID, s []Selector, field string,
	only []uuid.UUID,
) ([]Recipient, error) {
	v, err := a.Authority.Recipients(ctx, t, s, field, only)
	observeDependency(ctx, "IAM", err)
	return v, err
}

func (a monitoredAuthority) OnCall(ctx context.Context, t, group uuid.UUID, at time.Time) ([]uuid.UUID, int64, error) {
	ids, rev, err := a.Authority.OnCall(ctx, t, group, at)
	observeDependency(ctx, SourceAlarm, err)
	return ids, rev, err
}

func (a monitoredAuthority) Source(ctx context.Context, t uuid.UUID, in *Intent) (Evidence, error) {
	ev, err := a.Authority.Source(ctx, t, in)
	if in.Source == SourceRule || in.Source == SourceAlarm {
		observeDependency(ctx, in.Source, err)
	}
	return ev, err
}
