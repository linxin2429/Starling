package biz

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// Result 反查要求原始来源和完整动作键同时匹配，记录缺席不证明从未发送。
func (s *System) Result(ctx context.Context, t, id, action uuid.UUID, source string) (*Notification, error) {
	n, err := s.repo.Notification(ctx, t, id, false)
	if errors.Is(err, ErrNotFound) {
		return nil, ErrMissingResult
	}
	if err != nil {
		return nil, err
	}
	if n.Source != source || n.ActionID != action || source == SourceTest {
		return nil, ErrMissingResult
	}
	return n, nil
}

// Retry 只重开有明确未受理证据的单成员投递，拿不到授权或许可过期时拒绝。
func (s *System) Retry(ctx context.Context, call *Call, id, action uuid.UUID, expected int64) (*Notification, error) {
	if call.RequestID == uuid.Nil {
		return nil, errorx.InvalidField("request_id", "内部补偿必须提供请求 ID")
	}
	result, err := s.mutate(ctx, call, func(ctx context.Context) (commit, error) {
		if !s.gate.External(call.TenantID) {
			return nil, ErrDenied
		}
		n, err := s.Result(ctx, call.TenantID, id, action, call.Source)
		if err != nil {
			return nil, err
		}
		if n.Revision != expected {
			return nil, ErrConflict
		}
		if n.Counts.Retryable == 0 || !s.now().Before(n.ExpiresAt) {
			return nil, ErrRetry
		}
		proof, err := s.auth.Source(ctx, call.TenantID, &n.Intent)
		if err != nil {
			return nil, err
		}
		if !proof.Authorized || proof.Origin != n.Origin {
			return nil, ErrDenied
		}
		snap, err := s.approvedRoute(ctx, call.TenantID, n)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context) (*Change, error) {
			return s.retryIfCurrent(ctx, call, n, snap, proof)
		}, nil
	})
	if err != nil {
		return nil, err
	}
	return result.Notification, nil
}

func (s *System) retryTargets(ctx context.Context, call *Call, expected *Notification) (*Change, error) {
	t := call.TenantID
	n, err := s.repo.Notification(ctx, t, expected.ID, true)
	if err != nil {
		return nil, err
	}
	if n.Revision != expected.Revision {
		return nil, ErrConflict
	}
	items, err := s.repo.Targets(ctx, t, n.ID, Page{Limit: 500})
	if err != nil {
		return nil, err
	}
	changed := false
	for _, item := range items {
		if !item.Retryable || item.State != Failed || !item.AcceptedAt.IsZero() || item.DispatchID == uuid.Nil {
			continue
		}
		if err := s.queue.Retry(ctx, t.String(), item.DispatchID.String(), call.RequestID.
			String()); err != nil {
			return nil, err
		}
		item.State, item.Retryable, item.Reason = Processing, false, ""
		item.UpdatedAt = s.now()
		if err := s.repo.UpdateTarget(ctx, t, item); err != nil {
			return nil, err
		}
		changed = true
	}
	if !changed {
		return nil, ErrRetry
	}
	if err := s.publish(ctx, t, n); err != nil {
		return nil, err
	}
	return &Change{
		Entity: "notification", Action: "retry", Name: n.ID.String(), Notification: n,
		Before: string(expected.State), After: string(n.State),
	}, nil
}

func (s *System) canRead(ctx context.Context, a Actor, permissions ...string) (bool, error) {
	if !a.All {
		return false, nil
	}
	_, err := s.auth.Check(ctx, a.TenantID, []Grant{management(a.UserID, permissions...)})
	if errors.Is(err, ErrDenied) {
		return false, nil
	}
	return err == nil, err
}

func (s *System) readable(ctx context.Context, a Actor) (sources []string, security bool, err error) {
	ok, err := s.canRead(ctx, a, "notify:notification:read")
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, ErrDenied
	}
	for _, entry := range []struct{ source, permission string }{
		{SourceAlarm, "alarm:alarm:read"}, {SourceRule, "rule:rule:read"},
	} {
		ok, err := s.canRead(ctx, a, entry.permission, "notify:route:use")
		if err != nil {
			return nil, false, err
		}
		if ok {
			sources = append(sources, entry.source)
		}
	}
	security, err = s.canRead(ctx, a, "alarm:security:read")
	return sources, security, err
}

// Notification 从当前主体可见的来源分支读取脱敏管理结果，测试仅发起人可见。
func (s *System) Notification(ctx context.Context, a Actor, id uuid.UUID) (*Notification, error) {
	sources, security, err := s.readable(ctx, a)
	if err != nil {
		return nil, err
	}
	n, err := s.repo.Notification(ctx, a.TenantID, id, false)
	if err != nil {
		return nil, err
	}
	if n.Source == SourceTest && n.ActorID == a.UserID {
		return n, nil
	}
	visible := n.Category == CategoryRule || n.Category == CategoryAlarm ||
		n.Category == CategorySecurity && security
	if !slices.Contains(sources, n.Source) || !visible {
		return nil, ErrNotFound
	}
	return n, nil
}

// Notifications 根据实时授权在分页前过滤，禁止通过总数或令牌泄露不可见来源。
func (s *System) Notifications(ctx context.Context, a Actor, p Page) ([]*Notification, error) {
	sources, security, err := s.readable(ctx, a)
	if err != nil {
		return nil, err
	}
	return s.repo.NotificationPage(ctx, a, sources, security, p)
}

// Targets 先检查来源业务、平台安全与通知权限，再按父记录返回投递。
func (s *System) Targets(ctx context.Context, a Actor, id uuid.UUID, p Page) ([]*Target, error) {
	if _, err := s.Notification(ctx, a, id); err != nil {
		return nil, err
	}
	if p.Filter != "" {
		return nil, errorx.InvalidField("filter", "投递不支持此筛选条件")
	}
	return s.repo.Targets(ctx, a.TenantID, id, p)
}

// Attempts 校验完整父链，尝试流水只读，无重试能力。
func (s *System) Attempts(ctx context.Context, a Actor, id, delivery uuid.UUID, p Page) ([]dispatch.Attempt, error) {
	if p.Filter != "" {
		return nil, errorx.InvalidField("filter", "尝试不支持此筛选条件")
	}
	targets, err := s.Targets(ctx, a, id, Page{Limit: 500})
	if err != nil {
		return nil, err
	}
	idx := slices.IndexFunc(targets, func(t *Target) bool { return t.ID == delivery })
	if idx < 0 {
		return nil, ErrNotFound
	}
	item := targets[idx]
	if item.Protocol == Inbox || item.DispatchID == uuid.Nil {
		return nil, nil
	}
	attempts, err := s.queue.Attempts(ctx, a.TenantID.String(), item.DispatchID.String())
	if err != nil {
		return nil, err
	}
	slices.SortFunc(attempts, func(a, b dispatch.Attempt) int {
		if c := b.CreateTime.Compare(a.CreateTime); c != 0 {
			return c
		}
		return strings.Compare(b.ID, a.ID)
	})
	filtered := make([]dispatch.Attempt, 0, min(len(attempts), p.Limit))
	for _, at := range attempts {
		i, err := uuid.Parse(at.ID)
		if err != nil {
			return nil, ErrIntegrity
		}
		if p.includes(at.CreateTime, i) {
			filtered = append(filtered, at)
		}
		if len(filtered) >= p.Limit {
			break
		}
	}
	return filtered, nil
}

func (s *System) retryIfCurrent(ctx context.Context, call *Call, n *Notification, snap *Snapshot,
	proof Evidence,
) (*Change, error) {
	if !s.now().Before(earlier(n.ExpiresAt, proof.Until)) {
		return nil, ErrRetry
	}
	if err := s.repo.Current(ctx, call.TenantID, append(snap.Dependencies, snap.Route)); err != nil {
		return nil, err
	}
	return s.retryTargets(ctx, call, n)
}
