package biz

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/principal"
)

// Scope 是同一次强读取取得的当前数据范围，不能混入另一代的部门列表。
type Scope struct {
	Current, CanDispatch   func() bool
	DispatchUntil          time.Time
	Grant                  Grant
	DataScope              principal.DataScope
	OrgIDs                 []string
	OrgTreeVersion         int64
	SubjectType            principal.Type
	ValidUntil, RenewAfter time.Time
}

func (s Scope) valid(now time.Time) bool {
	return now.Before(s.ValidUntil) && (s.Current == nil || s.Current())
}

func (s Scope) refreshDue(now time.Time) bool {
	return !s.valid(now) || !s.RenewAfter.IsZero() && !now.Before(s.RenewAfter)
}

// GrantCheck 是当前主体或后台固定授权的强校验请求。
type GrantCheck struct {
	TenantID, AuthorizerID, AccessKeyRef string
	AppRevision                          int64
	Type                                 principal.Type
	Permissions                          []string
	Expected                             *Grant
}

// Member 是一个设备及原始动作所需的连续成员证明。
type Member struct {
	DeviceID, ActionID, SegmentID string
	Revision                      int64
}

// Binding 是 rule 读回的不可变发布事实。
type Binding struct {
	PolicyID, BindingID, VersionID, ReleaseID, State string
	Revision, Active, Expected                       int64
	EffectiveAt                                      time.Time
}

// FencePage 只在令牌为空时才是最后一页。
type FencePage struct {
	Previous int64
	Fences   []Fence
	Token    string
}

// Recovery 读取原始动作或经 rule 验证的终态占位，不允许补造未持久化结果。
type Recovery struct {
	Signal    Signal
	RequestID string
	Skipped   bool
}

// Sample 仅供无副作用试跑，不参与正式信号序列。
type Sample struct {
	DeviceID, Identifier, Event, Status string
	Epoch                               int64
	ReceiveTime, EventTime              time.Time
	Value                               float64
	Limit                               int64
	Simulated, Backfill                 bool
	EventParameters                     map[string]string
	Platform                            *Security
}

// Simulation 是 rule 捕获的拟信号和版本差异。
type Simulation struct {
	Signals         []Signal
	Diagnostics     []string
	FirstDifference string
	Truncated       bool
}

// Population 是目标强读的集合统计，异构组排除项不返回具体设备标识。
type Population struct {
	Objects, DifferentProduct, Disabled int64
}

// Peers 外部访问一律在业务事务外进行。成员段、授权世代与活动指针在写事务中再核实。
type Peers interface {
	Grant(ctx context.Context, check GrantCheck) (Scope, error)
	Visible(ctx context.Context, tenant string, scope Scope, ids []string) ([]string, error)
	VerifyDefinition(ctx context.Context, tenant string, scope Scope, spec Spec) (Population, error)
	VerifyUsers(ctx context.Context, tenant string, ids []string) error
	VerifySilence(ctx context.Context, tenant string, scope Scope, spec Spec, ids []string) error
	Route(ctx context.Context, tenant string, route Route) (Route, error)
	Manage(ctx context.Context, r Release, lookup bool) (Binding, error)
	Fences(ctx context.Context, r Release) (FencePage, error)
	Members(ctx context.Context, tenant, policyID string, revision int64, refs []Member) ([]bool, error)
	Recover(ctx context.Context, tenant string, ref Signal) (Recovery, error)
	Simulate(ctx context.Context, r Release, samples []Sample, end time.Time) (Simulation, error)
	RegisterTimers(ctx context.Context, timers []Timer, cancel bool) ([]Timer, error)
	CheckTimer(ctx context.Context, t Timer) (Proof, error)
	Receipt(ctx context.Context, n Notification, retryID string) (Receipt, error)
}

func (e *Engine) current(ctx context.Context, permissions ...string) (Scope, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser && p.Type != principal.TypeApp || !IsID(p.TenantID) || !IsID(p.ID) {
		return Scope{}, ErrDenied
	}
	scope, err := e.Peers.Grant(ctx, GrantCheck{
		TenantID: p.TenantID, AuthorizerID: p.ID, Type: p.Type, Permissions: permissions,
		AppRevision: p.AppRevision, AccessKeyRef: p.AccessKeyRef,
	})
	if err != nil {
		return Scope{}, err
	}
	if scope.DataScope == principal.ScopeUnspecified || !scope.valid(e.now()) {
		return Scope{}, ErrDenied
	}
	return scope, nil
}

func (e *Engine) authorize(ctx context.Context, tenant string, g Grant) (Scope, error) {
	scope, err := e.Peers.Grant(ctx, GrantCheck{
		TenantID: tenant, AuthorizerID: g.AuthorizerID, Type: principal.TypeUser,
		Permissions: g.Permissions, Expected: &g,
	})
	if err != nil {
		return Scope{}, err
	}
	if scope.DataScope != principal.ScopeAll || !scope.Grant.Same(g) || !scope.valid(e.now()) {
		return Scope{}, ErrDenied
	}
	return scope, nil
}

func (e *Engine) scoped(ctx context.Context, tenant string, ids []string, platform bool,
	permissions ...string,
) ([]string, Scope, error) {
	if p, ok := principal.From(ctx); !ok || p.TenantID != tenant {
		return nil, Scope{}, ErrDenied
	}
	if platform {
		if len(ids) > 0 {
			return nil, Scope{}, ErrInvalid
		}
		permissions = append(permissions, "alarm:security:read")
	}
	scope, err := e.current(ctx, permissions...)
	if err != nil {
		return nil, Scope{}, err
	}
	if scope.DataScope == principal.ScopeAll {
		return ids, scope, nil
	}
	if platform || len(ids) == 0 || !validIDs(ids, 1000) {
		return nil, Scope{}, ErrDenied
	}
	visible, err := e.Peers.Visible(ctx, tenant, scope, ids)
	if err != nil {
		return nil, Scope{}, err
	}
	if !scope.valid(e.now()) {
		return nil, Scope{}, ErrDenied
	}
	if len(visible) == 0 {
		return nil, Scope{}, ErrNotFound
	}
	return visible, scope, nil
}
