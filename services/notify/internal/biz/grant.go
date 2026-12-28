package biz

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

// Grant 是一次审批使用的主体、目的、权限快照及其不可替换的 IAM 代次。
type Grant struct {
	UserID                                         uuid.UUID
	Purpose                                        string
	Permissions                                    []string
	TenantEpoch, PrincipalEpoch, GrantEpoch        int64
	UserVersion, PermissionVersion, OrgTreeVersion int64
	Scope                                          principal.DataScope
}

// 多分支复用相同渠道和模板时，去重仅限本轮 IAM 请求。原始审批和不同代次逐条保留。
func distinctGrantChecks(grants []Grant) []Grant {
	out := make([]Grant, 0, len(grants))
	for _, g := range grants {
		if !slices.ContainsFunc(out, func(prior Grant) bool {
			return prior.UserID == g.UserID && prior.Purpose == g.Purpose &&
				prior.TenantEpoch == g.TenantEpoch && prior.PrincipalEpoch == g.PrincipalEpoch &&
				prior.GrantEpoch == g.GrantEpoch && prior.Scope == g.Scope &&
				slices.Equal(prior.Permissions, g.Permissions)
		}) {
			out = append(out, g)
		}
	}
	return out
}

// Recipient 是最少字段的 IAM 解析结果，Selectors 对应命中索引。
type Recipient struct {
	UserID    uuid.UUID
	Revision  int64
	Selectors []int32
	Address   string
	Available bool
}

// Origin 来自原意图所属的规则或告警策略，决定哪些成员可以安全地合并。
type Origin struct {
	EventType, MergeScope string
	Storm                 bool
}

// Evidence 只有原来源确认该意图时才有效。原意图冲突须隔离，明确失权才能终止。
type Evidence struct {
	Origin
	OriginalMID string
	Authorized  bool
	Until       time.Time
}

// Authority 定义跨服务的强复核协议，全部调用必须在数据库事务外完成。
type Authority interface {
	Check(ctx context.Context, tenant uuid.UUID, grants []Grant) ([]Grant, error)
	Recipients(ctx context.Context, tenant uuid.UUID, selectors []Selector, field string,
		only []uuid.UUID) ([]Recipient, error)
	OnCall(ctx context.Context, tenant, group uuid.UUID, at time.Time) ([]uuid.UUID, int64, error)
	Source(ctx context.Context, tenant uuid.UUID, request *Intent) (Evidence, error)
}

// GrantLease 是本次实时核验取得的可撤销许可，不会持久化或跨请求复用。
type GrantLease interface {
	Valid() bool
	CanDispatch() bool
}

type grantsKey struct{}

// 地址持有证明逐人并行校验。收齐租约后才进入本地事务或单次派发。
type checks struct {
	mu     sync.Mutex
	leases []GrantLease
}

func beginChecks(ctx context.Context) (context.Context, *checks) {
	c := &checks{}
	return context.WithValue(ctx, grantsKey{}, c), c
}

// TrackGrant 把一次强复核与正在准备的本地提交关联，确保失效广播能阻断锁内提交。
func TrackGrant(ctx context.Context, lease GrantLease) {
	if c, ok := ctx.Value(grantsKey{}).(*checks); ok {
		c.mu.Lock()
		c.leases = append(c.leases, lease)
		c.mu.Unlock()
	}
}

func (c *checks) valid() bool {
	for _, lease := range c.leases {
		if !lease.Valid() {
			return false
		}
	}
	return true
}

func (c *checks) canDispatch() bool {
	for _, lease := range c.leases {
		if !lease.CanDispatch() {
			return false
		}
	}
	return true
}

func currentDispatch(ctx context.Context) bool {
	c, ok := ctx.Value(grantsKey{}).(*checks)
	return ok && c.canDispatch()
}
