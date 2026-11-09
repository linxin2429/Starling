package iamclient

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/internal/lru"
)

// 部门展开缓存的默认参数。
const (
	DefaultExpandCacheSize = 10000
	DefaultExpandCacheTTL  = 5 * time.Minute
	// MaxExpandDepartments 是单次展开请求的部门数上限（与 ExpandDepartmentsRequest 的校验一致）。
	MaxExpandDepartments = 100
)

// DepartmentExpander 展开部门（Client 实现）。
type DepartmentExpander interface {
	ExpandDepartments(ctx context.Context, tenantID string, departmentIDs []string) ([]string, int64, error)
}

// ExpanderOption 定制 OrgExpander。
type ExpanderOption func(*OrgExpander)

// WithExpandCache 设置缓存条目上限与有效期（兜底 TTL，默认 5 分钟）。
func WithExpandCache(size int, ttl time.Duration) ExpanderOption {
	return func(e *OrgExpander) { e.size, e.ttl = size, ttl }
}

// WithExpanderClock 注入时钟（用于缓存过期）。
func WithExpanderClock(c clock.Clock) ExpanderOption { return func(e *OrgExpander) { e.clk = c } }

// OrgExpander 是带缓存的部门展开器，可并发使用。
//
// 缓存键为 (租户, 排序后的部门集合)，值记下 iam 返回的 org_tree_version。收到权限变更广播中更大的
// org_tree_version（ObserveOrgTreeVersion）时清除该租户的展开缓存；版本低于已观测值的结果不写入缓存，
// 避免在途请求把旧展开结果记到新版本之后。NATS 重连时由广播订阅器调用 Purge。
type OrgExpander struct {
	src  DepartmentExpander
	size int
	ttl  time.Duration
	clk  clock.Clock

	cache *lru.Cache[string, []string]

	mu       sync.Mutex
	versions map[string]int64 // 由 mu 保护：租户 → 已观测到的最大 org_tree_version
}

// NewOrgExpander 创建部门展开器。
func NewOrgExpander(src DepartmentExpander, opts ...ExpanderOption) *OrgExpander {
	e := &OrgExpander{src: src, size: DefaultExpandCacheSize, ttl: DefaultExpandCacheTTL, clk: clock.Real()}
	for _, o := range opts {
		o(e)
	}
	e.cache = lru.New[string, []string](e.size, e.ttl, e.clk)
	e.versions = make(map[string]int64)
	return e
}

// Expand 返回部门集合展开后的部门 ID（含自身）；departmentIDs 为空时返回空集合。
func (e *OrgExpander) Expand(ctx context.Context, tenantID string, departmentIDs []string) ([]string, error) {
	if len(departmentIDs) == 0 {
		return nil, nil
	}
	if len(departmentIDs) > MaxExpandDepartments {
		return nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "展开的部门数超过上限")
	}
	ids := slices.Clone(departmentIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	key := tenantID + "\x00" + strings.Join(ids, ",")
	if v, ok := e.cache.Get(key); ok {
		return slices.Clone(v), nil
	}
	out, version, err := e.src.ExpandDepartments(ctx, tenantID, ids)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	if cur := e.versions[tenantID]; version >= cur {
		e.versions[tenantID] = version
		e.cache.Add(key, slices.Clone(out))
	}
	e.mu.Unlock()
	return out, nil
}

// ExpandFilter 把「本部门及下级」过滤条件的部门替换为展开结果（iam 设计第 8.4 节「对象级校验」）：
// 返回的过滤条件 IncludeSubOrgs 为 false、OrgIDs 为展开后的全部部门，可直接用于 SQL 的 org_id = ANY(...)
// 与 ScopeFilter.Allows（资源的 OrgPath 只需包含直接所属部门）。其他过滤条件原样返回。
func (e *OrgExpander) ExpandFilter(ctx context.Context, f authz.ScopeFilter) (authz.ScopeFilter, error) {
	if f.Unrestricted || !f.IncludeSubOrgs || len(f.OrgIDs) == 0 {
		return f, nil
	}
	ids, err := e.Expand(ctx, f.TenantID, f.OrgIDs)
	if err != nil {
		return authz.ScopeFilter{}, err
	}
	f.OrgIDs, f.IncludeSubOrgs = ids, false
	return f, nil
}

// ObserveOrgTreeVersion 记录租户的部门树版本：比已观测值大时清除该租户的展开缓存，返回是否清除。
func (e *OrgExpander) ObserveOrgTreeVersion(tenantID string, version int64) bool {
	if tenantID == "" || version <= 0 {
		return false
	}
	e.mu.Lock()
	cur, seen := e.versions[tenantID]
	if seen && cur >= version {
		e.mu.Unlock()
		return false
	}
	e.versions[tenantID] = version
	e.mu.Unlock()
	e.cache.RemoveFunc(func(k string) bool { return strings.HasPrefix(k, tenantID+"\x00") })
	return true
}

// Purge 清空全部缓存与已观测的版本（NATS 重连、slow consumer 时调用）。
func (e *OrgExpander) Purge() {
	e.mu.Lock()
	clear(e.versions)
	e.mu.Unlock()
	e.cache.Purge()
}
