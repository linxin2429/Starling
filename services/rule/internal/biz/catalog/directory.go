package catalog

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// 每租户单飞，快路径仅读原子指针。广播递增代次，不能被已在途的旧请求清除。
type slot struct {
	limits       quotas
	grantMu      sync.Mutex
	grants       map[string]Lease
	mu           sync.Mutex
	view         atomic.Pointer[view]
	invalidation atomic.Uint64
}

type entry struct {
	release *Release
	item    *Item
	plan    compiled
}

type view struct {
	Snapshot
	scope       *timeline
	entries     []entry
	index       *ruleengine.Index
	plans       map[string]compiled
	readyDigest [32]byte
	loaded      time.Time
	stamp       uint64
	scopeDirty  bool
}

func (c *Catalog) slot(tenant string) *slot {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tenants[tenant] == nil {
		c.tenants[tenant] = new(slot)
	}
	return c.tenants[tenant]
}

// Wake 使已知有更新的租户立即重新核对设备水位。
func (c *Catalog) Wake(tenant string, _ int64) { c.slot(tenant).invalidation.Add(1) }

// Reset 在广播中断或恢复时立即失效全部副本覆盖凭证。
func (c *Catalog) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.tenants {
		s.invalidation.Add(1)
	}
}

// 只读目录用于停用和平台请求。已启用设备投影的负匹配与周期刷新仍须核对权威水位。
type scopeMode uint8

const (
	scopeSkip scopeMode = iota
	scopeTracked
	scopeRequired
)

func (m scopeMode) needs(ready bool) bool { return m == scopeRequired || m == scopeTracked && ready }

func (c *Catalog) load(ctx context.Context, tenant string, scope, force bool) (*view, error) {
	mode := scopeSkip
	if scope {
		mode = scopeRequired
	}
	return c.loadMode(ctx, tenant, mode, force)
}

func (c *Catalog) loadTracked(ctx context.Context, tenant string, force bool) (*view, error) {
	return c.loadMode(ctx, tenant, scopeTracked, force)
}

func (c *Catalog) loadMode(ctx context.Context, tenant string, mode scopeMode, force bool) (*view, error) {
	if tenant == "" {
		return nil, ErrIncomplete
	}
	s := c.slot(tenant)
	if v, ok := s.cached(c, mode); ok && !force {
		return v, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cached(c, mode); ok && !force {
		return v, nil
	}
	epoch := s.invalidation.Load()
	old := s.view.Load()
	v, err := c.snapshot(ctx, tenant, mode, old, epoch)
	if err != nil {
		if c.metrics != nil && errors.Is(err, ErrRuntimeUnavailable) {
			c.metrics.Blocked(ctx, observe.VersionUnsupported)
			if mode != scopeSkip {
				c.metrics.ScopeGap(ctx, "version")
			}
		}
		return nil, err
	}
	start := c.clock.Now()
	m, err := c.store.Cover(ctx, v.Mark, c.replica, v.readyDigest)
	if err != nil {
		return nil, err
	}
	v.Mark = m
	v.loaded, v.stamp = start, epoch
	// 纯目录续期不能吞掉丢失或到达的范围广播。下次依赖范围的使用仍须回源。
	v.scopeDirty = mode == scopeSkip && v.Ready && !old.confirmedScope(epoch, v.ScopeSeq)
	if epoch != s.invalidation.Load() || !v.fresh(c, mode.needs(v.Ready)) {
		return nil, ErrIncomplete
	}
	s.view.Store(v)
	return v, nil
}

func (v *view) confirmedScope(epoch uint64, seq int64) bool {
	return v != nil && !v.scopeDirty && v.stamp == epoch && v.ScopeSeq == seq
}

func (s *slot) cached(c *Catalog, mode scopeMode) (*view, bool) {
	v := s.view.Load()
	return v, v != nil && s.invalidation.Load() == v.stamp && v.fresh(c, mode.needs(v.Ready))
}

func (v *view) fresh(c *Catalog, scope bool) bool {
	age := c.clock.Since(v.loaded)
	now := c.now()
	if age < 0 || age >= 3*time.Second || now.Before(v.loaded.UTC().Truncate(time.Microsecond)) ||
		!now.Before(v.CoveredBefore) {
		return false
	}
	if !scope {
		return true
	}
	return v.Ready && !v.scopeDirty && !now.Before(v.CheckedAt) && now.Sub(v.CheckedAt) < 10*time.Second &&
		!v.scopeGap(now)
}

func (v *view) scopeGap(at time.Time) bool {
	_, gap := v.scope.at(Key{Kind: "GAP", Parent: v.TenantID, ID: v.TenantID}, at)
	return gap
}

func (c *Catalog) snapshot(ctx context.Context, tenant string, mode scopeMode, old *view, epoch uint64) (
	*view, error,
) {
	if old == nil {
		if err := c.Ensure(ctx, tenant); err != nil {
			return nil, err
		}
	}
	m, err := c.store.Mark(ctx, tenant, false)
	if err != nil {
		return nil, err
	}
	snap := Snapshot{Mark: m}
	if old == nil || old.Generation != m.Generation {
		snap, err = c.store.Snapshot(ctx, tenant)
		if err != nil {
			return nil, err
		}
	} else {
		snap = old.Snapshot
		snap.Mark = m
	}
	// 范围投影会写入取消和首次激活意图。须在领租前确认能解释这一代的全部规则。
	v, err := renewView(ctx, old, snap, c.engine)
	if err != nil || !mode.needs(snap.Ready) {
		return v, err
	}
	if snap.Ready && old.confirmedScope(epoch, snap.ScopeSeq) &&
		!c.now().Before(snap.CheckedAt) && c.now().Sub(snap.CheckedAt) < 2*time.Second {
		return v, nil
	}
	synced, err := c.syncScope(ctx, snap)
	if err != nil {
		return nil, err
	}
	return renewView(ctx, v, synced, c.engine)
}

func (c *Catalog) syncScope(ctx context.Context, s Snapshot) (Snapshot, error) {
	m, err := c.store.Acquire(ctx, s.TenantID, c.replica, s.Generation)
	if err != nil {
		return Snapshot{}, err
	}
	if m.Owner != c.replica {
		if !m.Ready || m.Generation != s.Generation {
			return c.store.Snapshot(ctx, s.TenantID)
		}
		s.Mark = m
		return s, nil
	}
	if m.Generation != s.Generation {
		return Snapshot{}, ErrConflict
	}
	changes, err := c.access.Changes(ctx, m)
	if err != nil {
		if c.metrics != nil {
			c.metrics.ScopeGap(ctx, "invalid")
		}
		return Snapshot{}, err
	}
	if changes.unchanged(m) {
		return c.renewScope(ctx, s, m)
	}
	update, err := buildProjection(ctx, s, changes, boundary(m, c.now()))
	if err != nil {
		return Snapshot{}, err
	}
	if err := c.store.UpdateScope(ctx, m, update); err != nil {
		return Snapshot{}, err
	}
	if c.metrics != nil {
		if update.Gap {
			c.metrics.ScopeGap(ctx, "truncated")
		}
		c.metrics.ScopeLag(0)
	}
	return c.store.Snapshot(ctx, m.TenantID)
}

func (c *Catalog) renewScope(ctx context.Context, s Snapshot, m Mark) (Snapshot, error) {
	if err := c.store.UpdateScope(ctx, m, Delta{Through: m.ScopeSeq}); err != nil {
		return Snapshot{}, err
	}
	checked, err := c.store.Mark(ctx, m.TenantID, false)
	if err != nil {
		return Snapshot{}, err
	}
	if checked.Generation != m.Generation || checked.ScopeSeq != m.ScopeSeq {
		return Snapshot{}, ErrConflict
	}
	s.Mark = checked
	return s, nil
}

// renewView 在代次和范围水位不变时只替换凭证，已发布的索引和计划保持不可变。
func renewView(ctx context.Context, old *view, s Snapshot, engine ruleengine.Runtime) (*view, error) {
	if old != nil && old.Generation == s.Generation && old.ScopeSeq == s.ScopeSeq && old.Ready == s.Ready {
		next := *old
		next.Mark = s.Mark
		return &next, nil
	}
	return buildView(ctx, s, engine)
}

func buildView(ctx context.Context, s Snapshot, engine ruleengine.Runtime) (*view, error) {
	v := &view{Snapshot: s, scope: newTimeline(s.Segments), plans: map[string]compiled{}}
	hashes := make(map[string][32]byte)
	var indexed []ruleengine.IndexEntry
	for i := range s.Releases {
		r := &s.Releases[i]
		if r.State != "COMMITTED" && r.State != "PREPARING" {
			continue
		}
		plan, diags := compile(ctx, r.Version.RuleID, r.Version.Spec, engine)
		if len(diags) > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("rule: 编译目录版本 %s (%s): %w", r.Version.ID, diags[0].Reason, ErrRuntimeUnavailable)
		}
		v.plans[r.ID] = plan
		hashes[r.ID] = plan.main.Digest()
		if r.State != "COMMITTED" {
			continue
		}
		for j := range r.Items {
			item := &r.Items[j]
			if !item.Enabled {
				continue
			}
			b := item.Binding
			kind, ids := b.Selector.index()
			indexed = append(indexed, ruleengine.IndexEntry{
				TenantID: r.TenantID, RuleID: r.Version.RuleID, BindingID: b.ID, VersionID: r.Version.ID,
				Revision: b.Revision, ProductID: b.Selector.ProductID, Plan: plan.main,
				Selector: kind, IDs: ids, From: item.From, Until: item.Until,
			})
			v.entries = append(v.entries, entry{release: r, item: item, plan: plan})
		}
	}
	var err error
	v.index, err = engine.NewIndex(indexed)
	if err != nil {
		return nil, fmt.Errorf("rule: 创建版本索引: %w", err)
	}
	v.readyDigest, err = digest(hashes)
	return v, err
}

// Select 按可信时间查且只查同一不可变代的索引、范围、授权和参数。
func (c *Catalog) Select(ctx context.Context, q workflow.Selection) ([]workflow.Binding, error) {
	if q.Restore && (q.BindingID == "" || q.VersionID == "") {
		return nil, ErrDenied
	}
	v, err := c.coveredView(ctx, q)
	if err != nil {
		return nil, err
	}
	if q.ProductID == "" && q.DeviceID != "" {
		if d, ok := v.scope.at(deviceKey(q.DeviceID), q.At); ok {
			q.ProductID = d.Data.ProductID
		}
	}
	slots, err := v.index.Lookup(ctx, ruleengine.Query{
		TenantID: q.TenantID, RuleID: q.RuleID,
		BindingID: q.BindingID, VersionID: q.VersionID, ProductID: q.ProductID, DeviceID: q.DeviceID,
		ObjectType: q.ObjectType, ObjectID: q.ObjectID, Groups: v.scope.groupIDs(q.DeviceID, q.At),
		At: q.At, Kind: q.Kind, Keys: q.Keys, Revision: q.Revision, HistoryOnly: q.HistoryOnly,
	})
	if errors.Is(err, ruleengine.ErrBudget) {
		return nil, ErrBudget
	}
	if err != nil {
		return nil, fmt.Errorf("rule: 选择绑定: %w", err)
	}
	if c.metrics != nil {
		c.metrics.Candidates(ctx, string(q.Kind), len(slots))
	}
	return c.selected(ctx, v, q, slots)
}

func (c *Catalog) selected(ctx context.Context, v *view, q workflow.Selection, slots []int,
) ([]workflow.Binding, error) {
	out := make([]workflow.Binding, 0, len(slots))
	checked := map[string]bool{}
	for _, index := range slots {
		b, ok, err := v.bind(v.entries[index], q)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		b.ValidUntil = c.waitDeadline(v.entries[index])
		if !q.Restore && !checked[b.VersionID] {
			spec := v.entries[index].release.Version.Spec
			if err := c.verifySelection(ctx, q, spec); err != nil {
				return nil, err
			}
			checked[b.VersionID] = true
		}
		if q.Observe && !q.Restore && b.PolicyID != "" {
			if err := c.observation(ctx, v, v.entries[index], q, &b); err != nil {
				return nil, err
			}
		}
		out = append(out, b)
	}
	if q.Restore {
		return out, nil
	}
	if err := c.permit(ctx, q.TenantID, out); err != nil {
		return nil, err
	}
	return out, nil
}

// 托管规则由 Guard 锁定信号头时确定结算顺序。取得锁后跨过 T 仍先于封口。
func (c *Catalog) waitDeadline(e entry) time.Time {
	if !c.engine.Advanced || e.release.Version.Spec.Draft.Managed.PolicyID != "" {
		return time.Time{}
	}
	return e.item.Until
}

func (c *Catalog) verifySelection(ctx context.Context, q workflow.Selection, spec Spec) error {
	if err := c.verifyCachedModels(ctx, q.TenantID, spec); err != nil {
		return err
	}
	if q.Kind == ruleengine.Property && len(q.Keys) > 0 {
		return c.verifyReadingModel(ctx, q.TenantID, q.ProductID, q.ModelVersion, spec)
	}
	return nil
}

func (c *Catalog) coveredView(ctx context.Context, q workflow.Selection) (*view, error) {
	if q.At.IsZero() {
		return nil, ErrIncomplete
	}
	mode := scopeSkip
	if q.DeviceID != "" {
		mode = scopeTracked
	}
	v, err := c.loadMode(ctx, q.TenantID, mode, false)
	if err != nil {
		return nil, err
	}
	if !q.At.Before(v.CoveredBefore) {
		v, err = c.loadMode(ctx, q.TenantID, mode, true)
		if err != nil {
			return nil, err
		}
		if !q.At.Before(v.CoveredBefore) {
			return nil, ErrIncomplete
		}
	}
	if v.Ready && q.DeviceID != "" && v.scopeGap(q.At) {
		if c.metrics != nil {
			c.metrics.Blocked(ctx, observe.ScopeUnavailable)
		}
		return nil, ErrIncomplete
	}
	return v, nil
}

// WorkGuard 在事务外装载完整目录，后台作业领取时在同一事务中复核目录代和范围水位。
// 这里只授予领取权，执行和派发仍要复核具体绑定及其权限。
func (c *Catalog) WorkGuard(ctx context.Context, tenant string) (func(context.Context) error, error) {
	v, err := c.load(ctx, tenant, false, false)
	if err != nil {
		return nil, err
	}
	expected := []workflow.Binding{{TenantID: tenant, CatalogGeneration: v.Generation, ScopeRevision: v.ScopeSeq}}
	return func(tx context.Context) error {
		return c.store.Guard(tx, tenant, expected)
	}, nil
}

// Lock 在与执行持久化相同的事务内检查目录代和托管策略头。
func (c *Catalog) Lock(ctx context.Context, tenant string, selected []workflow.Binding) error {
	if len(selected) == 0 {
		return nil
	}
	if !slices.IsSortedFunc(selected, func(a, b workflow.Binding) int {
		if a.BindingID < b.BindingID {
			return -1
		}
		if a.BindingID > b.BindingID {
			return 1
		}
		return 0
	}) {
		return ErrConflict
	}
	return c.store.Guard(ctx, tenant, selected)
}
