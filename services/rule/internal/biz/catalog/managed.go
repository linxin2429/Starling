package catalog

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Platform 精确绑定一个安全来源和经校验的统计对象。
type Platform struct {
	Source, Kind, Scope, SubjectID string
}

// Policy 是托管策略受理参数。原用户授权不可由服务身份替代。
type Policy struct {
	Change
	PolicyID string
	Revision int64
	Disable  bool
	Grant    workflow.Grant
	Draft    Draft
	Selector Selector
	Template AlarmTemplate
	product  Model
}

// SealCheck 在前代信号游标不再变更的事务中判定能否无损交接。
type SealCheck func(previous Release, f Fence) bool

// Managed 返回指定候选和当前的授权修订，查询越过切换点时先尝试封闭前代。
func (c *Catalog) Managed(ctx context.Context, tenant, policy string, revision int64) (Release, error) {
	r, err := c.store.Head(ctx, tenant, policy, revision)
	if err != nil {
		return Release{}, err
	}
	if r.State != "COMMITTED" || r.Sealed || r.EffectiveAt.After(c.now()) {
		return r, nil
	}
	v, err := c.load(ctx, tenant, false, true)
	if err != nil {
		return Release{}, err
	}
	if err := c.sealDue(ctx, v); err != nil {
		return Release{}, err
	}
	return c.store.Head(ctx, tenant, policy, revision)
}

// Manage 同一策略同一修订只允许一个完整摘要，较高的停用墓碑不可被旧创建覆盖。
func (c *Catalog) Manage(ctx context.Context, p Policy) (Release, error) {
	if err := persistable(p.Actor); err != nil {
		return Release{}, err
	}
	if p.PolicyID == "" || p.Revision <= 0 || p.Grant.AuthorizerID != p.ID || p.Grant.ID == "" {
		return Release{}, ErrDenied
	}
	prior, err := c.Managed(ctx, p.TenantID, p.PolicyID, 0)
	if err != nil && !errors.Is(err, ErrMissing) {
		return Release{}, err
	}
	if prior.ExpectedRevision >= p.Revision {
		return c.existingRevision(ctx, p)
	}
	if prior.State == "PREPARING" || prior.State == "COMMITTED" && !prior.Sealed {
		return Release{}, ErrConflict
	}
	if !p.Disable && !c.allowed(p.TenantID, false) {
		return Release{}, ErrDenied
	}
	return c.applyPolicy(ctx, p, prior)
}

func (c *Catalog) applyPolicy(ctx context.Context, p Policy, prior Release) (Release, error) {
	if err := c.buildTemplate(ctx, &p); err != nil {
		return Release{}, err
	}
	rule, b, err := c.policyEdits(ctx, p, prior)
	if err != nil {
		return Release{}, err
	}
	release, err := c.policyRelease(ctx, p, rule, b)
	if err != nil {
		return Release{}, err
	}
	_, err = mutate(ctx, c, p.Change, func(ctx context.Context) (string, string, error) {
		if err := c.store.SaveRule(ctx, rule, false, 0); err != nil {
			return "", "", err
		}
		if err := c.store.SaveBinding(ctx, b, false); err != nil {
			return "", "", err
		}
		_, err := c.store.Submit(ctx, release)
		return release.ID, release.ID, err
	})
	if err != nil {
		return Release{}, err
	}
	c.Wake(p.TenantID, 0)
	return c.store.Head(ctx, p.TenantID, p.PolicyID, p.Revision)
}

func (c *Catalog) existingRevision(ctx context.Context, p Policy) (Release, error) {
	out, err := c.Managed(ctx, p.TenantID, p.PolicyID, p.Revision)
	if err != nil {
		return Release{}, firstError(err, ErrConflict)
	}
	if out.RequestHash != p.Digest {
		return Release{}, ErrConflict
	}
	return out, nil
}

func (c *Catalog) policyEdits(ctx context.Context, p Policy, prior Release) (Rule, Binding, error) {
	now := c.now()
	r := Rule{Stamp: stamp(p.Actor, now), Kind: "MANAGED", DisplayName: "告警策略 " + p.PolicyID, Draft: p.Draft}
	b := Binding{Stamp: stamp(p.Actor, now), DisplayName: r.DisplayName, Selector: p.Selector}
	if prior.ID != "" {
		if len(prior.Items) != 1 {
			return Rule{}, Binding{}, ErrIncomplete
		}
		current, err := one(c.store.Rules(ctx, Query{Actor: p.Actor, ID: prior.Version.RuleID, Limit: 1}))
		if err != nil {
			return Rule{}, Binding{}, err
		}
		if current.Draft.Managed.PolicyID != p.PolicyID {
			return Rule{}, Binding{}, ErrDenied
		}
		r.Stamp = current.Stamp
		r.Revision++
		r.Updater, r.UpdatedAt = p.ID, now
		b.Stamp = prior.Items[0].Binding.Stamp
		b.Revision++
		b.Updater, b.UpdatedAt = p.ID, now
	}
	b.RuleID = r.ID
	if p.Disable {
		r.Draft = Draft{Definition: ruleengine.Definition{
			FormatVersion: 1, Trigger: ruleengine.Trigger{Kind: ruleengine.Manual}, EntryID: "stop",
			Nodes: []ruleengine.Node{{ID: "stop", Version: 1, Stop: &ruleengine.Stop{Reason: "disabled"}}},
		}}
		b.Selector = Selector{}
	}
	r.Draft.Managed.PolicyID, r.Draft.Managed.Revision = p.PolicyID, p.Revision
	return r, b, nil
}

func (c *Catalog) policyRelease(ctx context.Context, p Policy, r Rule, b Binding) (Release, error) {
	pub := Publish{Change: p.Change, RuleID: r.ID, Grant: p.Grant, Operation: "MANAGED"}
	if pub.Reason == "" {
		pub.Reason = "告警策略受控变更"
	}
	var x candidate
	var err error
	if p.Disable {
		pub.Operation = "DISABLE"
		x, err = c.disablePolicy(ctx, pub, r, b)
	} else {
		x, err = c.assess(ctx, pub, r, []Binding{b})
	}
	if err != nil {
		return Release{}, err
	}
	if !x.Complete {
		return Release{}, invalid("托管告警未通过编译校验")
	}
	if err := c.checkExpansion(ctx, x); err != nil {
		return Release{}, err
	}
	return x.freeze(pub, c.now())
}

func (c *Catalog) disablePolicy(ctx context.Context, p Publish, r Rule, b Binding) (candidate, error) {
	x := candidate{rule: r, bindings: []Binding{b}, spec: Spec{Draft: r.Draft}}
	var err error
	x.grant, err = c.approve(ctx, p, []string{"alarm:alarmPolicy:disable"})
	if err != nil {
		return candidate{}, err
	}
	x.view, err = c.load(ctx, r.TenantID, false, true)
	if err != nil {
		return candidate{}, err
	}
	x.plan, x.Diagnostics = compile(ctx, r.ID, x.spec, c.engine)
	if len(x.Diagnostics) > 0 {
		return x, nil
	}
	x.items = []Item{{Binding: b, Bands: map[string]Band{}}}
	x.Digest, err = x.checksum()
	x.Complete = err == nil
	return x, err
}

func (c *Catalog) sealDue(ctx context.Context, v *view) error {
	for rIndex := range v.Releases {
		r := &v.Releases[rIndex]
		if r.State != "COMMITTED" || r.Sealed || r.EffectiveAt.After(c.now()) ||
			r.Version.Spec.Draft.Managed.PolicyID == "" {
			continue
		}
		if err := c.store.Seal(ctx, *r, func(old Release, f Fence) bool {
			return v.compatible(old, *r, f)
		}); err != nil {
			return err
		}
		c.Wake(v.TenantID, 0)
	}
	return nil
}

func (v *view) compatible(old, next Release, f Fence) bool {
	if len(old.Items) != 1 || len(next.Items) != 1 || !next.Items[0].Enabled || !sameGrant(old.Grant, next.Grant) {
		return false
	}
	before, after := old.Items[0], next.Items[0]
	id := f.ObjectID
	oldBand, newBand := before.band(id), after.band(id)
	if oldBand.ID == "" || oldBand.ID != newBand.ID || f.GrantID != "" && old.Grant.ID != f.GrantID {
		return false
	}
	a, b := old.Version.Spec.Draft.Managed, next.Version.Spec.Draft.Managed
	if !slices.Equal(a.Dimensions, b.Dimensions) || a.Platform != b.Platform {
		return false
	}
	return v.compatibleEpoch(oldBand, after.Binding.Selector, next.EffectiveAt, f)
}

func (v *view) compatibleEpoch(oldBand Band, selector Selector, at time.Time, f Fence) bool {
	if f.ObjectType == "PLATFORM" {
		return f.Epoch == "" || f.Epoch == oldBand.ID
	}
	d, ok := v.scope.resolve(selector, f.ObjectID, at)
	if !ok || f.Segment != "" && f.Segment != d.ID {
		return false
	}
	epoch := oldBand.ID
	if d.Data.Since.After(oldBand.Since) {
		epoch = d.ID
	}
	return f.Epoch == "" || f.Epoch == epoch
}

func sameGrant(a, b workflow.Grant) bool {
	return a.AuthorizerID == b.AuthorizerID && a.PrincipalType == b.PrincipalType && a.TenantEpoch == b.TenantEpoch &&
		a.PrincipalEpoch == b.PrincipalEpoch && a.GrantEpoch == b.GrantEpoch &&
		slices.Equal(a.Permissions, b.Permissions)
}

// Fences 只允许读取完整封闭的不可变清单。对象身份取前代的固定产品及来源设置。
func (c *Catalog) Fences(ctx context.Context, q Query, revision int64) ([]Fence, int64, error) {
	r, err := c.Managed(ctx, q.TenantID, q.RuleID, revision)
	if err != nil {
		return nil, 0, err
	}
	if !r.Sealed {
		return nil, 0, ErrIncomplete
	}
	if r.PreviousRevision == 0 {
		return nil, 0, nil
	}
	p, err := c.store.Head(ctx, q.TenantID, q.RuleID, r.PreviousRevision)
	if err != nil {
		return nil, 0, err
	}
	if len(p.Items) != 1 {
		return nil, 0, ErrIncomplete
	}
	rows, err := c.store.Fences(ctx, q, revision)
	if err != nil {
		return nil, 0, err
	}
	for i := range rows {
		rows[i].ProductID = p.Items[0].Binding.Selector.ProductID
		rows[i].Platform = p.Version.Spec.Draft.Managed.Platform
	}
	return rows, r.PreviousRevision, nil
}

// MemberProof 给出原动作和当前连续成员段的双重判定。
type MemberProof struct {
	DeviceID, SegmentID string
	Revision            int64
	Allowed, Active     bool
}

// CheckMembers 仅按原动作身份、当前设备水位和连续范围段签发证明，兼容固定设备的场景信号。
func (c *Catalog) CheckMembers(
	ctx context.Context,
	t, policy string,
	rev int64,
	devices, actions []string,
) ([]MemberProof, error) {
	if len(devices) == 0 || len(devices) > 500 || len(actions) != 0 && len(devices) != len(actions) {
		return nil, ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	v, err := c.load(ctx, t, true, true)
	if err != nil {
		return nil, err
	}
	selector, hasPlan := v.policySelector(policy, rev)
	if !hasPlan && len(actions) == 0 {
		return nil, ErrDenied
	}
	return c.verifyOrigins(ctx, v, policy, rev, selector, devices, actions)
}

func (v *view) policySelector(id string, revision int64) (Selector, bool) {
	for rIndex := range v.Releases {
		r := &v.Releases[rIndex]
		m := r.Version.Spec.Draft.Managed
		if m.PolicyID == id && m.Revision == revision && r.State == "COMMITTED" && len(r.Items) == 1 {
			return r.Items[0].Binding.Selector, true
		}
	}
	return Selector{All: true}, false
}
