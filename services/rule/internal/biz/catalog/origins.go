package catalog

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 受理告警之后，首次派发时的 24 小时截止不再支配实例的生命周期。
// 连续段、原授权和当前授权必须同时成立，任意不确定项使整批重试。
type origin struct {
	d         workflow.Dispatch
	selectors []Selector
	requires  []int
	ancestors []origin
}

type originBatch struct {
	until           time.Time
	checks          []Check
	keys            map[[32]byte]int
	records         map[string]origin
	devices, groups map[string]bool
}

func (c *Catalog) verifyOrigins(ctx context.Context, v *view, policy string, rev int64, s Selector,
	devices, actions []string,
) ([]MemberProof, error) {
	start := c.now()
	batch, err := c.collectOrigins(ctx, v, policy, rev, s, devices, actions, start)
	if err != nil {
		return nil, err
	}
	proof, err := c.memberProof(ctx, v, batch.devices, batch.groups)
	if err != nil {
		return nil, err
	}
	allowed, lease, err := batch.approve(ctx, c, v.TenantID)
	if err != nil {
		return nil, err
	}
	out := batch.results(v, s, devices, actions, proof, allowed, start)
	mark, err := c.store.Mark(ctx, v.TenantID, false)
	if err != nil {
		return nil, err
	}
	if !c.dispatchCurrent(v, mark, true) ||
		lease != nil && !lease.CanDispatch() || !c.now().Before(batch.until) || ctx.Err() != nil {
		return nil, ErrIncomplete
	}
	return out, nil
}

func (c *Catalog) collectOrigins(ctx context.Context, v *view, policy string, rev int64, s Selector,
	devices, actions []string, now time.Time,
) (*originBatch, error) {
	b := &originBatch{
		until: now.Add(time.Second),
		keys:  map[[32]byte]int{}, records: map[string]origin{},
		devices: map[string]bool{}, groups: map[string]bool{},
	}
	for _, id := range devices {
		b.devices[id] = true
	}
	for _, id := range s.Groups {
		b.groups[id] = true
	}
	ids := slices.Compact(slices.Sorted(slices.Values(actions)))
	ids = slices.DeleteFunc(ids, func(id string) bool { return id == "" })
	if len(ids) == 0 {
		return b, nil
	}
	rows, err := c.runtime.ManagedActions(ctx, v.TenantID, ids)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		d := rows[id]
		if d.ActionID != id || d.TenantID != v.TenantID || d.DestinationID != policy || d.TargetRevision != rev ||
			!b.devices[d.DeviceID] || d.MembershipSegmentID == "" {
			continue
		}
		if err := b.capture(v, d, now); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (b *originBatch) capture(v *view, d workflow.Dispatch, now time.Time) error {
	if len(d.Ancestors) > 3 {
		return ErrIncomplete
	}
	path, err := v.dispatchPath(d, now)
	if errors.Is(err, ErrDenied) {
		return nil
	}
	if err != nil {
		return err
	}
	o, err := b.add(d, path)
	if err != nil {
		return err
	}
	for i := range d.Ancestors {
		parent := &d.Ancestors[i]
		if parent.TenantID != v.TenantID || len(parent.Ancestors) != 0 {
			return ErrIncomplete
		}
		upstream, err := v.dispatchPath(*parent, now)
		if errors.Is(err, ErrDenied) {
			return nil
		}
		if err != nil {
			return err
		}
		a, err := b.add(*parent, upstream)
		if err != nil {
			return err
		}
		o.ancestors = append(o.ancestors, a)
	}
	b.records[d.ActionID] = o
	return nil
}

func (b *originBatch) add(d workflow.Dispatch, path dispatchPath) (origin, error) {
	b.until = capDispatch(b.until, path.active.item.Until)
	o := origin{d: d, selectors: path.selectors}
	checks := dispatchChecks(d, path.prior, path.active)
	for i := range checks {
		check := checks[i]
		// 授权编号仅关联原意图。核同一主体、权限集及原三代时不按每条动作的编号拆批。
		check.Grant.ID = ""
		key, err := digest(check)
		if err != nil {
			return origin{}, err
		}
		index, ok := b.keys[key]
		if !ok {
			index = len(b.checks)
			b.checks = append(b.checks, check)
			b.keys[key] = index
		}
		o.requires = append(o.requires, index)
	}
	for _, m := range d.Members {
		b.devices[m.DeviceID] = true
	}
	collectGroups(b.groups, o.selectors)
	return o, nil
}

// 普通派发与持续告警共用强读。跨发布收集的组并集可超过 32，所有分批均须与目录同水位。
func (c *Catalog) memberProof(ctx context.Context, v *view, ids, groupIDs map[string]bool) (Proof, error) {
	devices, groups := slices.Sorted(maps.Keys(ids)), slices.Sorted(maps.Keys(groupIDs))
	var proof Proof
	for {
		size := min(32, len(groups))
		p, err := c.access.Verify(ctx, v.TenantID, devices, groups[:size])
		if err != nil {
			return Proof{}, err
		}
		if p.Seq != v.ScopeSeq {
			c.Wake(v.TenantID, p.Seq)
			return Proof{}, ErrIncomplete
		}
		if proof.Active == nil {
			proof = p
		} else {
			proof.mergeGroups(p)
		}
		groups = groups[size:]
		if len(groups) == 0 {
			return proof, nil
		}
	}
}

func (p *Proof) mergeGroups(other Proof) {
	if p.Groups == nil {
		p.Groups = make(map[string]Metadata)
	}
	if p.Membership == nil {
		p.Membership = make(map[string]map[string]bool)
	}
	maps.Copy(p.Groups, other.Groups)
	for id, groups := range other.Membership {
		if p.Membership[id] == nil {
			p.Membership[id] = make(map[string]bool)
		}
		maps.Copy(p.Membership[id], groups)
	}
}

func (b *originBatch) approve(ctx context.Context, c *Catalog, tenant string) ([]bool, Lease, error) {
	if len(b.checks) == 0 {
		return nil, nil, nil
	}
	allowed, lease, err := c.access.CheckOrigins(ctx, tenant, b.checks)
	if err != nil {
		return nil, nil, err
	}
	if len(allowed) != len(b.checks) || slices.Contains(allowed, true) && lease == nil {
		return nil, nil, ErrIncomplete
	}
	return allowed, lease, nil
}

func (b *originBatch) results(v *view, s Selector, devices, actions []string, proof Proof,
	allowed []bool, now time.Time,
) []MemberProof {
	out := make([]MemberProof, len(devices))
	for i, id := range devices {
		out[i] = MemberProof{DeviceID: id, Revision: v.ScopeSeq}
		d, ok := v.scope.resolve(s, id, now)
		m, active := proof.Active[id]
		if !ok || !active || m.Disabled || m.ProductID != d.Data.ProductID || !proof.matches(s, id, m) {
			continue
		}
		out[i].Active, out[i].SegmentID = true, d.ID
		if len(actions) > 0 {
			o, ok := b.records[actions[i]]
			out[i].Allowed = ok && o.authorized(proof, allowed, out[i])
		}
	}
	return out
}

func (o *origin) authorized(p Proof, allowed []bool, out MemberProof) bool {
	if o.d.DeviceID != out.DeviceID || o.d.MembershipSegmentID != out.SegmentID {
		return false
	}
	for i := range o.ancestors {
		if !o.ancestors[i].valid(p, allowed) {
			return false
		}
	}
	return o.valid(p, allowed)
}

func (o *origin) valid(p Proof, allowed []bool) bool {
	for _, i := range o.requires {
		if !allowed[i] {
			return false
		}
	}
	source := o.d.DeviceID == "" && o.selectors[0].bound()
	for _, m := range o.d.Members {
		if !p.authorizes(m, o.selectors) {
			return false
		}
		if m.Role == "SOURCE" && m.DeviceID == o.d.DeviceID && m.MembershipSegmentID == o.d.MembershipSegmentID {
			source = true
		}
	}
	return source
}
