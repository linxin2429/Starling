package catalog

import (
	"context"
	"maps"
	"slices"
	"time"
)

// 不同绑定可能采用不同定义。批量启停沿用各自的逻辑版本，
// 共用同一任务、目录代和切换时刻，任何一组未准备好都会阻止整批切换。
type fixedGroup struct {
	prior    *Release
	selected []Binding
}

func (v *view) groupBindings(bindings []Binding) []fixedGroup {
	var groups []fixedGroup
	seen := map[[32]byte]int{}
	for i := range bindings {
		b := &bindings[i]
		r, item := v.live(b.ID)
		if r == nil || r.Version.RuleID != b.RuleID {
			continue
		}
		index, ok := seen[r.Version.Digest]
		if !ok {
			index = len(groups)
			seen[r.Version.Digest] = index
			groups = append(groups, fixedGroup{prior: r})
		}
		groups[index].selected = append(groups[index].selected, item.Binding)
	}
	return groups
}

func (c *Catalog) freezeOthers(ctx context.Context, p Publish, head *Release, related []candidate) ([]Release, error) {
	batch := make([]Release, len(related))
	for i := range related {
		part := &related[i]
		if err := c.checkExpansion(ctx, *part); err != nil {
			return nil, err
		}
		r, err := part.freeze(p, head.CreatedAt)
		if err != nil {
			return nil, err
		}
		r.BatchIndex, r.TaskID = i+1, head.TaskID
		batch[i] = r
	}
	head.Control.Followers = len(batch)
	return batch, nil
}

func (v *view) batch(head *Release) ([]Release, error) {
	if head.BatchIndex != 0 || head.Control.Followers < 0 || head.Control.Followers >= 100 {
		return nil, ErrConflict
	}
	all := make([]Release, 1+head.Control.Followers)
	for i := range v.Releases {
		r := &v.Releases[i]
		if r.TaskID != head.TaskID {
			continue
		}
		if r.BatchIndex < 0 || r.BatchIndex >= len(all) || all[r.BatchIndex].ID != "" || r.State != "PREPARING" ||
			r.Version.RuleID != head.Version.RuleID || r.Operation != head.Operation || r.TenantID != head.TenantID {
			return nil, ErrConflict
		}
		all[r.BatchIndex] = *r
	}
	for i := range all {
		if all[i].ID == "" {
			return nil, ErrConflict
		}
	}
	return all, nil
}

// peers 把同批其它绑定替换成即将启用的版本，检查整体预算和跨组环。
func (v *view) peers(batch []Release) *view {
	if len(batch) < 2 || batch[0].Operation == "DISABLE" {
		return v
	}
	next := *v
	replaced := map[string]bool{}
	next.entries = make([]entry, 0, len(v.entries))
	for j := range batch {
		r := &batch[j]
		for i := range r.Items {
			b := &r.Items[i]
			replaced[b.Binding.ID] = true
			next.entries = append(next.entries, entry{item: b, release: r, plan: v.plans[r.ID]})
		}
	}
	for _, e := range v.entries {
		if !replaced[e.item.Binding.ID] {
			next.entries = append(next.entries, e)
		}
	}
	return &next
}

func (c *Catalog) prepareBatch(ctx context.Context, v *view, head *Release) (Prepared, error) {
	all, err := v.batch(head)
	if err != nil {
		return Prepared{}, err
	}
	if !v.fresh(c, true) && batchRequiresScope(all) {
		current, err := c.load(ctx, head.TenantID, true, true)
		if err != nil {
			return Prepared{}, err
		}
		if current.Generation != v.Generation {
			return Prepared{}, ErrConflict
		}
		v = current
	}
	combined := v.peers(all)
	checks := make([]Check, 0, len(all))
	p := Prepared{release: *head, snapshot: v, related: all[1:]}
	for i := range all {
		r := &all[i]
		if err := c.verifySpec(ctx, combined, *r); err != nil {
			return Prepared{}, err
		}
		checks = append(checks, Check{Grant: r.Grant, RequireAll: true})
		p.seeds = append(p.seeds, seeds(v, *r)...)
	}
	grants, lease, err := c.access.Check(ctx, head.TenantID, checks)
	if err != nil {
		return Prepared{}, err
	}
	if len(grants) != len(all) || lease == nil || !lease.Valid() {
		return Prepared{}, staleLease()
	}
	until, err := c.confirmOrigin(ctx, v, head)
	if err != nil {
		return Prepared{}, err
	}
	p.lease, p.permitUntil = lease, until
	return p, nil
}

func (p Prepared) stage(ctx context.Context, c *Catalog, seeds []Seed) error {
	for len(seeds) > 0 {
		r := p.release
		if seeds[0].ReleaseID != r.ID {
			id := seeds[0].ReleaseID
			index := slices.IndexFunc(p.related, func(r Release) bool { return r.ID == id })
			if index < 0 {
				return ErrConflict
			}
			r = p.related[index]
		}
		n := 1
		for n < len(seeds) && seeds[n].ReleaseID == r.ID {
			n++
		}
		if err := c.store.Stage(ctx, r, seeds[:n]); err != nil {
			return err
		}
		seeds = seeds[n:]
	}
	return nil
}

func (c *Catalog) install(ctx context.Context, v *view, r *Release, generation int64, at time.Time) error {
	r.State, r.Generation, r.EffectiveAt = "COMMITTED", generation, at
	r.Items = slices.Clone(r.Items)
	for i := range r.Items {
		item := &r.Items[i]
		item.Bands = maps.Clone(item.Bands)
		markStart(item, r.EffectiveAt)
		if err := c.schedule(ctx, v, *r, item); err != nil {
			return err
		}
	}
	return nil
}

func batchRequiresScope(all []Release) bool {
	for i := range all {
		r := &all[i]
		if r.Operation == "DISABLE" {
			continue
		}
		b := make([]Binding, len(r.Items))
		for j := range r.Items {
			b[j] = r.Items[j].Binding
		}
		if needsScope(Rule{Draft: r.Version.Spec.Draft}, b) {
			return true
		}
	}
	return false
}
