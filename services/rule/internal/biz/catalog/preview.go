package catalog

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type candidate struct {
	related []candidate
	control Control
	Preview
	rule     Rule
	bindings []Binding
	spec     Spec
	plan     compiled
	grant    workflow.Grant
	view     *view
	items    []Item
}

// Preview 校验编辑修订、依赖与当前预期代，跟发布走同一条预检路径。
func (c *Catalog) Preview(ctx context.Context, p Publish) (Preview, error) {
	prepared, err := c.prepare(ctx, p)
	if err != nil {
		if errors.Is(err, ErrIncomplete) || errorx.IsCode(err, errorx.CodeInvalidArgument) {
			return Preview{Diagnostics: []ruleengine.Diagnostic{{Reason: errorx.ReasonOf(err)}}}, nil
		}
		return Preview{}, err
	}
	return prepared.Preview, nil
}

func (c *Catalog) prepare(ctx context.Context, p Publish) (candidate, error) {
	r, err := c.GetRule(ctx, p.Actor, p.RuleID)
	if err != nil {
		return candidate{}, err
	}
	if r.Kind == "MANAGED" {
		return candidate{}, ErrManaged
	}
	if p.Expected != 0 && p.Expected != r.Revision {
		return candidate{}, ErrConflict
	}
	bindings, err := c.store.Bindings(ctx, Query{Actor: p.Actor, RuleID: r.ID, Limit: 101, Ascending: true})
	if err != nil {
		return candidate{}, err
	}
	bindings, err = pick(bindings, p.BindingRevisions)
	if err != nil {
		return candidate{}, err
	}
	if p.Operation == "ENABLE" || p.Operation == "DISABLE" {
		return c.togglePlan(ctx, p, r, bindings)
	}
	if p.VersionID != "" {
		// 指定旧版本回退前也必须确认当前高级草稿，不能借旧版本跳过能力确认。
		if err := p.confirm(r.Draft, c.engine.Advanced); err != nil {
			return candidate{}, err
		}
		version, err := one(c.store.Versions(ctx, Query{Actor: p.Actor, RuleID: r.ID, ID: p.VersionID, Limit: 1}))
		if err != nil {
			return candidate{}, err
		}
		r.Draft = version.Spec.Draft
		p.Operation = "ROLLBACK"
	}
	return c.assess(ctx, p, r, bindings)
}

func pick(all []Binding, want map[string]int64) ([]Binding, error) {
	if len(all) > 100 {
		return nil, ErrBudget
	}
	if len(all) == 0 {
		return nil, invalid("规则至少需要一个绑定")
	}
	if len(want) == 0 {
		return all, nil
	}
	var out []Binding
	for bIndex := range all {
		b := &all[bIndex]
		if rev, ok := want[b.ID]; ok {
			if b.Revision != rev {
				return nil, ErrConflict
			}
			out = append(out, *b)
		}
	}
	if len(out) != len(want) {
		return nil, ErrMissing
	}
	return out, nil
}

func needsScope(r Rule, bindings []Binding) bool {
	for bIndex := range bindings {
		b := &bindings[bIndex]
		if !b.Selector.bound() {
			return true
		}
	}
	for _, n := range r.Draft.Definition.Nodes {
		if n.Action != nil && isCommand(n.Action.Kind) {
			return true
		}
	}
	return slices.ContainsFunc(
		r.Draft.Definition.Reads,
		func(r ruleengine.Read) bool { return r.Kind == ruleengine.Latest },
	)
}

func (c *Catalog) assess(ctx context.Context, p Publish, r Rule, bindings []Binding) (candidate, error) {
	if err := p.confirm(r.Draft, c.engine.Advanced); err != nil {
		return candidate{}, err
	}
	start := c.clock.Now()
	if c.metrics != nil {
		defer func() { c.metrics.Engine(ctx, "compile", c.clock.Since(start)) }()
	}
	x := candidate{rule: r, bindings: bindings}
	x.Permissions = permissions(r.Draft, bindings, p.Operation)
	grant, err := c.approve(ctx, p, x.Permissions)
	if err != nil {
		return x, err
	}
	x.grant = grant
	v, err := c.load(ctx, p.TenantID, needsScope(r, bindings), true)
	if err != nil {
		return x, err
	}
	x.view = v
	x.spec, err = c.resolve(ctx, v, r, bindings)
	if err != nil {
		return x, err
	}
	x.References = x.spec.References
	x.plan, x.Diagnostics = compile(ctx, r.ID, x.spec, c.engine)
	if len(x.Diagnostics) > 0 {
		return x, nil
	}
	x.Cost = x.plan.main.Cost()
	if err := checkBudget(v, x); err != nil {
		return x, err
	}
	if err := x.impacts(later(c.now(), v.LastCutover), p, c.engine.Advanced); err != nil {
		return x, err
	}
	x.Digest, err = x.checksum()
	x.Complete = err == nil
	return x, err
}

func (c *Catalog) approve(ctx context.Context, p Publish, permissions []string) (workflow.Grant, error) {
	if p.Grant.AuthorizerID == "" {
		return c.direct(ctx, p.Actor, permissions)
	}
	for _, required := range permissions {
		if !slices.Contains(p.Grant.Permissions, required) {
			return workflow.Grant{}, ErrDenied
		}
	}
	if p.Grant.PrincipalType != "USER" || p.Grant.ID == "" {
		return workflow.Grant{}, ErrDenied
	}
	return c.grant(ctx, p.TenantID, Check{Grant: p.Grant, RequireAll: true})
}

func (x *candidate) checksum() ([32]byte, error) {
	grant := x.grant
	grant.ID = ""
	return digest(struct {
		Rule, Tenant                string
		Revision, Generation, Scope int64
		Plan                        [32]byte
		Spec                        Spec
		Bindings                    []Binding
		Grant                       workflow.Grant
	}{
		x.rule.ID, x.rule.TenantID, x.rule.Revision, x.view.Generation, x.view.ScopeSeq,
		x.plan.main.Digest(), x.spec, x.bindings, grant,
	})
}

func (x *candidate) impacts(at time.Time, p Publish, advanced bool) error {
	products, err := x.spec.productEvidence()
	if err != nil {
		return err
	}
	for bIndex := range x.bindings {
		b := &x.bindings[bIndex]
		prior, existing := x.view.live(b.ID)
		if prior != nil {
			if err := p.confirm(prior.Version.Spec.Draft, advanced); err != nil {
				return err
			}
		}
		current := x.view.scope.objects(b.Selector, at)
		next, err := bands(x.plan, *b, existing, bandInputs{products: products, members: current})
		if err != nil {
			return err
		}
		item := Item{Binding: *b, Enabled: true, Bands: next}
		impact := x.impact(at, item, existing, current)
		x.Impact = append(x.Impact, impact)
		x.items = append(x.items, item)
	}
	return nil
}

func (x *candidate) impact(at time.Time, item Item, existing *Item, current []Segment) Impact {
	b := item.Binding
	impact := Impact{BindingID: b.ID, Revision: b.Revision}
	affected := make(map[string]bool)
	for dIndex := range current {
		d := &current[dIndex]
		id := d.Key.ID
		affected[id] = true
		if item.objectBand(id, d.Data.ProductID).Since.IsZero() {
			impact.Reset++
		} else {
			impact.Reused++
		}
	}
	impact.Devices = int64(len(current))
	if existing != nil && existing.Enabled {
		ds := x.view.scope.objects(existing.Binding.Selector, at)
		for dIndex := range ds {
			d := &ds[dIndex]
			if !affected[d.Key.ID] {
				impact.Cancel++
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(x.spec.Risks)) {
		if x.spec.Risks[key].MayRepeat {
			impact.Warnings = append(impact.Warnings, "MAY_REPEAT:"+key)
		}
	}
	return impact
}

func (v *view) latest(id string) *Item {
	_, item := v.live(id)
	return item
}

func (v *view) live(id string) (*Release, *Item) {
	for rIndex := range v.Releases {
		r := &v.Releases[rIndex]
		if r.State != "COMMITTED" {
			continue
		}
		for i := range r.Items {
			item := &r.Items[i]
			if item.Binding.ID == id && item.Until.IsZero() {
				return r, item
			}
		}
	}
	return nil, nil
}
