package catalog

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

type compiled struct {
	main     *ruleengine.Plan
	variants map[string]*ruleengine.Plan
}

func compile(ctx context.Context, rule string, s Spec, depth int) (compiled, []ruleengine.Diagnostic) {
	if depth > 4 {
		return compiled{}, []ruleengine.Diagnostic{{Reason: "RULE_CYCLE"}}
	}
	schema := ruleengine.Schema{
		RuleID:  rule,
		Fields:  s.SourceFields,
		Devices: map[string]map[string]ruleengine.Field{},
		Targets: maps.Clone(s.Targets),
	}
	for device, product := range s.DeviceProducts {
		schema.Devices[device] = s.Models[product].Fields
	}
	for target, child := range s.Children {
		if child.Spec == nil || child.RuleID == rule {
			return compiled{}, []ruleengine.Diagnostic{{Reason: "RULE_CYCLE"}}
		}
		plan, errs := compile(ctx, child.RuleID, *child.Spec, depth+1)
		if len(errs) != 0 {
			return compiled{}, errs
		}
		t, ok := schema.Targets[target]
		if !ok {
			return compiled{}, []ruleengine.Diagnostic{{Reason: "UNVERIFIED_TARGET"}}
		}
		t.Child = plan.main
		schema.Targets[target] = t
	}
	caps := ruleengine.Capabilities{
		RequireSchema: true, Managed: s.Draft.Managed.PolicyID != "",
		Historical: s.Draft.Definition.Trigger.Historical,
	}
	main, errs := ruleengine.Compile(ctx, s.Draft.Definition, schema, caps)
	if len(errs) > 0 {
		return compiled{}, errs
	}
	result := compiled{main: main, variants: map[string]*ruleengine.Plan{}}
	for device := range s.Draft.Managed.Variants {
		p, errs := ruleengine.Compile(ctx, s.Draft.Managed.Variants[device], schema, caps)
		if len(errs) > 0 {
			return compiled{}, errs
		}
		result.variants[device] = p
	}
	return result, nil
}

func (p compiled) plan(device string) *ruleengine.Plan {
	if v := p.variants[device]; v != nil {
		return v
	}
	return p.main
}

func (p compiled) bind(s Selector, device string) (ruleengine.Parameters, []ruleengine.Diagnostic) {
	return p.plan(device).Bind(s.Values, s.Overrides[device])
}

func (i *Item) band(device string) Band {
	if b, ok := i.Bands[device]; ok {
		return b
	}
	return i.Bands[""]
}

func bands(plan compiled, b Binding, old *Item) (map[string]Band, error) {
	keys := map[string]bool{"": true}
	for k := range b.Selector.Overrides {
		keys[k] = true
	}
	for k := range plan.variants {
		keys[k] = true
	}
	if old != nil {
		for k := range old.Bands {
			keys[k] = true
		}
	}
	out := make(map[string]Band, len(keys))
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		params, errs := plan.bind(b.Selector, k)
		if len(errs) > 0 {
			return nil, invalid("参数覆盖不符合声明")
		}
		sum := plan.plan(k).StateDigest(params)
		next := Band{ID: idgen.NewString(), Digest: sum}
		if old != nil && old.Enabled {
			if before := old.band(k); before.Digest == sum && sameSelector(old.Binding.Selector, b.Selector) {
				next = before
			}
		}
		if k != "" && next.Digest == out[""].Digest && next.Since.Equal(out[""].Since) {
			continue
		}
		out[k] = next
	}
	return out, nil
}

func sameSelector(a, b Selector) bool {
	return a.ProductID == b.ProductID && a.All == b.All && slices.Equal(a.Devices, b.Devices) &&
		slices.Equal(a.Groups, b.Groups)
}

func markStart(item *Item, at time.Time) {
	item.From = at
	for key, b := range item.Bands {
		if b.Since.IsZero() {
			b.Since = at
			item.Bands[key] = b
		}
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func boundary(m Mark, now time.Time) time.Time {
	return later(later(now.Add(100*time.Millisecond), m.CoveredBefore), m.LastCutover.Add(time.Millisecond))
}
