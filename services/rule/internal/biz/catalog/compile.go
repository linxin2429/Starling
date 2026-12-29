package catalog

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

type compiled struct {
	main     *ruleengine.Plan
	variants map[string]*ruleengine.Plan
}

func compile(ctx context.Context, rule string, s Spec, engine ruleengine.Runtime) (compiled, []ruleengine.Diagnostic) {
	return compileSpec(ctx, rule, s, 1, engine)
}

func compileSpec(ctx context.Context, rule string, s Spec, depth int,
	engine ruleengine.Runtime,
) (compiled, []ruleengine.Diagnostic) {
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
		plan, errs := compileSpec(ctx, child.RuleID, *child.Spec, depth+1, engine)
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
	if s.Draft.Definition.FormatVersion == 2 {
		snapshot, err := s.dependencySnapshot()
		if err != nil {
			return compiled{}, []ruleengine.Diagnostic{{Reason: "INVALID_DEPENDENCY_SNAPSHOT"}}
		}
		schema.Snapshot = snapshot
	}
	main, errs := s.Draft.compileGraph(ctx, schema, caps, engine)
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

func (d Draft) compile(ctx context.Context, caps ruleengine.Capabilities,
	engine ruleengine.Runtime,
) (*ruleengine.Plan, []ruleengine.Diagnostic) {
	return d.compileGraph(ctx, ruleengine.Schema{}, caps, engine)
}

func (d Draft) compileGraph(ctx context.Context, schema ruleengine.Schema, caps ruleengine.Capabilities,
	engine ruleengine.Runtime,
) (*ruleengine.Plan, []ruleengine.Diagnostic) {
	if d.Definition.FormatVersion == 2 {
		if len(d.Raw) == 0 || d.Managed.PolicyID != "" || len(d.Managed.Variants) != 0 {
			return nil, []ruleengine.Diagnostic{{Reason: "RULE_DEFINITION_INVALID"}}
		}
		return ruleengine.CompileAdvanced(ctx, ruleengine.AdvancedRuleDefinition{
			Definition: d.Definition, RequiredCapabilities: d.RequiredCapabilities,
		}, schema, caps, engine)
	}
	if len(d.RequiredCapabilities) > 0 {
		return nil, []ruleengine.Diagnostic{{Reason: "UNSUPPORTED_CAPABILITY"}}
	}
	return ruleengine.Compile(ctx, d.Definition, schema, caps)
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

const productBand = "product/"

func (i *Item) objectBand(device, product string) Band {
	if b, ok := i.Bands[device]; ok {
		return b
	}
	return i.band(productBand + product)
}

type bandInputs struct {
	products map[string][32]byte
	members  []Segment
}

// 只有产品数和稀疏覆盖数影响持久化大小。来源产品可能在同一绑定内具有不同的范围签名。
func (in bandInputs) keys(plan compiled, b Binding, old *Item) map[string]string {
	keys := map[string]string{"": ""}
	for k := range b.Selector.Overrides {
		keys[k] = ""
	}
	for k := range plan.variants {
		keys[k] = ""
	}
	if in.products == nil || b.Selector.bound() {
		if old != nil {
			old.addDeviceKeys(keys)
		}
		return keys
	}
	for id := range in.products {
		if b.Selector.ProductID == "" || b.Selector.ProductID == id {
			keys[productBand+id] = id
		}
	}
	for i := range in.members {
		m := &in.members[i]
		_, explicit := keys[m.Key.ID]
		// 已退组且撤销覆盖的旧设备键不能遮住重入后的来源产品段。
		if explicit || old != nil && old.Bands[m.Key.ID].ID != "" {
			keys[m.Key.ID] = m.Data.ProductID
		}
	}
	return keys
}

func (i *Item) addDeviceKeys(keys map[string]string) {
	for k := range i.Bands {
		if !strings.HasPrefix(k, productBand) {
			keys[k] = ""
		}
	}
}

func bands(plan compiled, b Binding, old *Item, in bandInputs) (map[string]Band, error) {
	keys := in.keys(plan, b, old)
	out := make(map[string]Band, len(keys))
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		params, errs := plan.bind(b.Selector, k)
		if len(errs) > 0 {
			return nil, invalid("参数覆盖不符合声明")
		}
		params.Evidence = in.products[keys[k]]
		sum := plan.plan(k).StateDigest(params)
		next := Band{ID: idgen.NewString(), Digest: sum, Evidence: params.Evidence}
		if old != nil && old.Enabled && sameSelector(old.Binding.Selector, b.Selector) {
			if before := old.objectBand(k, keys[k]); before.Digest == sum {
				next = before
			}
		}
		out[k] = next
	}
	for k, product := range keys {
		if k == "" || strings.HasPrefix(k, productBand) {
			continue
		}
		base := out[""]
		if product != "" {
			base = out[productBand+product]
		}
		if next := out[k]; next.Digest == base.Digest && next.Since.Equal(base.Since) {
			delete(out, k)
		}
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
