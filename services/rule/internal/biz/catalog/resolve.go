package catalog

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

type resolution struct {
	validateOnly bool
	Spec
	tenant, rule string
	bindings     []Binding
	at           time.Time
	products     map[string]bool
	scope        *timeline
}

// resolve 仅在事务外取权威快照。生效和预检使用相同路径，远端任一依赖变化都会改变摘要。
func (c *Catalog) resolve(ctx context.Context, v *view, r Rule, bindings []Binding) (Spec, error) {
	return c.resolvePlan(ctx, v, r, bindings, false)
}

func (c *Catalog) resolvePlan(
	ctx context.Context,
	v *view,
	r Rule,
	bindings []Binding,
	validateOnly bool,
) (Spec, error) {
	s := &resolution{
		validateOnly: validateOnly,
		Spec: Spec{
			Draft: r.Draft, Models: map[string]Model{}, DeviceProducts: map[string]string{},
			Targets: map[string]ruleengine.Target{}, Children: map[string]Child{}, Risks: map[string]Risk{},
		},
		tenant:   r.TenantID,
		rule:     r.ID,
		bindings: bindings,
		at:       later(c.now(), v.LastCutover),
		scope:    v.scope,
		products: map[string]bool{},
	}
	for bIndex := range bindings {
		b := &bindings[bIndex]
		if err := s.include(*b); err != nil {
			return Spec{}, err
		}
	}
	if err := s.collect(); err != nil {
		return Spec{}, err
	}
	if err := c.models(ctx, s); err != nil {
		return Spec{}, err
	}
	for _, node := range r.Draft.Definition.Nodes {
		if err := c.resolveNode(ctx, v, s, node); err != nil {
			return Spec{}, err
		}
	}
	if t := s.Draft.Definition.Trigger; t.Kind == ruleengine.Alarm {
		s.ref("ALARM", t.PolicyID, 0)
	}
	return s.Spec, nil
}

func (s *resolution) include(b Binding) error {
	sel := b.Selector
	if !s.scope.allowed(sel, s.at) {
		return invalid("分组不存在或使用了不稳定的条件")
	}
	if sel.ProductID != "" {
		s.products[sel.ProductID] = true
	}
	if len(sel.Groups) > 0 || !sel.bound() {
		objects := s.scope.objects(sel, s.at)
		if len(sel.Devices) > 0 && len(objects) != len(sel.Devices) {
			return invalid("显式设备不在当前范围内")
		}
		for oIndex := range objects {
			o := &objects[oIndex]
			s.products[o.Data.ProductID] = true
		}
	}
	for id := range sel.Overrides {
		if _, ok := s.scope.resolve(sel, id, s.at); !ok {
			return invalid("覆盖设备不在当前范围内")
		}
	}
	trigger := s.Draft.Definition.Trigger.Kind
	if (trigger == ruleengine.Webhook) != (len(sel.Apps) > 0) {
		return invalid("签名入口必须且仅可由指定应用触发")
	}
	if sel.bound() && !slices.Contains([]ruleengine.Source{
		ruleengine.Manual, ruleengine.Webhook, ruleengine.Child,
		ruleengine.Cron, ruleengine.Security, ruleengine.Alarm,
	}, trigger) {
		return invalid("该入口需要设备选择范围")
	}
	s.references(sel)
	return nil
}

func (s *resolution) references(sel Selector) {
	for _, id := range sel.Groups {
		s.ref("GROUP", id, 0)
	}
	for _, id := range sel.Devices {
		s.ref("DEVICE", id, 0)
	}
	for _, id := range sel.Apps {
		s.ref("APP", id, 0)
	}
}

func (s *resolution) collect() error {
	def := s.Draft.Definition
	for readIndex := range def.Reads {
		read := &def.Reads[readIndex]
		if read.Kind == ruleengine.Latest {
			if err := s.addDevice(read.DeviceID); err != nil {
				return err
			}
		}
	}
	for _, node := range def.Nodes {
		if a := node.Action; a != nil && isCommand(a.Kind) && a.Target != "current" {
			if err := s.addDevice(a.Target); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *resolution) addDevice(id string) error {
	d, ok := s.scope.at(deviceKey(id), s.at)
	if !ok || d.Data.Disabled {
		return ErrMissing
	}
	s.DeviceProducts[id] = d.Data.ProductID
	s.ref("DEVICE", id, 0)
	return nil
}

func (s *resolution) ref(kind, id string, revision int64) {
	d := Dependency{Kind: kind, ID: id, Revision: revision}
	if !slices.Contains(s.References, d) {
		s.References = append(s.References, d)
	}
}

func (c *Catalog) models(ctx context.Context, s *resolution) error {
	products := maps.Clone(s.products)
	for _, p := range s.DeviceProducts {
		products[p] = true
	}
	for _, id := range slices.Sorted(maps.Keys(products)) {
		m, err := c.access.Model(ctx, s.tenant, id, s.Draft.Managed.ModelVersion)
		if err != nil {
			return err
		}
		if m.ProductID != id || s.Draft.Managed.ModelVersion > 0 && m.Version != s.Draft.Managed.ModelVersion {
			return ErrIncomplete
		}
		m.Source = s.products[id]
		s.Models[id] = m
		s.ref("PRODUCT", id, m.Version)
		if s.products[id] {
			if !checkSource(m, s.Draft.Definition) {
				return ErrIncomplete
			}
			s.intersect(m)
		}
	}
	return s.projectSource()
}

func numericField(f ruleengine.Field) bool {
	return f.Type == ruleengine.Int || f.Type == ruleengine.Double
}

func aggregateField(f ruleengine.Field, op string) ruleengine.Field {
	switch op {
	case "AVG", "SUM":
		f.Type = ruleengine.Double
	case "COUNT":
		f.Type, f.Unit = ruleengine.Int, ""
	}
	return f
}

func (s *resolution) projectSource() error {
	def := s.Draft.Definition
	switch def.Trigger.Kind {
	case ruleengine.Property:
		if len(s.SourceFields) == 0 {
			return invalid("无法证明触发器适用的产品模型")
		}
	case ruleengine.Aggregate:
		a := def.Trigger.Aggregate
		f := s.SourceFields[a.PropertyID]
		if !numericField(f) {
			return invalid("聚合字段必须为可信数值")
		}
		s.SourceFields = map[string]ruleengine.Field{a.PropertyID: aggregateField(f, a.Function)}
	case ruleengine.Event:
		for product := range s.products {
			if !slices.Contains(s.Models[product].Events, def.Trigger.EventID) {
				return invalid("事件不在产品模型中")
			}
		}
	default:
		s.SourceFields = make(map[string]ruleengine.Field)
		for i := range def.Reads {
			r := &def.Reads[i]
			if r.Kind == ruleengine.Point {
				s.SourceFields[r.Path] = r.Field
			}
		}
	}
	return nil
}

func (s *resolution) intersect(m Model) {
	fields := m.Fields
	t := s.Draft.Definition.Trigger
	if t.Kind == ruleengine.Event {
		fields = maps.Clone(m.EventFields[t.EventID])
		if fields == nil {
			fields = map[string]ruleengine.Field{}
		}
		fields["$event"] = ruleengine.Field{Type: ruleengine.Text}
	}
	if s.SourceFields == nil {
		s.SourceFields = maps.Clone(fields)
		return
	}
	maps.DeleteFunc(s.SourceFields, func(k string, v ruleengine.Field) bool {
		f, ok := fields[k]
		return !ok || v.Type != f.Type || v.Unit != f.Unit || !slices.Equal(v.Members, f.Members)
	})
}
