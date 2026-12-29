package ruleengine

import "slices"

// 第二版的枚举值域是集合，禁止重复成员或把枚举范围附加到其他标量。
// 空范围允许草稿尚未绑定物模型，发布时由 applyEnumContracts 填入固定范围。
func (c *compiler) validDomain(f Field) bool {
	if c.p.advanced == nil || len(f.Members) == 0 {
		return true
	}
	if f.Type != Enum {
		return false
	}
	values := sortedField(f).Members
	return len(slices.Compact(values)) == len(values)
}

func (c *compiler) matchesField(declared, expected Field) bool {
	if declared.Type != expected.Type || declared.Unit != expected.Unit {
		return false
	}
	return c.p.advanced == nil || slices.Equal(declared.Members, sortedField(expected).Members)
}

// 只纳入图中实际使用的模式。目录的其他对象、租户、成员和授权令牌不能污染共享计划。
type contract struct {
	Fields  map[string]Field
	Targets map[string]targetContract
}

type targetContract struct {
	Revision            int64
	CanComplete, Closed bool
	Inputs              map[string]Field
	Projection          map[string]string
	Projected           bool
	Optional            map[string]bool
}

func (s Schema) resolve(id, ref string) (Target, bool) {
	t, ok := s.Targets[NodeTarget(id)]
	if !ok {
		t, ok = s.Targets[ref]
	}
	return t, ok
}

func (p *Plan) contracts(s Schema) contract {
	out := contract{Fields: make(map[string]Field), Targets: make(map[string]targetContract)}
	for _, id := range p.def.Trigger.Fields {
		if f, ok := s.Fields[id]; ok {
			out.Fields[id] = sortedField(f)
		}
	}
	for _, n := range p.def.Nodes {
		if n.Transform == nil && n.Action == nil {
			continue
		}
		a := n.effect()
		if a.Kind == Delay || a.Kind == ManagedSignal {
			continue
		}
		t, ok := s.resolve(n.ID, a.Target)
		if !ok {
			continue
		}
		desc := targetContract{
			Revision: t.Revision, CanComplete: t.CanComplete, Closed: t.Inputs != nil,
			Inputs:     make(map[string]Field, len(t.Inputs)),
			Projection: t.Projection, Projected: t.Projection != nil, Optional: t.OptionalInputs,
		}
		for key, f := range t.Inputs {
			desc.Inputs[key] = sortedField(f)
		}
		out.Targets[n.ID] = desc
	}
	return out
}

func sortedField(f Field) Field {
	f.Members = slices.Sorted(slices.Values(f.Members))
	return f
}

// 显式保存枚举值域，防止已停用的成员在表达式比较和动作映射中重新获得有效状态。
func applyEnumContracts(d *Definition, s Schema) {
	for i := range d.Reads {
		r := &d.Reads[i]
		if r.Type != Enum || len(r.Members) > 0 {
			continue
		}
		switch r.Kind {
		case Point:
			r.Members = slices.Clone(s.Fields[r.Path].Members)
		case Latest:
			r.Members = slices.Clone(s.Devices[r.DeviceID][r.Path].Members)
		default:
		}
	}
	for _, n := range d.Nodes {
		if n.Transform == nil && n.Action == nil {
			continue
		}
		a := n.effect()
		t, ok := s.resolve(n.ID, a.Target)
		if !ok {
			continue
		}
		for i := range a.Inputs {
			bind := &a.Inputs[i]
			if bind.Type == Enum && len(bind.Members) == 0 {
				bind.Members = slices.Clone(t.Inputs[bind.Key].Members)
			}
		}
	}
}
