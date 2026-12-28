package catalog

import (
	"slices"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// 反馈边以绑定为顶点。固定调用跨规则，回流按来源方法或策略分桶。
// 只有设备或产品常量能证明互斥，动态组与未约束的选择器始终视作可能相交。
type feedbackSource struct {
	kind ruleengine.Source
	key  string
}

type feedbackGraph struct {
	edges     map[string][]string
	listeners map[feedbackSource][]*Binding
	specs     map[string]*Spec
	bindings  map[string]*Binding
}

func checkFeedback(v *view, x candidate) error {
	g := feedbackGraph{
		edges: map[string][]string{}, listeners: map[feedbackSource][]*Binding{},
		specs: map[string]*Spec{}, bindings: map[string]*Binding{},
	}
	for i := range x.bindings {
		b := &x.bindings[i]
		g.add(b, &x.spec)
		g.edges[""] = append(g.edges[""], b.ID)
	}
	for _, e := range v.entries {
		b := &e.item.Binding
		if !e.item.Until.IsZero() || g.bindings[b.ID] != nil {
			continue
		}
		g.add(b, &e.release.Version.Spec)
	}
	for id, b := range g.bindings {
		s := g.specs[id]
		for i := range s.Draft.Definition.Nodes {
			if a := s.Draft.Definition.Nodes[i].Action; a != nil {
				if err := g.link(b, s, a); err != nil {
					return err
				}
			}
		}
	}
	if ruleengine.Cyclic("", g.edges) {
		return invalid("场景调用、启停、指令或告警反馈存在环路")
	}
	return nil
}

func (g feedbackGraph) add(b *Binding, s *Spec) {
	g.bindings[b.ID], g.specs[b.ID] = b, s
	t := s.Draft.Definition.Trigger
	var source feedbackSource
	switch t.Kind {
	case ruleengine.Command:
		source = feedbackSource{t.Kind, t.Method}
	case ruleengine.Alarm:
		source = feedbackSource{t.Kind, t.PolicyID}
	default:
		return
	}
	g.listeners[source] = append(g.listeners[source], b)
}

func (g feedbackGraph) link(b *Binding, s *Spec, a *ruleengine.Action) error {
	var source feedbackSource
	sel := b.Selector
	if isCommand(a.Kind) && a.Target != "current" {
		sel = Selector{ProductID: s.DeviceProducts[a.Target], Devices: []string{a.Target}}
	}
	switch a.Kind {
	case ruleengine.CallScene, ruleengine.DisableScene, ruleengine.EnableScene:
		g.edges[b.ID] = append(g.edges[b.ID], a.BindingID)
		return nil
	case ruleengine.ManagedSignal:
		source = feedbackSource{ruleengine.Alarm, s.Draft.Managed.PolicyID}
	case ruleengine.Signal:
		source = feedbackSource{ruleengine.Alarm, a.Target}
	case ruleengine.SetProperty:
		if overlaps(b.Selector, sel) && unguarded(s.Draft.Definition, a.Inputs) {
			return invalid("写回触发测点必须声明防抖或冷却")
		}
		source = feedbackSource{ruleengine.Command, "thing.property.set"}
	case ruleengine.InvokeService:
		source = feedbackSource{ruleengine.Command, "thing.service." + a.Method}
	default:
		return nil
	}
	for _, target := range g.listeners[source] {
		if overlaps(sel, target.Selector) {
			g.edges[b.ID] = append(g.edges[b.ID], target.ID)
		}
	}
	return nil
}

func overlaps(a, b Selector) bool {
	if a.ProductID != "" && b.ProductID != "" && a.ProductID != b.ProductID {
		return false
	}
	if len(a.Devices) == 0 || len(b.Devices) == 0 {
		return true
	}
	for _, id := range a.Devices {
		if slices.Contains(b.Devices, id) {
			return true
		}
	}
	return false
}

func unguarded(def ruleengine.Definition, assignments []ruleengine.Assignment) bool {
	if def.Trigger.Kind != ruleengine.Property || def.Guard.Cooldown > 0 {
		return false
	}
	for _, n := range def.Nodes {
		if n.Window != nil && n.Window.Kind == ruleengine.Quiet {
			return false
		}
	}
	return slices.ContainsFunc(assignments, func(a ruleengine.Assignment) bool {
		return slices.Contains(def.Trigger.Fields, a.Key)
	})
}
