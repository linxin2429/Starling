package catalog

import (
	"context"
	"maps"
	"slices"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// SignalTarget 是只允许场景发信号的受控策略快照。
type SignalTarget struct {
	ProductID  string
	DeviceIDs  []string
	Dimensions []workflow.Dimension
}

func dimensions(s Spec) map[string][]workflow.Dimension {
	out := make(map[string][]workflow.Dimension, len(s.Signals))
	for node, v := range s.Signals {
		out[node] = v.Dimensions
	}
	return out
}

func (c *Catalog) resolveNode(ctx context.Context, v *view, s *resolution, n ruleengine.Node) error {
	if t := n.Transform; t != nil {
		if s.Draft.Scripts[n.ID] != t.Digest {
			return invalid("脚本声明与已保存源码不匹配")
		}
		s.Targets["node:"+n.ID] = ruleengine.Target{CanComplete: true}
	}
	a := n.Action
	if a == nil || a.Kind == ruleengine.Delay || a.Kind == ruleengine.ManagedSignal {
		return nil
	}
	var target ruleengine.Target
	var err error
	switch a.Kind {
	case ruleengine.CallScene, ruleengine.EnableScene, ruleengine.DisableScene:
		return v.sceneNode(s, n.ID, *a)
	case ruleengine.SetProperty, ruleengine.InvokeService, ruleengine.M2M, ruleengine.PublishTopic:
		target, err = c.command(ctx, s, n.ID, *a)
	case ruleengine.Signal:
		target, err = c.signal(ctx, s, n.ID, *a)
	default:
		target, err = c.access.Target(ctx, s.tenant, *a)
	}
	if err != nil {
		return err
	}
	if isCommand(a.Kind) {
		s.Targets["node:"+n.ID] = target
		return nil
	}
	if existing, ok := s.Targets[a.Target]; ok && existing.Revision != target.Revision {
		return invalid("同一目标的依赖修订冲突")
	}
	s.Targets[a.Target] = target
	if a.Target != "current" {
		s.ref(string(a.Kind), a.Target, a.Revision)
	}
	return nil
}

func (v *view) sceneNode(s *resolution, id string, a ruleengine.Action) error {
	target, err := v.scene(s, id, a)
	if err == nil {
		s.Targets[ruleengine.NodeTarget(id)] = target
	}
	return err
}

func (v *view) scene(s *resolution, node string, a ruleengine.Action) (ruleengine.Target, error) {
	r, item := v.live(a.BindingID)
	if !fixedTarget(r, item, a) || (!item.Enabled && a.Kind == ruleengine.CallScene) {
		return ruleengine.Target{}, ErrMissing
	}
	if a.Target == s.rule {
		return ruleengine.Target{}, invalid("场景不能引用自身")
	}
	child := r.Version.Spec
	for _, d := range child.References {
		if d.ID == s.rule {
			return ruleengine.Target{}, invalid("场景存在传递循环")
		}
		s.ref(d.Kind, d.ID, d.Revision)
	}
	s.ref("RULE", a.Target, a.Revision)
	s.ref("BINDING", a.BindingID, a.Revision)
	s.ref("VERSION", a.VersionID, a.Revision)
	fields := map[string]ruleengine.Field{}
	if a.Kind == ruleengine.CallScene {
		for i := range s.bindings {
			if !contained(s.bindings[i].Selector, item.Binding.Selector) {
				return ruleengine.Target{}, invalid("子场景范围不包含调用入口的全部对象")
			}
		}
		s.Children[ruleengine.NodeTarget(node)] = Child{
			RuleID: a.Target, VersionID: a.VersionID, BindingID: a.BindingID, Revision: a.Revision, Spec: &child,
		}
		for i := range child.Draft.Definition.Reads {
			r := &child.Draft.Definition.Reads[i]
			if r.Kind == ruleengine.Point {
				fields[r.Path] = r.Field
			}
		}
	}
	return ruleengine.Target{Revision: a.Revision, Inputs: fields, CanComplete: true}, nil
}

func fixedTarget(r *Release, item *Item, a ruleengine.Action) bool {
	return r != nil && item != nil && r.Version.ID == a.VersionID && r.Version.RuleID == a.Target &&
		item.Binding.RuleID == a.Target && item.Binding.ID == a.BindingID && item.Binding.Revision == a.Revision &&
		r.Version.Spec.Draft.Managed.PolicyID == ""
}

func (c *Catalog) command(
	ctx context.Context,
	s *resolution,
	node string,
	a ruleengine.Action,
) (ruleengine.Target, error) {
	products := s.products
	if a.Target != "current" {
		products = map[string]bool{s.DeviceProducts[a.Target]: true}
	}
	if len(products) == 0 {
		return ruleengine.Target{}, invalid("动作目标缺少产品模型")
	}
	target := ruleengine.Target{Revision: a.Revision, CanComplete: true}
	// P3 的 Inputs 必须保持 nil。第二版按节点冻结属性或服务实际使用的字段。
	if s.Draft.Definition.FormatVersion == 2 &&
		(a.Kind == ruleengine.SetProperty || a.Kind == ruleengine.InvokeService) {
		target.Inputs = make(map[string]ruleengine.Field, len(a.Inputs))
	}
	for _, p := range slices.Sorted(maps.Keys(products)) {
		model := s.Models[p]
		if err := checkCommand(a, model, target.Inputs); err != nil {
			return ruleengine.Target{}, err
		}
		if s.validateOnly {
			continue
		}
		risk, err := c.access.Command(ctx, s.tenant, model, a)
		if err != nil {
			return ruleengine.Target{}, err
		}
		s.Risks[node+"/"+p] = risk
	}
	return target, nil
}

func checkCommand(a ruleengine.Action, m Model, inputs map[string]ruleengine.Field) error {
	if a.Kind != ruleengine.SetProperty && a.Kind != ruleengine.InvokeService {
		return nil
	}
	fields := m.Fields
	if a.Kind == ruleengine.InvokeService {
		var ok bool
		fields, ok = m.Services[a.Method]
		if !ok {
			return invalid("目标服务不在物模型中")
		}
	}
	for _, arg := range a.Inputs {
		f, ok := fields[arg.Key]
		if !ok || f.Type != arg.Type || f.Unit != arg.Unit {
			return invalid("指令参数与物模型不匹配")
		}
		if a.Kind == ruleengine.SetProperty && !m.Writable[arg.Key] {
			return invalid("属性只读")
		}
		if err := bindCommandInput(inputs, arg.Key, f); err != nil {
			return err
		}
	}
	return nil
}

func bindCommandInput(inputs map[string]ruleengine.Field, key string, f ruleengine.Field) error {
	if inputs == nil {
		return nil
	}
	if f.Type == ruleengine.Enum && len(f.Members) == 0 {
		return ErrIncomplete
	}
	f.Members = slices.Sorted(slices.Values(f.Members))
	if prev, found := inputs[key]; found && !slices.Equal(prev.Members, f.Members) {
		return invalid("指令参数在不同产品中的枚举范围不一致")
	}
	inputs[key] = f
	return nil
}

func (c *Catalog) signal(
	ctx context.Context,
	s *resolution,
	node string,
	a ruleengine.Action,
) (ruleengine.Target, error) {
	target, err := c.access.Signal(ctx, s.tenant, a)
	if err != nil {
		return ruleengine.Target{}, err
	}
	for bIndex := range s.bindings {
		b := &s.bindings[bIndex]
		sel := b.Selector
		if sel.bound() || len(sel.Devices) == 0 {
			return ruleengine.Target{}, invalid("场景信号须固定来源设备")
		}
		for _, id := range sel.Devices {
			d, ok := s.scope.resolve(sel, id, s.at)
			if !ok || target.ProductID != d.Data.ProductID || !slices.Contains(target.DeviceIDs, id) {
				return ruleengine.Target{}, ErrDenied
			}
		}
	}
	if s.Signals == nil {
		s.Signals = make(map[string]SignalTarget)
	}
	s.Signals[node] = target
	return ruleengine.Target{Revision: a.Revision, CanComplete: true}, nil
}
