package catalog

import (
	"maps"
	"slices"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// 发布和切换都按可同时命中的完整报文核对。多个属性可能一同到达。
// 动态组、ALL 和无法证明互斥的选择器按并集处理，显式产品和设备分别核算。
type inputCost struct {
	selector             Selector
	version              string
	actions, rows, bytes int
	fields               [][2]string
	changed              bool
}

func triggerKeys(t ruleengine.Trigger, bindingID string) []string {
	switch t.Kind {
	case ruleengine.Manual, ruleengine.Webhook, ruleengine.Cron, ruleengine.Aggregate, ruleengine.Child:
		return []string{bindingID}
	case ruleengine.Event:
		return append([]string{t.EventID}, t.Fields...)
	case ruleengine.Command:
		return []string{t.Method}
	case ruleengine.Alarm:
		return []string{t.PolicyID}
	case ruleengine.Raw:
		return []string{t.Topic}
	case ruleengine.Security:
		return []string{t.SecurityKind}
	default:
		return []string{""}
	}
}

func collectReads(b *inputCost, s Spec) {
	for i := range s.Draft.Definition.Reads {
		r := &s.Draft.Definition.Reads[i]
		if r.Kind == ruleengine.Latest {
			b.fields = append(b.fields, [2]string{r.DeviceID, r.Path})
		}
	}
	for _, c := range s.Children {
		if c.Spec != nil {
			collectReads(b, *c.Spec)
		}
	}
}

// 投影上限为 32 KiB，有窗口的绑定才预留 64 KiB 状态。每动作按最重目标和全部
// 来源、依赖与目的设备行预留。RAW 原件每消息只保存一次，下游交付另按目的数量计。
func costOf(b *Binding, s Spec, version string, cost ruleengine.Cost) *inputCost {
	def := s.Draft.Definition
	size, material := 32<<10, 2<<10
	state, rawOutputs := 1<<10, 0
	for i := range def.Nodes {
		n := &def.Nodes[i]
		if n.Window != nil {
			state = 64 << 10
		}
		if n.Transform != nil || n.Action != nil && len(n.Action.Inputs) != 0 {
			material = max(material, 32<<10)
		}
		if def.Trigger.Kind == ruleengine.Raw && n.Action != nil && n.Action.Kind == ruleengine.Subscription {
			rawOutputs++
		}
	}
	if len(s.Children) > 0 {
		material = max(material, 32<<10)
	}
	out := &inputCost{
		selector: b.Selector, version: version, actions: cost.Actions,
		rows: 10 + (8+len(s.DeviceProducts)+1)*cost.Actions, bytes: size + state + cost.Actions*material,
	}
	out.bytes += min(cost.Actions, rawOutputs) * ((256 << 10) - material)
	collectReads(out, s)
	return out
}

func fitsProducts(entries []*inputCost, raw bool) bool {
	buckets := map[string][]*inputCost{}
	for _, e := range entries {
		id := e.selector.ProductID
		buckets[id] = append(buckets[id], e)
	}
	common := buckets[""]
	delete(buckets, "")
	if len(buckets) == 0 {
		return fitsDevices(common, raw)
	}
	for _, local := range buckets {
		if !fitsDevices(append(local, common...), raw) {
			return false
		}
	}
	return true
}

func fitsDevices(entries []*inputCost, raw bool) bool {
	buckets := map[string][]*inputCost{}
	var common []*inputCost
	for _, e := range entries {
		if len(e.selector.Devices) == 0 {
			common = append(common, e)
			continue
		}
		for _, id := range e.selector.Devices {
			buckets[id] = append(buckets[id], e)
		}
	}
	if len(buckets) == 0 {
		return fitsReport(common, raw)
	}
	for _, local := range buckets {
		if !fitsReport(append(local, common...), raw) {
			return false
		}
	}
	return true
}

// 32 行覆盖输入、幂等、进度与并发诊断等每条报文共享的写入。
// 设备与路径按冻结的同一版本去重，禁止以一个版本的授权抵扣另一个版本的成本。
func fitsReport(items []*inputCost, raw bool) bool {
	if !slices.ContainsFunc(items, func(v *inputCost) bool { return v.changed }) {
		return true
	}
	if len(items) > 64 {
		return false
	}
	total, rows, actions := 0, 32, 0
	if raw {
		total = 256 << 10
	}
	devices := map[[2]string]bool{}
	fields := map[[3]string]bool{}
	for _, r := range items {
		actions += r.actions
		rows += r.rows
		total += r.bytes
		for _, f := range r.fields {
			devices[[2]string{r.version, f[0]}] = true
			fields[[3]string{r.version, f[0], f[1]}] = true
		}
		if actions > 128 || rows > 4096 || total > 8<<20 || len(devices) > 32 || len(fields) > 128 {
			return false
		}
	}
	return true
}

func checkBudget(v *view, x candidate) error {
	trigger := x.rule.Draft.Definition.Trigger
	if err := checkAPIEntry(v, x, trigger.Kind); err != nil {
		return err
	}
	if x.rule.Kind == "AGGREGATE" && trigger.Kind != ruleengine.Aggregate {
		return invalid("周期聚合需要聚合入口")
	}
	groups := map[string][]*inputCost{}
	replaced := map[string]bool{}
	for i := range x.bindings {
		b := &x.bindings[i]
		row := costOf(b, x.spec, "", x.Cost)
		row.changed = true
		replaced[b.ID] = true
		for _, key := range triggerKeys(trigger, b.ID) {
			groups[key] = append(groups[key], row)
		}
	}
	v.addActiveCosts(groups, replaced, trigger)
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		if !fitsProducts(groups[key], trigger.Kind == ruleengine.Raw) {
			return ErrBudget
		}
	}
	return checkFeedback(v, x)
}

func (v *view) addActiveCosts(groups map[string][]*inputCost, replaced map[string]bool, trigger ruleengine.Trigger) {
	for _, e := range v.entries {
		b := &e.item.Binding
		if replaced[b.ID] || !e.item.Until.IsZero() {
			continue
		}
		spec := e.release.Version.Spec
		t := spec.Draft.Definition.Trigger
		if t.Kind != trigger.Kind {
			continue
		}
		for _, key := range triggerKeys(t, b.ID) {
			if _, ok := groups[key]; ok {
				groups[key] = append(groups[key], costOf(b, spec, e.release.Version.ID, e.plan.main.Cost()))
			}
		}
	}
}

// checkAPIEntry 以切换后的全部绑定校验入口唯一性，避免分开发布绕过约束。
func checkAPIEntry(v *view, x candidate, kind ruleengine.Source) error {
	if kind != ruleengine.Webhook && kind != ruleengine.Manual {
		return nil
	}
	for i := range x.bindings {
		sel := x.bindings[i].Selector
		if !sel.bound() && len(sel.Devices) != 1 {
			return invalid("主动入口须固定绑定对象或单一设备")
		}
	}
	if kind != ruleengine.Webhook {
		return nil
	}
	if len(x.bindings) != 1 {
		return invalid("签名入口只能有一个绑定")
	}
	for _, e := range v.entries {
		if e.release.Version.RuleID == x.rule.ID && e.item.Binding.ID != x.bindings[0].ID &&
			e.item.Until.IsZero() && e.release.Version.Spec.Draft.Definition.Trigger.Kind == ruleengine.Webhook {
			return invalid("规则已有其它签名入口")
		}
	}
	return nil
}
