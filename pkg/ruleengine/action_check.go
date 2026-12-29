package ruleengine

import (
	"encoding/hex"
	"maps"
	"slices"
	"strings"
	"time"
)

func (c *compiler) transform(id string, t *Transform) {
	_, err := hex.DecodeString(t.Digest)
	if t.Script == "" || len(t.Digest) != 64 || err != nil || t.Next == "" ||
		len(t.Outputs) == 0 || len(t.Outputs) > 32 ||
		!validDuration(t.Timeout, time.Millisecond, maxLifetime) || !c.enabled(Script) {
		c.report(id, "transform", "INVALID_TRANSFORM")
	}
	target := c.target(id, t.Script, 0, true)
	c.assignments(id, t.Inputs, target.Inputs)
	for name := range t.Outputs {
		if !ValidProjectionName(name) {
			c.report(id, "outputs."+name, "INVALID_OUTPUT")
		}
	}
}

func (c *compiler) enabled(kind ActionKind) bool {
	return c.caps.allows(kind)
}

// NodeTarget 返回按节点锁定的目标模式键，用于同一授权设备的多个方法及同名参数投影。
func NodeTarget(id string) string { return "node:" + id }

func (c *compiler) target(id, ref string, rev int64, complete bool) Target {
	t, ok := c.schema.resolve(id, ref)
	required := c.caps.RequireSchema || c.schema.Targets != nil
	if required && !ok || ok && ((rev > 0 && t.Revision != rev) || (complete && !t.CanComplete)) {
		c.report(id, "target", "UNVERIFIED_TARGET")
	}
	return t
}

func (c *compiler) action(id string, a *Action) {
	kind := a.Kind
	c.validateEffect(id, a, kind)
	switch kind {
	case ManagedSignal:
		if !c.caps.Managed || a.Target != "" || a.Signal != "RAISE" && a.Signal != "CLEAR" {
			c.report(id, "managed_signal", "ACTION_FORBIDDEN")
		}
		c.assignments(id, a.Inputs, nil)
	case Delay:
		if !validDuration(a.Delay, time.Millisecond, maxLifetime) || len(a.Inputs) != 0 ||
			a.Completion == "ACCEPTED" || a.Timeout != 0 && a.Timeout < a.Delay {
			c.report(id, "delay", "INVALID_DELAY")
		}
	case InvokeService, SetProperty, PublishTopic, M2M:
		c.deviceAction(id, a)
	case Notify, Signal, CallScene, EnableScene, DisableScene, Sink, Subscription:
		c.fixedAction(id, a)
	default:
		c.report(id, "action", "UNSUPPORTED_ACTION")
	}
}

func (c *compiler) deviceAction(id string, a *Action) {
	trigger := c.p.def.Trigger
	if a.Target == "" || a.Method == "" {
		c.report(id, "target", "INVALID_TARGET")
	}
	if a.Kind == SetProperty && trigger.Kind == Property && slices.Contains(trigger.Fields, a.Method) &&
		c.p.def.Guard.Cooldown == 0 && (c.p.window == nil || c.p.window.Kind != Quiet) {
		c.report(id, "method", "UNGUARDED_FEEDBACK")
	}
	t := c.target(id, a.Target, a.Revision, a.Completion == "SUCCEEDED")
	c.assignments(id, a.Inputs, t.Inputs)
}

func (c *compiler) fixedAction(id string, a *Action) {
	if a.Target == "" || a.Revision <= 0 {
		c.report(id, "target", "INVALID_TARGET")
	}
	if a.Kind == Signal && a.Signal != "RAISE" && a.Signal != "CLEAR" {
		c.report(id, "signal", "INVALID_SIGNAL")
	}
	t := c.target(id, a.Target, a.Revision, a.Completion == "SUCCEEDED")
	c.assignments(id, a.Inputs, t.Inputs)
	switch a.Kind {
	case CallScene, EnableScene, DisableScene:
		c.scene(id, a, t)
	case Sink, Subscription:
		if t.Projection != nil {
			c.projection(id, a.Inputs, t.Projection)
			c.projectedFields(id, a.Inputs, t)
		}
	case Signal:
		if c.p.def.Trigger.PolicyID == a.Target {
			c.report(id, "target", "RULE_CYCLE")
		}
	default:
		return
	}
}

func (c *compiler) checkReferences() {
	root := c.schema.RuleID
	if root == "" {
		return
	}
	graph := maps.Clone(c.schema.Dependencies)
	if graph == nil {
		graph = make(map[string][]string)
	}
	graph[root] = slices.Clone(graph[root])
	for _, n := range c.p.def.Nodes {
		if a := n.Action; a != nil && (a.Kind == CallScene || a.Kind == EnableScene || a.Kind == DisableScene) {
			graph[root] = append(graph[root], a.Target)
		}
	}
	if Cyclic(root, graph) {
		c.report("", "references", "RULE_CYCLE")
	}
}

func (c *compiler) validateEffect(id string, a *Action, kind ActionKind) {
	if !c.enabled(kind) || c.p.def.Trigger.Historical && kind != Sink && kind != Subscription {
		c.report(id, "action", "ACTION_FORBIDDEN")
	}
	if a.Completion != "" && a.Completion != "ACCEPTED" && a.Completion != "SUCCEEDED" ||
		!validDuration(a.completionTimeout(), 0, maxLifetime) {
		c.report(id, "completion", "INVALID_COMPLETION")
	}
	if kind == Notify && a.Timeout != 0 && !validDuration(a.Timeout, time.Minute, maxLifetime) {
		c.report(id, "timeout", "INVALID_NOTIFICATION_TTL")
	}
}

func (c *compiler) scene(id string, a *Action, t Target) {
	if a.VersionID == "" || a.BindingID == "" {
		c.report(id, "target", "UNPINNED_SCENE")
	}
	if a.Kind == CallScene {
		if t.Child != nil && t.Child.def.Trigger.Kind == Child {
			if c.p.advanced == nil && t.Child.advanced != nil {
				c.report(id, "target", "UNSUPPORTED_CAPABILITY")
				return
			}
			c.p.children[id] = t.Child
		} else if c.caps.RequireSchema || t.Child != nil {
			c.report(id, "target", "UNPINNED_SCENE")
		}
	}
}

// 审批绑定到来源而非别名。只接受单一字段读取，派生结果必须先显式声明为获准节点输出。
func (c *compiler) projection(id string, inputs []Assignment, allowed map[string]string) {
	for _, a := range inputs {
		e := c.p.expressions[a.Expression]
		source := allowed[a.Key]
		if e == nil || a.Literal != nil || !c.approved(source, e.slot) {
			c.report(id, "inputs."+a.Key, "UNAUTHORIZED_PROJECTION")
		}
	}
}

func (c *compiler) approved(source, slot string) bool {
	if source == "" || slot == "" {
		return false
	}
	if strings.HasPrefix(slot, "out.") {
		return source == slot
	}
	alias, ok := strings.CutPrefix(slot, "obs.")
	if !ok {
		return false
	}
	r := c.reads[alias]
	switch r.Kind {
	case Point:
		return r.Path == source && !strings.HasPrefix(source, "out.")
	case Output:
		return "out."+r.Path == source
	default:
		return false
	}
}

func (c *compiler) projectedFields(id string, items []Assignment, t Target) {
	used := make(map[string]bool, len(items))
	for i := range items {
		used[items[i].Key] = true
	}
	for key := range t.Projection {
		if !used[key] && !t.OptionalInputs[key] {
			c.report(id, "inputs."+key, "MISSING_PROJECTION")
		}
	}
	if len(t.OptionalInputs) == 0 {
		return
	}
	if c.p.optional == nil {
		c.p.optional = make(map[string]map[string]bool)
	}
	c.p.optional[id] = maps.Clone(t.OptionalInputs)
}
