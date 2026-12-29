package ruleengine

import (
	"context"
	"slices"
	"strings"
	"time"
)

func (c *compiler) validateNodes(ctx context.Context) {
	p := c.p
	for i := range p.def.Reads {
		r := p.def.Reads[i]
		if r.Kind == Output {
			f, ok := c.slots["out."+r.Path]
			if !ok || !c.matchesField(r.Field, f) {
				c.report("", "reads."+r.Alias, "UNKNOWN_OUTPUT")
			}
		}
	}
	for _, n := range p.def.Nodes {
		if ctx.Err() != nil {
			c.report("", "", "CANCELED")
			return
		}
		c.node(n)
	}
	c.checkReferences()
	if len(c.diagnostics) == 0 {
		c.checkGuards()
	}
	if len(c.diagnostics) == 0 {
		c.budgets()
	}
}

func (c *compiler) node(n Node) {
	switch {
	case n.Branch != nil:
		c.branch(n)
	case n.Fork != nil:
		if n.Fork.JoinID == "" || len(n.Fork.Paths) < 2 {
			c.report(n.ID, "fork", "UNPAIRED_JOIN")
		}
		c.paths(n, n.Fork.Paths)
	case n.Join != nil:
		c.join(n)
	case n.Map != nil:
		if len(n.Map.Outputs) == 0 || n.Map.Next == "" {
			c.report(n.ID, "map", "INVALID_MAPPING")
		}
		c.assignments(n.ID, n.Map.Outputs, nil)
	case n.Window != nil:
		c.window(n.ID, n.Window)
	case n.Action != nil:
		c.action(n.ID, n.Action)
	case n.Transform != nil:
		c.transform(n.ID, n.Transform)
	}
}

func (c *compiler) paths(n Node, paths []Case) {
	if len(paths) == 0 || parallel(n) && len(paths) > 8 {
		c.report(n.ID, "paths", "RULE_BUDGET_EXCEEDED")
	}
	seen := make(map[string]bool, len(paths))
	for _, path := range paths {
		if !validName(path.ID) || seen[path.ID] || path.Next == "" || n.Fork != nil && path.When != "" {
			c.report(n.ID, "paths", "INVALID_BRANCH")
		}
		seen[path.ID] = true
		if n.Branch != nil {
			c.expression(n.ID, "cases."+path.ID, path.When, Field{Type: Bool})
		}
	}
}

func (c *compiler) expression(id, path, source string, f Field) {
	e, count, d := checkExpression(source, c.slots)
	if d.Reason != "" {
		d.NodeID, d.Path = id, path
		c.diagnostics = append(c.diagnostics, d)
		return
	}
	c.p.cost.Expressions += count
	if e.field.Type != f.Type || e.field.Unit != f.Unit && e.literal.Type == "" {
		c.report(id, path, "INCOMPATIBLE_RESULT")
	}
	e.visit(func(key string) { c.reference(id, path, key) })
	c.uses = append(c.uses, expressionUse{id, path, e})
	c.p.expressions[source] = e
}

func (c *compiler) reference(id, path, key string) {
	p := c.p
	if c.ambiguous[key] {
		c.report(id, path, "AMBIGUOUS_OUTPUT")
		return
	}
	alias, obs := strings.CutPrefix(key, "obs.")
	r := c.reads[alias]
	if obs && r.Kind == Output {
		key = "out." + r.Path
	}
	prefix := c.prefix[id] || id == p.windowID
	if origin := c.outputs[key]; origin != "" {
		if c.dominators[id]&c.numbers[origin] == 0 || !prefix && c.prefix[origin] &&
			(!obs || !slices.Contains(p.window.LastReads, alias)) {
			c.report(id, path, "UNAVAILABLE_OUTPUT")
		}
		return
	}
	if obs && p.window != nil {
		c.windowRead(id, path, alias, r, prefix)
	}
}

func (c *compiler) windowRead(id, path, alias string, r Read, prefix bool) {
	p := c.p
	if r.Kind == Latest {
		c.report(id, path, "CROSS_DEVICE_WINDOW")
	}
	if !prefix && !slices.Contains(p.window.LastReads, alias) {
		c.report(id, path, "UNSAVED_PROJECTION")
	}
}

func (c *compiler) assignments(id string, a []Assignment, expected map[string]Field) {
	if len(a) > 32 {
		c.report(id, "inputs", "RULE_BUDGET_EXCEEDED")
	}
	for i, item := range a {
		path := "inputs." + item.Key
		if !ValidProjectionName(item.Key) || i > 0 && a[i-1].Key == item.Key ||
			!item.Type.valid() || !c.validDomain(item.Field) {
			c.report(id, path, "INVALID_OUTPUT")
			continue
		}
		if f, ok := expected[item.Key]; expected != nil && (!ok || !c.matchesField(item.Field, f)) {
			c.report(id, path, "INCOMPATIBLE_RESULT")
		}
		if item.Literal != nil {
			if item.Expression != "" || !item.accepts(*item.Literal) {
				c.report(id, path, "INVALID_LITERAL")
			}
		} else {
			c.expression(id, path, item.Expression, item.Field)
		}
	}
}

// ValidProjectionName 按动作字段白名单校验草稿和已发布脚本的槽名，拒绝覆盖受信身份。
func ValidProjectionName(s string) bool { return validName(s) && !reserved(s) }

func reserved(s string) bool {
	switch s {
	case "tenant_id", "root_mid", "causation_mid", "hop", "grant_ref", "actor", "principal", "target_id", "credentials":
		return true
	default:
		return false
	}
}

func (c *compiler) branch(n Node) {
	b := n.Branch
	if b.Mode != "FIRST" && b.Mode != "ALL" || b.Otherwise == "" || b.Mode == "FIRST" && b.JoinID != "" {
		c.report(n.ID, "branch", "INVALID_BRANCH")
	}
	c.paths(n, b.Cases)
}

func (c *compiler) join(n Node) {
	j := n.Join
	if j.Mode != "EACH" && j.Mode != "ALL_SUCCESS" || !validDuration(j.Timeout, time.Millisecond, maxLifetime) ||
		j.Next == "" || j.SourceID == "" || !c.paired(n.ID, j.SourceID) || join(c.p.nodes[j.SourceID]) != n.ID {
		c.report(n.ID, "join", "INVALID_JOIN")
	}
}
