package ruleengine

import "strings"

type expressionUse struct {
	node, path string
	expr       *expression
}

// 可选输出只允许出现在能证明该分支已有输出的路径上。汇合后的 EACH 还可能包含失败或未选项。
func (c *compiler) checkGuards() {
	optional := make(map[string]string)
	for k, fields := range c.p.branches {
		for field, producer := range fields {
			if !c.guaranteed(k, c.outputs[producer]) {
				optional[field] = "branch." + k.branch + ".present"
			}
		}
	}
	for _, use := range c.uses {
		use.expr.visit(func(slot string) {
			if key, ok := strings.CutPrefix(slot, "obs."); ok && c.reads[key].Kind == Output {
				slot = "out." + c.reads[key].Path
			}
			if c.unsafeTransform(slot, use.node) {
				c.report(use.node, use.path, "UNAVAILABLE_OUTPUT")
			}
			present := optional[slot]
			if present != "" && !guarded(use.expr, slot, present) &&
				c.unguardedPath(c.p.def.EntryID, use.node, present) {
				c.report(use.node, use.path, "OPTIONAL_OUTPUT")
			}
		})
	}
}

func (c *compiler) unsafeTransform(slot, id string) bool {
	origin := c.p.nodes[c.outputs[slot]]
	t := origin.Transform
	return t != nil && t.OnFailure != "" && c.unguardedPath(t.OnFailure, id, "")
}

func (c *compiler) guaranteed(k branchKey, producer string) bool {
	j := c.p.nodes[k.join].Join
	n := c.p.nodes[j.SourceID]
	if j.Mode != "ALL_SUCCESS" || n.Fork == nil {
		return false
	}
	if t := c.p.nodes[producer].Transform; t != nil && t.OnFailure != "" {
		return false
	}
	for _, path := range n.Fork.Paths {
		if path.ID == k.branch {
			return !c.reachable(path.Next, k.join, "", producer)
		}
	}
	return false
}

func (c *compiler) unguardedPath(start, target, present string) bool {
	return c.reachable(start, target, present, "")
}

// 有向无环图至多 64 个点，每条边至多访问一次。遇到已证明的条件或必经的生产点即可剪枝。
func (c *compiler) reachable(start, target, present, stop string) bool {
	seen := make(map[string]bool)
	var visit func(string) bool
	visit = func(id string) bool {
		if seen[id] || id == stop {
			return false
		}
		if id == target {
			return true
		}
		seen[id] = true
		node := c.p.nodes[id]
		for _, link := range edges(node) {
			if present != "" && c.proves(node, link, present) {
				continue
			}
			if visit(link.to) {
				return true
			}
		}
		return false
	}
	return visit(start)
}

func (c *compiler) proves(n Node, link edge, present string) bool {
	b := n.Branch
	if b == nil {
		return false
	}
	for _, test := range b.Cases {
		expr := c.p.expressions[test.When]
		if test.ID == link.branch {
			return establishes(expr, present, true)
		}
		if (link.branch == "" || b.Mode == "FIRST") && establishes(expr, present, false) {
			return true
		}
	}
	return false
}

func establishes(e *expression, slot string, truth bool) bool {
	switch e.op {
	case "!":
		return establishes(e.left, slot, !truth)
	case "&&":
		return truth && (establishes(e.left, slot, true) || establishes(e.right, slot, true))
	case "||":
		return !truth && (establishes(e.left, slot, false) || establishes(e.right, slot, false))
	case "==", "!=":
		if e.right.literal.Type == Bool {
			return establishes(e.left, slot, e.right.literal.Bool == (truth == (e.op == "==")))
		}
		if e.left.literal.Type == Bool {
			return establishes(e.right, slot, e.left.literal.Bool == (truth == (e.op == "==")))
		}
		return false
	default:
		return truth && e.slot == slot
	}
}

func guarded(e *expression, slot, present string) bool {
	if e == nil {
		return true
	}
	if e.left == nil {
		return e.slot != slot
	}
	if !guarded(e.left, slot, present) {
		return false
	}
	if e.op == "&&" && establishes(e.left, present, true) || e.op == "||" && establishes(e.left, present, false) {
		return true
	}
	return guarded(e.right, slot, present)
}
