package ruleengine

import "slices"

type edge struct {
	to, branch string
}

func edges(n Node) []edge {
	var targets []edge
	add := func(ids ...string) {
		for _, id := range ids {
			if id != "" {
				targets = append(targets, edge{to: id})
			}
		}
	}
	switch {
	case n.Branch != nil:
		for _, path := range n.Branch.Cases {
			targets = append(targets, edge{path.Next, path.ID})
		}
		add(n.Branch.Otherwise)
	case n.Fork != nil:
		for _, path := range n.Fork.Paths {
			targets = append(targets, edge{path.Next, path.ID})
		}
	case n.Join != nil:
		add(n.Join.Next, n.Join.OnFailure)
	case n.Map != nil:
		add(n.Map.Next)
	case n.Window != nil:
		add(n.Window.OnEnter, n.Window.OnExit)
	case n.Action != nil:
		add(n.Action.Next, n.Action.OnFailure)
	case n.Transform != nil:
		add(n.Transform.Next, n.Transform.OnFailure)
	}
	return targets
}

func parallel(n Node) bool { return n.Fork != nil || n.Branch != nil && n.Branch.Mode == "ALL" }

func join(n Node) string {
	if n.Fork != nil {
		return n.Fork.JoinID
	}
	if n.Branch != nil {
		return n.Branch.JoinID
	}
	return ""
}

// 64 节点上限允许用一个 uint64 精确计算所有前驱路径的支配交集。
func (c *compiler) validateGraph() {
	seen := make(map[string]bool)
	var order []string
	var visit func(string)
	visit = func(id string) {
		if complete, ok := seen[id]; ok {
			if !complete {
				c.report(id, "next", "RULE_CYCLE")
			}
			return
		}
		n, ok := c.p.nodes[id]
		if !ok {
			c.report(id, "next", "UNKNOWN_NODE")
			return
		}
		seen[id] = false
		for _, link := range edges(n) {
			c.p.cost.Edges++
			visit(link.to)
		}
		seen[id] = true
		order = append(order, id)
	}
	visit(c.p.def.EntryID)
	if len(order) != len(c.p.nodes) {
		c.report("", "nodes", "UNREACHABLE_NODE")
	}
	if c.p.cost.Edges > 128 {
		c.report("", "nodes", "RULE_BUDGET_EXCEEDED")
	}
	if len(c.diagnostics) != 0 {
		return
	}
	slices.Reverse(order)
	c.number(order)
	c.regions(order)
	c.windowPrefix()
}

type region struct {
	owner, join, branch string
	parent              *region
}

// 为每个并行分支建立唯一作用域。只有到达配对的 join 时才弹出作用域，
// 从而禁止穿越兄弟路径或绕过尚未完成的子区域。
func (c *compiler) regions(order []string) {
	scopes := make(map[string]*region)
	for _, id := range order {
		n := c.p.nodes[id]
		outer := scopes[id]
		c.declareBranches(n, outer)
		links := edges(n)
		if len(links) == 0 && outer != nil && outer.join != "" {
			c.report(id, "next", "UNPAIRED_JOIN")
		}
		if j := join(n); j != "" && !c.paired(j, id) {
			c.report(id, "join_id", "UNPAIRED_JOIN")
		}
		for _, link := range links {
			c.merge(scopes, n, outer, link)
		}
	}
}

func (c *compiler) paired(dst, src string) bool {
	j := c.p.nodes[dst].Join
	return j != nil && j.SourceID == src
}

func (c *compiler) windowPrefix() {
	if c.p.window == nil {
		return
	}
	for id := c.p.def.EntryID; id != c.p.windowID; {
		n := c.p.nodes[id]
		if n.Map == nil || n.Map.Next == "" {
			c.report(id, "window", "WINDOW_FILTERED")
			return
		}
		c.prefix[id] = true
		id = n.Map.Next
	}
}

func serial(a, b Cost) Cost {
	return Cost{Width: max(a.Width, b.Width), Actions: a.Actions + b.Actions, Duration: a.Duration + b.Duration}
}

func exclusive(a, b Cost) Cost {
	return Cost{Width: max(a.Width, b.Width), Actions: max(a.Actions, b.Actions), Duration: max(a.Duration, b.Duration)}
}

func (c *compiler) cost(id, stop string) Cost {
	if id == "" || id == stop {
		return Cost{}
	}
	key := id + "/" + stop
	if cost, ok := c.costs[key]; ok {
		return cost
	}
	n := c.p.nodes[id]
	var child Cost
	if parallel(n) {
		child = c.parallelCost(n, stop)
	} else {
		for _, e := range edges(n) {
			child = exclusive(child, c.cost(e.to, stop))
		}
	}
	here := Cost{Width: 1}
	switch {
	case n.Action != nil:
		here.Actions = 1
		here.Duration = n.Action.completionTimeout()
		if n.Action.Kind == Delay {
			here.Duration = n.Action.Delay
		}
		if sub := c.p.children[id]; sub != nil {
			here = serial(here, sub.cost)
		}
	case n.Transform != nil:
		here.Actions, here.Duration = 1, n.Transform.Timeout
	}
	total := serial(here, child)
	c.costs[key] = total
	return total
}

func (c *compiler) parallelCost(n Node, stop string) Cost {
	var together, otherwise Cost
	target := join(n)
	for _, e := range edges(n) {
		if e.branch == "" {
			otherwise = c.cost(e.to, stop)
			continue
		}
		branch := c.cost(e.to, target)
		together.Actions += branch.Actions
		together.Width += branch.Width
		together.Duration = max(together.Duration, branch.Duration)
	}
	if target != "" {
		together = serial(together, c.cost(target, stop))
	}
	return exclusive(together, otherwise)
}

func (c *compiler) budgets() {
	p := c.p
	total := c.cost(p.def.EntryID, "")
	total.Expressions = p.cost.Expressions
	total.Nodes, total.Edges, total.Depth = len(p.nodes), p.cost.Edges, 1
	for _, sub := range p.children {
		total.Nodes += sub.cost.Nodes
		total.Edges += sub.cost.Edges
		total.Depth = max(total.Depth, 1+sub.cost.Depth)
		total.Expressions += sub.cost.Expressions
	}
	if total.Nodes > 64 || total.Edges > 128 || total.Depth > 4 || total.Width > 8 || total.Expressions > 2048 ||
		total.Actions > maxActions || total.Duration > maxLifetime {
		c.report("", "nodes", "RULE_BUDGET_EXCEEDED")
	}
	p.cost = total
}

// Cyclic 将候选图中的调用、启停和反馈边连同仍有效的依赖一起检查。
// 按可达点遍历每个顶点和每条边一次，不因条件为假忽略静态引用。
func Cyclic(root string, graph map[string][]string) bool {
	type frame struct {
		name  string
		edges []string
	}
	seen := map[string]bool{root: false}
	stack := []frame{{root, graph[root]}}
	for len(stack) > 0 {
		last := len(stack) - 1
		f := &stack[last]
		if len(f.edges) == 0 {
			seen[f.name] = true
			stack = stack[:last]
			continue
		}
		child := f.edges[0]
		f.edges = f.edges[1:]
		if done, exists := seen[child]; exists {
			if !done {
				return true
			}
			continue
		}
		seen[child] = false
		stack = append(stack, frame{child, graph[child]})
	}
	return false
}

func (c *compiler) merge(scopes map[string]*region, n Node, outer *region, link edge) {
	id := n.ID
	scope := outer
	if parallel(n) && link.branch != "" {
		scope = &region{owner: id, join: join(n), branch: link.branch, parent: outer}
	}
	if target := c.p.nodes[link.to].Join; target != nil {
		if scope == nil || scope.join != link.to || scope.owner != target.SourceID {
			c.report(link.to, "source_id", "UNPAIRED_JOIN")
			return
		}
		scope = scope.parent
	}
	if prior, ok := scopes[link.to]; ok && prior != scope {
		c.report(id, "next", "CROSS_BRANCH")
	}
	scopes[link.to] = scope
	inherited := c.dominators[id] | c.numbers[id]
	if previous, ok := c.dominators[link.to]; ok {
		inherited &= previous
	}
	c.dominators[link.to] = inherited
}
