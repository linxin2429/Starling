package ruleengine

import (
	"cmp"
	"slices"
	"strings"
)

// 原序列已是拓扑序。按最长前驱层级和稳定节点名编号，使同层节点的编号与声明顺序无关。
func (c *compiler) number(order []string) {
	depth := make(map[string]int, len(order))
	for _, id := range order {
		for _, edge := range edges(c.p.nodes[id]) {
			depth[edge.to] = max(depth[edge.to], depth[id]+1)
		}
	}
	slices.SortFunc(order, func(a, b string) int {
		return cmp.Or(cmp.Compare(depth[a], depth[b]), strings.Compare(a, b))
	})
	c.ancestors = make(map[string]uint64, len(order))
	for i, id := range order {
		c.numbers[id] = 1 << i
		for _, edge := range edges(c.p.nodes[id]) {
			c.ancestors[edge.to] |= c.ancestors[id] | c.numbers[id]
		}
	}
}

// live[slot] 在后继仍需此槽的节点位置置位。汇合点自身是分支输出的使用者，
// 窗口是末次读数的使用者，两个边界都不能依赖到期后重新读取设备。
func (c *compiler) lifetimes() {
	p := c.p
	p.numbers = c.numbers
	p.live = make(map[string]uint64)
	add := func(key, node string) {
		p.live[key] |= c.ancestors[node]
		if name, ok := strings.CutPrefix(key, "obs."); ok {
			if read := c.reads[name]; read.Kind == Output {
				p.live["out."+read.Path] |= c.ancestors[node]
			}
		}
	}
	for _, use := range c.uses {
		use.expr.visit(func(key string) { add(key, use.node) })
	}
	if p.window != nil {
		if p.window.Kind == Change {
			add("obs."+p.window.Alias, p.windowID)
		}
		for _, alias := range p.window.LastReads {
			add("obs."+alias, p.windowID)
		}
	}
	for key, fields := range p.branches {
		for _, slot := range fields {
			add(slot, key.join)
		}
	}
}

func (p *Plan) release(vars map[string]Reading, id string) {
	bit := p.numbers[id]
	for key := range vars {
		if p.live[key]&bit == 0 {
			delete(vars, key)
		}
	}
}

// 只跨等待保存后继必需的输入和显式窗口证据。参数按绑定整体校验，保持冻结不变。
func (x *evaluation) trimFrozen() {
	p, c := x.p, &x.current
	var active uint64
	for key := range c.Pending {
		active |= p.numbers[c.Pending[key].NodeID]
	}
	for key := range c.Joins {
		active |= p.numbers[key]
	}
	for key := range c.Values {
		stored := p.window != nil && slices.Contains(p.window.LastReads, strings.TrimPrefix(key, "obs."))
		if p.live[key]&active == 0 && !stored {
			delete(c.Values, key)
		}
	}
}
