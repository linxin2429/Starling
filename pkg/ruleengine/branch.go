package ruleengine

type branchKey struct{ join, branch string }

func (c *compiler) declareBranches(n Node, outer *region) {
	if parallel(n) && outer != nil && outer.join != "" && join(n) == "" {
		c.report(n.ID, "join_id", "UNPAIRED_JOIN")
	}
	if target := join(n); target != "" {
		for _, link := range edges(n) {
			if link.branch == "" {
				continue
			}
			prefix := "branch." + link.branch + "."
			c.branchSlot(target, prefix+"status", Field{Type: Text})
			for _, key := range []string{"selected", "success", "present"} {
				c.branchSlot(target, prefix+key, Field{Type: Bool})
			}
		}
	}
	if outer == nil || outer.join == "" {
		return
	}
	key := branchKey{outer.join, outer.branch}
	if n.Map != nil {
		for _, out := range n.Map.Outputs {
			c.branchOutput(key, n.ID, out.Key, out.Field)
		}
	}
	if n.Transform != nil {
		for name, field := range n.Transform.Outputs {
			c.branchOutput(key, n.ID, name, field)
		}
	}
}

func (c *compiler) branchSlot(joinID, key string, field Field) {
	if _, exists := c.slots[key]; exists {
		c.ambiguous[key] = true
	}
	c.slots[key] = field
	c.outputs[key] = joinID
}

func (c *compiler) branchOutput(key branchKey, node, keyName string, f Field) {
	if c.p.branches[key] == nil {
		c.p.branches[key] = make(map[string]string)
	}
	path := "branch." + key.branch + "." + keyName
	c.branchSlot(key.join, path, f)
	c.p.branches[key][path] = "out." + node + "." + keyName
}

// 每个成功分支只保存本分支声明的标量。兄弟使用独立名字空间，完成顺序不改变输出。
func (x *evaluation) saveBranch(b *Barrier, r route, status string) {
	fields := x.p.branches[branchKey{b.NodeID, r.branch}]
	if len(fields) == 0 || status != "SUCCEEDED" {
		return
	}
	if b.Values == nil {
		b.Values = make(map[string]Reading)
	}
	present := true
	for to, from := range fields {
		if value, ok := r.vars[from]; ok {
			b.Values[to] = value
		} else {
			present = false
		}
	}
	b.Values["branch."+r.branch+".present"] = Reading{Value: Value{Type: Bool, Bool: present}}
	x.current.Joins[r.parent] = *b
}

func setBranchStatus(vars map[string]Reading, id, state string, selected bool) {
	prefix := "branch." + id + "."
	vars[prefix+"status"] = Reading{Value: Value{Type: Text, Text: state}}
	vars[prefix+"success"] = Reading{Value: Value{Type: Bool, Bool: state == "SUCCEEDED"}}
	vars[prefix+"selected"] = Reading{Value: Value{Type: Bool, Bool: selected}}
	if _, ok := vars[prefix+"present"]; !ok {
		vars[prefix+"present"] = Reading{Value: Value{Type: Bool}}
	}
}
