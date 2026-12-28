package ruleengine

import (
	"context"
	"maps"
	"slices"
	"time"
)

// route 只描述当前可执行的一段。挂起时仅持久化本分支与共享输入的差量。
type route struct {
	parent, branch, prefix string
	vars                   map[string]Reading
}

func (x *evaluation) begin(ctx context.Context) {
	o := x.emission
	x.current = Cursor{
		PlanDigest: x.p.digest, Cause: o.Cause, EventTime: o.Time, Deadline: x.now.Add(maxLifetime),
		Params: maps.Clone(x.params), Values: maps.Clone(o.Values), Pending: make(map[string]Pending),
		Joins: make(map[string]Barrier),
	}
	x.walk(ctx, x.entry, route{vars: o.Values})
}

func (x *evaluation) walk(ctx context.Context, id string, r route) {
	for id != "" && x.failure == nil {
		if ctx.Err() != nil {
			return
		}
		if x.current.Steps >= 64 {
			x.failure = ErrBudget
			return
		}
		n := x.p.nodes[id]
		x.current.Steps++
		x.decision.Nodes++
		switch {
		case n.Map != nil:
			if !x.mapping(ctx, n, r) {
				x.arrive(ctx, r, "ERROR")
				return
			}
			id = n.Map.Next
		case n.Branch != nil || n.Fork != nil:
			x.split(ctx, n, r)
			return
		case n.Action != nil || n.Transform != nil:
			x.suspend(ctx, n, r)
			return
		case n.Join != nil || n.Stop != nil:
			x.arrive(ctx, r, "SUCCEEDED")
			return
		default:
			x.failure = ErrInvalid
			return
		}
	}
	if id == "" {
		x.arrive(ctx, r, "SUCCEEDED")
	}
}

func (x *evaluation) assign(ctx context.Context, id string, vars map[string]Reading,
	items []Assignment,
) (map[string]Reading, bool) {
	result := make(map[string]Reading, len(items))
	size := 0
	for _, item := range items {
		if ctx.Err() != nil {
			return nil, false
		}
		var v Value
		if item.Literal != nil {
			v = *item.Literal
		} else {
			got := x.p.expressions[item.Expression].evaluate(ctx, scope{x.params, vars})
			if got.truth == Unknown && got.reason == "MISSING_FIELD" && x.p.optional[id][item.Key] {
				continue
			}
			if got.truth == Unknown || got.truth == Invalid {
				x.decision.record(id, item.Key, got)
				return nil, false
			}
			v = got.value
		}
		if !item.accepts(v) {
			x.note("INVALID_OUTPUT")
			return nil, false
		}
		size += len(item.Key) + len(v.Text) + len(item.Unit) + 32
		if size > maxProjection {
			x.failure = ErrBudget
			return nil, false
		}
		result[item.Key] = Reading{Value: v, Unit: item.Unit}
	}
	return result, true
}

func (x *evaluation) mapping(ctx context.Context, n Node, r route) bool {
	outputs, ok := x.assign(ctx, n.ID, r.vars, n.Map.Outputs)
	if !ok {
		return false
	}
	x.p.addOutputs(r.vars, n.ID, outputs)
	x.p.release(r.vars, n.ID)
	return x.bounded(r.vars)
}

func (x *evaluation) choose(ctx context.Context, n Node, r route) ([]Case, map[string]string) {
	if n.Fork != nil {
		return n.Fork.Paths, nil
	}
	b := n.Branch
	selected := make([]Case, 0, len(b.Cases))
	blocked := make(map[string]string)
	for _, test := range b.Cases {
		result := x.p.expressions[test.When].evaluate(ctx, scope{x.params, r.vars})
		x.decision.record(n.ID, r.prefix+n.ID+"/"+test.ID, result)
		switch result.truth {
		case True:
			selected = append(selected, test)
		case Unknown, Invalid:
			blocked[test.ID] = string(result.truth)
		case False:
		}
		if b.Mode == "FIRST" && result.truth != False {
			break
		}
	}
	return selected, blocked
}

func (x *evaluation) split(ctx context.Context, n Node, r route) {
	selected, blocked := x.choose(ctx, n, r)
	if len(selected) == 0 {
		if len(blocked) == 0 && n.Branch != nil {
			x.walk(ctx, n.Branch.Otherwise, r)
		} else {
			x.arrive(ctx, r, "UNKNOWN")
		}
		return
	}
	key := join(n)
	if key != "" {
		x.freezeBarrier(key, r, selected, blocked)
	} else if len(blocked) > 0 {
		x.current.Indeterminate = true
	}
	for _, path := range selected {
		next := route{prefix: r.prefix + n.ID + "/" + path.ID + "/", vars: maps.Clone(r.vars)}
		if key != "" {
			next.parent, next.branch = key, path.ID
		} else if !parallel(n) {
			next.parent, next.branch = r.parent, r.branch
		}
		x.walk(ctx, path.Next, next)
	}
}

func (x *evaluation) delta(id string, vars map[string]Reading) map[string]Reading {
	delta := make(map[string]Reading)
	for k := range vars {
		if x.p.live[k]&x.p.numbers[id] == 0 {
			continue
		}
		v := vars[k]
		if original, ok := x.current.Values[k]; !ok || v != original {
			delta[k] = v
		}
	}
	return delta
}

func (x *evaluation) expand(vars map[string]Reading) map[string]Reading {
	out := maps.Clone(x.current.Values)
	if out == nil {
		out = make(map[string]Reading)
	}
	maps.Copy(out, vars)
	return out
}

func (x *evaluation) limit(parent string) time.Time {
	if b, ok := x.current.Joins[parent]; ok {
		return b.Deadline
	}
	return x.current.Deadline
}

func (x *evaluation) freezeBarrier(key string, r route, selected []Case, blocked map[string]string) {
	plan := x.p.nodes[key].Join
	barrier := Barrier{
		NodeID: key, Parent: r.parent, Branch: r.branch, Prefix: r.prefix,
		Deadline: earlier(x.now.Add(plan.Timeout), x.limit(r.parent)),
		Values:   x.delta(key, r.vars), Status: make(map[string]string, len(selected)+len(blocked)),
	}
	for _, link := range edges(x.p.nodes[plan.SourceID]) {
		if link.branch != "" {
			barrier.Status[link.branch] = "NOT_SELECTED"
		}
	}
	maps.Copy(barrier.Status, blocked)
	for _, path := range selected {
		barrier.Status[path.ID] = "WAITING"
		barrier.Selected = append(barrier.Selected, path.ID)
	}
	x.current.Joins[key] = barrier
}

func (x *evaluation) arrive(ctx context.Context, r route, status string) {
	if r.parent == "" {
		if status != "SUCCEEDED" {
			x.current.Failed = true
			x.current.Indeterminate = x.current.Indeterminate || status != "FAILED"
		}
		return
	}
	b, ok := x.current.Joins[r.parent]
	if !ok || b.Status[r.branch] != "WAITING" {
		x.failure = ErrInvalid
		return
	}
	b.Status[r.branch] = status
	x.saveBranch(&b, r, status)
	if !x.bounded(nil) {
		return
	}
	for _, state := range b.Status {
		if state == "WAITING" {
			return
		}
	}
	delete(x.current.Joins, r.parent)
	x.complete(ctx, b)
}

func (x *evaluation) complete(ctx context.Context, b Barrier) {
	plan := x.p.nodes[b.NodeID].Join
	call := route{b.Parent, b.Branch, b.Prefix, x.expand(b.Values)}
	failed, unknown := false, false
	for _, key := range slices.Sorted(maps.Keys(b.Status)) {
		state := b.Status[key]
		failed = failed || state == "FAILED"
		unknown = unknown || state != "FAILED" && state != "SUCCEEDED" && state != "NOT_SELECTED"
		x.decision.Trace = append(x.decision.Trace, Trace{
			NodeID: b.NodeID, Path: b.Prefix + b.NodeID + "/" + key, Reason: state,
		})
		setBranchStatus(call.vars, key, state, slices.Contains(b.Selected, key))
	}
	switch {
	case plan.Mode == "EACH" || !failed && !unknown:
		x.walk(ctx, plan.Next, call)
	case !unknown && plan.OnFailure != "":
		x.walk(ctx, plan.OnFailure, call)
	case unknown:
		x.arrive(ctx, call, "UNKNOWN")
	default:
		x.arrive(ctx, call, "FAILED")
	}
}
