package ruleengine

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"
)

// NotificationDeadline 取通知新发送的最早截止，已发送通知仍按原业务截止等待回执。
// 传入的完成截止已包含分支、父执行和总时限约束，其他动作保持该值。
func (a Action) NotificationDeadline(createdAt, completionDeadline time.Time) time.Time {
	if a.Kind != Notify {
		return completionDeadline
	}
	return earlier(completionDeadline, createdAt.Add(cmp.Or(a.Timeout, time.Hour)))
}

func (n Node) effect() Action {
	if n.Transform != nil {
		t := n.Transform
		return Action{
			Kind: Script, Target: t.Script, Method: t.Digest, Inputs: t.Inputs,
			Timeout: t.Timeout, Completion: "SUCCEEDED", Next: t.Next, OnFailure: t.OnFailure,
		}
	}
	return *n.Action
}

func (x *evaluation) suspend(ctx context.Context, n Node, r route) {
	a := n.effect()
	cause := x.current.Cause
	if a.Kind != Delay && a.Kind != Script {
		cause.Hop++
		cause.CausationMID = cause.MID
	}
	if cause.Hop > 8 {
		x.note("HOP_LIMIT")
		x.decision.Required = true
		x.arrive(ctx, r, "ERROR")
		return
	}
	projection, ok := x.assign(ctx, n.ID, r.vars, a.Inputs)
	if !ok {
		x.arrive(ctx, r, "ERROR")
		return
	}
	intent := Intent{
		Kind: a.Kind, NodeID: n.ID, Path: r.prefix + n.ID, Target: a.Target, Method: a.Method, Signal: a.Signal,
		Revision: a.Revision, BindingID: a.BindingID, VersionID: a.VersionID,
		Completion: cmp.Or(a.Completion, "ACCEPTED"),
		Cause:      cause, EventTime: x.current.EventTime, Deadline: x.limit(r.parent),
		Inputs: make(map[string]Value, len(projection)),
	}
	for key := range projection {
		intent.Inputs[key] = projection[key].Value
	}
	if timeout := a.completionTimeout(); timeout > 0 {
		intent.Deadline = earlier(intent.Deadline, x.now.Add(timeout))
	}
	if a.Kind == Delay {
		intent.FireTime = x.now.Add(a.Delay)
		intent.Completion = "SUCCEEDED"
	}
	if !x.now.Before(intent.Deadline) || intent.FireTime.After(intent.Deadline) {
		x.note("ACTION_DEADLINE")
		x.arrive(ctx, r, "TIMEOUT")
		return
	}
	if _, exists := x.current.Pending[intent.Path]; exists {
		x.failure = ErrInvalid
		return
	}
	x.current.Pending[intent.Path] = Pending{
		NodeID: n.ID, Parent: r.parent, Branch: r.branch, Prefix: r.prefix,
		Deadline: intent.Deadline, FireTime: intent.FireTime, Values: x.delta(n.ID, r.vars),
	}
	x.decision.Actions = append(x.decision.Actions, intent)
	x.decision.Required = true
}

// Resume 按路径和递增修订推进一次原执行。迟到、重复或未达到完成条件的回执不重跑后继。
// 只有确定失败可走失败分支；来源不明、未知送达、超时和未经校验的脚本结果均不得重发。
func (p *Plan) Resume(ctx context.Context, cursor Cursor, r Receipt) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if !p.resumable(cursor) || !r.valid() {
		return Decision{}, ErrInvalid
	}
	x := evaluation{p: p, now: r.Time, current: cursor.clone(), params: cursor.Params, cause: cursor.Cause}
	item, ok := x.current.Pending[r.Path]
	if !ok || r.Revision <= item.Revision {
		return x.finish(ctx)
	}
	if !item.FireTime.IsZero() && r.Time.Before(item.FireTime) {
		return x.finish(ctx)
	}
	x.decision.Required = true
	// 先结清已到时限的活动路径。未完成兄弟保持原游标，不能因一条回执重复推进。
	for _, path := range slices.Sorted(maps.Keys(cursor.Pending)) {
		pending := x.current.Pending[path]
		if r.Time.After(pending.Deadline) {
			x.close(ctx, path, Receipt{Status: "TIMEOUT", Time: r.Time})
		}
	}
	if _, active := x.current.Pending[r.Path]; active {
		x.close(ctx, r.Path, r)
	}
	return x.finish(ctx)
}

func (p *Plan) resumable(c Cursor) bool {
	version, ok := p.checkpointVersion()
	if !ok || c.FormatVersion != version || !c.valid() || c.PlanDigest != p.digest || !p.acceptsParameters(c.Params) {
		return false
	}
	for path := range c.Pending {
		item := c.Pending[path]
		n := p.nodes[item.NodeID]
		if n.Action == nil && n.Transform == nil || (n.effect().Kind == Delay) == item.FireTime.IsZero() {
			return false
		}
	}
	for id := range c.Joins {
		b := c.Joins[id]
		j := p.nodes[id].Join
		if j == nil || !p.validBranches(j.SourceID, b) {
			return false
		}
	}
	return true
}

func (p *Plan) validBranches(id string, b Barrier) bool {
	n := p.nodes[id]
	if join(n) != b.NodeID {
		return false
	}
	count := 0
	for _, link := range edges(n) {
		if link.branch == "" {
			continue
		}
		count++
		if b.Status[link.branch] == "" {
			return false
		}
	}
	return count == len(b.Status)
}

func (r Receipt) valid() bool {
	return !r.Time.IsZero() && r.Revision > 0 && r.Path != ""
}

func (x *evaluation) close(ctx context.Context, path string, r Receipt) {
	item := x.current.Pending[path]
	n := x.p.nodes[item.NodeID]
	if n.Action == nil && n.Transform == nil {
		x.failure = ErrInvalid
		return
	}
	a := n.effect()
	if r.Status == "ACCEPTED" && (a.Completion == "SUCCEEDED" || a.Kind == Delay) {
		item.Revision = r.Revision
		x.current.Pending[path] = item
		return
	}
	delete(x.current.Pending, path)
	route := route{item.Parent, item.Branch, item.Prefix, x.expand(item.Values)}
	x.decision.Trace = append(x.decision.Trace, Trace{NodeID: n.ID, Path: path, Reason: r.Status})
	switch r.Status {
	case "ACCEPTED", "SUCCEEDED":
		if n.Transform != nil && !x.scriptOutputs(n, route.vars, r.Outputs) {
			x.note("INVALID_SCRIPT_OUTPUT")
			x.arrive(ctx, route, "ERROR")
			return
		}
		x.walk(ctx, a.Next, route)
	case "FAILED":
		if a.OnFailure != "" {
			x.walk(ctx, a.OnFailure, route)
		} else {
			x.arrive(ctx, route, r.Status)
		}
	case "UNKNOWN", "TIMEOUT":
		x.arrive(ctx, route, r.Status)
	default:
		x.failure = ErrInvalid
	}
}

func (x *evaluation) scriptOutputs(n Node, vars map[string]Reading, values map[string]Value) bool {
	if len(values) != len(n.Transform.Outputs) {
		return false
	}
	projection := make(map[string]Reading, len(values))
	size := 0
	for key, field := range n.Transform.Outputs {
		v := values[key]
		if !field.accepts(v) {
			return false
		}
		size += len(key) + len(v.Text) + len(field.Unit) + 32
		if size > maxProjection {
			return false
		}
		projection[key] = Reading{Value: v, Unit: field.Unit}
	}
	x.p.addOutputs(vars, n.ID, projection)
	x.p.release(vars, n.ID)
	return x.bounded(vars)
}

// NextTimeout 是最早尚未结清的原动作或汇合截止，不因重试延后。
func (c Cursor) NextTimeout() time.Time {
	next := c.Deadline
	for path := range c.Pending {
		next = earlier(next, c.Pending[path].Deadline)
	}
	return next
}
