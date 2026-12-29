package catalog

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Toggle 的固定目标和绑定只能取自上游已发布版本。查询同一请求不重新发放目标权限。
func (c *Catalog) Toggle(ctx context.Context, q workflow.Dispatch, enable bool) (workflow.Result, error) {
	p, err := toggleRequest(q, enable)
	if err != nil {
		return workflow.Result{}, err
	}
	task, ok, err := replay[Task](ctx, c, p.Change)
	if err != nil {
		return workflow.Result{}, err
	}
	if !ok {
		task, err = c.beginToggle(ctx, p, q, enable)
		if err != nil {
			return workflow.Result{}, err
		}
	}
	if task.ReleaseID != "" {
		task, err = one(c.store.Tasks(ctx, Query{Actor: p.Actor, ID: task.ID, Limit: 1}, "publish"))
		if err != nil {
			return workflow.Result{}, err
		}
	}
	return toggleResult(task, c.now()), nil
}

func toggleRequest(q workflow.Dispatch, enable bool) (Publish, error) {
	kind, op := ruleengine.DisableScene, "DISABLE"
	if enable {
		kind, op = ruleengine.EnableScene, "ENABLE"
	}
	if q.Kind != string(kind) || q.ReadOnly || q.Grant.PrincipalType != "USER" || q.Grant.AuthorizerID == "" ||
		q.RequestID == "" || q.ActionID == "" || q.DestinationID == "" || q.TargetRevision <= 0 {
		return Publish{}, ErrDenied
	}
	sum, err := digest([]string{q.ActionID, q.DestinationID, q.VersionID, q.NodeID, op})
	if err != nil {
		return Publish{}, err
	}
	actor := Actor{ID: q.Grant.AuthorizerID, TenantID: q.TenantID, Type: "USER", All: true, Direct: true}
	return Publish{
		Change: Change{
			Actor: actor, Method: "scene." + op, RequestID: q.RequestID,
			Reason: "场景动作 " + q.ActionID, Digest: sum,
		},
		RuleID: q.DestinationID, Operation: op,
	}, nil
}

func (c *Catalog) beginToggle(ctx context.Context, p Publish, q workflow.Dispatch, enable bool) (Task, error) {
	if !c.allowed(q.TenantID, false) || !c.now().Before(q.Deadline) {
		return Task{}, ErrDenied
	}
	v, err := c.load(ctx, p.TenantID, false, true)
	if err != nil {
		return Task{}, err
	}
	a, err := v.fixedAction(q, c.now())
	if err != nil {
		return Task{}, err
	}
	r, i := v.live(a.BindingID)
	if !fixedTarget(r, i, a) || i.From.After(c.now()) {
		return Task{}, ErrConflict
	}
	if i.Enabled == enable {
		return c.noToggle(ctx, p, q, v)
	}
	target, err := c.GetRule(ctx, p.Actor, p.RuleID)
	if err != nil {
		return Task{}, err
	}
	p.Expected = target.Revision
	x, err := c.fixedPlan(ctx, p, target, r, i)
	if err != nil {
		return Task{}, err
	}
	if v.Generation != x.view.Generation || !c.allowed(q.TenantID, false) {
		return Task{}, ErrConflict
	}
	q.Payload = nil
	q.Ancestors = slices.Clone(q.Ancestors)
	for i := range q.Ancestors {
		q.Ancestors[i].Payload = nil
	}
	x.control.Origin = &q
	return c.publishCandidate(ctx, p, x)
}

func (c *Catalog) noToggle(ctx context.Context, p Publish, q workflow.Dispatch, v *view) (Task, error) {
	return mutate(ctx, c, p.Change, func(ctx context.Context) (Task, string, error) {
		m, err := c.store.Mark(ctx, p.TenantID, true)
		if err != nil {
			return Task{}, "", err
		}
		if m.Generation != v.Generation {
			return Task{}, "", ErrConflict
		}
		now := c.now()
		return Task{ID: q.ActionID, State: "SUCCEEDED", CreatedAt: now, EffectiveAt: now}, p.RuleID, nil
	})
}

func (v *view) fixedAction(q workflow.Dispatch, at time.Time) (ruleengine.Action, error) {
	prior, _, err := v.dispatch(q, at)
	if err != nil {
		return ruleengine.Action{}, err
	}
	if prior.release.Grant.AuthorizerID != q.Grant.AuthorizerID {
		return ruleengine.Action{}, ErrDenied
	}
	for _, n := range prior.release.Version.Spec.Draft.Definition.Nodes {
		a := n.Action
		if n.ID == q.NodeID && a != nil && string(a.Kind) == q.Kind && a.Target == q.DestinationID &&
			a.Revision == q.TargetRevision {
			return *a, nil
		}
	}
	return ruleengine.Action{}, ErrDenied
}

// 只允许原授权开启原定义。重新编译发现任何目标、产品或权限已变化须由用户重新发布。
func (c *Catalog) fixedPlan(ctx context.Context, p Publish, r Rule, prior *Release, item *Item) (candidate, error) {
	if p.Operation == "DISABLE" {
		return c.togglePlan(ctx, p, r, []Binding{item.Binding})
	}
	g := prior.Control.Resume[item.Binding.ID]
	if g.ID == "" || g.AuthorizerID == "" {
		return candidate{}, ErrDenied
	}
	p.Operation, p.Grant = "PUBLISH", g
	r.Draft = prior.Version.Spec.Draft
	// 内部启用只能沿用原目标版本，后续仍核对当前能力、原授权和固定的完整依赖摘要。
	if r.Draft.Definition.FormatVersion == 2 {
		p.CapabilityDigest = ruleengine.CapabilityDigest(r.Draft.RequiredCapabilities)
	}
	x, err := c.assess(ctx, p, r, []Binding{item.Binding})
	if err != nil {
		return candidate{}, err
	}
	sum, err := digest(x.spec)
	if err != nil {
		return candidate{}, err
	}
	if sum != prior.Version.Digest {
		return candidate{}, ErrConflict
	}
	x.grant = g
	return x, nil
}

func toggleResult(task Task, now time.Time) workflow.Result {
	result := workflow.Result{Status: "ACCEPTED", Revision: 1, DownstreamID: task.ID, AcceptedAt: task.CreatedAt}
	switch task.State {
	case "SUCCEEDED":
		if !now.Before(task.EffectiveAt) {
			result.Status = "SUCCEEDED"
			result.CompletedAt = task.EffectiveAt
			result.Revision++
		}
	case "FAILED", "CANCELED":
		result.Status = "FAILED"
		result.Reason = task.Failure
		result.CompletedAt = task.EndedAt
		result.Revision++
	default:
	}
	return result
}

func (c *Catalog) confirmOrigin(ctx context.Context, v *view, r *Release) (time.Time, error) {
	q := r.Control.Origin
	if q == nil {
		return time.Time{}, nil
	}
	if q.TenantID != r.TenantID || len(q.Ancestors) > 3 || len(r.Items) != 1 || q.DestinationID != r.Version.RuleID {
		return time.Time{}, ErrDenied
	}
	a, err := v.fixedAction(*q, c.now())
	if err != nil {
		return time.Time{}, err
	}
	prior, target := v.live(a.BindingID)
	if !fixedTarget(prior, target, a) || r.Items[0].Binding.ID != a.BindingID ||
		prior.Version.Digest != r.Version.Digest {
		return time.Time{}, ErrConflict
	}
	return c.verifyOrigin(ctx, q)
}

func (c *Catalog) verifyOrigin(ctx context.Context, q *workflow.Dispatch) (time.Time, error) {
	until, err := c.Authorize(ctx, *q)
	if err != nil {
		return time.Time{}, err
	}
	for i := range q.Ancestors {
		item := &q.Ancestors[i]
		if item.TenantID != q.TenantID || item.ReadOnly {
			return time.Time{}, ErrDenied
		}
		expires, err := c.Authorize(ctx, *item)
		if err != nil {
			return time.Time{}, err
		}
		if expires.Before(until) {
			until = expires
		}
	}
	return until, nil
}
