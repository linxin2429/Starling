package catalog

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Publish 先核对原请求，再创建只读候选、任务和首次推进消息。
func (c *Catalog) Publish(ctx context.Context, p Publish) (Task, error) {
	if err := persistable(p.Actor); err != nil {
		return Task{}, err
	}
	if p.Expected <= 0 || p.Reason == "" {
		return Task{}, invalid("发布需要当前 etag 与变更理由")
	}
	if t, ok, err := replay[Task](ctx, c, p.Change); err != nil || ok {
		return t, err
	}
	if p.Operation != "DISABLE" && !c.allowed(p.TenantID, false) {
		return Task{}, ErrDenied
	}
	x, err := c.prepare(ctx, p)
	if err != nil {
		return Task{}, err
	}
	return c.publishCandidate(ctx, p, x)
}

func (c *Catalog) publishCandidate(ctx context.Context, p Publish, x candidate) (Task, error) {
	if !x.Complete {
		return Task{}, invalid("存在未解决的预检诊断")
	}
	if p.Operation != "DISABLE" && p.Operation != "ENABLE" && p.Preview != x.Digest {
		return Task{}, ErrConflict
	}
	if err := c.checkExpansion(ctx, x); err != nil {
		return Task{}, err
	}
	release, err := x.freeze(p, c.now())
	if err != nil {
		return Task{}, err
	}
	related, err := c.freezeOthers(ctx, p, &release, x.related)
	if err != nil {
		return Task{}, err
	}
	task, err := mutate(ctx, c, p.Change, func(ctx context.Context) (Task, string, error) {
		t, err := c.store.Submit(ctx, release, related...)
		return t, release.ID, err
	})
	if err == nil {
		c.Wake(p.TenantID, 0)
	}
	return task, err
}

func replay[T any](ctx context.Context, c *Catalog, ch Change) (T, bool, error) {
	var out T
	if ch.RequestID == "" {
		return out, false, nil
	}
	raw, err := c.store.Replay(ctx, ch)
	if len(raw) == 0 || err != nil {
		return out, false, err
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, false, fmt.Errorf("rule: 重读原响应: %w", err)
	}
	return out, true, nil
}

func (x *candidate) freeze(p Publish, now time.Time) (Release, error) {
	sum, err := digest(x.spec)
	if err != nil {
		return Release{}, err
	}
	version := Version{Stamp: stamp(p.Actor, now), RuleID: x.rule.ID, Digest: sum, Spec: x.spec}
	return Release{
		Stamp: stamp(p.Actor, now), TaskID: idgen.NewString(), Operation: p.Operation, Reason: p.Reason,
		State: "PREPARING", Version: version, Items: x.items, Digest: x.Digest, RequestHash: p.Digest,
		Grant: x.grant, Base: x.view.Generation, DraftRevision: x.rule.Revision, Control: x.control,
	}, nil
}

func (c *Catalog) togglePlan(ctx context.Context, p Publish, r Rule, bindings []Binding) (candidate, error) {
	v, err := c.load(ctx, r.TenantID, false, true)
	if err != nil {
		return candidate{}, err
	}
	groups := v.groupBindings(bindings)
	if len(groups) == 0 {
		return candidate{}, ErrMissing
	}
	all := make([]candidate, 0, len(groups))
	for i := range groups {
		next, err := c.groupPlan(ctx, p, r, v, groups[i])
		if err != nil {
			return candidate{}, err
		}
		if next.view.Generation != v.Generation {
			return candidate{}, ErrConflict
		}
		if !next.Complete {
			return candidate{}, invalid("启停候选预检失败")
		}
		all = append(all, next)
	}
	head := all[0]
	head.related = all[1:]
	return head, nil
}

func (c *Catalog) groupPlan(ctx context.Context, p Publish, r Rule, v *view, group fixedGroup) (candidate, error) {
	prior, selected := group.prior, group.selected
	r.Draft = prior.Version.Spec.Draft
	if p.Operation == "ENABLE" {
		return c.assess(ctx, p, r, selected)
	}
	grant, err := c.direct(ctx, p.Actor, []string{"rule:rule:disable"})
	if err != nil {
		return candidate{}, err
	}
	x := candidate{
		rule: r, bindings: selected, spec: prior.Version.Spec, plan: v.plans[prior.ID], grant: grant, view: v,
		Preview: Preview{Complete: true},
	}
	x.control.Resume = map[string]workflow.Grant{}
	for bIndex := range selected {
		b := &selected[bIndex]
		active, current := v.live(b.ID)
		if current.Enabled {
			x.control.Resume[b.ID] = active.Grant
		} else {
			x.control.Resume[b.ID] = active.Control.Resume[b.ID]
		}
		item := *current
		item.Enabled = false
		item.From, item.Until = time.Time{}, time.Time{}
		x.items = append(x.items, item)
	}
	x.Digest, err = x.checksum()
	return x, err
}

func hasMissing(d ruleengine.Definition) bool {
	for _, n := range d.Nodes {
		if n.Window != nil && n.Window.Kind == ruleengine.Missing {
			return true
		}
	}
	return false
}

// checkExpansion 将新增、恢复和不能证明为收缩的范围视为扩容。高水位下仍允许停用、缩容和修正现有配置。
func (c *Catalog) checkExpansion(ctx context.Context, x candidate) error {
	for i := range x.items {
		next := &x.items[i]
		if !next.Enabled {
			continue
		}
		old := x.view.latest(next.Binding.ID)
		if old == nil || !old.Enabled || !contained(next.Binding.Selector, old.Binding.Selector) {
			return c.runtime.CheckExpansion(ctx, x.rule.TenantID)
		}
	}
	return nil
}

func contained(next, old Selector) bool {
	if old.bound() != next.bound() {
		return false
	}
	if old.All {
		return true
	}
	if old.ProductID != "" && next.ProductID != old.ProductID {
		return false
	}
	return subset(next.Devices, old.Devices) && subset(next.Groups, old.Groups) && subset(next.Apps, old.Apps)
}

func subset(next, old []string) bool {
	if len(old) == 0 {
		return true
	}
	if len(next) == 0 {
		return false
	}
	for _, id := range next {
		if !slices.Contains(old, id) {
			return false
		}
	}
	return true
}
