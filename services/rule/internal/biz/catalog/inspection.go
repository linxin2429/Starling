package catalog

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Versions 对历史交叉读取、设备控制目标与当前草稿分别做对象授权。
func (c *Catalog) Versions(ctx context.Context, q Query) ([]Version, error) {
	if _, err := c.GetRule(ctx, q.Actor, q.RuleID); err != nil {
		return nil, err
	}
	return filtered(ctx, q, c.store.Versions, func(ctx context.Context, v Version) (bool, error) {
		if v.Spec.Draft.Managed.PolicyID != "" {
			return false, nil
		}
		return true, c.dependenciesVisible(ctx, q.Actor, v.Spec.Draft.Definition)
	})
}

// Releases 把已提交候选按其各绑定的半开区间投影为计划中、生效中或已结束。
func (c *Catalog) Releases(ctx context.Context, q Query) ([]Release, error) {
	if _, err := c.GetRule(ctx, q.Actor, q.RuleID); err != nil {
		return nil, err
	}
	q.ObservedAt = c.now()
	rows, err := filtered(ctx, q, c.store.History, func(ctx context.Context, r Release) (bool, error) {
		for itemIndex := range r.Items {
			item := &r.Items[itemIndex]
			if err := c.visible(ctx, q.Actor, item.Binding.Selector); err != nil {
				return false, err
			}
		}
		return true, c.dependenciesVisible(ctx, q.Actor, r.Version.Spec.Draft.Definition)
	})
	if err != nil {
		return nil, err
	}
	now := q.ObservedAt
	for i := range rows {
		r := &rows[i]
		if r.State != "COMMITTED" {
			continue
		}
		rows[i].State = "RETIRED"
		for itemIndex := range r.Items {
			item := &r.Items[itemIndex]
			if item.From.After(now) {
				rows[i].State = "SCHEDULED"
				break
			}
			if item.Until.IsZero() || now.Before(item.Until) {
				rows[i].State = "ACTIVE"
				break
			}
		}
	}
	return rows, nil
}

// Tasks 只允许直接发起人读取公开任务。
func (c *Catalog) Tasks(ctx context.Context, q Query, kind string) ([]Task, error) {
	if q.Type != "USER" || q.ID != "" && q.Actor.ID == "" {
		return nil, ErrMissing
	}
	return c.store.Tasks(ctx, q, kind)
}

// Cancel 对排队或尚未进入收尾的任务提出取消。
func (c *Catalog) Cancel(ctx context.Context, ch Change, id, kind string) (Task, error) {
	if err := persistable(ch.Actor); err != nil {
		return Task{}, err
	}
	return c.store.Cancel(ctx, ch, id, kind)
}

// ResolveScript 只读取已发布版本显式引用的密文。草稿、未成功发布和跨节点引用均被拒绝。
func (c *Catalog) ResolveScript(ctx context.Context, ch Change, rule, version, node, hash string) (string, error) {
	versions, err := c.store.Versions(ctx, Query{Actor: ch.Actor, RuleID: rule, ID: version, Limit: 1})
	v, err := one(versions, err)
	if err != nil {
		return "", err
	}
	d := v.Spec.Draft
	if d.Managed.PolicyID != "" || hash == "" || d.Scripts[node] != hash {
		return "", ErrMissing
	}
	if !slices.ContainsFunc(d.Definition.Nodes, func(n ruleengine.Node) bool {
		return n.ID == node && n.Transform != nil && n.Transform.Digest == hash
	}) {
		return "", ErrMissing
	}
	rows, err := c.store.History(ctx, Query{Actor: ch.Actor, RuleID: rule, VersionID: version, Limit: 1})
	if err != nil {
		return "", err
	}
	if len(rows) != 1 || rows[0].State != "COMMITTED" || rows[0].EffectiveAt.After(c.now()) {
		return "", ErrMissing
	}
	if err := c.Audit(ctx, ch, rule); err != nil {
		return "", err
	}
	return c.store.Script(ctx, ch.TenantID, rule, node, hash)
}

func (c *Catalog) source(ctx context.Context, p Publish) (Rule, error) {
	r, err := c.GetRule(ctx, p.Actor, p.RuleID)
	if err != nil {
		return Rule{}, err
	}
	if r.Kind == "MANAGED" {
		return Rule{}, ErrManaged
	}
	if r.Revision != p.Expected && p.Expected != 0 {
		return Rule{}, ErrConflict
	}
	if p.VersionID != "" {
		v, err := one(c.Versions(ctx, Query{Actor: p.Actor, RuleID: p.RuleID, ID: p.VersionID, Limit: 1}))
		if err != nil {
			return Rule{}, err
		}
		r.Draft = v.Spec.Draft
	}
	return r, nil
}

// Validate 按可见绑定校验模型、引用、权限、运行预算和输入类型，不执行脚本或外发。
func (c *Catalog) Validate(ctx context.Context, p Publish) ([]ruleengine.Diagnostic, error) {
	rule, err := c.source(ctx, p)
	if err != nil {
		return nil, err
	}
	if err := c.Audit(ctx, p.Change, p.RuleID); err != nil {
		return nil, err
	}
	bindings, err := c.Bindings(ctx, Query{Actor: p.Actor, RuleID: p.RuleID, Limit: 101, Ascending: true})
	if err != nil {
		return nil, err
	}
	if len(bindings) == 0 && len(p.BindingRevisions) == 0 {
		d := rule.Draft.Definition
		_, ds := ruleengine.Compile(
			ctx,
			d,
			ruleengine.Schema{},
			ruleengine.Capabilities{Historical: d.Trigger.Historical},
		)
		return ds, nil
	}
	selected, err := pick(bindings, p.BindingRevisions)
	if err != nil {
		return nil, err
	}
	ds, err := c.validateSelected(ctx, p, rule, selected)
	if errors.Is(err, ErrIncomplete) || errorx.IsCode(err, errorx.CodeInvalidArgument) {
		return []ruleengine.Diagnostic{{Reason: errorx.ReasonOf(err)}}, nil
	}
	return ds, err
}

// TestScript 在单独的管理边界验证编辑权限和受限样例。返回的输出只能作为试跑材料。
func (c *Catalog) TestScript(
	ctx context.Context,
	ch Change,
	rule string,
	s Script,
	in []byte,
) ([]byte, string, error) {
	r, err := c.GetRule(ctx, ch.Actor, rule)
	if err != nil {
		return nil, "", err
	}
	if r.Kind == "MANAGED" {
		return nil, "", ErrManaged
	}
	if _, err := workflow.ParseObject(in); err != nil {
		return nil, "", invalid("脚本样例需要强类型标量")
	}
	release, err := c.slot(ch.TenantID).limits.reserve(c.now())
	if err != nil {
		return nil, "", err
	}
	defer release()
	if err := c.Audit(ctx, ch, rule); err != nil {
		return nil, "", err
	}
	return c.access.TestScript(ctx, ch.TenantID, rule, s, in)
}

func simulationError(err error) error {
	switch {
	case errors.Is(err, ruleengine.ErrBudget):
		return ErrBudget
	case errors.Is(err, ruleengine.ErrInvalid):
		return invalid("试跑材料缺失或类型不合法")
	default:
		return err
	}
}

func (c *Catalog) validateSelected(
	ctx context.Context,
	p Publish,
	r Rule,
	bs []Binding,
) ([]ruleengine.Diagnostic, error) {
	// 用户的 validate 权限由方法鉴权负责。运维命令审批在预览和正式发布时单独强核。
	needed := slices.DeleteFunc(permissions(r.Draft, bs, ""), func(v string) bool { return v == "rule:rule:publish" })
	if len(needed) > 0 {
		_, err := c.grant(ctx, p.TenantID, Check{Grant: workflow.Grant{
			AuthorizerID: p.ID, PrincipalType: p.Type, Permissions: needed,
		}})
		if err != nil {
			return nil, err
		}
	}
	v, err := c.load(ctx, p.TenantID, needsScope(r, bs), true)
	if err != nil {
		return nil, err
	}
	spec, err := c.resolvePlan(ctx, v, r, bs, true)
	if err != nil {
		return nil, err
	}
	plan, ds := compile(ctx, r.ID, spec, 1)
	if len(ds) > 0 {
		return ds, nil
	}
	for i := range bs {
		b := &bs[i]
		if _, errs := plan.bind(b.Selector, ""); len(errs) > 0 {
			return errs, nil
		}
		for _, device := range slices.Sorted(maps.Keys(b.Selector.Overrides)) {
			if _, errs := plan.bind(b.Selector, device); len(errs) > 0 {
				return errs, nil
			}
		}
	}
	return nil, checkBudget(v, candidate{
		rule: r, bindings: bs, spec: spec, plan: plan, Preview: Preview{Cost: plan.main.Cost()},
	})
}
