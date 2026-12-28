package catalog

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// RefreshActor 为当前数据范围补齐组织树版本。调用方仍必须先通过方法权限校验。
func (c *Catalog) RefreshActor(ctx context.Context, a Actor, permission string) (Actor, error) {
	if !a.Direct {
		return Actor{}, ErrDenied
	}
	g, err := c.grant(ctx, a.TenantID, Check{
		Grant:     workflow.Grant{AuthorizerID: a.ID, PrincipalType: a.Type, Permissions: []string{permission}},
		AccessKey: a.AccessKey, AppRevision: a.AppRevision,
	})
	if err != nil {
		return Actor{}, err
	}
	if a.Scope != g.DataScope || !slices.Equal(a.Departments, g.DepartmentIDs) {
		return Actor{}, ErrDenied
	}
	a.OrgTreeVersion = g.OrgTreeVersion
	return a, nil
}

// Diagnostics 对每次读取重做设备可见性校验；跟踪原文永不出现在列表。
func (c *Catalog) Diagnostics(ctx context.Context, q Query) ([]Diagnostic, error) {
	if _, err := c.GetRule(ctx, q.Actor, q.RuleID); err != nil {
		return nil, err
	}
	return filtered(ctx, q, c.store.Diagnostics, func(ctx context.Context, d Diagnostic) (bool, error) {
		return true, c.allVisible(ctx, q.Actor, []string{d.DeviceID})
	})
}

// StartDiagnostic 对当前版本、绑定和指定设备同时核验，不接受宽泛的诊断范围。
func (c *Catalog) StartDiagnostic(
	ctx context.Context,
	ch Change,
	d Diagnostic,
	ttl time.Duration,
) (Diagnostic, error) {
	if ttl <= 0 || ttl > 10*time.Minute || d.MaxRecords <= 0 || d.MaxRecords > 1000 {
		return Diagnostic{}, ErrBudget
	}
	if _, err := c.GetRule(ctx, ch.Actor, d.RuleID); err != nil {
		return Diagnostic{}, err
	}
	if err := c.allVisible(ctx, ch.Actor, []string{d.DeviceID}); err != nil {
		return Diagnostic{}, err
	}
	if out, ok, err := replay[Diagnostic](ctx, c, ch); err != nil || ok {
		return out, err
	}
	rows, err := c.Select(ctx, workflow.Selection{
		TenantID:  ch.TenantID,
		At:        c.now(),
		RuleID:    d.RuleID,
		BindingID: d.BindingID,
		DeviceID:  d.DeviceID,
		VersionID: d.VersionID,
	})
	if err != nil {
		return Diagnostic{}, err
	}
	if len(rows) != 1 || rows[0].PolicyID != "" {
		return Diagnostic{}, ErrMissing
	}
	d.Stamp = stamp(ch.Actor, c.now())
	d.ExpiresAt = d.CreatedAt.Add(ttl)
	out, err := mutate(ctx, c, ch, func(ctx context.Context) (Diagnostic, string, error) {
		return d, d.ID, c.store.CreateDiagnostic(ctx, d)
	})
	if err == nil {
		c.Wake(ch.TenantID, 0)
	}
	return out, err
}

// StopDiagnostic 立即停止采样并从可查询范围撤下会话。
func (c *Catalog) StopDiagnostic(ctx context.Context, ch Change, rule, id string) error {
	if _, ok, err := replay[bool](ctx, c, ch); err != nil || ok {
		return err
	}
	d, err := one(c.Diagnostics(ctx, Query{Actor: ch.Actor, ID: id, RuleID: rule, Limit: 1}))
	if err != nil {
		return err
	}
	d.Updater = ch.ID
	_, err = mutate(ctx, c, ch, func(ctx context.Context) (bool, string, error) {
		return true, id, c.store.DeleteDiagnostic(ctx, d)
	})
	if err == nil {
		c.Wake(ch.TenantID, 0)
	}
	return err
}

func executionMissing() error { return errorx.NotFound("RULE_EXECUTION_NOT_FOUND", "执行不存在") }

// Executions 对非全量可见主体分批取设备候选，再按当前设备权限过滤，从不返回受限执行。
func (c *Catalog) Executions(ctx context.Context, a Actor, q workflow.Query) ([]workflow.ExecutionView, error) {
	q.All, q.TenantID = a.All, a.TenantID
	if a.All {
		return c.runtime.ListExecutions(ctx, q)
	}
	if q.ObjectID != "" {
		ids, err := c.access.Visible(ctx, a, []string{q.ObjectID})
		if err != nil {
			return nil, err
		}
		q.DeviceIDs = ids
		return c.runtime.ListExecutions(ctx, q)
	}
	requested := q.Limit
	var out []workflow.ExecutionView
	for len(out) < requested {
		q.All, q.Limit = true, 101
		candidates, err := c.runtime.ListExecutions(ctx, q)
		if err != nil {
			return nil, err
		}
		out, err = c.appendExecutions(ctx, a, candidates, out, requested)
		if err != nil {
			return nil, err
		}
		if len(candidates) < q.Limit {
			break
		}
		q.AfterID = candidates[len(candidates)-1].ID
	}
	return out, nil
}

func (c *Catalog) appendExecutions(ctx context.Context, a Actor, candidates, out []workflow.ExecutionView,
	requested int,
) ([]workflow.ExecutionView, error) {
	keys := make(map[string]bool)
	for vIndex := range candidates {
		v := &candidates[vIndex]
		if !v.Restricted && v.ObjectType == "DEVICE" {
			keys[v.ObjectID] = true
		}
	}
	if len(keys) > 0 {
		ids, err := c.access.Visible(ctx, a, slices.Sorted(maps.Keys(keys)))
		if err != nil {
			return nil, err
		}
		for vIndex := range candidates {
			v := &candidates[vIndex]
			if !v.Restricted && v.ObjectType == "DEVICE" && slices.Contains(ids, v.ObjectID) {
				out = append(out, *v)
			}
			if len(out) == requested {
				break
			}
		}
	}
	return out, nil
}

// Execution 用与列表相同的可见规则读取单项。
func (c *Catalog) Execution(ctx context.Context, a Actor, id string) (workflow.ExecutionView, error) {
	rows, err := c.Executions(ctx, a, workflow.Query{ExecutionID: id, Limit: 1})
	if err != nil {
		return workflow.ExecutionView{}, err
	}
	if len(rows) != 1 {
		return workflow.ExecutionView{}, executionMissing()
	}
	return rows[0], nil
}

// Actions 先验证父资源，避免不同规则之间拼接标识。
func (c *Catalog) Actions(ctx context.Context, a Actor, q workflow.Query) ([]workflow.ActionView, error) {
	parent, err := c.Execution(ctx, a, q.ExecutionID)
	if err != nil {
		return nil, err
	}
	q.All, q.TenantID = a.All, a.TenantID
	if !a.All {
		q.DeviceIDs = []string{parent.ObjectID}
	}
	return c.runtime.ListActions(ctx, q)
}

// Waits 仅返回所属规则和绑定下的状态等待与延迟动作。
func (c *Catalog) Waits(ctx context.Context, a Actor, q workflow.Query) ([]workflow.WaitView, error) {
	b, err := c.GetBinding(ctx, a, q.RuleID, q.BindingID)
	if err != nil {
		return nil, err
	}
	q.All, q.TenantID = a.All, a.TenantID
	if !a.All {
		q.DeviceIDs = b.Selector.Devices
	}
	return c.runtime.ListWaits(ctx, q)
}

// Retry 核实人工发起者本次授权，执行端还会重新验证原动作和不确定结果。
func (c *Catalog) Retry(ctx context.Context, ch Change, execution, action string) (workflow.ActionView, error) {
	var zero workflow.ActionView
	if err := persistable(ch.Actor); err != nil {
		return zero, err
	}
	current, err := c.runtime.GetAction(
		ctx,
		workflow.Query{TenantID: ch.TenantID, All: true, ExecutionID: execution, ActionID: action},
	)
	if err != nil {
		return zero, err
	}
	kind := ruleengine.ActionKind(current.Kind)
	if !c.allowed(ch.TenantID, externalKind(kind)) {
		return zero, ErrDenied
	}
	if kind == ruleengine.ManagedSignal {
		return zero, ErrManaged
	}
	required := map[string]bool{"rule:action:retry": true}
	actionPermissions(required, kind)
	if _, err := c.direct(ctx, ch.Actor, slices.Sorted(maps.Keys(required))); err != nil {
		return zero, err
	}
	return c.runtime.RetryAction(ctx, workflow.RetryRequest{
		TenantID: ch.TenantID, ExecutionID: execution, ActionID: action,
		RequestID: ch.RequestID, ExpectedRevision: ch.Expected, ActorID: ch.ID, Reason: ch.Reason,
	})
}

// Recompute 仅引用原聚合定义和原计划点；数据访问与更正任务使用独立的本次强授权。
func (c *Catalog) Recompute(ctx context.Context, ch Change, rule, binding, occurrence string) (Task, error) {
	if !c.allowed(ch.TenantID, false) {
		return Task{}, ErrDenied
	}
	if _, err := c.GetBinding(ctx, ch.Actor, rule, binding); err != nil {
		return Task{}, err
	}
	g, err := c.direct(
		ctx,
		ch.Actor,
		[]string{
			"data:property:read",
			"device:device:read",
			"product:thingModel:read",
			"rule:rule:recomputeAggregate",
		},
	)
	if err != nil {
		return Task{}, err
	}
	id, err := c.runtime.Recompute(ctx, workflow.RecomputeRequest{
		TenantID: ch.TenantID, RuleID: rule, BindingID: binding, OccurrenceID: occurrence, ActorID: ch.ID,
		RequestID: ch.RequestID, ExpectedRevision: ch.Expected, Grant: g, Reason: ch.Reason,
	})
	if err != nil {
		return Task{}, err
	}
	return one(c.Tasks(ctx, Query{Actor: ch.Actor, ID: id, Limit: 1}, "recompute"))
}

// Differences 更正明细限直接发起人且须仍有全量范围。
func (c *Catalog) Differences(ctx context.Context, q Query) ([]workflow.Difference, error) {
	if err := persistable(q.Actor); err != nil {
		return nil, err
	}
	if _, err := one(c.Tasks(ctx, Query{Actor: q.Actor, ID: q.ID, Limit: 1}, "recompute")); err != nil {
		return nil, err
	}
	return c.runtime.ListDifferences(ctx, q.TenantID, q.ID, q.Actor.ID, q.AfterID, q.Limit)
}
