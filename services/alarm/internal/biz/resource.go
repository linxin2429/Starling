package biz

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Lock 表示当前租户事务内对单行的锁要求。
type Lock int8

// 业务时序要求按策略、活动键、序列、实例的顺序加锁。
const (
	Unlocked Lock = iota
	Shared
	Exclusive
)

// Page 仅返回已应用租户和可见性范围的总数及结果。
type Page[T any] struct {
	Rows  []T
	Total int64
}

// Configs 把草稿和不可变修订分别存放。仅调用明确的发布动作才写入修订。
type Configs interface {
	Resource(ctx context.Context, kind ResourceKind, id string, lock Lock) (Resource, error)
	Resources(ctx context.Context, kind ResourceKind, q listing.Query, security bool) (Page[Resource], error)
	SaveResource(ctx context.Context, r Resource, actor string, create bool) error
	CheckReferences(ctx context.Context, r Resource) error
	Release(ctx context.Context, kind ResourceKind, id string, revision int64) (Release, error)
	SaveRelease(ctx context.Context, release Release, actor string, create bool) error
	AtSchedule(ctx context.Context, id string, at time.Time) (Release, error)
	AdjustUsage(ctx context.Context, kind string, delta, limit int) error
	ActiveCount(ctx context.Context, id string) (int64, error)
}

// Edit 描述一次草稿变动，update 函数只能修改允许的字段。
type Edit struct {
	oldPolicy      string
	oldSecurity    bool
	target         *Release
	Kind           ResourceKind
	Expected       int64
	Update         func(*Definition) error
	Create, Delete bool
}

func (e *Engine) configAccess(ctx context.Context, c Command, security bool, extra ...string) (Scope, error) {
	p, err := User(ctx)
	if err != nil || p.TenantID != c.TenantID || c.Actor != Actor(ctx) {
		return Scope{}, ErrDenied
	}
	perms := append([]string{c.Permission}, extra...)
	if security {
		perms = append(perms, "alarm:security:read")
	}
	scope, err := e.current(ctx, perms...)
	if err != nil {
		return Scope{}, err
	}
	if scope.DataScope != principal.ScopeAll {
		return Scope{}, ErrDenied
	}
	return scope, nil
}

func (e *Engine) resource(ctx context.Context, tenant string, kind ResourceKind, id string) (Resource, error) {
	return e.read(ctx, tenant, func(ctx context.Context) (Resource, error) {
		return e.Store.Resource(ctx, kind, id, Unlocked)
	})
}

// GetConfig 不能读取已撤销的配置。安全来源额外要求安全授权。
func (e *Engine) GetConfig(ctx context.Context, c Command, kind ResourceKind) (Resource, error) {
	r, err := e.resource(ctx, c.TenantID, kind, c.ID)
	if err != nil {
		return Resource{}, err
	}
	if r.Deleted {
		return Resource{}, ErrNotFound
	}
	if _, err = e.configAccess(ctx, c, r.Spec.Kind == Platform); err != nil {
		return Resource{}, err
	}
	return r, nil
}

// ConfigList 无安全授权时从分页和总数中剔除所有平台策略。
func (e *Engine) ConfigList(ctx context.Context, c Command, kind ResourceKind, q listing.Query,
) (Page[Resource], error) {
	if _, err := e.configAccess(ctx, c, false); err != nil {
		return Page[Resource]{}, err
	}
	security := false
	if kind == Policy || kind == Silence {
		_, err := e.configAccess(ctx, c, true)
		security = err == nil
	}
	return e.read(ctx, c.TenantID, func(ctx context.Context) (Page[Resource], error) {
		return e.Store.Resources(ctx, kind, q, security)
	})
}

// EditConfig 所有用户变动以 etag 防丢失更新。删除保留墓碑用于辨认幂等重试。
func (e *Engine) EditConfig(ctx context.Context, c Command, op Edit) (Resource, error) {
	r, err := e.prepareEdit(ctx, c, &op)
	if err != nil {
		return Resource{}, err
	}
	security := op.oldSecurity || r.Spec.Kind == Platform
	scope, err := e.configAccess(ctx, c, security, op.permissions(r)...)
	if err != nil {
		return Resource{}, err
	}
	if v, ok, err := e.replay[Resource](ctx, c); ok || err != nil {
		if err == nil && v.Spec.Kind == Platform && !security {
			// 同一静默后来可能转移至普通策略，历史响应仍含原安全策略引用。
			if _, err := e.configAccess(ctx, c, true); err != nil {
				return Resource{}, err
			}
		}
		return v, err
	}
	if !op.Delete && r.Kind == Silence && !e.enabled(c.TenantID) {
		return Resource{}, ErrState
	}
	if !op.Delete {
		if err := e.verifyEdit(ctx, r, op, scope); err != nil {
			return Resource{}, err
		}
	}
	return e.write(ctx, c, func(ctx context.Context, a *Audit) (Resource, error) {
		return e.commitEdit(ctx, r, op, scope, a)
	})
}

func (e *Engine) reviseDraft(ctx context.Context, r Resource, op Edit) (Resource, error) {
	current, err := e.Store.Resource(ctx, r.Kind, r.ID, Exclusive)
	if err != nil {
		return Resource{}, err
	}
	if op.Delete && current.Deleted {
		return current, nil
	}
	if op.Expected != current.Revision || current.Deleted {
		return Resource{}, ErrConflict
	}
	current.Definition = r.Definition
	return current, nil
}

func (e *Engine) prepareEdit(ctx context.Context, c Command, op *Edit) (Resource, error) {
	at := e.now()
	r := Resource{ID: newID(at), TenantID: c.TenantID, Kind: op.Kind, Status: Draft, CreatedAt: at}
	if !op.Create {
		current, err := e.resource(ctx, c.TenantID, op.Kind, c.ID)
		if err != nil {
			return Resource{}, err
		}
		if current.Deleted && !op.Delete {
			return Resource{}, ErrNotFound
		}
		r = current
	}
	op.oldPolicy, op.oldSecurity = r.Quiet.PolicyID, r.Spec.Kind == Platform
	if !op.Delete {
		if err := op.Update(&r.Definition); err != nil {
			return Resource{}, err
		}
	}
	if r.Kind == Silence && !op.Delete {
		err := e.silenceTarget(ctx, &r, op)
		return r, err
	}
	if op.oldSecurity && r.Spec.Kind != Platform {
		return Resource{}, ErrPolicy
	}
	if op.Create && op.Kind == Policy && r.Storm != nil && *r.Storm == (Storm{}) {
		r.Storm = new(e.Config.Storm)
	}
	return r, nil
}

func (e *Engine) checkEdit(ctx context.Context, r Resource, op Edit) error {
	if r.Kind == Policy {
		if op.Create {
			if err := e.Store.AdjustUsage(ctx, "policies", 1, e.Config.PolicyLimit); err != nil {
				return err
			}
		}
		if op.Delete {
			if r.Active != 0 || r.Status == Preparing || r.Status == Handover {
				return ErrInUse
			}
			if err := e.Store.AdjustUsage(ctx, "policies", -1, e.Config.PolicyLimit); err != nil {
				return err
			}
		}
	}
	if r.Kind == Silence {
		return e.lockSilence(ctx, r, op)
	}
	if op.Delete {
		return e.Store.CheckReferences(ctx, r)
	}
	return nil
}

// Overrides 可以精确回看某一已发布版本，也可读取草稿。
func (e *Engine) Overrides(ctx context.Context, c Command, version int64) ([]Override, error) {
	r, err := e.GetConfig(ctx, c, Policy)
	if err != nil {
		return nil, err
	}
	if version == 0 {
		return r.Spec.Overrides, nil
	}
	v, err := e.release(ctx, c.TenantID, Policy, c.ID, version)
	if err != nil {
		return nil, err
	}
	return v.Definition.Spec.Overrides, nil
}

func (e *Engine) release(ctx context.Context, tenant string, kind ResourceKind, id string, revision int64,
) (Release, error) {
	return e.read(ctx, tenant, func(ctx context.Context) (Release, error) {
		return e.Store.Release(ctx, kind, id, revision)
	})
}

// OnDuty 按发生时刻选择当时生效的唯一排班修订，空列表代表确实无人。
func (e *Engine) OnDuty(ctx context.Context, tenant, id string, at time.Time) ([]string, int64, error) {
	if at.After(e.now()) || at.Before(e.now().Add(-90*24*time.Hour)) {
		return nil, 0, ErrHistory
	}
	release, err := e.read(ctx, tenant, func(ctx context.Context) (Release, error) {
		return e.Store.AtSchedule(ctx, id, at)
	})
	if err != nil {
		return nil, 0, err
	}
	cal, err := release.Definition.Roster.Compile()
	if err != nil {
		return nil, 0, err
	}
	return slices.Clone(cal.At(at)), release.Revision, nil
}

// PreviewSchedule 只预览未来班次，审计不包含当班用户清单。
func (e *Engine) PreviewSchedule(ctx context.Context, c Command, start, end time.Time) ([]Period, error) {
	r, err := e.GetConfig(ctx, c, OnCall)
	if err != nil {
		return nil, err
	}
	cal, err := r.Roster.Compile()
	if err != nil {
		return nil, err
	}
	periods, err := cal.Preview(e.now(), start, end)
	if err != nil {
		return nil, err
	}
	return e.write(ctx, c, func(_ context.Context, a *Audit) ([]Period, error) {
		a.Count, a.Revision = int64(len(periods)), r.Revision
		return periods, nil
	})
}

func (e *Engine) commitEdit(ctx context.Context, r Resource, op Edit, scope Scope, a *Audit) (Resource, error) {
	if !scope.valid(e.now()) {
		return Resource{}, ErrDenied
	}
	if !op.Create {
		current, err := e.reviseDraft(ctx, r, op)
		if err != nil || current.Deleted {
			return current, err
		}
		r = current
	}
	r.Revision++
	if r.Kind == Silence {
		r.Quiet.ID, r.Quiet.Revision = r.ID, r.Revision
	}
	r.UpdatedAt = maxTime(e.now(), r.UpdatedAt)
	r.Deleted = op.Delete
	if err := e.checkEdit(ctx, r, op); err != nil {
		return Resource{}, err
	}
	if err := e.Store.SaveResource(ctx, r, a.Actor, op.Create); err != nil {
		return Resource{}, err
	}
	if r.Kind == Silence {
		if err := e.wakeSilence(ctx, op.oldPolicy, r.Quiet.PolicyID); err != nil {
			return Resource{}, err
		}
	}
	a.ID, a.Revision, a.State = r.ID, r.Revision, r.Status
	return r, nil
}
