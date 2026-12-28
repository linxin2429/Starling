package biz

import (
	"context"
	"slices"
)

// 静默不含公开的策略规范。持久化所引用活动修订的类型，供后续鉴权和列表分页使用。
func (e *Engine) silenceTarget(ctx context.Context, r *Resource, op *Edit) error {
	if !IsID(r.Quiet.PolicyID) {
		return ErrPolicy
	}
	p, err := e.resource(ctx, r.TenantID, Policy, r.Quiet.PolicyID)
	if err != nil {
		return err
	}
	if p.Deleted || p.Stopped() || p.Active == 0 {
		return ErrInUse
	}
	release, err := e.release(ctx, p.TenantID, Policy, p.ID, p.Active)
	if err != nil {
		return err
	}
	op.target = &release
	r.Spec = Spec{Kind: release.Definition.Spec.Kind}
	r.Quiet.PolicyRevision = release.Revision
	return nil
}

func (op Edit) permissions(r Resource) []string {
	if op.target == nil || len(r.Quiet.DeviceIDs) == 0 {
		return nil
	}
	out := []string{"device:device:read"}
	if op.target.Definition.Spec.GroupID != "" {
		out = append(out, "device:deviceGroup:read")
	}
	return out
}

func (e *Engine) verifyEdit(ctx context.Context, r Resource, op Edit, scope Scope) error {
	if err := r.ValidateDraft(e.Config.OverrideLimit); err != nil {
		return err
	}
	if op.target == nil || len(r.Quiet.DeviceIDs) == 0 {
		return nil
	}
	spec := op.target.Definition.Spec
	if spec.Kind == Platform || !containsAll(spec.DeviceIDs, r.Quiet.DeviceIDs) {
		return ErrPolicy
	}
	return e.Peers.VerifySilence(ctx, r.TenantID, scope, spec, r.Quiet.DeviceIDs)
}

func silencePolicies(previous, current string) []string {
	ids := []string{current}
	if previous != "" && previous != current {
		ids = append(ids, previous)
		slices.Sort(ids)
	}
	return ids
}

// 先按固定次序锁定迁出和迁入的策略，防止旧快照在另一修订上生效。
func (e *Engine) lockSilence(ctx context.Context, r Resource, op Edit) error {
	for _, id := range silencePolicies(op.oldPolicy, r.Quiet.PolicyID) {
		p, err := e.Store.Resource(ctx, Policy, id, Exclusive)
		if err != nil {
			return err
		}
		if id != r.Quiet.PolicyID || op.Delete {
			continue
		}
		if p.Stopped() || p.Deleted || p.Active != r.Quiet.PolicyRevision {
			return ErrConflict
		}
	}
	return nil
}

func (e *Engine) wakeSilence(ctx context.Context, previous, current string) error {
	for _, id := range silencePolicies(previous, current) {
		if err := e.recheck(ctx, id); err != nil {
			return err
		}
	}
	return nil
}
