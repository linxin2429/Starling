package biz

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func classification(err error) string {
	if err == nil {
		return ""
	}
	return errorx.ReasonOf(err)
}

func (e *Engine) synchronize(ctx context.Context, w Work) error {
	v, err := e.release(ctx, w.TenantID, Policy, w.TargetID, w.Version)
	if err != nil {
		return err
	}
	if !v.Disable && !e.enabled(w.TenantID) {
		return e.deferTo(ctx, w, e.now().Add(time.Minute))
	}
	if v.Status == Handover {
		return e.handoff(ctx, w, v)
	}
	if v.Status != Preparing {
		return e.deferTo(ctx, w, time.Time{})
	}
	r, err := e.resource(ctx, w.TenantID, Policy, w.TargetID)
	if err != nil {
		return err
	}
	if r.Desired != v.Revision {
		return e.deferTo(ctx, w, time.Time{})
	}
	b, err := e.confirmBinding(ctx, v, w.Attempt)
	if err != nil {
		return err
	}
	if b.PolicyID != v.ResourceID || b.Revision != v.Revision || b.Expected != v.Revision {
		return ErrSignal
	}
	if b.State == "PENDING" || b.EffectiveAt.After(e.now()) {
		return e.deferTo(ctx, w, e.now().Add(2*time.Second))
	}
	if err := v.acceptBinding(b); err != nil {
		return err
	}
	return e.persistBinding(ctx, w, v)
}

func (e *Engine) confirmBinding(ctx context.Context, v Release, attempt int) (Binding, error) {
	if attempt > 1 {
		b, err := e.Peers.Manage(ctx, v, true)
		if err == nil || !errorx.IsCode(err, errorx.CodeNotFound) {
			return b, err
		}
	}
	if !v.Disable {
		if _, err := e.authorize(ctx, v.TenantID, v.Grant); err != nil {
			if !errorx.IsCode(err, errorx.CodePermissionDenied) {
				return Binding{}, err
			}
			return rejected(v), nil
		}
	}
	b, err := e.Peers.Manage(ctx, v, false)
	if !v.Disable && (errorx.IsCode(err, errorx.CodePermissionDenied) ||
		errorx.IsCode(err, errorx.CodeInvalidArgument)) {
		return rejected(v), nil
	}
	return b, err
}

func rejected(v Release) Binding {
	return Binding{
		PolicyID: v.ResourceID, Revision: v.Revision, Active: v.Previous,
		Expected: v.Revision, State: Failed,
	}
}

func (b Binding) activates(rev int64) bool {
	return b.Active == rev && !b.EffectiveAt.IsZero() && IsID(b.BindingID) && IsID(b.VersionID) && IsID(b.ReleaseID)
}

func (v *Release) acceptBinding(b Binding) error {
	switch b.State {
	case Failed:
		if v.Disable || b.Active != v.Previous {
			return ErrState
		}
		v.Status = Failed
	case Active:
		if v.Disable || !b.activates(v.Revision) {
			return ErrSignal
		}
		v.BindingID, v.VersionID, v.ReleaseID = b.BindingID, b.VersionID, b.ReleaseID
		v.EffectiveAt, v.Status = b.EffectiveAt, Active
		if v.Previous > 0 {
			v.Status = Handover
		}
	case Disabled:
		if !v.Disable || b.Active != 0 {
			return ErrSignal
		}
		v.Status, v.EffectiveAt = Disabled, b.EffectiveAt
	default:
		return ErrSignal
	}
	return nil
}

func (e *Engine) persistBinding(ctx context.Context, w Work, v Release) error {
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		r, err := e.Store.Resource(ctx, Policy, w.TargetID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		if r.Desired != v.Revision || r.Deleted {
			return time.Time{}, nil
		}
		if err := e.activate(ctx, &r, &v); err != nil {
			return time.Time{}, err
		}
		if v.Status == Handover {
			return time.Time{}, e.schedule(ctx, HandoffSync, v.ResourceID, v.Revision, e.now())
		}
		return time.Time{}, nil
	})
}

func (e *Engine) activate(ctx context.Context, r *Resource, v *Release) error {
	r.Status = v.Status
	switch v.Status {
	case Active:
		r.Active, r.BindingID, r.VersionID, r.EffectiveAt = v.Revision, v.BindingID, v.VersionID, v.EffectiveAt
		if err := e.schedule(ctx, CheckActive, r.ID, r.Active, e.now()); err != nil {
			return err
		}
	case Failed:
		r.Diagnostic = "MANAGED_RULE_REJECTED"
	case Disabled:
		r.BindingID, r.VersionID = "", ""
	}
	r.Revision++
	r.UpdatedAt = maxTime(r.UpdatedAt, e.now())
	a := Audit{
		Command: auditCommand(r.TenantID, "policy", "synchronize", r.ID), State: r.Status, Revision: v.Revision,
		Reason: r.Diagnostic,
	}
	if err := e.Store.SaveRelease(ctx, *v, a.Actor, false); err != nil {
		return err
	}
	if err := e.Store.SaveResource(ctx, *r, a.Actor, false); err != nil {
		return err
	}
	if err := e.Store.AwakenSignals(ctx, r.ID, e.now()); err != nil {
		return err
	}
	return e.Store.RecordAudit(ctx, a)
}

func (e *Engine) handoff(ctx context.Context, w Work, v Release) error {
	if v.Sealed {
		return e.finishHandoff(ctx, w, v)
	}
	page, err := e.Peers.Fences(ctx, v)
	if err != nil {
		return err
	}
	if page.Previous != v.Previous || page.Token != "" && page.Token == v.PageToken {
		return ErrSignal
	}
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		p, err := e.Store.Resource(ctx, Policy, v.ResourceID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		if p.Desired != v.Revision || p.Status != Handover {
			return time.Time{}, nil
		}
		for idx := range page.Fences {
			f := page.Fences[idx]
			if err := e.recordFence(ctx, v, f); err != nil {
				return time.Time{}, err
			}
		}
		v.PageToken, v.Sealed = page.Token, page.Token == ""
		if err := e.Store.SaveRelease(ctx, v, "system:alarm", false); err != nil {
			return time.Time{}, err
		}
		return e.now(), nil
	})
}

func (e *Engine) recordFence(ctx context.Context, v Release, f Fence) error {
	if !f.Object.valid(v.TenantID) || f.Final < 0 || f.StateEpoch != "" && !IsID(f.StateEpoch) {
		return ErrSignal
	}
	tuple, err := Tuple(v.Definition.Spec.Dimensions, f.Values)
	if err != nil {
		return err
	}
	state, err := e.Store.LockKey(ctx, KeyState{
		PolicyID: v.ResourceID,
		Object:   f.Object, Tuple: tuple, Values: f.Values,
	})
	if err != nil {
		return err
	}
	cursor, err := e.Store.LockCursor(ctx, state.ID, v.Previous)
	if err != nil {
		return err
	}
	if f.Final < cursor.Next-1 {
		return ErrSignal
	}
	f.PolicyID, f.Previous, f.Next, f.KeyID = v.ResourceID, v.Previous, v.Revision, state.ID
	f.Done = !f.Compatible || cursor.Next == f.Final+1
	if err := e.Store.SaveFence(ctx, f); err != nil {
		return err
	}
	if !f.Compatible {
		return e.Store.SealCursor(ctx, cursor, f.Final, "INCOMPATIBLE")
	}
	if !f.Done {
		return e.schedule(ctx, Gap, cursor.ID, cursor.Revision, e.now())
	}
	return nil
}

func (e *Engine) finishHandoff(ctx context.Context, w Work, v Release) error {
	return e.complete(ctx, w, func(ctx context.Context, _ *Work) (time.Time, error) {
		r, err := e.Store.Resource(ctx, Policy, v.ResourceID, Exclusive)
		if err != nil {
			return time.Time{}, err
		}
		if r.Desired != v.Revision || r.Status != Handover {
			return time.Time{}, nil
		}
		ok, err := e.Store.AllFenced(ctx, v)
		if err != nil {
			return time.Time{}, err
		}
		if !ok {
			return e.now().Add(e.Config.GapTimeout), nil
		}
		v.Status = Active
		return time.Time{}, e.activate(ctx, &r, &v)
	})
}
