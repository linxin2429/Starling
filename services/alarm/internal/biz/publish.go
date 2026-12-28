package biz

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"strconv"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Publication 表示发布、按历史修订重发或立即阻断。
type Publication struct {
	Kind               ResourceKind
	Expected, Rollback int64
	Disable            bool
}

// Impact 仅提供可见对象的统计和脱敏诊断。
type Impact struct {
	Objects, Active, Reset int64
	Diagnostics            []string
	Truncated              bool
	Snapshot               time.Time
}

func (i *Impact) population(c Population) {
	i.Objects = c.Objects
	if c.DifferentProduct > 0 {
		i.Diagnostics = append(i.Diagnostics, "EXCLUDED_PRODUCT="+strconv.FormatInt(c.DifferentProduct, 10))
	}
	if c.Disabled > 0 {
		i.Diagnostics = append(i.Diagnostics, "EXCLUDED_DISABLED="+strconv.FormatInt(c.Disabled, 10))
	}
}

type plan struct {
	input   Resource
	version Release
	scope   Scope
	impact  Impact
}

// Publish 先在事务外验证全部引用和授权，再以 etag 和本地外部快照的版本锁定提交。
func (e *Engine) Publish(ctx context.Context, c Command, req Publication) (Resource, error) {
	r, err := e.GetConfig(ctx, c, req.Kind)
	if err != nil {
		return Resource{}, err
	}
	if v, ok, err := e.replay[Resource](ctx, c); ok || err != nil {
		return v, err
	}
	if (!e.Config.Publish || !e.enabled(c.TenantID)) && !req.Disable {
		return Resource{}, ErrState
	}
	if r.Revision != req.Expected {
		return Resource{}, ErrConflict
	}
	if !req.Disable && (r.Status == Preparing || r.Status == Handover) {
		return Resource{}, ErrInUse
	}
	p, err := e.plan(ctx, r, req, c.Permission)
	if err != nil {
		return Resource{}, err
	}
	return e.write(ctx, c, func(ctx context.Context, a *Audit) (Resource, error) {
		return e.commitPublication(ctx, a, p)
	})
}

func (e *Engine) plan(ctx context.Context, r Resource, req Publication, permission string) (plan, error) {
	now := e.now()
	p := plan{input: r, impact: Impact{Snapshot: now}}
	v := Release{
		ID: newID(now), TenantID: r.TenantID, ResourceID: r.ID, Kind: r.Kind, Revision: r.Desired + 1,
		Previous: r.Active, Disable: req.Disable, RequestID: uuid.NewV4().String(), Definition: r.Definition,
	}
	var err error
	if req.Disable {
		p.scope, err = e.block(ctx, r, &v, permission)
	} else {
		if err := e.definition(ctx, &v, req.Rollback); err != nil {
			return p, err
		}
		var count Population
		p.scope, count, err = e.verify(ctx, &v, permission)
		p.impact.population(count)
	}
	if err != nil {
		return p, err
	}
	v.Digest, err = Digest(v.Definition)
	if err != nil {
		return p, err
	}
	p.version = v
	if r.Kind == Policy && !req.Disable {
		if err := e.estimate(ctx, &p); err != nil {
			return p, err
		}
	}
	if p.scope.refreshDue(e.now()) {
		// 物模型和路由验证可能跨越一次租约，只有原始代次仍有效时才允许继续。
		p.scope, err = e.authorize(ctx, v.TenantID, v.Grant)
	}
	return p, err
}

func (e *Engine) block(ctx context.Context, r Resource, v *Release, permission string) (Scope, error) {
	if r.Kind != Policy || r.Desired == 0 || r.Stopped() {
		return Scope{}, ErrState
	}
	prev, err := e.release(ctx, r.TenantID, r.Kind, r.ID, r.Desired)
	if err != nil {
		return Scope{}, err
	}
	v.Definition = prev.Definition
	actor, err := e.current(ctx, permission)
	if err != nil {
		return Scope{}, err
	}
	if actor.DataScope != principal.ScopeAll {
		return Scope{}, ErrDenied
	}
	v.Grant = actor.Grant
	v.Grant.ID = newID(e.now())
	return actor, nil
}

func (e *Engine) definition(ctx context.Context, v *Release, version int64) error {
	d := v.Definition
	if version > 0 {
		history, err := e.release(ctx, v.TenantID, Policy, v.ResourceID, version)
		if err != nil {
			return err
		}
		if history.Disable || history.Status != Active {
			return ErrHistory
		}
		v.Definition = history.Definition
		return nil
	}
	r := Resource{Definition: d, Kind: v.Kind}
	if err := r.ValidateDraft(e.Config.OverrideLimit); err != nil {
		return err
	}
	if v.Kind != Policy {
		return nil
	}
	var template *Definition
	if d.TemplateID != "" {
		source, err := e.release(ctx, v.TenantID, Template, d.TemplateID, d.TemplateRevision)
		if err != nil {
			return err
		}
		template = &source.Definition
	}
	def, err := d.Effective(template)
	if err != nil {
		return err
	}
	if def.Storm != nil {
		def.Storm.MaxMembers = e.Config.Storm.groupSize()
		if def.Storm.Threshold > def.Storm.MaxMembers {
			return ErrPolicy
		}
	}
	v.Definition = def
	return nil
}

func (e *Engine) verify(ctx context.Context, v *Release, permission string) (Scope, Population, error) {
	d := &v.Definition
	perms := []string{permission}
	if v.Kind == Policy {
		perms = d.Permissions()
	}
	if v.Kind == Template {
		perms = append(perms, "product:thingModel:read")
	}
	scope, err := e.current(ctx, perms...)
	if err != nil {
		return Scope{}, Population{}, err
	}
	if scope.DataScope != principal.ScopeAll {
		return Scope{}, Population{}, ErrDenied
	}
	scope.Grant.ID = newID(e.now())
	v.Grant = scope.Grant
	if v.Kind == OnCall {
		err = e.Peers.VerifyUsers(ctx, v.TenantID, d.Roster.Users())
		return scope, Population{}, err
	}
	count, err := e.Peers.VerifyDefinition(ctx, v.TenantID, scope, d.Spec)
	if err != nil {
		return Scope{}, Population{}, err
	}
	if d.Route.ID != "" {
		d.Route.Security = d.Spec.Kind == Platform
		d.Route, err = e.Peers.Route(ctx, v.TenantID, d.Route)
		if err != nil {
			return Scope{}, Population{}, err
		}
	}
	for index, step := range d.Escalations {
		step.Route.Security = d.Spec.Kind == Platform
		d.Escalations[index].Route, err = e.Peers.Route(ctx, v.TenantID, step.Route)
		if err != nil {
			return Scope{}, Population{}, err
		}
	}
	if d.Inhibition != nil {
		if err := e.checkParent(ctx, *v, scope); err != nil {
			return Scope{}, Population{}, err
		}
	}
	return scope, count, nil
}

func (e *Engine) checkParent(ctx context.Context, v Release, scope Scope) error {
	h := v.Definition.Inhibition
	if h.ParentPolicyID == v.ResourceID {
		return ErrPolicy
	}
	parent, err := e.resource(ctx, v.TenantID, Policy, h.ParentPolicyID)
	if err != nil {
		return err
	}
	if parent.Active == 0 || parent.Stopped() {
		return ErrPolicy
	}
	other, err := e.release(ctx, v.TenantID, Policy, parent.ID, parent.Active)
	if err != nil {
		return err
	}
	spec := other.Definition.Spec
	if spec.Kind != Offline || len(spec.Dimensions) > 0 || other.Definition.Inhibition != nil ||
		len(spec.DeviceIDs) > 0 && !slices.Contains(spec.DeviceIDs, h.ParentDeviceID) {
		return ErrPolicy
	}
	if !containsAll(v.Definition.Spec.DeviceIDs, h.ChildDeviceIDs) {
		return ErrPolicy
	}
	expected := append(slices.Clone(h.ChildDeviceIDs), h.ParentDeviceID)
	actual, err := e.Peers.Visible(ctx, v.TenantID, scope, expected)
	if err != nil {
		return err
	}
	if !slices.Equal(sortedIDs(expected), sortedIDs(actual)) {
		return ErrPolicy
	}
	return nil
}

func containsAll(ids, children []string) bool {
	if len(ids) == 0 {
		return true
	}
	for _, id := range children {
		if !slices.Contains(ids, id) {
			return false
		}
	}
	return true
}

func (e *Engine) estimate(ctx context.Context, p *plan) error {
	r := p.input
	if r.Desired == 0 {
		return nil
	}
	revision := r.Active
	if revision == 0 {
		revision = r.Desired
	}
	old, err := e.release(ctx, r.TenantID, Policy, r.ID, revision)
	if err != nil {
		return err
	}
	spec := p.version.Definition.Spec
	if !compatibleSource(old.Definition.Spec, spec) {
		return ErrPolicy
	}
	if !bytes.Equal(old.Digest, p.version.Digest) {
		p.impact.Reset = resetCount(old.Definition.Spec, spec, p.impact.Objects)
		if p.impact.Reset > 0 {
			p.impact.Diagnostics = append(p.impact.Diagnostics, "WAIT_RESET")
		}
		if old.Definition.Route != p.version.Definition.Route {
			p.impact.Diagnostics = append(p.impact.Diagnostics, "ROUTE_CHANGED")
		}
	}
	p.impact.Active, err = e.read(ctx, r.TenantID, func(ctx context.Context) (int64, error) {
		return e.Store.ActiveCount(ctx, r.ID)
	})
	return err
}

func compatibleSource(a, b Spec) bool {
	return a.Kind == b.Kind && a.Identifier == b.Identifier && a.ProductID == b.ProductID &&
		a.Unit == b.Unit && reflect.DeepEqual(a.Dimensions, b.Dimensions) && reflect.DeepEqual(a.Platform, b.Platform)
}

func resetCount(a, b Spec, objects int64) int64 {
	old, next := a.Overrides, b.Overrides
	a.Overrides, b.Overrides = nil, nil
	if !reflect.DeepEqual(a, b) {
		return objects
	}
	changes := make(map[string]Parameters, len(old)+len(next))
	for _, v := range old {
		changes[v.DeviceID] = *v.Parameters
	}
	for _, v := range next {
		cur, ok := changes[v.DeviceID]
		if !ok {
			cur = a.Parameters
		}
		if reflect.DeepEqual(a.Parameters.Overlay(cur), b.Parameters.Overlay(*v.Parameters)) {
			delete(changes, v.DeviceID)
		} else {
			changes[v.DeviceID] = *v.Parameters
		}
	}
	return min(objects, int64(len(changes)))
}

func (p plan) matches(r Resource) bool {
	if r.Deleted || r.Revision != p.input.Revision || r.Desired != p.input.Desired || r.Active != p.version.Previous ||
		r.Status != p.input.Status {
		return false
	}
	return true
}

func (e *Engine) commitPublication(ctx context.Context, a *Audit, p plan) (Resource, error) {
	v := p.version
	r, err := e.Store.Resource(ctx, v.Kind, v.ResourceID, Exclusive)
	if err != nil {
		return Resource{}, err
	}
	if !p.matches(r) {
		return Resource{}, ErrConflict
	}
	now := e.now()
	if !p.scope.valid(now) {
		return Resource{}, ErrDenied
	}
	if !v.Disable {
		ref := r
		ref.Definition = v.Definition
		if err := e.Store.CheckReferences(ctx, ref); err != nil {
			return Resource{}, err
		}
	}
	r.Revision++
	r.UpdatedAt = maxTime(r.UpdatedAt, now)
	r.Desired, r.Diagnostic = v.Revision, ""
	r.Status, v.Status = Preparing, Preparing
	local := r.Kind != Policy || v.Definition.Spec.Kind == Scene
	if v.Disable {
		r.Status, r.Active = Disabled, 0
		r.EffectiveAt = now
		if err := e.Store.StopPolicy(ctx, r.ID, now); err != nil {
			return Resource{}, err
		}
	}
	if local {
		if !v.Disable {
			r.Active, r.Status = v.Revision, Active
		}
		r.EffectiveAt, v.EffectiveAt, v.Status = now, now, r.Status
	}
	if err := e.Store.SaveRelease(ctx, v, a.Actor, true); err != nil {
		return Resource{}, err
	}
	if err := e.Store.SaveResource(ctx, r, a.Actor, false); err != nil {
		return Resource{}, err
	}
	if err := e.followRelease(ctx, v, local, now); err != nil {
		return Resource{}, err
	}
	a.Revision, a.State, a.Count, a.Digest = v.Revision, r.Status, p.impact.Objects, v.Digest
	return r, nil
}

// Preview 检查依赖快照、覆盖差异和当前承接的活动实例，不输出不可见设备明细。
func (e *Engine) Preview(ctx context.Context, c Command) (Impact, error) {
	r, err := e.GetConfig(ctx, c, Policy)
	if err != nil {
		return Impact{}, err
	}
	p, err := e.plan(ctx, r, Publication{Kind: Policy}, c.Permission)
	if err != nil {
		switch errorx.CodeOf(err) {
		case errorx.CodePermissionDenied, errorx.CodeInvalidArgument, errorx.CodeFailedPrecondition:
			p.impact.Diagnostics = []string{errorx.ReasonOf(err)}
		default:
			return Impact{}, err
		}
	}
	return e.write(ctx, c, func(_ context.Context, a *Audit) (Impact, error) {
		a.Count, a.Revision = p.impact.Objects, r.Revision
		return p.impact, nil
	})
}

// Simulate 经过正式发布相同的依赖检查。仿真由 rule 的隔离端口完成。
func (e *Engine) Simulate(ctx context.Context, c Command, samples []Sample, end time.Time) (Simulation, error) {
	r, err := e.GetConfig(ctx, c, Policy)
	if err != nil {
		return Simulation{}, err
	}
	p, err := e.plan(ctx, r, Publication{Kind: Policy}, c.Permission)
	if err != nil {
		return Simulation{}, err
	}
	end, err = sampleWindow(samples, end, p.version.Definition.Spec)
	if err != nil {
		return Simulation{}, err
	}
	result := Simulation{Diagnostics: []string{"SCENE_MAPPING_VALID"}}
	if p.version.Definition.Spec.Kind != Scene {
		result, err = e.Peers.Simulate(ctx, p.version, samples, end)
		if err != nil {
			return Simulation{}, err
		}
	}
	return e.write(ctx, c, func(_ context.Context, a *Audit) (Simulation, error) {
		a.Count, a.Revision = int64(len(samples)), r.Revision
		return result, nil
	})
}

func (s Sample) identity(spec Spec) (string, bool) {
	if spec.Kind == Platform {
		if s.Platform == nil || !s.Platform.Valid() || !IsID(s.Platform.SubjectID) {
			return "", false
		}
		return s.Platform.SubjectID, true
	}
	ok := IsID(s.DeviceID) && (len(spec.DeviceIDs) == 0 || slices.Contains(spec.DeviceIDs, s.DeviceID))
	return s.DeviceID, ok
}

func sampleWindow(samples []Sample, end time.Time, spec Spec) (time.Time, error) {
	if len(samples) == 0 || len(samples) > 100 {
		return time.Time{}, ErrInvalid
	}
	unique := map[string]bool{}
	last := samples[0].ReceiveTime
	for i := range samples {
		s := &samples[i]
		if s.ReceiveTime.Before(last) || s.ReceiveTime.IsZero() || s.EventTime.IsZero() {
			return time.Time{}, ErrInvalid
		}
		last = s.ReceiveTime
		key, ok := s.identity(spec)
		if !ok {
			return time.Time{}, ErrInvalid
		}
		unique[key] = true
	}
	if end.IsZero() {
		end = last
	}
	if end.Before(last) || end.Sub(samples[0].ReceiveTime) > 24*time.Hour || len(unique) > 2 {
		return time.Time{}, ErrInvalid
	}
	return end, nil
}

// SceneTarget 仅暴露指定修订仍生效的显式场景目标。
func (e *Engine) SceneTarget(ctx context.Context, tenant, id string, revision int64) (Spec, error) {
	if !e.enabled(tenant) {
		return Spec{}, ErrDenied
	}
	return e.read(ctx, tenant, func(ctx context.Context) (Spec, error) {
		p, err := e.Store.Resource(ctx, Policy, id, Shared)
		if err != nil {
			return Spec{}, err
		}
		if p.Stopped() || p.Active == 0 || p.Active != revision {
			return Spec{}, ErrPolicyNotFound
		}
		r, err := e.Store.Release(ctx, Policy, p.ID, p.Active)
		if err != nil {
			return Spec{}, err
		}
		if r.Definition.Spec.Kind != Scene {
			return Spec{}, ErrPolicyNotFound
		}
		return r.Definition.Spec, nil
	})
}

func (e *Engine) followRelease(ctx context.Context, v Release, local bool, now time.Time) error {
	if !local {
		return e.schedule(ctx, Sync, v.ResourceID, v.Revision, now)
	}
	if v.Kind == Policy && !v.Disable {
		return e.schedule(ctx, CheckActive, v.ResourceID, v.Revision, now)
	}
	return nil
}
