package catalog

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (v *view) bind(e entry, q workflow.Selection) (workflow.Binding, bool, error) {
	b := e.item.Binding
	spec := e.release.Version.Spec
	d, ok, err := v.selectDevice(q, b.Selector, spec.Draft.Managed.Platform)
	if !ok || err != nil {
		return workflow.Binding{}, false, err
	}
	p := e.plan.plan(q.DeviceID)
	def := spec.Draft.Definition
	if variant, ok := spec.Draft.Managed.Variants[q.DeviceID]; ok {
		def = variant
	}
	params, diags := e.plan.bind(b.Selector, q.DeviceID)
	if len(diags) > 0 {
		return workflow.Binding{}, false, ErrIncomplete
	}
	product := cmp.Or(d.Data.ProductID, b.Selector.ProductID, q.ProductID)
	model := spec.Models[product]
	if q.DeviceID != "" && !model.Source {
		return workflow.Binding{}, false, ErrIncomplete
	}
	band := e.item.objectBand(q.DeviceID, product)
	params.Evidence = band.Evidence
	if d.Data.Since.After(band.Since) {
		band.ID, band.Since = d.ID, d.Data.Since
	}
	out := workflow.Binding{
		TenantID:            v.TenantID,
		RuleID:              e.release.Version.RuleID,
		ReleaseID:           e.release.ID,
		BindingID:           b.ID,
		VersionID:           e.release.Version.ID,
		BindingRevision:     b.Revision,
		CatalogGeneration:   v.Generation,
		ScopeRevision:       v.ScopeSeq,
		ProductID:           product,
		DeviceID:            q.DeviceID,
		MembershipSegmentID: d.ID,
		ModelVersion:        model.Version,
		ScriptVersion:       model.ScriptVersion,
		StateEpoch:          band.ID,
		ValidFrom:           band.Since,
		PolicyID:            spec.Draft.Managed.PolicyID,
		PolicyRevision:      spec.Draft.Managed.Revision,
		Grant:               e.release.Grant,
		Plan:                p,
		Definition:          def,
		Parameters:          params,
		Dimensions:          spec.Draft.Managed.Dimensions,
		SignalDimensions:    dimensions(spec),
		Synchronous:         serviceModes(def, spec, product),
	}
	if q.DeviceID != "" {
		out.Members = append(out.Members, member("SOURCE", b, d, model))
	}
	if err := v.dependencies(&out, b, spec, q.At); err != nil {
		return workflow.Binding{}, false, err
	}
	for sessionIndex := range v.Diagnostics {
		session := &v.Diagnostics[sessionIndex]
		if session.DeviceID == q.DeviceID && session.BindingID == b.ID && session.VersionID == out.VersionID &&
			q.At.Before(session.ExpiresAt) {
			out.Diagnostic = true
			break
		}
	}
	return out, true, nil
}

// serviceModes 以发布时核准的真实目标模型冻结同步性，不能把源产品的调用方式套到显式目标。
func serviceModes(def ruleengine.Definition, spec Spec, product string) map[string]bool {
	modes := map[string]bool{}
	for i := range def.Nodes {
		node := &def.Nodes[i]
		a := node.Action
		if a == nil || a.Kind != ruleengine.InvokeService {
			continue
		}
		target := product
		if a.Target != "current" {
			target = spec.DeviceProducts[a.Target]
		}
		if syncCall, ok := spec.Models[target].Synchronous[a.Method]; ok {
			modes[node.ID] = syncCall
		}
	}
	return modes
}

func (v *view) selectDevice(q workflow.Selection, selector Selector, pform Platform) (Segment, bool, error) {
	if q.Kind == ruleengine.Security && (pform.Source != q.SecuritySource || pform.Scope != q.SecurityScope ||
		pform.SubjectID != "" && pform.SubjectID != q.ObjectID) {
		return Segment{}, false, nil
	}
	if !v.scope.allowed(selector, q.At) {
		return Segment{}, false, ErrIncomplete
	}
	d, ok := v.scope.resolve(selector, q.DeviceID, q.At)
	if !ok {
		return Segment{}, false, nil
	}
	if q.ProductID != "" && d.Data.ProductID != "" && q.ProductID != d.Data.ProductID {
		return Segment{}, false, nil
	}
	return d, true, nil
}

func member(role string, b Binding, d Segment, model Model) workflow.Member {
	return workflow.Member{
		Role: role, BindingID: b.ID, BindingRevision: b.Revision, DeviceID: d.Key.ID,
		MembershipSegmentID: d.ID, SelectorID: d.Parent, ProductID: d.Data.ProductID,
		ModelVersion: model.Version, ScriptVersion: model.ScriptVersion,
	}
}

func (v *view) dependencies(out *workflow.Binding, b Binding, spec Spec, at time.Time) error {
	for _, id := range slices.Sorted(maps.Keys(spec.DeviceProducts)) {
		d, ok := v.scope.at(deviceKey(id), at)
		if !ok || d.Data.Disabled || d.Data.ProductID != spec.DeviceProducts[id] {
			return ErrIncomplete
		}
		role := "DEPENDENCY"
		for _, n := range out.Definition.Nodes {
			if n.Action != nil && n.Action.Target == id && isCommand(n.Action.Kind) {
				role = "TARGET"
				break
			}
		}
		out.Members = append(out.Members, member(role, b, d, spec.Models[d.Data.ProductID]))
		if d.Data.Since.After(out.ValidFrom) {
			out.StateEpoch, out.ValidFrom = d.ID, d.Data.Since
		}
	}
	return nil
}

func isCommand(k ruleengine.ActionKind) bool {
	return k == ruleengine.SetProperty || k == ruleengine.InvokeService || k == ruleengine.PublishTopic ||
		k == ruleengine.M2M
}

func (c *Catalog) permit(ctx context.Context, tenant string, entries []workflow.Binding) error {
	if len(entries) == 0 {
		return nil
	}
	s := c.slot(tenant)
	s.grantMu.Lock()
	defer s.grantMu.Unlock()
	if s.grants == nil {
		s.grants = make(map[string]Lease)
	}
	checks := make([]Check, 0, len(entries))
	seen := make(map[string]bool)
	for i := range entries {
		g := entries[i].Grant
		l := s.grants[g.ID]
		if seen[g.ID] || l != nil && l.Valid() {
			continue
		}
		seen[g.ID] = true
		checks = append(checks, Check{Grant: g, RequireAll: true})
	}
	if len(checks) == 0 {
		return nil
	}
	result, lease, err := c.access.Check(ctx, tenant, checks)
	if err != nil {
		return err
	}
	if len(result) != len(checks) || lease == nil || !lease.Valid() {
		return staleLease()
	}
	maps.DeleteFunc(s.grants, func(_ string, l Lease) bool { return !l.Valid() })
	for k := range seen {
		s.grants[k] = lease
	}
	return nil
}
