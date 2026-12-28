package catalog

import (
	"context"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Authorize 在实际开始派发前检查原发布者、主动发起者、成员段、命令清单及最后目录水位。
// 许可不超过最早强复核开始一秒，不能因内部重试而展期。
func (c *Catalog) Authorize(ctx context.Context, q workflow.Dispatch) (time.Time, error) {
	if !q.ReadOnly && !c.allowed(q.TenantID, externalKind(ruleengine.ActionKind(q.Kind))) {
		return time.Time{}, ErrDenied
	}
	now := c.now()
	if !now.Before(q.Deadline) || q.Grant.ID == "" || q.TenantID == "" {
		return time.Time{}, ErrDenied
	}
	until := capDispatch(now.Add(time.Second), q.Deadline)
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	v, err := c.load(ctx, q.TenantID, len(q.Members) > 0, false)
	if err != nil {
		return time.Time{}, err
	}
	path, err := v.dispatchPath(q, now)
	if err != nil {
		return time.Time{}, err
	}
	// 已提交的切换在生效时不再增加目录代次。即使后继仍兼容，跨过切换点也须重新复核当前发布者。
	until = capDispatch(capDispatch(until, path.active.item.Until), v.CoveredBefore)
	lease, err := c.dispatchLease(ctx, q, path.prior, path.active)
	if err != nil {
		return time.Time{}, err
	}
	if err := c.verifyDestination(ctx, v, q, path); err != nil {
		return time.Time{}, err
	}
	return c.dispatchUntil(ctx, v, lease, until, len(q.Members) > 0)
}

func capDispatch(until, cut time.Time) time.Time {
	if !cut.IsZero() && cut.Before(until) {
		return cut
	}
	return until
}

func expiredDispatch() error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "派发授权复核已过期，请重新核验")
}

func (c *Catalog) dispatchUntil(ctx context.Context, v *view, lease Lease, until time.Time,
	scope bool,
) (time.Time, error) {
	m, err := c.store.Mark(ctx, v.TenantID, false)
	if err != nil {
		return time.Time{}, err
	}
	if !lease.CanDispatch() || !c.now().Before(until) || ctx.Err() != nil {
		return time.Time{}, expiredDispatch()
	}
	if !c.dispatchCurrent(v, m, scope) {
		return time.Time{}, ErrIncomplete
	}
	return until, nil
}

// 强读在途时可能刚收到范围失效通知，持久目录尚未追到新水位，必须连同本地失效代一起核对。
func (c *Catalog) dispatchCurrent(v *view, m Mark, scope bool) bool {
	return v.Generation == m.Generation && v.ScopeSeq == m.ScopeSeq && v.fresh(c, scope) &&
		c.slot(v.TenantID).invalidation.Load() == v.stamp
}

func (c *Catalog) dispatchLease(ctx context.Context, q workflow.Dispatch, prior, active entry) (Lease, error) {
	checks := dispatchChecks(q, prior, active)
	grants, lease, err := c.access.Check(ctx, q.TenantID, checks)
	if err != nil {
		return nil, err
	}
	// 明确撤权由 Check 返回。强读期间失效的短租约仅要求重试，不能作为订阅永久缺口的依据。
	if len(grants) != len(checks) || lease == nil || !lease.CanDispatch() {
		return nil, expiredDispatch()
	}
	return lease, nil
}

func dispatchChecks(q workflow.Dispatch, prior, active entry) []Check {
	checks := []Check{{Grant: prior.release.Grant, RequireAll: true}}
	if active.release.Grant.ID != q.Grant.ID {
		checks = append(checks, Check{Grant: active.release.Grant, RequireAll: true})
	}
	if q.Initiator.AuthorizerID != "" {
		checks = append(checks, Check{Grant: q.Initiator, AccessKey: q.AccessKeyRef, AppRevision: q.AppRevision})
	}
	return checks
}

func (c *Catalog) verifyDestination(ctx context.Context, v *view, q workflow.Dispatch, path dispatchPath) error {
	if err := c.verifyMembers(ctx, v, q, path.selectors); err != nil {
		return err
	}
	spec := path.prior.release.Version.Spec
	if !q.ReadOnly {
		if err := c.verifyModels(ctx, q.TenantID, spec); err != nil {
			return err
		}
	}
	return c.verifyRisk(ctx, q, spec)
}

// dispatchPath 保存原发布和当前发布，以及从当前开始已承诺生效的选择器。
// 已结束的中间版本也要验证连续性，但不能拿今天的权威成员快照解释过去。
type dispatchPath struct {
	prior, active entry
	selectors     []Selector
}

func (v *view) dispatch(q workflow.Dispatch, now time.Time) (entry, entry, error) {
	path, err := v.dispatchPath(q, now)
	return path.prior, path.active, err
}

func (v *view) dispatchPath(q workflow.Dispatch, now time.Time) (dispatchPath, error) {
	history, err := v.dispatchHistory(q)
	if err != nil {
		return dispatchPath{}, err
	}
	path := dispatchPath{prior: *history[0]}
	if path.prior.item.From.After(now) {
		return dispatchPath{}, ErrDenied
	}
	for i, e := range history {
		item := e.item
		if i > 0 && !history[i-1].item.Until.Equal(item.From) {
			return dispatchPath{}, v.interruption(q, history[i-1].item.Until)
		}
		if !item.Until.IsZero() && !item.From.Before(item.Until) {
			return dispatchPath{}, ErrIncomplete
		}
		if err := v.checkPeriod(q, item, now, i == 0); err != nil {
			return dispatchPath{}, err
		}
		if item.Until.IsZero() || now.Before(item.Until) {
			path.selectors = append(path.selectors, item.Binding.Selector)
			if !now.Before(item.From) {
				path.active = *e
			}
		}
	}
	if end := history[len(history)-1].item.Until; !end.IsZero() {
		return dispatchPath{}, v.interruption(q, end)
	}
	return path, nil
}

// 同一任务可同时切换多个绑定。只沿本绑定追溯，不能用同刻生效的其他绑定填补断档。
func (v *view) dispatchHistory(q workflow.Dispatch) ([]*entry, error) {
	var history []*entry
	var prior *entry
	for i := range v.entries {
		e := &v.entries[i]
		b := e.item.Binding
		if b.ID != q.BindingID || b.RuleID != q.RuleID {
			continue
		}
		history = append(history, e)
		if e.release.Version.ID == q.VersionID && b.Revision == q.BindingRevision && e.release.Grant.ID == q.Grant.ID {
			if prior != nil {
				return nil, ErrIncomplete
			}
			prior = e
		}
	}
	if prior == nil {
		return nil, ErrDenied
	}
	slices.SortFunc(history, func(a, b *entry) int { return a.item.From.Compare(b.item.From) })
	i := slices.Index(history, prior)
	if i > 0 && (history[i-1].item.Until.IsZero() || history[i-1].item.Until.After(prior.item.From)) {
		return nil, ErrIncomplete
	}
	return history[i:], nil
}

// 停用项不会进入求值索引。只有查到真实停用才判永久失权，缺失或冲突的历史应暂缓。
func (v *view) interruption(q workflow.Dispatch, at time.Time) error {
	for i := range v.Releases {
		r := &v.Releases[i]
		if r.State != "COMMITTED" || r.Version.RuleID != q.RuleID {
			continue
		}
		for j := range r.Items {
			x := &r.Items[j]
			if x.Binding.ID == q.BindingID && x.From.Equal(at) && !x.Enabled {
				return ErrDenied
			}
		}
	}
	return ErrIncomplete
}

func (v *view) checkPeriod(q workflow.Dispatch, item *Item, now time.Time, first bool) error {
	b := item.Binding
	if !allowsInitiator(q, b.Selector) {
		return ErrDenied
	}
	if len(q.Members) == 0 {
		return checkNoMembers(q, b.Selector)
	}
	// 首段内设备可晚于发布才入组。后继段须从切换点连续到区间右端，同一段 ID 不得复用。
	end := later(later(now, v.LastCutover), item.From)
	if !item.Until.IsZero() {
		end = item.Until.Add(-time.Nanosecond)
	}
	active := !now.Before(item.From) && !now.After(end)
	source := q.DeviceID == ""
	for _, m := range q.Members {
		if !v.continuous(m, b, end) || !first && !v.continuous(m, b, item.From) ||
			active && !v.continuous(m, b, now) {
			return ErrDenied
		}
		source = source || dispatchSource(q, m)
	}
	if !source {
		return ErrDenied
	}
	return nil
}

func dispatchSource(q workflow.Dispatch, m workflow.Member) bool {
	return m.Role == "SOURCE" && m.DeviceID == q.DeviceID &&
		(q.MembershipSegmentID == "" || m.MembershipSegmentID == q.MembershipSegmentID) &&
		(q.ProductID == "" || m.ProductID == q.ProductID)
}

func allowsInitiator(q workflow.Dispatch, s Selector) bool {
	if q.SourceKind != string(ruleengine.Webhook) {
		return true
	}
	return slices.Contains(s.Apps, q.ActorID) && q.Initiator.AuthorizerID == q.ActorID && q.AccessKeyRef != "" &&
		q.AppRevision > 0
}

func (c *Catalog) verifyMembers(ctx context.Context, v *view, q workflow.Dispatch, selectors []Selector) error {
	if len(q.Members) == 0 {
		return nil
	}
	ids := make(map[string]bool, len(q.Members))
	for _, m := range q.Members {
		ids[m.DeviceID] = true
	}
	groups := make(map[string]bool)
	collectGroups(groups, selectors)
	proof, err := c.memberProof(ctx, v, ids, groups)
	if err != nil {
		return err
	}
	for _, m := range q.Members {
		if !proof.authorizes(m, selectors) {
			return ErrDenied
		}
	}
	return nil
}

func collectGroups(groups map[string]bool, selectors []Selector) {
	for _, s := range selectors {
		for _, id := range s.Groups {
			groups[id] = true
		}
	}
}

func (p Proof) authorizes(m workflow.Member, selectors []Selector) bool {
	d, ok := p.Active[m.DeviceID]
	if !ok || d.Disabled || d.ProductID != m.ProductID {
		return false
	}
	if m.Role == "SOURCE" {
		for _, s := range selectors {
			if !p.matches(s, m.DeviceID, d) {
				return false
			}
		}
	}
	return true
}

func checkNoMembers(q workflow.Dispatch, s Selector) error {
	if q.DeviceID != "" || !s.bound() && q.Kind != "CRON" && q.Kind != "AGGREGATE" {
		return ErrDenied
	}
	return nil
}

func (v *view) continuous(m workflow.Member, b Binding, at time.Time) bool {
	var s Segment
	var ok bool
	if m.Role == "SOURCE" {
		s, ok = v.scope.resolve(b.Selector, m.DeviceID, at)
	} else {
		s, ok = v.scope.at(deviceKey(m.DeviceID), at)
	}
	return ok && !s.Data.Disabled && s.Data.ProductID == m.ProductID && s.ID != "" && s.ID == m.MembershipSegmentID
}

func (p Proof) matches(s Selector, id string, d Metadata) bool {
	if s.ProductID != "" && s.ProductID != d.ProductID || len(s.Devices) > 0 && !slices.Contains(s.Devices, id) {
		return false
	}
	if len(s.Groups) == 0 {
		return true
	}
	for _, g := range s.Groups {
		group, ok := p.Groups[g]
		if !ok {
			continue
		}
		if group.Dynamic {
			f := parseGroup(group.Filter)
			if f != nil && matchGroup(f.Root, id, d) {
				return true
			}
		} else if p.Membership[id][g] {
			return true
		}
	}
	return false
}

func (c *Catalog) verifyRisk(ctx context.Context, q workflow.Dispatch, s Spec) error {
	if !isCommand(ruleengine.ActionKind(q.Kind)) {
		return nil
	}
	product := s.DeviceProducts[q.DestinationID]
	if q.DestinationID == q.DeviceID {
		product = q.ProductID
	}
	model, ok := s.Models[product]
	if !ok {
		return ErrDenied
	}
	for _, n := range s.Draft.Definition.Nodes {
		if n.ID != q.NodeID || n.Action == nil || string(n.Action.Kind) != q.Kind {
			continue
		}
		if n.Action.Target != "current" && n.Action.Target != q.DestinationID {
			return ErrDenied
		}
		risk, err := c.access.Command(ctx, q.TenantID, model, *n.Action)
		if err != nil {
			return err
		}
		key := q.NodeID + "/" + product
		if fixed, ok := s.Risks[key]; !ok || fixed != risk {
			return ErrDenied
		}
		return nil
	}
	return ErrDenied
}
