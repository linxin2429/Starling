package catalog

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// 输入的可信接收时刻决定解释图。只有封口链逐段兼容，旧观测才能在当前修订提交。
// 直接比较首尾会漏掉停用再启用、权限撤回再授予、成员移除再加入等断段。
func (c *Catalog) observation(ctx context.Context, v *view, e entry, q workflow.Selection, b *workflow.Binding) error {
	now := c.now()
	ended := !e.item.Until.IsZero() && !now.Before(e.item.Until)
	if !e.release.Sealed || ended {
		if err := c.sealDue(ctx, v); err != nil {
			return err
		}
	}
	if !e.release.Sealed {
		return ErrConflict
	}
	if !ended {
		return nil
	}
	current, err := v.successor(e.release, q, *b, now)
	if err != nil || current == nil {
		b.Retired = err == nil
		return err
	}
	q.At = now
	active, ok, err := v.bind(entry{release: current, item: &current.Items[0], plan: v.plans[current.ID]}, q)
	if err != nil {
		return err
	}
	if !ok || active.StateEpoch != b.StateEpoch || active.MembershipSegmentID != b.MembershipSegmentID {
		b.Retired = true
		return nil
	}
	if err := c.verifySelection(ctx, q, current.Version.Spec); err != nil {
		return err
	}
	if err := c.permit(ctx, q.TenantID, []workflow.Binding{active}); err != nil {
		return err
	}
	b.Settlement = &active
	return nil
}

// successor 沿冻结的 previous_revision 逐项查证。断段返回空，缺证或冲突要求重试。
func (v *view) successor(old *Release, q workflow.Selection, b workflow.Binding, at time.Time) (*Release, error) {
	f := Fence{ObjectType: q.ObjectType, ObjectID: q.ObjectID, Epoch: b.StateEpoch, Segment: b.MembershipSegmentID}
	for len(old.Items) == 1 {
		end := old.Items[0].Until
		if end.IsZero() || at.Before(end) {
			return old, nil
		}
		next, err := v.follow(old, b)
		if err != nil {
			return nil, err
		}
		if !v.compatible(*old, *next, f) {
			return nil, nil
		}
		old = next
	}
	return nil, ErrIncomplete
}

// follow 取唯一紧随前代的已封口发布。生效点、绑定与规则必须和前代首尾相接。
func (v *view) follow(old *Release, b workflow.Binding) (*Release, error) {
	revision := old.Version.Spec.Draft.Managed.Revision
	var next *Release
	for i := range v.Releases {
		r := &v.Releases[i]
		if r.State != "COMMITTED" || r.PreviousRevision != revision ||
			r.Version.Spec.Draft.Managed.PolicyID != b.PolicyID {
			continue
		}
		if next != nil {
			return nil, ErrIncomplete
		}
		next = r
	}
	if next == nil {
		return nil, ErrConflict
	}
	if !next.Sealed || len(next.Items) != 1 || !next.Items[0].From.Equal(old.Items[0].Until) ||
		next.Items[0].Binding.ID != b.BindingID || next.Version.RuleID != b.RuleID ||
		next.Version.Spec.Draft.Managed.Revision <= revision {
		return nil, ErrIncomplete
	}
	return next, nil
}
