package catalog

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// GetBinding 同时限定父资源，防止拼接其他规则的绑定名。
func (c *Catalog) GetBinding(ctx context.Context, a Actor, rule, id string) (Binding, error) {
	return one(c.Bindings(ctx, Query{Actor: a, RuleID: rule, ID: id, Limit: 1}))
}

// Bindings 只向受限主体返回可完整证明的显式设备集。
func (c *Catalog) Bindings(ctx context.Context, q Query) ([]Binding, error) {
	if _, err := c.GetRule(ctx, q.Actor, q.RuleID); err != nil {
		return nil, err
	}
	return filtered(ctx, q, c.store.Bindings, func(ctx context.Context, b Binding) (bool, error) {
		return true, c.visible(ctx, q.Actor, b.Selector)
	})
}

func (c *Catalog) visible(ctx context.Context, a Actor, s Selector) error {
	if a.All || s.bound() {
		return nil
	}
	if len(s.Devices) == 0 || len(s.Groups) > 0 || s.All {
		return ErrMissing
	}
	return c.allVisible(ctx, a, s.Devices)
}

func (c *Catalog) dependenciesVisible(ctx context.Context, a Actor, d ruleengine.Definition) error {
	if a.All {
		return nil
	}
	var ids []string
	for rIndex := range d.Reads {
		r := &d.Reads[rIndex]
		if r.DeviceID != "" {
			ids = append(ids, r.DeviceID)
		}
	}
	for _, n := range d.Nodes {
		if n.Action == nil {
			continue
		}
		if isCommand(n.Action.Kind) && n.Action.Target != "current" {
			ids = append(ids, n.Action.Target)
		}
	}
	return c.allVisible(ctx, a, ids)
}

func (c *Catalog) allVisible(ctx context.Context, a Actor, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	keys := slices.Clone(ids)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	visible, err := c.access.Visible(ctx, a, keys)
	if err != nil {
		return err
	}
	slices.Sort(visible)
	if !slices.Equal(visible, keys) {
		return ErrMissing
	}
	return nil
}

// SaveBinding 保存编辑修订，生效标记与修订只能由发布切换改写。
func (c *Catalog) SaveBinding(ctx context.Context, ch Change, b Binding) (Binding, error) {
	r, err := c.GetRule(ctx, ch.Actor, b.RuleID)
	if err != nil {
		return Binding{}, err
	}
	if r.Kind == "MANAGED" {
		return Binding{}, ErrManaged
	}
	if !validName(b.DisplayName) {
		return Binding{}, invalid("绑定显示名不合法")
	}
	if err := normalizeSelector(&b.Selector); err != nil {
		return Binding{}, err
	}
	if err := c.visible(ctx, ch.Actor, b.Selector); err != nil {
		return Binding{}, err
	}
	if b.ID == "" {
		b.Stamp = stamp(ch.Actor, c.now())
	} else {
		current, err := c.GetBinding(ctx, ch.Actor, b.RuleID, b.ID)
		if err != nil {
			return Binding{}, err
		}
		b.Stamp, err = current.edit(ch, c.now())
		if err != nil {
			return Binding{}, err
		}
		b.Enabled, b.ActiveRevision = current.Enabled, current.ActiveRevision
	}
	return mutate(ctx, c, ch, func(ctx context.Context) (Binding, string, error) {
		return b, b.ID, c.store.SaveBinding(ctx, b, false)
	})
}

func normalizeSelector(s *Selector) error {
	if s.All && (s.ProductID != "" || len(s.Groups)+len(s.Devices) > 0) || len(s.Groups) > 32 || len(s.Devices) > 500 ||
		len(s.Apps) > 100 ||
		len(s.Overrides) > 500 {
		return invalid("选择器互斥或超过上限")
	}
	return normalizeIDs(s)
}

func normalizeIDs(s *Selector) error {
	for _, ids := range [][]string{s.Devices, s.Groups, s.Apps} {
		slices.Sort(ids)
		if len(ids) > 0 && (ids[0] == "" || len(slices.Compact(ids)) != len(ids)) {
			return invalid("选择器标识重复或为空")
		}
	}
	for id := range maps.Keys(s.Overrides) {
		if id == "" || s.bound() || len(s.Devices) > 0 && !slices.Contains(s.Devices, id) {
			return invalid("设备覆盖超出选择范围")
		}
	}
	return nil
}

// DeleteBinding 对活动绑定和有依赖的绑定返回占用错误。
func (c *Catalog) DeleteBinding(ctx context.Context, ch Change, rule, id string) error {
	r, err := c.GetRule(ctx, ch.Actor, rule)
	if err != nil {
		return err
	}
	if r.Kind == "MANAGED" {
		return ErrManaged
	}
	_, err = mutate(ctx, c, ch, func(ctx context.Context) (bool, string, error) {
		b, err := one(c.store.Bindings(ctx, Query{Actor: ch.Actor, RuleID: rule, ID: id, Limit: 1}))
		if err != nil {
			return false, id, err
		}
		b.Stamp, err = b.edit(ch, c.now())
		if err != nil {
			return false, id, err
		}
		return true, id, c.store.SaveBinding(ctx, b, true)
	})
	return err
}

// filtered 先裁剪可见集合，再按可见项计数，避免 skip、游标或总数泄露不可见行。
func filtered[T any](ctx context.Context, q Query, read func(context.Context, Query) ([]T, error),
	allowed func(context.Context, T) (bool, error),
) ([]T, error) {
	if q.All {
		return read(ctx, q)
	}
	skip, limit, total := q.Skip, q.Limit, q.Total
	q.Total = nil
	if total != nil {
		*total = 0
	}
	q.Skip, q.Limit = 0, 100
	out := make([]T, 0, min(limit, 100))
	for total != nil || len(out) < limit {
		rows, err := read(ctx, q)
		if err != nil {
			return nil, err
		}
		out, err = appendVisible(ctx, out, rows, allowed, &skip, limit, total)
		if err != nil {
			return nil, err
		}
		if len(rows) < q.Limit {
			break
		}
		q.Skip += len(rows)
	}
	return out, nil
}

func appendVisible[T any](ctx context.Context, out, rows []T, allowed func(context.Context, T) (bool, error),
	skip *int, limit int, total *int64,
) ([]T, error) {
	for _, r := range rows {
		if total == nil && len(out) == limit {
			break
		}
		ok, err := allowed(ctx, r)
		if errors.Is(err, ErrMissing) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if total != nil {
			*total++
		}
		if *skip > 0 {
			*skip--
			continue
		}
		if len(out) < limit {
			out = append(out, r)
		}
	}
	return out, nil
}
