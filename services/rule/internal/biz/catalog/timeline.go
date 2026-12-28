package catalog

import (
	"cmp"
	"slices"
	"time"
)

// timeline 在内存构造一次索引，读取时只查所选设备、组或产品的历史候选。
type timeline struct {
	history                      map[Key][]Segment
	devices                      map[string]bool
	byDevice, byGroup, byProduct map[string]map[string]bool
	unsupported                  map[string]bool
}

func remember(index map[string]map[string]bool, key, id string) {
	if index[key] == nil {
		index[key] = make(map[string]bool)
	}
	index[key][id] = true
}

func newTimeline(rows []Segment) *timeline {
	t := &timeline{
		history: make(map[Key][]Segment), devices: make(map[string]bool),
		byDevice: make(map[string]map[string]bool), byGroup: make(map[string]map[string]bool),
		byProduct: make(map[string]map[string]bool), unsupported: make(map[string]bool),
	}
	for i := range rows {
		s := rows[i]
		if !s.Until.IsZero() && !s.From.Before(s.Until) {
			continue
		}
		if s.Data.Since.IsZero() {
			s.Data.Since = s.From
		}
		t.history[s.Key] = append(t.history[s.Key], s)
		t.index(&s)
	}
	for _, values := range t.history {
		slices.SortFunc(values, func(a, b Segment) int { return a.From.Compare(b.From) })
	}
	return t
}

func (t *timeline) index(s *Segment) {
	id := s.Key.ID
	switch s.Kind {
	case devices:
		t.devices[id] = true
		remember(t.byProduct, s.Data.ProductID, id)
	case groups:
		if _, ok := t.unsupported[s.Data.Filter]; !ok && s.Data.Dynamic {
			t.unsupported[s.Data.Filter] = parseGroup(s.Data.Filter) == nil
		}
	case members, dynamic:
		remember(t.byDevice, id, s.Parent)
		remember(t.byGroup, s.Parent, id)
	}
}

func (t *timeline) at(key Key, at time.Time) (Segment, bool) {
	h := t.history[key]
	i, ok := slices.BinarySearchFunc(h, at, func(row Segment, at time.Time) int { return row.From.Compare(at) })
	if !ok {
		i--
	}
	if i < 0 || !h[i].Until.IsZero() && !at.Before(h[i].Until) {
		return Segment{}, false
	}
	return h[i], true
}

func (t *timeline) group(id string, at time.Time) (Segment, bool) {
	g, ok := t.at(groupKey(id), at)
	return g, ok && (!g.Data.Dynamic || !t.unsupported[g.Data.Filter])
}

func (t *timeline) membership(group, id string, at time.Time) (Segment, bool) {
	g, ok := t.group(group, at)
	if !ok {
		return Segment{}, false
	}
	kind := members
	if g.Data.Dynamic {
		kind = dynamic
	}
	return t.at(Key{Kind: kind, Parent: group, ID: id}, at)
}

func (t *timeline) groupIDs(id string, at time.Time) []string {
	var out []string
	for group := range t.byDevice[id] {
		if _, ok := t.membership(group, id, at); ok {
			out = append(out, group)
		}
	}
	slices.Sort(out)
	return out
}

func (s Selector) bound() bool {
	return !s.All && s.ProductID == "" && len(s.Devices)+len(s.Groups) == 0
}

func (s Selector) index() (string, []string) {
	switch {
	case len(s.Devices) > 0:
		return "MULTI_DEVICES", s.Devices
	case len(s.Groups) > 0:
		return "MULTI_GROUPS", s.Groups
	case s.ProductID != "":
		return "PRODUCT", []string{s.ProductID}
	case s.All:
		return "ALL", nil
	default:
		return "BINDING", nil
	}
}

func (t *timeline) resolve(s Selector, id string, at time.Time) (Segment, bool) {
	if s.bound() {
		return Segment{}, id == ""
	}
	d, ok := t.at(deviceKey(id), at)
	if !ok || d.Data.Disabled || s.ProductID != "" && s.ProductID != d.Data.ProductID ||
		len(s.Devices) > 0 && !slices.Contains(s.Devices, id) {
		return Segment{}, false
	}
	if len(s.Groups) == 0 {
		return d, true
	}
	if !t.allowed(s, at) {
		return Segment{}, false
	}
	chosen := t.union(s.Groups, id, at, d.Data.Since)
	if chosen.ID == "" {
		return Segment{}, false
	}
	// 组并集与设备有效期取交，禁用或删除后恢复只能使用新设备段。
	d.Parent = chosen.Parent
	if !chosen.Data.Since.Before(d.Data.Since) {
		d.ID = chosen.ID
		d.Data.Since = chosen.Data.Since
	}
	return d, true
}

// 组有重叠时回溯到并集的连续起点。两个区间仅首尾相接不算重叠，不能跨过同刻撤销。
func (t *timeline) union(ids []string, id string, at, deviceStart time.Time) Segment {
	var first Segment
	for {
		prev := first.Data.Since
		for _, group := range ids {
			v, ok := t.membership(group, id, at)
			if ok && (first.ID == "" || v.Data.Since.Before(first.Data.Since) ||
				v.Data.Since.Equal(first.Data.Since) && v.ID < first.ID) {
				first = v
			}
		}
		if first.Data.Since.Equal(prev) || first.Data.Since.Before(deviceStart) || len(ids) == 1 {
			return first
		}
		at = first.Data.Since
	}
}

func (t *timeline) candidates(s Selector) map[string]bool {
	switch {
	case len(s.Devices) > 0:
		ids := make(map[string]bool, len(s.Devices))
		for _, id := range s.Devices {
			ids[id] = true
		}
		return ids
	case len(s.Groups) > 0:
		ids := make(map[string]bool)
		for _, g := range s.Groups {
			for id := range t.byGroup[g] {
				ids[id] = true
			}
		}
		return ids
	case s.ProductID != "":
		return t.byProduct[s.ProductID]
	default:
		return t.devices
	}
}

func (t *timeline) objects(s Selector, at time.Time) []Segment {
	if s.bound() {
		return nil
	}
	var out []Segment
	for id := range t.candidates(s) {
		if d, ok := t.resolve(s, id, at); ok {
			out = append(out, d)
		}
	}
	slices.SortFunc(out, func(a, b Segment) int { return cmp.Compare(a.Key.ID, b.Key.ID) })
	return out
}

func (t *timeline) allowed(s Selector, at time.Time) bool {
	for _, id := range s.Groups {
		if _, ok := t.group(id, at); !ok {
			return false
		}
	}
	return true
}
