package catalog

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/dsl"
)

const (
	devices = "DEVICE"
	groups  = "GROUP"
	members = "MEMBER"
	dynamic = "DYNAMIC"
)

type projection struct {
	delta Delta
	rows  map[Key]Segment
	fresh map[Key]int
	filterIndex
	deviceIDs, touched map[string]bool
	byDevice, byGroup  map[string]map[string]bool
}

func (in Changes) unchanged(m Mark) bool {
	return m.Ready && !in.Full && !in.Gap && in.Through == m.ScopeSeq && len(in.Rows) == 0
}

func (in Changes) valid(m Mark) bool {
	return in.Through >= m.ScopeSeq && m.ScopeSeq >= 0 && (m.Ready || in.Full) && (!in.Gap || m.Ready && in.Full)
}

func buildProjection(ctx context.Context, s Snapshot, in Changes, at time.Time) (Delta, error) {
	if err := ctx.Err(); err != nil {
		return Delta{}, err
	}
	if !in.valid(s.Mark) {
		return Delta{}, ErrIncomplete
	}
	delta := Delta{Through: in.Through, At: at, Gap: s.Ready && in.Full}
	if in.unchanged(s.Mark) {
		return delta, nil
	}
	if !at.After(s.LastCutover) {
		return Delta{}, ErrIncomplete
	}
	p := projection{
		delta: delta, rows: map[Key]Segment{}, fresh: map[Key]int{},
		deviceIDs: map[string]bool{}, touched: map[string]bool{},
		filterIndex: filterIndex{filters: map[string]*dsl.Filter{}, fields: map[string]map[string]bool{}},
		byDevice:    map[string]map[string]bool{}, byGroup: map[string]map[string]bool{},
	}
	if err := p.restore(ctx, s.Segments, in.Full); err != nil {
		return Delta{}, err
	}
	if err := p.advance(ctx, s.ScopeSeq, in); err != nil {
		return Delta{}, err
	}
	if err := p.waits(ctx, s); err != nil {
		return Delta{}, err
	}
	return p.delta, nil
}

func (p *projection) restore(ctx context.Context, rows []Segment, full bool) error {
	for i := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		s := rows[i]
		if !s.Until.IsZero() {
			continue
		}
		if full {
			p.delta.Ends = append(p.delta.Ends, s)
			if s.Kind == devices {
				p.touched[s.Key.ID] = true
			}
			continue
		}
		if _, ok := p.rows[s.Key]; ok {
			return ErrIncomplete
		}
		p.open(s)
	}
	return nil
}

// 接入层已验证事务内 ordinal 与 part_count。这里确保首次快照和增量没有混用，且只推进连续的事务。
func (p *projection) advance(ctx context.Context, start int64, in Changes) error {
	last := start
	for i := range in.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		m := in.Rows[i]
		if in.Full {
			if m.Seq != in.Through || m.Delete {
				return ErrIncomplete
			}
		} else if m.Seq < last || m.Seq-last > 1 || m.Seq <= start || m.Seq > in.Through {
			return ErrIncomplete
		}
		last = m.Seq
		if err := p.apply(ctx, m); err != nil {
			return err
		}
	}
	if !in.Full && last != in.Through {
		return ErrIncomplete
	}
	return nil
}

func (p *projection) open(v Segment) {
	p.rows[v.Key] = v
	switch v.Kind {
	case devices:
		p.deviceIDs[v.Key.ID] = true
	case groups:
		p.install(v.Key.ID, v.Data)
	case members, dynamic:
		remember(p.byDevice, v.Key.ID, v.Parent)
		remember(p.byGroup, v.Parent, v.Key.ID)
	}
}

func (p *projection) close(k Key) {
	old, ok := p.rows[k]
	if !ok {
		return
	}
	if i, fresh := p.fresh[k]; fresh {
		// 同一批次进出时仍落零长区间，保留中间撤销事实。
		p.delta.Adds[i].Until = p.delta.At
		delete(p.fresh, k)
	} else {
		p.delta.Ends = append(p.delta.Ends, old)
	}
	delete(p.rows, k)
	switch k.Kind {
	case groups:
		p.install(k.ID, Metadata{})
		return
	case devices:
		delete(p.deviceIDs, k.ID)
	case members, dynamic:
		delete(p.byDevice[k.ID], k.Parent)
		delete(p.byGroup[k.Parent], k.ID)
	}
	p.touched[k.ID] = true
}

func (p *projection) put(m Mutation) {
	old, ok := p.rows[m.Key]
	p.close(m.Key)
	if m.Delete {
		return
	}
	id := idgen.NewString()
	m.Data.Since = p.delta.At
	if ok && m.Kind == devices && old.Data.Disabled == m.Data.Disabled && old.Data.ProductID == m.Data.ProductID {
		id, m.Data.Since = old.ID, old.Data.Since
		if m.Data.Since.IsZero() {
			m.Data.Since = old.From
		}
	}
	v := Segment{Key: m.Key, ID: id, Seq: m.Seq, From: p.delta.At, Data: m.Data}
	p.open(v)
	if m.Kind != groups {
		p.touched[m.ID] = true
	}
	p.fresh[m.Key] = len(p.delta.Adds)
	p.delta.Adds = append(p.delta.Adds, v)
}

func (p *projection) apply(ctx context.Context, m Mutation) error {
	if m.ID == "" || m.Parent == "" || m.Kind != members && m.Parent != m.ID {
		return ErrIncomplete
	}
	switch m.Kind {
	case devices:
		p.device(m)
	case groups:
		return p.group(ctx, m)
	case members:
		if m.Delete {
			p.close(m.Key)
			return nil
		}
		if _, ok := p.rows[deviceKey(m.ID)]; !ok {
			return ErrIncomplete
		}
		if g, ok := p.rows[groupKey(m.Parent)]; !ok || g.Data.Dynamic {
			return ErrIncomplete
		}
		if _, ok := p.rows[m.Key]; !ok {
			p.put(m)
		}
	default:
		return ErrIncomplete
	}
	return nil
}

func (p *projection) device(m Mutation) {
	id := m.ID
	old, existed := p.rows[m.Key]
	previouslyTouched := p.touched[id]
	p.put(m)
	if m.Delete {
		for g := range p.byDevice[id] {
			p.unlink(g, id)
		}
		return
	}
	if existed {
		if !previouslyTouched && old.ID == p.rows[m.Key].ID {
			delete(p.touched, id)
		}
		for g := range p.affected(old.Data, m.Data) {
			p.recompute(g, id, m.Seq)
		}
		return
	}
	for g := range p.filters {
		p.recompute(g, id, m.Seq)
	}
}

func (p *projection) group(ctx context.Context, m Mutation) error {
	id := m.ID
	old, existed := p.rows[m.Key]
	p.put(m)
	if m.Delete || old.Data.Dynamic != m.Data.Dynamic {
		for d := range p.byGroup[id] {
			p.unlink(id, d)
		}
	}
	if m.Delete || !m.Data.Dynamic || existed && old.Data.Dynamic && old.Data.Filter == m.Data.Filter {
		return nil
	}
	for d := range p.deviceIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.recompute(id, d, m.Seq)
	}
	return nil
}

func (p *projection) unlink(group, device string) {
	p.close(Key{Kind: members, Parent: group, ID: device})
	p.close(Key{Kind: dynamic, Parent: group, ID: device})
}

func (p *projection) recompute(group, device string, seq int64) {
	k := Key{Kind: dynamic, Parent: group, ID: device}
	filter := p.filters[group]
	_, ok := p.rows[k]
	active := filter != nil && matchGroup(filter.Root, device, p.rows[deviceKey(device)].Data)
	if ok != active {
		p.put(Mutation{Key: k, Seq: seq, Delete: !active})
	}
}

func groupKey(id string) Key  { return Key{Kind: groups, Parent: id, ID: id} }
func deviceKey(id string) Key { return Key{Kind: devices, Parent: id, ID: id} }

// 对受影响的设备及其历史关系建立临时时间线，不修改已被读者持有的快照。
func (p *projection) changes(rows []Segment) *timeline {
	ends := make(map[Key]bool, len(p.delta.Ends))
	for i := range p.delta.Ends {
		ends[p.delta.Ends[i].Key] = true
	}
	var history []Segment
	for i := range rows {
		s := rows[i]
		if s.Kind != groups && !p.touched[s.Key.ID] {
			continue
		}
		if ends[s.Key] && s.Until.IsZero() {
			s.Until = p.delta.At
		}
		history = append(history, s)
	}
	return newTimeline(append(history, p.delta.Adds...))
}

func hasWindow(d ruleengine.Definition) bool {
	for i := range d.Nodes {
		if d.Nodes[i].Window != nil {
			return true
		}
	}
	return false
}

func (i *Item) activeForDevice(at time.Time) bool {
	return i.Enabled && !i.Binding.Selector.bound() && !at.Before(i.From) && (i.Until.IsZero() || at.Before(i.Until))
}

func (p *projection) waits(ctx context.Context, s Snapshot) error {
	if len(p.touched) == 0 {
		return nil
	}
	var t *timeline
	var ids []string
	at := p.delta.At
	for i := range s.Releases {
		r := &s.Releases[i]
		if r.State != "COMMITTED" {
			continue
		}
		draft := &r.Version.Spec.Draft
		if !hasWindow(draft.Definition) && len(draft.Managed.Variants) == 0 {
			continue
		}
		for j := range r.Items {
			b := &r.Items[j]
			if !b.activeForDevice(at) {
				continue
			}
			if t == nil {
				t = p.changes(s.Segments)
				ids = slices.Sorted(maps.Keys(p.touched))
			}
			if err := p.seedObjects(ctx, t, r, &b.Binding, ids); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *projection) seedObjects(ctx context.Context, t *timeline, r *Release, b *Binding, ids []string) error {
	explicit := b.Selector.Devices
	if len(explicit) > 0 && len(explicit) < len(ids) {
		ids = explicit
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if p.touched[id] {
			p.seed(t, r, b, id)
		}
	}
	return nil
}

// 移出只关闭原段等待。缺报首次激活和重入都以切换时刻重新建期，不能继承上段基线。
func (p *projection) seed(t *timeline, r *Release, b *Binding, id string) {
	spec := &r.Version.Spec
	def, ok := spec.Draft.Managed.Variants[id]
	if !ok {
		def = spec.Draft.Definition
	}
	if !hasWindow(def) {
		return
	}
	at := p.delta.At
	before, had := t.resolve(b.Selector, id, at.Add(-time.Nanosecond))
	after, has := t.resolve(b.Selector, id, at)
	if before.ID == after.ID {
		return
	}
	add := func(segment string, cancel bool) {
		p.delta.Seeds = append(p.delta.Seeds, Seed{
			ID: idgen.NewString(), ReleaseID: r.ID, BindingID: b.ID,
			ObjectID: id, SegmentID: segment, At: at, Cancel: cancel,
		})
	}
	if had {
		add(before.ID, true)
	}
	if has && hasMissing(def) && spec.Models[after.Data.ProductID].Source {
		add(after.ID, false)
	}
}
