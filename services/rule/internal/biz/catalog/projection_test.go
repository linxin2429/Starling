package catalog

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func scopeDevice(seq int64, id, floor string) Mutation {
	return Mutation{Key: deviceKey(id), Seq: seq, Data: Metadata{
		ProductID: "meter", DeviceName: "meter_" + id, Tags: map[string]string{"floor": floor},
	}}
}

func scopeFull(seq int64) Changes {
	return Changes{Full: true, Through: seq, Rows: []Mutation{
		scopeDevice(seq, "a", "north"), scopeDevice(seq, "b", "south"),
		{Key: groupKey("f"), Seq: seq, Data: Metadata{Dynamic: true, Filter: `tags.floor="north"`}},
		{Key: groupKey("s"), Seq: seq},
		{Key: scopeLink("s", "a"), Seq: seq},
	}}
}

func scopeUpdate(t *testing.T, s *Snapshot, c Changes, at int64) Delta {
	t.Helper()
	d, err := buildProjection(t.Context(), *s, c, scopeTime(at))
	if err != nil {
		t.Fatal(err)
	}
	if d.Through != c.Through || !d.At.Equal(scopeTime(at)) {
		t.Fatal("invalid cutover", d)
	}
	for i := range d.Ends {
		end := d.Ends[i]
		found := false
		for j := range s.Segments {
			row := &s.Segments[j]
			if row.Key == end.Key && row.ID == end.ID && row.Until.IsZero() {
				row.Until = d.At
				found = true
			}
		}
		if !found {
			t.Fatal("missing open segment", end)
		}
	}
	s.Segments = append(s.Segments, d.Adds...)
	s.Ready, s.LastCutover, s.ScopeSeq = true, d.At, d.Through
	return d
}

func scopeWindow(kind ruleengine.Operator) ruleengine.Definition {
	if kind == "" {
		return ruleengine.Definition{}
	}
	return ruleengine.Definition{Nodes: []ruleengine.Node{{Window: &ruleengine.Window{Kind: kind}}}}
}

func scopeWaiting(kind ruleengine.Operator, sel Selector) Release {
	return Release{
		Stamp: Stamp{ID: "release"}, State: "COMMITTED", Version: Version{Spec: Spec{
			Draft: Draft{Definition: scopeWindow(kind)}, Models: map[string]Model{"meter": {Source: true}},
		}},
		Items: []Item{{Enabled: true, Binding: Binding{Stamp: Stamp{ID: "binding"}, Selector: sel}}},
	}
}

func scopeSeeds(t *testing.T, d Delta, id, closed, opened string) {
	t.Helper()
	seen := map[string]bool{}
	for _, s := range d.Seeds {
		if s.ID == "" || s.ReleaseID != "release" || s.BindingID != "binding" || s.ObjectID != id || !s.At.Equal(d.At) || seen[s.ID] {
			t.Fatal("invalid seed", s)
		}
		seen[s.ID] = true
		switch {
		case s.Cancel && closed != "" && s.SegmentID == closed:
			closed = ""
		case !s.Cancel && opened != "" && s.SegmentID == opened:
			opened = ""
		default:
			t.Fatal("unexpected seed", s)
		}
	}
	if closed != "" || opened != "" {
		t.Fatal("missing seed", closed, opened)
	}
}

func scopeObject(t *testing.T, s *Snapshot, sel Selector, id string) Segment {
	t.Helper()
	d, ok := newTimeline(s.Segments).resolve(sel, id, s.LastCutover)
	if !ok || d.ID == "" {
		t.Fatal("device not found", id)
	}
	return d
}

func TestProjectionFullRebuild(t *testing.T) {
	sel := Selector{Groups: []string{"s"}}
	s := Snapshot{Releases: []Release{scopeWaiting(ruleengine.Missing, sel)}}
	d := scopeUpdate(t, &s, scopeFull(0), 1)
	if len(d.Adds) != 6 || len(d.Ends) != 0 {
		t.Fatal(d)
	}
	old := scopeObject(t, &s, sel, "a")
	scopeSeeds(t, d, "a", "", old.ID)
	slices.Reverse(s.Segments)
	d = scopeUpdate(t, &s, scopeFull(16), 2)
	if len(d.Adds) != 6 || len(d.Ends) != 6 {
		t.Fatal(d)
	}
	next := scopeObject(t, &s, sel, "a")
	if old.ID == next.ID || !next.Data.Since.Equal(scopeTime(2)) {
		t.Fatal("reused membership on rebuild", next)
	}
	scopeSeeds(t, d, "a", old.ID, next.ID)
	d = scopeUpdate(t, &s, Changes{Through: 16}, 3)
	if len(d.Adds)+len(d.Ends)+len(d.Seeds) != 0 {
		t.Fatal(d)
	}
	d = scopeUpdate(t, &s, Changes{Through: 19, Full: true}, 4)
	scopeSeeds(t, d, "a", next.ID, "")
}

func TestProjectionReentry(t *testing.T) {
	for _, group := range []string{"s", "f"} {
		t.Run(group, func(t *testing.T) {
			sel := Selector{Groups: []string{group}, ProductID: "meter"}
			s := Snapshot{Releases: []Release{scopeWaiting(ruleengine.Missing, sel)}}
			scopeUpdate(t, &s, scopeFull(1), 1)
			old := scopeObject(t, &s, sel, "a")
			dev := scopeObject(t, &s, Selector{All: true}, "a")
			renamed := scopeDevice(2, "a", "north")
			renamed.Data.DisplayName = "second floor"
			d := scopeUpdate(t, &s, Changes{Through: 2, Rows: []Mutation{
				renamed, {Key: scopeLink("s", "a"), Seq: 2},
			}}, 2)
			if len(d.Adds) != 1 || len(d.Ends) != 1 || len(d.Seeds) != 0 || dev.ID != d.Adds[0].ID {
				t.Fatal(d)
			}
			if cur := scopeObject(t, &s, sel, "a"); cur.ID != old.ID || !cur.Data.Since.Equal(scopeTime(1)) {
				t.Fatal(cur)
			}
			d = scopeUpdate(t, &s, Changes{Through: 4, Rows: []Mutation{
				{Key: scopeLink("s", "a"), Seq: 3, Delete: true},
				scopeDevice(3, "a", "south"),
				scopeDevice(4, "a", "north"),
				{Key: scopeLink("s", "a"), Seq: 4},
			}}, 3)
			cur := scopeObject(t, &s, sel, "a")
			if cur.ID == old.ID || !cur.Data.Since.Equal(d.At) {
				t.Fatal(cur)
			}
			scopeSeeds(t, d, "a", old.ID, cur.ID)
			if len(d.Adds) != 4 || !d.Adds[0].Until.Equal(d.At) {
				t.Fatal("zero-duration state missing", d.Adds)
			}
			if prev, ok := newTimeline(s.Segments).resolve(sel, "a", d.At.Add(-time.Microsecond)); !ok || prev.ID != old.ID {
				t.Fatal("history changed", prev)
			}
		})
	}
}

func TestProjectionDisableAndDelete(t *testing.T) {
	for _, sel := range []Selector{
		{Groups: []string{"s"}}, {Groups: []string{"f"}}, {ProductID: "meter"}, {Devices: []string{"a"}}, {All: true},
	} {
		s := Snapshot{}
		scopeUpdate(t, &s, scopeFull(1), 1)
		s.Releases = []Release{scopeWaiting(ruleengine.Missing, sel)}
		old := scopeObject(t, &s, sel, "a")
		off := scopeDevice(2, "a", "north")
		off.Data.Disabled = true
		d := scopeUpdate(t, &s, Changes{Through: 3, Rows: []Mutation{off, scopeDevice(3, "a", "north")}}, 2)
		cur := scopeObject(t, &s, sel, "a")
		if old.ID == cur.ID || !cur.Data.Since.Equal(d.At) {
			t.Fatal(cur)
		}
		scopeSeeds(t, d, "a", old.ID, cur.ID)
		d = scopeUpdate(t, &s, Changes{Through: 4, Rows: []Mutation{{Key: deviceKey("a"), Delete: true, Seq: 4}}}, 3)
		if len(d.Ends) != 3 || len(newTimeline(s.Segments).groupIDs("a", d.At)) != 0 {
			t.Fatal(d)
		}
		scopeSeeds(t, d, "a", cur.ID, "")
	}
}

func TestProjectionConversionAndGroupDelete(t *testing.T) {
	sel := Selector{Groups: []string{"s"}}
	s := Snapshot{Releases: []Release{scopeWaiting(ruleengine.Missing, sel)}}
	full := scopeFull(1)
	// 动态目录早于设备出现时，也必须在创建设备时进行首次匹配。
	full.Rows[0], full.Rows[2] = full.Rows[2], full.Rows[0]
	scopeUpdate(t, &s, full, 1)
	old := scopeObject(t, &s, sel, "a")
	g := Mutation{Key: groupKey("s"), Seq: 2, Data: Metadata{Dynamic: true, Filter: `tags.floor="north"`}}
	d := scopeUpdate(t, &s, Changes{Through: 2, Rows: []Mutation{g}}, 2)
	cur := scopeObject(t, &s, sel, "a")
	if cur.ID == old.ID {
		t.Fatal("static and dynamic merged")
	}
	scopeSeeds(t, d, "a", old.ID, cur.ID)
	g.Seq = 3
	d = scopeUpdate(t, &s, Changes{Through: 3, Rows: []Mutation{g}}, 3)
	if len(d.Seeds) != 0 || len(d.Ends) != 1 {
		t.Fatal(d)
	}
	g.Seq, g.Data.Filter = 4, "state=STATE_ONLINE"
	d = scopeUpdate(t, &s, Changes{Through: 4, Rows: []Mutation{g}}, 4)
	if newTimeline(s.Segments).allowed(sel, d.At) {
		t.Fatal("unstable group remains eligible")
	}
	scopeSeeds(t, d, "a", cur.ID, "")
	g.Seq, g.Data.Filter = 5, `tags.floor="south"`
	d = scopeUpdate(t, &s, Changes{Through: 5, Rows: []Mutation{g}}, 5)
	b := scopeObject(t, &s, sel, "b")
	scopeSeeds(t, d, "b", "", b.ID)
	d = scopeUpdate(t, &s, Changes{Through: 6, Rows: []Mutation{
		{Key: groupKey("s"), Seq: 6}, {Key: scopeLink("s", "a"), Seq: 6},
	}}, 6)
	if len(d.Seeds) != 2 || len(d.Ends) != 2 || len(d.Adds) != 2 {
		t.Fatal(d)
	}
	a := scopeObject(t, &s, sel, "a")
	d = scopeUpdate(t, &s, Changes{Through: 7, Rows: []Mutation{
		{Key: groupKey("s"), Seq: 7, Delete: true},
	}}, 7)
	scopeSeeds(t, d, "a", a.ID, "")
	if got := newTimeline(s.Segments).groupIDs("a", d.At); !slices.Equal(got, []string{"f"}) {
		t.Fatal(got)
	}
}

func TestProjectionSparseVariants(t *testing.T) {
	sel := Selector{All: true}
	r := scopeWaiting(ruleengine.Hold, sel)
	r.Version.Spec.Draft.Managed.Variants = map[string]ruleengine.Definition{
		"a": scopeWindow(ruleengine.Missing), "b": scopeWindow(""),
	}
	r.Items = append(r.Items, Item{}, Item{Enabled: true, Binding: Binding{Selector: sel}, Until: scopeTime(1)},
		Item{Enabled: true, Binding: Binding{Selector: sel}, From: scopeTime(3)}, Item{Enabled: true})
	p := scopeWaiting(ruleengine.Missing, sel)
	p.State = "PREPARING"
	s := Snapshot{Releases: []Release{r, p, scopeWaiting("", sel)}}
	c := scopeFull(1)
	c.Rows = append(c.Rows, scopeDevice(1, "c", "south"))
	d := scopeUpdate(t, &s, c, 1)
	a := scopeObject(t, &s, sel, "a")
	h := scopeObject(t, &s, sel, "c")
	scopeSeeds(t, d, "a", "", a.ID)
	d = scopeUpdate(t, &s, Changes{Through: 2, Rows: []Mutation{
		{Seq: 2, Key: deviceKey("b"), Delete: true}, {Seq: 2, Key: deviceKey("c"), Delete: true},
	}}, 2)
	scopeSeeds(t, d, "c", h.ID, "")
}

func TestProjectionUnfrozenProduct(t *testing.T) {
	sel := Selector{Devices: []string{"a"}}
	s := Snapshot{Releases: []Release{scopeWaiting(ruleengine.Missing, sel)}}
	c := scopeFull(1)
	c.Rows[0].Data.ProductID = "fan"
	d := scopeUpdate(t, &s, c, 1)
	if len(d.Seeds) != 0 {
		t.Fatal("opened on unapproved product")
	}
}

func TestProjectionUnrelatedMembership(t *testing.T) {
	sel := Selector{Groups: []string{"f", "s"}}
	s := Snapshot{Releases: []Release{scopeWaiting(ruleengine.Missing, sel)}}
	scopeUpdate(t, &s, scopeFull(1), 1)
	initial := scopeObject(t, &s, sel, "a")
	d := scopeUpdate(t, &s, Changes{Through: 2, Rows: []Mutation{{Seq: 2, Key: scopeLink("s", "a"), Delete: true}}}, 2)
	if len(d.Seeds) != 0 || scopeObject(t, &s, sel, "a").ID != initial.ID {
		t.Fatal("overlap reset wait", d)
	}
}

func TestProjectionRejectsBrokenHistory(t *testing.T) {
	s := Snapshot{}
	scopeUpdate(t, &s, scopeFull(1), 1)
	reject := func(c Changes) {
		t.Helper()
		if _, err := buildProjection(t.Context(), s, c, scopeTime(2)); !errors.Is(err, ErrIncomplete) {
			t.Fatal(c, err)
		}
	}
	for _, c := range []Changes{
		{Through: 0, Full: true},
		{Through: 2},
		{Through: 2, Rows: []Mutation{scopeDevice(1, "a", "")}},
		{Through: 3, Rows: []Mutation{scopeDevice(3, "a", "")}},
		{Through: 3, Rows: []Mutation{scopeDevice(2, "a", ""), scopeDevice(3, "a", ""), scopeDevice(2, "a", "")}},
		{Through: 2, Rows: []Mutation{scopeDevice(2, "a", ""), scopeDevice(3, "a", "")}},
		{Through: 2, Full: true, Rows: []Mutation{scopeDevice(1, "a", "")}},
		{Through: 2, Full: true, Rows: []Mutation{{Seq: 2, Delete: true, Key: deviceKey("a")}}},
	} {
		reject(c)
	}
	for _, key := range []Key{
		{},
		{Kind: devices, ID: "a", Parent: "b"},
		{Kind: "OTHER", ID: "a", Parent: "a"},
		scopeLink("unknown", "a"), scopeLink("s", "unknown"), scopeLink("f", "a"),
	} {
		reject(Changes{Through: 2, Rows: []Mutation{{Key: key, Seq: 2}}})
	}
	c := Changes{Through: 2, Rows: []Mutation{scopeDevice(2, "a", "south")}}
	if _, err := buildProjection(t.Context(), Snapshot{}, c, scopeTime(2)); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	if _, err := buildProjection(t.Context(), s, c, s.LastCutover); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	s.Segments = append(s.Segments, s.Segments[0])
	if _, err := buildProjection(t.Context(), s, c, scopeTime(2)); !errors.Is(err, ErrIncomplete) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := buildProjection(ctx, s, c, scopeTime(2)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
