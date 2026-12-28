package catalog

import (
	"slices"
	"testing"
	"time"
)

func scopeTime(offset int64) time.Time { return time.Unix(1800+offset, 0).UTC() }

func scopePart(k Key, id string, from, to int64) Segment {
	s := Segment{Key: k, ID: id, From: scopeTime(from)}
	if to > 0 {
		s.Until = scopeTime(to)
	}
	return s
}

func scopeLink(group, id string) Key { return Key{Kind: members, Parent: group, ID: id} }

func TestTimelineSelectors(t *testing.T) {
	for _, tc := range []struct {
		input Selector
		name  string
		ids   []string
	}{
		{Selector{}, "BINDING", nil},
		{Selector{Apps: []string{"client"}}, "BINDING", nil},
		{Selector{All: true}, "ALL", nil},
		{Selector{ProductID: "p"}, "PRODUCT", []string{"p"}},
		{Selector{Groups: []string{"g"}, ProductID: "p"}, "MULTI_GROUPS", []string{"g"}},
		{Selector{Devices: []string{"a", "b"}, Groups: []string{"g"}}, "MULTI_DEVICES", []string{"a", "b"}},
	} {
		key, ids := tc.input.index()
		if key != tc.name || !slices.Equal(ids, tc.ids) || tc.input.bound() != (key == "BINDING") {
			t.Fatal(tc.input, key, ids)
		}
	}
}

func TestTimelineHalfOpen(t *testing.T) {
	a := scopePart(deviceKey("a"), "first", 1, 4)
	b := scopePart(deviceKey("a"), "last", 6, 0)
	same := scopePart(deviceKey("a"), "empty", 4, 4)
	zero := scopePart(deviceKey("a"), "empty", 6, 6)
	history := newTimeline([]Segment{b, same, zero, a})
	for _, tc := range []struct {
		at int64
		id string
	}{{0, ""}, {1, "first"}, {3, "first"}, {4, ""}, {5, ""}, {6, "last"}, {7, "last"}} {
		s, ok := history.at(a.Key, scopeTime(tc.at))
		if s.ID != tc.id || ok != (tc.id != "") {
			t.Fatal(tc, s)
		}
	}
	if !a.Data.Since.IsZero() {
		t.Fatal("mutated snapshot")
	}
}

func TestTimelineUnion(t *testing.T) {
	rows := make([]Segment, 1, 11)
	rows[0] = scopePart(deviceKey("d"), "device", 1, 0)
	for _, g := range []string{"g", "h", "j", "k"} {
		rows = append(rows, scopePart(groupKey(g), g, 1, 0))
	}
	rows = append(rows,
		scopePart(scopeLink("g", "d"), "first", 2, 4),
		scopePart(scopeLink("h", "d"), "bridge", 3, 6),
		scopePart(scopeLink("j", "d"), "last", 5, 7),
		scopePart(scopeLink("k", "d"), "next", 7, 9),
		scopePart(scopeLink("h", "d"), "tieB", 10, 0),
		scopePart(scopeLink("g", "d"), "tieA", 10, 11),
	)
	history := newTimeline(rows)
	sel := Selector{Groups: []string{"k", "h", "g", "j"}}
	for _, tc := range []struct {
		at    int64
		id    string
		since int64
	}{
		{1, "", 0},
		{2, "first", 2},
		{3, "first", 2},
		{4, "first", 2},
		{5, "first", 2},
		{6, "first", 2},
		{7, "next", 7},
		{8, "next", 7},
		{9, "", 0},
		{10, "tieA", 10},
		{11, "tieA", 10},
	} {
		s, ok := history.resolve(sel, "d", scopeTime(tc.at))
		if s.ID != tc.id || ok != (tc.id != "") || ok && !s.Data.Since.Equal(scopeTime(tc.since)) {
			t.Fatal(tc, s)
		}
	}
	if got := history.groupIDs("d", scopeTime(3)); !slices.Equal(got, []string{"g", "h"}) {
		t.Fatal(got)
	}
	if got := history.groupIDs("d", scopeTime(6)); !slices.Equal(got, []string{"j"}) {
		t.Fatal(got)
	}
}

func TestTimelineObjectIntersections(t *testing.T) {
	a := scopePart(deviceKey("a"), "a-1", 2, 4)
	a.Data.ProductID = "p"
	b := scopePart(deviceKey("b"), "b-1", 2, 0)
	b.Data.ProductID = "p"
	c := scopePart(deviceKey("c"), "c-1", 2, 0)
	c.Data.ProductID = "q"
	d := scopePart(deviceKey("d"), "d-1", 2, 0)
	d.Data.Disabled = true
	a2 := scopePart(deviceKey("a"), "a-2", 4, 0)
	a2.Data.ProductID = "q"
	invalid := scopePart(groupKey("u"), "unstable", 1, 0)
	invalid.Data = Metadata{Dynamic: true, Filter: "state=STATE_ONLINE"}
	history := newTimeline([]Segment{
		invalid, a2, b, c, d, a,
		scopePart(groupKey("g"), "group", 1, 0),
		scopePart(scopeLink("g", "a"), "m-1", 2, 0),
		scopePart(scopeLink("g", "c"), "m-3", 2, 0),
		scopePart(scopeLink("u", "a"), "unknown", 2, 0),
	})
	for _, tc := range []struct {
		sel  Selector
		at   int64
		want []string
	}{
		{Selector{}, 3, nil},
		{Selector{All: true}, 3, []string{"a", "b", "c"}},
		{Selector{Devices: []string{"b", "b", "d", "c", "missing"}}, 3, []string{"b", "c"}},
		{Selector{ProductID: "p"}, 3, []string{"a", "b"}},
		{Selector{ProductID: "p"}, 4, []string{"b"}},
		{Selector{Groups: []string{"g"}}, 3, []string{"a", "c"}},
		{Selector{Groups: []string{"g"}, ProductID: "p"}, 3, []string{"a"}},
		{Selector{Groups: []string{"g"}, Devices: []string{"b", "c"}}, 3, []string{"c"}},
		{Selector{Groups: []string{"u"}}, 3, nil},
		{Selector{Groups: []string{"g", "unknown"}}, 3, nil},
	} {
		members := history.objects(tc.sel, scopeTime(tc.at))
		got := make([]string, len(members))
		for i := range members {
			got[i] = members[i].Key.ID
		}
		if !slices.Equal(got, tc.want) {
			t.Fatal(tc, got)
		}
	}
	if _, ok := history.resolve(Selector{}, "", scopeTime(3)); !ok {
		t.Fatal("bound object missing")
	}
	if _, ok := history.resolve(Selector{}, "a", scopeTime(3)); ok {
		t.Fatal("bound selector accepted device")
	}
	if _, ok := history.resolve(Selector{Devices: []string{"b"}}, "a", scopeTime(3)); ok {
		t.Fatal("explicit mismatch")
	}
	if s, ok := history.resolve(Selector{Groups: []string{"g"}}, "a", scopeTime(4)); !ok || s.ID != "a-2" {
		t.Fatal("device switched products without new segment")
	}
}
