package biz

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChangePageContinuity(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 27, 3, 0, 0, 0, time.UTC)
	a := ScopeChange{Seq: 2, Ordinal: 0, PartCount: 2, ChangedAt: at}
	b := ScopeChange{Seq: 2, Ordinal: 1, PartCount: 2, ChangedAt: at}
	c := ScopeChange{Seq: 3, Ordinal: 0, PartCount: 1, ChangedAt: at.Add(time.Microsecond)}
	q := ChangeQuery{After: 1, Through: 3, Limit: 3}
	page := ChangePage{Through: 3, Changes: []ScopeChange{a, b, c}}
	require.NoError(t, page.check(q))
	assert.False(t, page.More)
	first := ChangePage{Through: 3, Changes: []ScopeChange{a}}
	require.NoError(t, first.check(ChangeQuery{After: 1, Through: 3, Limit: 1}))
	assert.True(t, first.More)
	p := &ChangePosition{Seq: 2, Ordinal: 0, PartCount: 2, ChangedAt: at}
	last := ChangePage{Through: 3, Changes: []ScopeChange{b, c}}
	require.NoError(t, last.check(ChangeQuery{After: 1, Through: 3, Position: p, Limit: 2}))
	assert.False(t, last.More)
	for _, tc := range []struct {
		name    string
		changes []ScopeChange
	}{
		{"empty", nil},
		{"gap", []ScopeChange{c}},
		{"short", []ScopeChange{a}},
		{"missing_tail", []ScopeChange{a, b}},
		{"first_missing", []ScopeChange{b, c}},
		{"repeat", []ScopeChange{a, a, b}},
		{"reverse", []ScopeChange{b, a, c}},
		{"no_count", []ScopeChange{{Seq: 2, Ordinal: 0, ChangedAt: at}}},
		{"bad_time", []ScopeChange{a, {Seq: 2, Ordinal: 1, PartCount: 2, ChangedAt: c.ChangedAt}, c}},
		{"bad_count", []ScopeChange{a, {Seq: 2, Ordinal: 1, PartCount: 3, ChangedAt: at}, c}},
		{"backward", []ScopeChange{a, b, {Seq: 3, PartCount: 1, ChangedAt: at}}},
		{"extra", []ScopeChange{a, b, c, {Seq: 4, PartCount: 1, ChangedAt: at.Add(time.Second)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := ChangePage{Through: 3, Changes: tc.changes}
			require.ErrorIs(t, p.check(q), ErrRuleScopeGap)
		})
	}
}
