package pg

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

func TestRollupVerifyRosterPage(t *testing.T) {
	t.Parallel()
	a, b, c := idgen.New(), idgen.New(), idgen.New()
	ids := []uuid.UUID{a, b, c}
	rollup.SortIDs(ids)
	a, b, c = ids[0], ids[1], ids[2]
	body := rollup.PackIDs([]uuid.UUID{a, c})
	digest := sha256.Sum256(body)
	h := rosterHeader{
		PageNo: 1, FirstDeviceID: a, LastDeviceID: c, PageDigest: digest[:], BodySize: len(body),
	}
	frame := rollup.Frame{
		GenerationID: idgen.New(), Revision: 2, ComputeTime: time.Unix(10, 0), Size: 2, Pages: 1, Digest: digest,
	}
	key := pageKey{digest: digest, no: 1}
	for _, tc := range []struct {
		name  string
		raw   []byte
		valid bool
	}{
		{"valid", body, true},
		{"truncated", body[1:], false},
		{"mismatched", rollup.PackIDs([]uuid.UUID{a, b}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			budget := newBudget([]uuid.UUID{b, c})
			copyFrame := frame
			budget.add(&copyFrame)
			set := budget.selections[digest]
			require.NoError(t, budget.considerPages(set, []rosterHeader{h}))
			require.NoError(t, budget.verifyBody(key, tc.raw))
			require.Equal(t, !tc.valid, set.invalid)
			require.False(t, set.members[b])
			require.Equal(t, tc.valid, set.members[c])
			require.ErrorIs(t, budget.verifyBody(key, tc.raw), biz.ErrUnavailable)
		})
	}
	for _, ids := range [][]uuid.UUID{nil, {a, a}, {c, a}, {a, b}, {b, c}} {
		raw := rollup.PackIDs(ids)
		d := sha256.Sum256(raw)
		other := h
		other.BodySize, other.PageDigest = len(raw), d[:]
		_, ok := other.unpack(raw)
		require.False(t, ok)
	}
}

func TestRollupRosterBudget(t *testing.T) {
	t.Parallel()
	device := idgen.New()
	b := newBudget([]uuid.UUID{device})
	for range 64 {
		require.NoError(t, b.addQuery())
	}
	require.ErrorIs(t, b.addQuery(), biz.ErrRosterBudgetExceeded)
	now := time.Unix(10, 0)
	f := rollup.Frame{GenerationID: idgen.New(), ComputeTime: now, Revision: 1, Size: 1, Pages: 1}
	b.add(&f)
	selection := b.selections[f.Digest]
	require.False(t, selection.invalid)
	other := f
	other.Size++
	b.add(&other)
	require.True(t, selection.invalid)
	for _, size := range []int{-1, 0, 100001} {
		other = f
		other.Size = size
		b.add(&other)
		require.True(t, other.Invalid)
	}
	h := rosterHeader{
		PageNo: 1, FirstDeviceID: device, LastDeviceID: device, BodySize: 16, PageDigest: make([]byte, 32),
	}
	b.total = 4 << 20
	require.ErrorIs(t, b.considerPages(selection, []rosterHeader{h}), biz.ErrRosterBudgetExceeded)
	for _, pages := range [][]rosterHeader{nil, {{}}, {{PageNo: 1, BodySize: 15}}} {
		fresh := rosterSelection{digest: f.Digest, pages: 1, size: 1}
		require.NoError(t, b.considerPages(&fresh, pages))
		require.True(t, fresh.invalid)
	}
}

func TestRollupWindowCommitFence(t *testing.T) {
	t.Parallel()
	now := time.Unix(10, 0)
	r := windowRow{
		ID: idgen.New(), PolicyID: idgen.New(), GenerationID: idgen.New(), TargetFireAt: now,
		LeaseUntil: now.Add(time.Minute), LeaseVersion: 4, PageToken: "next", State: "sealed",
		PageCount: 2, ExpectedRows: 3, RepairSeq: 1, PolicyRevision: 7, CoverageRevision: []byte{1, 2, 3},
	}
	plan := rollup.Plan{Policy: rollup.Policy{ID: r.PolicyID, Revision: r.PolicyRevision}}
	w := r.window(plan)
	require.True(t, r.matches(w, plan, now))
	require.False(t, r.matches(w, plan, r.LeaseUntil))
	for _, mutate := range []func(*windowRow){
		func(x *windowRow) { x.GenerationID = idgen.New() },
		func(x *windowRow) { x.PolicyID = idgen.New() },
		func(x *windowRow) { x.PolicyRevision++ },
		func(x *windowRow) { x.RepairSeq++ },
		func(x *windowRow) { x.TargetFireAt = now.Add(time.Second) },
		func(x *windowRow) { x.LeaseVersion++ },
		func(x *windowRow) { x.PageCount++ },
		func(x *windowRow) { x.PageToken = "different" },
		func(x *windowRow) { x.ExpectedRows++ },
		func(x *windowRow) { x.State = "reading" },
		func(x *windowRow) { x.CoverageRevision = slices.Concat(x.CoverageRevision, []byte{0}) },
	} {
		other := r
		mutate(&other)
		require.False(t, other.matches(w, plan, now))
	}
}

func TestRollupReconcileAfterWithdrawal(t *testing.T) {
	t.Parallel()
	now := time.Unix(10, 0)
	for _, tc := range []struct {
		enabled, pending bool
		state            string
		next, check      time.Duration
	}{
		{true, false, rollup.Active, 5 * time.Second, 10 * time.Minute},
		{true, true, rollup.Active, 5 * time.Second, 0},
		{false, true, "disabling", 5 * time.Second, 0},
		{false, false, rollup.Disabled, 24 * time.Hour, 10 * time.Minute},
	} {
		s := rollup.Schedule{State: "disabling", DesiredEnabled: tc.enabled, Revision: 1}
		if tc.enabled {
			s.State = "registering"
		}
		state, next, reconcile := nextReconcile(s, now, tc.pending)
		require.Equal(t, tc.state, state)
		require.Equal(t, now.Add(tc.next), next)
		require.Equal(t, now.Add(tc.check), reconcile)
	}
}
