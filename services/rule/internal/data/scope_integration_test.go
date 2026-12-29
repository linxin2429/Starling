//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestScopeStore(t *testing.T) {
	pools := testkit.Open(t)
	for _, tc := range []struct {
		name string
		test func(*testing.T, *Store, *clock.Fake, string)
	}{
		{"watermark", scopeWatermark},
		{"gap", scopeHistoryGap},
		{"empty-gap", scopeEmptyGap},
		{"batch", scopeBatches},
		{"timeline", scopeTimeline},
		{"expiry", scopeExpiry},
		{"corrupt", scopeCorruption},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFake(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC))
			s := &Store{DB: pools.App, Clock: clk}
			tenant := idgen.NewString()
			require.NoError(t, s.Ensure(t.Context(), tenant))
			tc.test(t, s, clk, tenant)
		})
	}
}

func scopeWatermark(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	_, err := s.Acquire(ctx, tenant, "", 0)
	require.ErrorIs(t, err, catalog.ErrDenied)
	_, err = s.Acquire(ctx, idgen.NewString(), "a", 0)
	require.ErrorIs(t, err, catalog.ErrMissing)
	m, err := s.Acquire(ctx, tenant, "a", 0)
	require.NoError(t, err)
	b, err := s.Acquire(ctx, tenant, "b", 0)
	require.NoError(t, err)
	require.Equal(t, m.Owner, b.Owner)
	require.Equal(t, m.Fence, b.Fence)
	require.True(t, m.LeaseUntil.Equal(b.LeaseUntil))
	clk.Advance(time.Second)
	covered, err := s.Cover(ctx, m, "b", [32]byte{1})
	require.NoError(t, err)
	d := catalog.Delta{At: clk.Now(), Through: 5}
	require.NoError(t, s.UpdateScope(ctx, m, d))
	snap, err := s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.True(t, snap.Ready)
	require.EqualValues(t, 5, snap.ScopeSeq)
	require.EqualValues(t, 1, snap.Generation)
	require.True(t, covered.CoveredBefore.Equal(snap.LastCutover))
	require.True(t, snap.CheckedAt.Equal(m.LeaseUntil.Add(-scopeLease)))
	require.ErrorIs(t, s.UpdateScope(ctx, m, d), catalog.ErrConflict)
	_, err = s.Acquire(ctx, tenant, "a", m.Generation)
	require.ErrorIs(t, err, catalog.ErrConflict)
	unchanged, err := s.Mark(ctx, tenant, false)
	require.NoError(t, err)
	require.Equal(t, snap.Mark, unchanged)
	m, err = s.Acquire(ctx, tenant, "a", snap.Generation)
	require.NoError(t, err)
	require.ErrorIs(t, s.UpdateScope(ctx, m, catalog.Delta{Through: 4}), catalog.ErrConflict)
	require.ErrorIs(t, s.UpdateScope(ctx, m, catalog.Delta{Through: 5, Seeds: []catalog.Seed{{}}}), catalog.ErrConflict)
	bad := m
	bad.ScopeSeq--
	require.ErrorIs(t, s.UpdateScope(ctx, bad, d), catalog.ErrConflict)
	require.NoError(t, s.UpdateScope(ctx, m, d))
	check, err := s.Mark(ctx, tenant, false)
	require.NoError(t, err)
	require.Equal(t, snap.Generation, check.Generation)
	require.True(t, check.CheckedAt.Equal(clk.Now()))
	clk.Advance(scopeLease)
	require.ErrorIs(t, s.UpdateScope(ctx, m, d), catalog.ErrConflict)
	b, err = s.Acquire(ctx, tenant, "b", check.Generation)
	require.NoError(t, err)
	require.Equal(t, "b", b.Owner)
	require.Greater(t, b.Fence, m.Fence)
	require.ErrorIs(t, s.UpdateScope(ctx, m, d), catalog.ErrConflict)
}

func scopeBatchDelta(n int, at time.Time) catalog.Delta {
	d := catalog.Delta{Through: 1, At: at, Adds: make([]catalog.Segment, n), Seeds: make([]catalog.Seed, n)}
	release, binding, group := idgen.NewString(), idgen.NewString(), idgen.NewString()
	for i := range n {
		id, segment := idgen.NewString(), idgen.NewString()
		d.Adds[i] = catalog.Segment{
			Key: catalog.Key{Kind: "MEMBER", Parent: group, ID: id}, ID: segment, Seq: 1, From: at,
			Data: catalog.Metadata{Since: at, Tags: map[string]string{"floor": "north"}},
		}
		d.Seeds[i] = catalog.Seed{
			ID: idgen.NewString(), ReleaseID: release, BindingID: binding, ObjectID: id, SegmentID: segment, At: at,
		}
	}
	return d
}

func scopeBatches(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	m, err := s.Acquire(ctx, tenant, "a", 0)
	require.NoError(t, err)
	d := scopeBatchDelta(scopeBatch+1, clk.Now())
	require.NoError(t, s.UpdateScope(ctx, m, d))
	require.True(t, d.Adds[0].Data.Since.Equal(d.At))
	snap, err := s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.Len(t, snap.Segments, scopeBatch+1)
	for i := range snap.Segments {
		v := &snap.Segments[i]
		require.True(t, v.From.Equal(snap.LastCutover) && v.Data.Since.Equal(v.From) && v.Until.IsZero())
		require.Equal(t, "north", v.Data.Tags["floor"])
	}
	requireSeeds(t, s, tenant, snap.LastCutover, scopeBatch+1, false)
	other := idgen.NewString()
	require.NoError(t, s.Ensure(ctx, other))
	cross, err := s.Snapshot(ctx, other)
	require.NoError(t, err)
	require.Empty(t, cross.Segments)
	m, err = s.Acquire(ctx, tenant, "a", snap.Generation)
	require.NoError(t, err)
	remove := catalog.Delta{Through: 2, At: clk.Now().Add(time.Millisecond), Ends: snap.Segments, Seeds: d.Seeds}
	for i := range remove.Seeds {
		remove.Seeds[i].Cancel = true
		remove.Seeds[i].ID = idgen.NewString()
	}
	// 第二批失配须撤回第一批已完成的关闭。
	last := &remove.Ends[len(remove.Ends)-1]
	valid := last.ID
	last.ID = idgen.NewString()
	require.ErrorIs(t, s.UpdateScope(ctx, m, remove), catalog.ErrConflict)
	last.ID = valid
	require.NoError(t, s.UpdateScope(ctx, m, remove))
	snap, err = s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	for i := range snap.Segments {
		require.True(t, snap.Segments[i].Until.Equal(snap.LastCutover))
	}
	requireSeeds(t, s, tenant, snap.LastCutover, scopeBatch+1, true)
	clk.Advance(32 * 24 * time.Hour)
	snap, err = s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.Empty(t, snap.Segments)
}

func requireSeeds(t *testing.T, s *Store, tenant string, at time.Time, n int, cancel bool) {
	t.Helper()
	var count int
	require.NoError(t, s.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return s.DB.Conn(ctx).Raw(`SELECT count(*) FROM rule_stage
   WHERE tenant_id=? AND activate_at=? AND cancel_wait=?`, tenant, at, cancel).Row().Scan(&count)
	}))
	require.Equal(t, n, count)
}

func scopeTimeline(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	m, err := s.Acquire(ctx, tenant, "a", 0)
	require.NoError(t, err)
	d := scopeBatchDelta(1, clk.Now())
	require.NoError(t, s.UpdateScope(ctx, m, d))
	m, err = s.Acquire(ctx, tenant, "a", 1)
	require.NoError(t, err)
	old := d.Adds[0]
	transient := old
	transient.ID = idgen.NewString()
	transient.From, transient.Until, transient.Data.Since = clk.Now(), clk.Now(), clk.Now()
	next := transient
	next.ID = idgen.NewString()
	next.Until = time.Time{}
	next.Data.Since = m.LastCutover
	d = catalog.Delta{Through: 2, At: clk.Now(), Ends: []catalog.Segment{old}, Adds: []catalog.Segment{transient, next}}
	require.NoError(t, s.UpdateScope(ctx, m, d))
	snap, err := s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.Len(t, snap.Segments, 3)
	for i := range snap.Segments {
		v := &snap.Segments[i]
		switch v.ID {
		case old.ID:
			require.True(t, v.Until.Equal(snap.LastCutover) && v.From.Before(v.Until))
		case transient.ID:
			require.True(t, v.From.Equal(snap.LastCutover) && v.From.Equal(v.Until))
		case next.ID:
			require.True(t, v.Until.IsZero() && v.Data.Since.Equal(m.LastCutover))
		default:
			t.Fatal("unexpected segment", v.ID)
		}
	}
}

type scopeExpiryClock struct {
	clock.Clock
	reads int
}

func (c *scopeExpiryClock) Now() time.Time {
	c.reads++
	if c.reads > 2 {
		return c.Clock.Now().Add(scopeLease)
	}
	return c.Clock.Now()
}

func scopeExpiry(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	m, err := s.Acquire(ctx, tenant, "a", 0)
	require.NoError(t, err)
	d := scopeBatchDelta(2, clk.Now())
	s.Clock = &scopeExpiryClock{Clock: clk}
	require.ErrorIs(t, s.UpdateScope(ctx, m, d), catalog.ErrConflict)
	s.Clock = clk
	snap, err := s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.Empty(t, snap.Segments)
	require.False(t, snap.Ready)
	requireSeeds(t, s, tenant, scopeBoundary(&m, clk.Now(), d.At), 0, false)
}

func scopeCorruption(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	_, err := s.Snapshot(ctx, idgen.NewString())
	require.ErrorIs(t, err, catalog.ErrMissing)
	m, err := s.Acquire(ctx, tenant, "a", 0)
	require.NoError(t, err)
	d := scopeBatchDelta(1, clk.Now())
	d.Adds[0].Data.Tags["bad"] = "\xff"
	require.Error(t, s.UpdateScope(ctx, m, d))
	delete(d.Adds[0].Data.Tags, "bad")
	require.NoError(t, s.UpdateScope(ctx, m, d))
	require.NoError(t, s.InTx(ctx, tenant, func(ctx context.Context) error {
		return s.DB.Conn(ctx).Exec("UPDATE rule_scope SET content=? WHERE tenant_id=?", []byte("{}!"), tenant).Error
	}))
	_, err = s.Snapshot(ctx, tenant)
	require.Error(t, err)
}

// 已过设备保留期，原对象仍在但不能证明期间没有撤销与重新加入。
type scopeRebuild struct {
	catalog.Access
	device catalog.Segment
}

func (a *scopeRebuild) Changes(_ context.Context, m catalog.Mark) (catalog.Changes, error) {
	if m.ScopeSeq != 1 {
		return catalog.Changes{Through: m.ScopeSeq}, nil
	}
	return catalog.Changes{Through: 42, Gap: true, Full: true, Rows: []catalog.Mutation{{
		Key: a.device.Key, Data: a.device.Data, Seq: 42,
	}}}, nil
}

func scopeHistoryGap(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	m, err := s.Acquire(ctx, tenant, "before", 0)
	require.NoError(t, err)
	d := scopeBatchDelta(1, clk.Now())
	before := &d.Adds[0]
	before.Kind, before.Parent = "DEVICE", before.Key.ID
	before.Data.ProductID, before.Data.Revision = idgen.NewString(), 1
	d.Seeds = nil
	require.NoError(t, s.UpdateScope(ctx, m, d))
	m, err = s.Mark(ctx, tenant, false)
	require.NoError(t, err)
	m, err = s.Cover(ctx, m, "before", [32]byte{})
	require.NoError(t, err)
	from := m.ScopeCoveredBefore
	require.True(t, from.Equal(m.CoveredBefore))
	clk.Advance(8 * 24 * time.Hour)
	// 设备已失联，纯平台请求仍会前推通用目录上界。
	m, err = s.Cover(ctx, m, "platform", [32]byte{})
	require.NoError(t, err)
	require.True(t, m.CoveredBefore.After(from))
	require.True(t, m.ScopeCoveredBefore.Equal(from))
	access := &scopeRebuild{device: *before}
	leader := catalog.New(s, access, clk, "leader", nil)
	q := workflow.Selection{
		TenantID: tenant, DeviceID: before.Key.ID, ProductID: before.Data.ProductID,
		Kind: ruleengine.Property, Keys: []string{"temperature"}, At: clk.Now().Add(-time.Minute),
	}
	_, err = leader.Select(ctx, q)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	snap, err := s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.True(t, snap.Ready)
	require.EqualValues(t, 42, snap.ScopeSeq)
	require.Len(t, snap.Segments, 3)
	until := snap.LastCutover
	require.False(t, until.Before(m.CoveredBefore))
	for i := range snap.Segments {
		v := &snap.Segments[i]
		switch {
		case v.Kind == "GAP":
			require.True(t, v.From.Equal(from) && v.Until.Equal(until))
		case v.ID == before.ID:
			require.True(t, v.Until.Equal(from))
		default:
			require.Equal(t, before.Key, v.Key)
			require.True(t, v.From.Equal(until) && v.Until.IsZero())
		}
	}
	clk.Advance(4 * time.Second)
	for _, reader := range []*catalog.Catalog{leader, catalog.New(s, access, clk, "follower", nil)} {
		checkScopeGap(t, reader, q, from, until)
	}
}

func checkScopeGap(t *testing.T, reader *catalog.Catalog, q workflow.Selection, from, until time.Time) {
	t.Helper()
	for _, at := range []time.Time{q.At, from, until.Add(-time.Microsecond)} {
		q.At = at
		_, err := reader.Select(t.Context(), q)
		require.ErrorIs(t, err, catalog.ErrIncomplete)
	}
	for _, at := range []time.Time{from.Add(-time.Microsecond), until} {
		q.At = at
		rows, err := reader.Select(t.Context(), q)
		require.NoError(t, err)
		require.Empty(t, rows)
	}
	q.DeviceID, q.ProductID, q.At, q.Kind = "", "", from, ruleengine.Security
	rows, err := reader.Select(t.Context(), q)
	require.NoError(t, err)
	require.Empty(t, rows)
}

func scopeEmptyGap(t *testing.T, s *Store, clk *clock.Fake, tenant string) {
	t.Helper()
	ctx := t.Context()
	m, err := s.Acquire(ctx, tenant, "leader", 0)
	require.NoError(t, err)
	require.ErrorIs(t, s.UpdateScope(ctx, m, catalog.Delta{Gap: true}), catalog.ErrConflict)
	require.NoError(t, s.UpdateScope(ctx, m, catalog.Delta{At: clk.Now()}))
	snap, err := s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.Empty(t, snap.Segments)
	clk.Advance(8 * 24 * time.Hour)
	m, err = s.Acquire(ctx, tenant, "leader", 1)
	require.NoError(t, err)
	require.NoError(t, s.UpdateScope(ctx, m, catalog.Delta{At: clk.Now(), Gap: true, Through: 10}))
	clk.Advance(32 * 24 * time.Hour)
	snap, err = s.Snapshot(ctx, tenant)
	require.NoError(t, err)
	require.Len(t, snap.Segments, 1)
	require.Equal(t, "GAP", snap.Segments[0].Kind)
	require.True(t, m.ScopeCoveredBefore.Equal(snap.Segments[0].From))
}
