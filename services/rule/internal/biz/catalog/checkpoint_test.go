package catalog

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestSeedCheckpointReentry(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	p := f.policy()
	p.Template.Kind = "MISSING_POINT"
	p.Template.Base = Settings{
		RaiseAfter: new(90 * time.Second),
		FirstGrace: new(120 * time.Second),
		Lateness:   new(5 * time.Second),
	}
	p.Template.Overrides = nil
	p.Selector = Selector{ProductID: "model"}
	v := &f.store.view
	for i := range 499 {
		key := fmt.Sprintf("C%03d", i)
		v.Segments = append(v.Segments, Segment{
			ID: idgen.NewString(), Key: deviceKey(key), Seq: 1, From: f.now(),
			Data: Metadata{ProductID: "model", Since: f.now()},
		})
	}
	r, err := f.Manage(ctx, p)
	require.NoError(t, err)
	first, err := f.Prepare(ctx, p.TenantID, r.ID)
	require.NoError(t, err)
	require.Len(t, first.seeds, 501)
	page, err := f.Apply(ctx, first, Checkpoint{})
	require.NoError(t, err)
	require.Equal(t, 500, page.Cursor)
	require.Len(t, f.store.seeds, 500)
	before := v.Segments[0]
	f.store.clk.Advance(time.Second)
	v.Segments[0].Until = f.now()
	fresh := before
	fresh.From, fresh.Data.Since, fresh.ID, fresh.Seq = f.now(), f.now(), idgen.NewString(), 2
	v.Segments = append(v.Segments, fresh)
	v.ScopeSeq, v.Generation, v.LastCutover = 2, v.Generation+1, f.now()
	changed, err := f.Prepare(ctx, p.TenantID, r.ID)
	require.NoError(t, err)
	second, err := f.Apply(ctx, changed, page.Checkpoint)
	require.NoError(t, err)
	require.Equal(t, 500, second.Cursor)
	require.EqualValues(t, 2, second.ScopeSeq)
	require.Equal(t, fresh.ID, f.store.seeds[500].SegmentID)
	require.NotEqual(t, before.ID, f.store.seeds[500].SegmentID)
	tail, err := f.Apply(ctx, changed, second.Checkpoint)
	require.NoError(t, err)
	require.Equal(t, 501, tail.Cursor)
	require.False(t, tail.Done)
	committed, err := f.Apply(ctx, changed, tail.Checkpoint)
	require.NoError(t, err)
	require.True(t, committed.Done)
}

func TestCheckpointIdentity(t *testing.T) {
	p := Prepared{
		snapshot: &view{Snapshot: Snapshot{Mark: Mark{Generation: 8, ScopeSeq: 3}}},
		release:  Release{Stamp: Stamp{ID: "release"}},
		seeds:    make([]Seed, 501),
	}
	pos := p.position(Checkpoint{})
	pos.Cursor = 500
	require.Equal(t, pos, p.position(pos))
	for _, alter := range []func(c *Checkpoint){
		func(c *Checkpoint) { c.Release = "different" }, func(c *Checkpoint) { c.Generation-- }, func(c *Checkpoint) { c.ScopeSeq-- }, func(c *Checkpoint) { c.Total-- },
	} {
		old := pos
		alter(&old)
		require.Zero(t, p.position(old).Cursor)
	}
}
