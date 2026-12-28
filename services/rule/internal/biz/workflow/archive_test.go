package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type checker struct {
	*testStore
	row                      ArchiveRecord
	remote                   []CheckResult
	applied                  []string
	replayable, ready, acked bool
	err                      error
	sends, deferred          int
	present                  bool
	sendErr                  error
}

func (c *checker) ClaimArchive(context.Context, string, bool) ([]ArchiveRecord, error) {
	return []ArchiveRecord{c.row}, nil
}

func (c *checker) ApplyChecks(_ context.Context, _ []ArchiveRecord, status []string, allow bool) error {
	c.applied, c.replayable = status, allow
	return nil
}

func (c *checker) ClaimReplay(context.Context, string) (Replay, bool, error) {
	return Replay{ArchiveRecord: c.row, Number: 1}, c.replayable, nil
}
func (c *checker) Sent(context.Context, Replay, time.Time) error { c.acked = true; return nil }
func (c *checker) Check(context.Context, []ArchiveRecord) ([]CheckResult, error) {
	return c.remote, c.err
}
func (c *checker) Ready(context.Context) (bool, error)          { return c.ready, c.err }
func (c *checker) DeferReplay(context.Context, Replay) error    { c.deferred++; return nil }
func (c *checker) Absent(context.Context, Replay) (bool, error) { return !c.present, c.err }
func (c *checker) Send(context.Context, *Replay) error          { c.sends++; return c.sendErr }

func TestArchiveRequiresTwoObservationsAndReadiness(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	tenant := h.b.TenantID
	now := h.clk.Now()
	c := &checker{
		testStore: h.s, row: ArchiveRecord{TenantID: tenant, ID: id(), RecordAt: now, PublishedAt: now},
		remote: []CheckResult{{ID: 1, Status: Missing}}, ready: true,
	}
	h.e.Store = c
	h.e.Archive = c
	check := func(want bool) {
		t.Helper()
		n, err := h.e.TickArchive(ctx, tenant, false)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, want, c.replayable)
	}
	h.clk.Advance(11 * time.Minute)
	check(false)
	c.row.Previous = Missing
	c.ready = false
	check(false)
	c.ready = true
	check(true)
	c.ready = false
	ok, err := h.e.TickReplay(ctx, tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, c.sends)
	require.Equal(t, 1, c.deferred)
	c.ready = true
	c.present = true
	ok, err = h.e.TickReplay(ctx, tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 2, c.deferred)
	require.Zero(t, c.sends)
	c.present = false
	c.sendErr = unknown("未获发布确认")
	ok, err = h.e.TickReplay(ctx, tenant)
	require.Error(t, err)
	require.True(t, ok)
	require.Equal(t, 2, c.deferred)
	require.Equal(t, 1, c.sends)
	require.False(t, c.acked)
	c.sendErr = nil
	ok, err = h.e.TickReplay(ctx, tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 2, c.sends)
	require.True(t, c.acked)
	c.row.ReplayedAt = h.clk.Now()
	_, err = h.e.TickReplay(ctx, tenant)
	require.Error(t, err)
	check(false)
	h.clk.Advance(30 * 24 * time.Hour)
	check(false)
}

func TestArchiveUnknown(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	c := &checker{testStore: h.s, row: ArchiveRecord{TenantID: h.b.TenantID, ID: id(), Previous: Missing}}
	h.e.Store = c
	h.e.Archive = c
	for _, res := range [][]CheckResult{
		nil, {{ID: 0, Status: Match}}, {{ID: 1, Status: Succeeded}}, {{ID: 1, Status: Match}, {ID: 2, Status: Missing}},
	} {
		c.remote = res
		_, err := h.e.TickArchive(ctx, h.b.TenantID, true)
		require.Error(t, err)
		require.Equal(t, []string{Unknown}, c.applied)
		require.False(t, c.replayable)
	}
	c.remote = []CheckResult{{ID: 1, Status: Match}}
	c.err = unknown("查证失败")
	_, err := h.e.TickArchive(ctx, h.b.TenantID, false)
	require.Error(t, err)
	require.Equal(t, []string{Unknown}, c.applied)
}

func TestArchiveReplayBoundary(t *testing.T) {
	h := fresh(t)
	first := h.clk.Now()
	for _, latest := range []time.Time{first, first.Add(time.Hour)} {
		r := ArchiveRecord{PublishedAt: first, RecordAt: first, ReplayedAt: latest}
		for _, elapsed := range []int{599999, 600000, 600001} {
			require.Equal(t, elapsed > 600000, r.MayReplay(latest.Add(time.Duration(elapsed)*time.Millisecond)))
		}
		require.False(t, r.MayReplay(first.Add(30*24*time.Hour)))
	}
	require.False(t, ArchiveRecord{RecordAt: first}.MayReplay(first.Add(time.Hour)))
}
