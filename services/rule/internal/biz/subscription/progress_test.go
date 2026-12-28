package subscription

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func actor() Actor {
	return Actor{
		Tenant: idgen.NewString(), ID: idgen.NewString(), KeyRef: idgen.NewString(), App: true,
		AppRevision: 1, Epochs: Epochs{Tenant: 1, Principal: 2, Grant: 3},
	}
}

func fixture(t *testing.T, n int64) (*Snapshot, Actor, time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	app := actor()
	s := &Snapshot{
		Sub:  Subscription{ID: idgen.NewString(), Retention: Retention{Duration: time.Hour, Count: 1000}, Enabled: true},
		Head: Head{Tail: n, Floor: 1, Earliest: 1}, Group: Group{Start: "EARLIEST", Apps: []string{app.ID}, DisplayName: "组一"},
		Leases: map[int64]Lease{}, Entries: map[int64]Entry{},
	}
	require.NoError(t, s.Group.Initialize(s.Head, now))
	for pos := int64(1); pos <= n; pos++ {
		s.Entries[pos] = Entry{Position: pos, Sequence: pos*5 + 23, Ready: true, Action: idgen.NewString(), Created: now, Published: now, Expires: now.Add(2 * time.Hour)}
	}
	return s, app, now
}

func deliveries(c Selection) []Delivery {
	ds := make([]Delivery, len(c.Items))
	for i := range c.Items {
		e := c.Items[i].Entry
		ds[i] = Delivery{Position: e.Position, MessageID: e.Action, Payload: []byte("message")}
	}
	return ds
}

func claim(t *testing.T, s *Snapshot, app Actor, n int, now time.Time) []Receipt {
	t.Helper()
	c := s.Select(n, now)
	batch, err := s.Allocate(c, deliveries(c), app, now)
	require.NoError(t, err)
	require.Len(t, batch.Messages, n)
	out := make([]Receipt, n)
	for i := range batch.Messages {
		d := &batch.Messages[i]
		sum, err := TokenDigest(d.Token)
		require.NoError(t, err)
		out[i] = Receipt{Position: d.Position, Token: sum}
		require.Equal(t, sum, s.Leases[d.Position].Token)
	}
	return out
}

func ack(t *testing.T, s *Snapshot, app Actor, now time.Time, items ...Receipt) ReceiptBatch {
	t.Helper()
	out, err := s.Settle("ack", app, s.Group.Generation, items, now)
	require.NoError(t, err)
	require.Len(t, out.Results, len(items))
	for i := range items {
		require.Equal(t, items[i].Position, out.Results[i].Position)
	}
	return out
}

func TestIndependentConsumers(t *testing.T) {
	t.Parallel()
	first, app, now := fixture(t, 100)
	second := *first
	second.Leases = map[int64]Lease{}
	require.NoError(t, second.Group.Initialize(first.Head, now))
	for first.Group.Committed < 100 {
		batch := claim(t, first, app, min(20, 100-int(first.Group.Committed)), now)
		ack(t, first, app, now, batch...)
	}
	require.Zero(t, second.Group.Committed)
	for _, n := range []int{32, 7} {
		ack(t, &second, app, now, claim(t, &second, app, n, now)...)
	}
	items := claim(t, &second, app, 3, now)
	out := ack(t, &second, app, now, items[2], items[0])
	require.Equal(t, int64(40), out.Committed)
	stats := second.Describe(now)
	require.Equal(t, int64(59), stats.Outstanding)
	require.Equal(t, int32(1), stats.Inflight)
	later := now.Add(second.Group.Lease)
	again := claim(t, &second, app, 1, later)
	require.Equal(t, int64(41), again[0].Position)
	require.NotEqual(t, items[1].Token, again[0].Token)
	old := ack(t, &second, app, later, items[1])
	require.Equal(t, "STALE_RECEIPT", old.Results[0].Result)
	require.Equal(t, int64(40), old.Committed)
	require.Equal(t, int64(42), ack(t, &second, app, later, again...).Committed)
	for _, n := range []int{32, 26} {
		ack(t, &second, app, later, claim(t, &second, app, n, later)...)
	}
	require.Equal(t, int64(100), second.Group.Committed)
	require.Equal(t, int64(100), first.Group.Committed)
	require.Zero(t, second.Describe(later).Outstanding)
}

func TestACLAndSparseAcknowledgements(t *testing.T) {
	t.Parallel()
	s, app, now := fixture(t, 45)
	s.Group.Issued, s.Group.Committed = 39, 39
	items := claim(t, s, app, 3, now)
	require.Equal(t, int64(39), ack(t, s, app, now, items[2]).Committed)
	require.Equal(t, "ALREADY_ACKED", ack(t, s, app, now, items[2]).Results[0].Result)
	s.Group.Paused = true
	s.ReplaceACL([]string{app.ID}, now)
	require.Equal(t, int64(1), s.Group.ACL)
	other := actor()
	other.Tenant = app.Tenant
	s.ReplaceACL([]string{other.ID}, now)
	require.Equal(t, int64(2), s.Group.ACL)
	require.Equal(t, int64(1), s.Group.Generation)
	require.Equal(t, int64(39), s.Group.Committed)
	require.Equal(t, int64(42), s.Group.Issued)
	require.True(t, s.Group.Paused)
	require.Equal(t, "PAUSED", s.Select(4, now).State)
	for _, r := range ack(t, s, app, now, items...).Results {
		require.Equal(t, "STALE_RECEIPT", r.Result)
	}
	s.Resume()
	require.Equal(t, int32(2), s.Describe(now).Retryable)
	again := claim(t, s, other, 2, now)
	require.Equal(t, int64(40), again[0].Position)
	require.Equal(t, int64(41), again[1].Position)
	require.Equal(t, int32(2), s.Leases[40].Count)
	require.Equal(t, int64(40), ack(t, s, other, now, again[0]).Committed)
	require.Equal(t, int64(42), ack(t, s, other, now, again[1]).Committed)
	require.Equal(t, "STALE_RECEIPT", ack(t, s, other, now.Add(StubTTL), again[1]).Results[0].Result)
}

func TestGroupGapAndSeek(t *testing.T) {
	t.Parallel()
	s, app, now := fixture(t, 20)
	items := claim(t, s, app, 5, now)
	ack(t, s, app, now, items[0], items[2], items[4])
	require.Equal(t, []Span{{2, 2}, {4, 4}, {6, 20}}, s.PendingSpans(Span{1, 20}))
	s.Gaps = []Gap{
		{ID: idgen.NewString(), Generation: 1, Span: Span{2, 2}, Cause: GapRevoked},
		{ID: idgen.NewString(), Generation: 1, Span: Span{10, 13}, Cause: GapCount},
	}
	require.Equal(t, []Span{{3, 9}, {14, 15}}, s.Uncovered(Span{2, 15}))
	require.Equal(t, "GAP", s.State())
	require.Equal(t, "GAP", s.Select(2, now).State)
	_, err := s.PreviewSeek(2)
	require.ErrorIs(t, err, ErrInvalid)
	preview, err := s.PreviewSeek(4)
	require.NoError(t, err)
	require.Equal(t, []Span{{2, 2}}, preview.Skipped)
	require.Equal(t, []int64{5}, preview.Redelivered)
	req := Seek{Generation: 1, Target: 4, Reason: "确认丢失", GapID: s.CurrentGap().ID, Digest: preview.Digest}
	require.ErrorIs(t, s.Reposition(req, now), ErrInvalid)
	req.AcceptLoss = true
	require.ErrorIs(t, s.Reposition(req, now), ErrInvalid)
	req.AcceptDuplicates = true
	bad := req
	bad.GapID = "other"
	require.ErrorIs(t, s.Reposition(bad, now), ErrConflict)
	bad = req
	bad.Digest[1]++
	require.ErrorIs(t, s.Reposition(bad, now), ErrConflict)
	require.NoError(t, s.Reposition(req, now))
	require.Equal(t, int64(2), s.Group.Generation)
	require.Equal(t, int64(3), s.Group.Anchor)
	require.Equal(t, s.Group.Anchor, s.Group.Committed)
	require.Equal(t, s.Group.Anchor, s.Group.Issued)
	require.Empty(t, s.Leases)
	require.Len(t, s.Gaps, 1)
	require.Equal(t, int64(2), s.Gaps[0].Generation)
	require.Equal(t, "PAUSED", s.State())
	back, err := s.PreviewSeek(3)
	require.NoError(t, err)
	require.Equal(t, Span{3, 3}, back.DuplicatePrefix)
	s.Resume()
	require.Equal(t, "ACTIVE", s.State())
	require.ErrorIs(t, s.Reposition(req, now), ErrConflict)
	require.Len(t, s.Select(10, now).Items, 6)
	s.Group.Start = "LATEST"
	require.NoError(t, s.Group.Initialize(s.Head, now))
	require.Equal(t, s.Head.Tail, s.Group.Committed)
	_, err = s.PreviewSeek(1)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestWindowContentionAndVisibility(t *testing.T) {
	t.Parallel()
	s, app, now := fixture(t, 3)
	s.Group.Window = 1
	plan := s.Select(1, now)
	item := claim(t, s, app, 1, now)[0]
	_, err := s.Allocate(plan, deliveries(plan), app, now)
	require.ErrorIs(t, err, ErrConflict)
	state := s.Select(3, now)
	require.Equal(t, "WINDOW_FULL", state.State)
	empty, err := s.Allocate(state, nil, app, now)
	require.NoError(t, err)
	require.Equal(t, s.Group.Lease, empty.RetryAfter)
	original := item
	item.Duration = 30 * time.Second
	item.Reason = "TRANSIENT"
	out, err := s.Settle("nack", app, 1, []Receipt{item}, now)
	require.NoError(t, err)
	require.Equal(t, "REQUEUED", out.Results[0].Result)
	require.Equal(t, "STALE_RECEIPT", ack(t, s, app, now, original).Results[0].Result)
	s.ReplaceACL([]string{app.ID, idgen.NewString()}, now)
	require.Empty(t, s.Select(1, now).Items)
	later := now.Add(item.Duration)
	require.Equal(t, int64(1), ack(t, s, app, later, claim(t, s, app, 1, later)...).Committed)
	pending := s.Entries[2]
	pending.Ready = false
	s.Entries[2] = pending
	require.Equal(t, "INDEX_PENDING", s.Select(1, later).State)
	pending.Missing = GapRestore
	s.Entries[2] = pending
	require.Equal(t, GapRestore, s.Select(1, later).Cause)
	pending.Missing = ""
	s.Entries[2] = pending
	require.Equal(t, GapAge, s.Select(1, now.Add(time.Hour)).Cause)
	s.Head.Floor = 3
	require.Equal(t, GapCount, s.Select(1, now).Cause)
	delete(s.Entries, 2)
	require.Equal(t, GapCount, s.Select(1, later).Cause)
	s.Head.Floor = 2
	require.Equal(t, "INDEX_PENDING", s.Select(1, later).State)
}

func TestReceiptsAndLimits(t *testing.T) {
	t.Parallel()
	s, app, now := fixture(t, 4)
	item := claim(t, s, app, 1, now)[0]
	for _, tc := range []struct {
		method     string
		generation int64
		items      []Receipt
	}{
		{"ack", 0, []Receipt{item}},
		{"ack", 1, nil},
		{"ack", 1, []Receipt{item, item}},
		{"ack", 1, []Receipt{{Position: 1}}},
		{"unknown", 1, []Receipt{item}},
		{"nack", 1, []Receipt{item}},
		{"extend", 1, []Receipt{item}},
	} {
		require.ErrorIs(t, ValidateReceipts(tc.method, tc.generation, tc.items), ErrInvalid)
	}
	changed := app
	changed.Epochs.Grant++
	require.Equal(t, "STALE_RECEIPT", ack(t, s, changed, now, item).Results[0].Result)
	require.False(t, s.ValidReceipt(app, 2, item))
	s.Group.Paused = true
	ext := item
	ext.Duration = time.Minute
	_, err := s.Settle("extend", app, 1, []Receipt{ext}, now)
	require.ErrorIs(t, err, ErrPaused)
	s.Resume()
	for range 5 {
		out, err := s.Settle("extend", app, 1, []Receipt{ext}, now)
		require.NoError(t, err)
		require.Equal(t, "EXTENDED", out.Results[0].Result)
	}
	require.Equal(t, now.Add(MaxLease), s.Leases[1].Until)
	stale, err := s.Settle("extend", app, 1, []Receipt{ext}, now)
	require.NoError(t, err)
	require.Equal(t, "STALE_RECEIPT", stale.Results[0].Result)
	s.Group.Paused = true
	require.Equal(t, "ACKED", ack(t, s, app, now, item).Results[0].Result)
	s.Resume()
	forged := claim(t, s, app, 2, now)
	forged[0].Token[3]++
	slices.Reverse(forged)
	result := ack(t, s, app, now, forged...)
	require.Equal(t, "ACKED", result.Results[0].Result)
	require.Equal(t, "STALE_RECEIPT", result.Results[1].Result)
	require.Equal(t, int64(1), result.Committed)
	for _, token := range []string{"short", strings.Repeat("?", 43), strings.Repeat("Y", 42) + "B"} {
		_, err := TokenDigest(token)
		require.ErrorIs(t, err, ErrInvalid)
	}
}

func TestPoisonPause(t *testing.T) {
	t.Parallel()
	for _, nack := range []bool{false, true} {
		s, app, now := fixture(t, 1)
		for range MaxFailures {
			items := claim(t, s, app, 1, now)
			if nack {
				items[0].Reason = "BUSY"
				_, err := s.Settle("nack", app, 1, items, now)
				require.NoError(t, err)
			} else {
				now = now.Add(s.Group.Lease)
			}
		}
		if !nack {
			plan := s.Select(1, now)
			require.Equal(t, int64(1), plan.Poison)
			b, err := s.Allocate(plan, nil, app, now)
			require.NoError(t, err)
			require.Equal(t, "PAUSED", b.State)
		}
		require.True(t, s.Group.Paused)
		require.Equal(t, int64(1), s.Group.Poison)
		require.Zero(t, s.Group.Committed)
		s.Resume()
		retry := claim(t, s, app, 1, now)
		require.Equal(t, int32(11), s.Leases[1].Count)
		require.Equal(t, int64(1), ack(t, s, app, now, retry...).Committed)
	}
}

func TestRetentionBoundary(t *testing.T) {
	t.Parallel()
	s, app, now := fixture(t, 15)
	r := Retention{Count: 6, Duration: time.Hour}
	require.True(t, r.Reduced(s.Sub.Retention))
	require.Equal(t, int64(10), r.Floor(s.Head))
	s.Head.Floor = r.Floor(s.Head)
	require.Equal(t, int64(10), s.Sub.Retention.Floor(s.Head))
	s.Impact = RetentionPreview{Through: 9, AsOf: now, Impacts: []RetentionImpact{{Group: s.Group.ID, Count: 9}}}
	first, err := s.PreviewRetention(r)
	require.NoError(t, err)
	s.Impact.AsOf = now.Add(time.Second)
	second, err := s.PreviewRetention(r)
	require.NoError(t, err)
	require.Equal(t, first.Digest, second.Digest)
	s.Impact.Impacts[0].Count++
	third, err := s.PreviewRetention(r)
	require.NoError(t, err)
	require.NotEqual(t, first.Digest, third.Digest)
	_, err = s.PreviewRetention(Retention{})
	require.ErrorIs(t, err, ErrInvalid)
	e := s.Entries[1]
	e.Published = now.Add(-MaxAge + time.Second)
	require.Equal(t, now.Add(time.Second), r.Expiration(e))
	s.Head.Floor = 1
	s.Entries[1] = e
	items := claim(t, s, app, 1, now)
	require.Equal(t, e.Published.Add(MaxAge), s.Leases[1].Until)
	require.Equal(t, "STALE_RECEIPT", ack(t, s, app, now.Add(time.Second), items...).Results[0].Result)
}

func TestACLTimeoutAccounting(t *testing.T) {
	t.Parallel()
	s, app, now := fixture(t, 5)
	items := claim(t, s, app, 4, now)
	ack(t, s, app, now, items[3])
	end := now.Add(s.Group.Lease)
	s.Head.Floor = 2
	// 第一条已淘汰、第二条第十次超时、第三条仍有效、第四条已确认。
	for pos := int64(1); pos <= 3; pos++ {
		l := s.Leases[pos]
		l.Failures = MaxFailures - 1
		if pos == 3 {
			l.Until = end.Add(time.Second)
		}
		s.Leases[pos] = l
	}
	before := s.Describe(end)
	require.Equal(t, int64(1), before.Missing)
	require.Equal(t, int64(4), before.Outstanding)
	require.Equal(t, int32(1), before.Inflight)
	require.Zero(t, before.Retryable)
	s.ReplaceACL([]string{app.ID, idgen.NewString()}, end)
	s.ExpireLeases(end.Add(time.Second))
	require.True(t, s.Group.Paused)
	require.Equal(t, int64(2), s.Group.Poison)
	require.Equal(t, int32(MaxFailures-1), s.Leases[1].Failures)
	require.Equal(t, int32(MaxFailures), s.Leases[2].Failures)
	require.Equal(t, int32(MaxFailures-1), s.Leases[3].Failures)
	require.Equal(t, now, s.Leases[4].Acked)
	require.Zero(t, s.Leases[3].Until)
}
