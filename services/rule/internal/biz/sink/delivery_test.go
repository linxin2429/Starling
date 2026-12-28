package sink

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func ready(now time.Time) Delivery {
	return Delivery{ID: "delivery", TargetID: "target", State: Ready, Revision: 1, Deadline: now.Add(24 * time.Hour)}
}

func claimAndStart(t *testing.T, d *Delivery, now time.Time) Lease {
	t.Helper()
	l, ok := d.Claim("tenant", "group", now)
	require.True(t, ok)
	require.NoError(t, d.Start(l, now, now.Add(time.Second)))
	require.ErrorIs(t, d.Start(l, now, now.Add(time.Second)), ErrConflict)
	return l
}

func TestUncertainDelivery(t *testing.T) {
	now := time.Unix(1800000000, 0)
	d := ready(now)
	l := claimAndStart(t, &d, now)
	require.ErrorIs(t, d.Recover(l, l.Until.Add(-time.Nanosecond)), ErrConflict)
	require.NoError(t, d.Recover(l, l.Until))
	require.Equal(t, Unknown, d.State)
	require.True(t, d.Unresolved)
	require.ErrorIs(t, d.RequestQuery(d.Revision, now), ErrState)
	require.ErrorIs(t, d.Retry(now), ErrState)
	_, ok := d.Claim("tenant", "group", now)
	require.False(t, ok)
	d.Queryable = true
	require.ErrorIs(t, d.RequestQuery(d.Revision-1, now), ErrConflict)
	require.NoError(t, d.RequestQuery(d.Revision, now))
	query := claimAndStart(t, &d, now)
	require.Equal(t, Query, query.Purpose)
	require.ErrorIs(t, d.Complete(l, Outcome{Kind: Confirmed}, now), ErrConflict)
	require.NoError(t, d.Complete(query, Outcome{Kind: Revoked}, now))
	require.Equal(t, Unknown, d.State)
	require.True(t, d.Unresolved)
	require.NoError(t, d.RequestQuery(d.Revision, now))
	query = claimAndStart(t, &d, now)
	require.NoError(t, d.Complete(query, Outcome{Kind: Confirmed}, now))
	require.Equal(t, Succeeded, d.State)
	require.False(t, d.Unresolved)
	require.Equal(t, int32(1), d.Writes)
	require.Equal(t, now, d.FirstWrite)
}

func TestQueryScheduleAndStickyUnknown(t *testing.T) {
	now := time.Unix(1000, 0)
	d := ready(now)
	d.Queryable = true
	l := claimAndStart(t, &d, now)
	require.NoError(t, d.Complete(l, Outcome{Kind: Ambiguous}, now))
	for _, delay := range []time.Duration{5 * time.Second, time.Minute, 10 * time.Minute, time.Hour} {
		require.Equal(t, Verifying, d.State)
		require.Equal(t, now.Add(delay), d.NextAttempt)
		_, ok := d.Claim("tenant", "group", now)
		require.False(t, ok)
		lease := claimAndStart(t, &d, now.Add(delay))
		require.NoError(t, d.Complete(lease, Outcome{Kind: Absent}, now.Add(delay)))
	}
	require.Equal(t, Unknown, d.State)
	require.ErrorIs(t, d.RequestQuery(d.Revision, now.Add(EvidenceWindow)), ErrState)
	for _, kind := range []string{Rejected, PolicyBlocked, Revoked, Conflict} {
		item := ready(now)
		item.Deduplicated = true
		l = claimAndStart(t, &item, now)
		require.NoError(t, item.Complete(l, Outcome{Kind: Ambiguous}, now))
		require.Equal(t, RetryWait, item.State)
		second := claimAndStart(t, &item, item.NextAttempt)
		require.NoError(t, item.Complete(second, Outcome{Kind: kind}, second.Created))
		require.Equal(t, Unknown, item.State)
		require.Equal(t, int32(2), item.Writes)
	}
}

func TestRetryUntilDefinitiveOutcome(t *testing.T) {
	now := time.Unix(1000, 0)
	d := ready(now)
	l, ok := d.Claim("tenant", "group", now)
	require.True(t, ok)
	require.ErrorIs(t, d.Start(l, now, now), ErrConflict)
	require.ErrorIs(t, d.Complete(l, Outcome{Kind: Confirmed}, now), ErrState)
	require.NoError(t, d.Recover(l, l.Until))
	require.Equal(t, RetryWait, d.State)
	require.Zero(t, d.Writes)
	l = claimAndStart(t, &d, d.NextAttempt)
	require.NoError(t, d.Complete(l, Outcome{Kind: Rejected}, l.Created))
	require.Equal(t, Failed, d.State)
	require.NoError(t, d.Retry(l.Created))
	for i := 1; i < MaxWrites; i++ {
		l = claimAndStart(t, &d, d.NextAttempt)
		require.NoError(t, d.Complete(l, Outcome{Kind: Retryable, RetryAfter: 30 * time.Second}, l.Created))
		if i < MaxWrites-1 {
			require.GreaterOrEqual(t, d.NextAttempt.Sub(l.Created), 30*time.Second)
		}
	}
	require.Equal(t, Failed, d.State)
	require.ErrorIs(t, d.Retry(l.Created), ErrState)
	d = ready(now)
	_, ok = d.Claim("tenant", "group", d.Deadline)
	require.False(t, ok)
	require.Equal(t, Expired, d.State)
	require.LessOrEqual(t, Backoff(14), 300*time.Second)
	require.GreaterOrEqual(t, Backoff(14), 150*time.Second)
}

func TestCircuitTracksOnlyOneProbe(t *testing.T) {
	now := time.Unix(1000, 0)
	c := Circuit{State: Closed}
	fail := Outcome{Kind: Retryable, Fault: true}
	require.True(t, c.Allow("x", now))
	c.Record("x", Outcome{Kind: Deferred}, now)
	require.Zero(t, c.Failures)
	for range 5 {
		c.Record("x", fail, now)
	}
	require.Equal(t, Open, c.State)
	require.False(t, c.Allow("too early", now))
	require.True(t, c.Allow("probe", now.Add(30*time.Second)))
	require.False(t, c.Allow("second", now.Add(30*time.Second)))
	c.Record("other", Outcome{Kind: Confirmed}, now)
	require.Equal(t, HalfOpen, c.State)
	c.Record("probe", fail, now.Add(30*time.Second))
	require.Equal(t, now.Add(90*time.Second), c.ProbeAt)
	require.True(t, c.Allow("new", c.ProbeAt))
	require.False(t, c.Allow("lost", c.LeaseUntil))
	require.Equal(t, Open, c.State)
	require.True(t, c.Allow("pass", c.ProbeAt))
	recovery := c.ProbeAt
	c.Record("pass", Outcome{Kind: Confirmed}, recovery)
	require.Equal(t, Closed, c.State)
	require.Equal(t, 5, c.Rate(20, recovery))
	require.Equal(t, 10, c.Rate(20, recovery.Add(10*time.Second)))
	require.Equal(t, 20, c.Rate(20, recovery.Add(20*time.Second)))
	c.Record("pass", Outcome{Kind: PolicyBlocked}, now)
	require.False(t, c.Allow("blocked", now))
	c.Record("pass", Outcome{Kind: Confirmed}, now)
	require.Equal(t, Blocked, c.State)
}

func TestRetryAfterSurvivesQueryAndMissedSchedule(t *testing.T) {
	now := time.Unix(1800000000, 0)
	d := ready(now)
	d.Queryable, d.Deduplicated = true, true
	l := claimAndStart(t, &d, now)
	o := Outcome{Kind: Ambiguous, RetryAfter: 65 * time.Second}
	require.NoError(t, d.Complete(l, o, now))
	require.Equal(t, now.Add(65*time.Second), d.NextAttempt)
	require.Equal(t, int32(1), d.Queries)
	_, ok := d.Claim("tenant", "group", now.Add(time.Minute))
	require.False(t, ok)
	q, ok := d.Claim("tenant", "group", d.NextAttempt)
	require.True(t, ok)
	require.NoError(t, d.Complete(q, Outcome{Kind: Deferred}, now.Add(66*time.Second)))
	require.Equal(t, now.Add(10*time.Minute), d.NextAttempt)
	_, ok = d.Claim("tenant", "group", now.Add(20*time.Minute))
	require.False(t, ok)
	require.Equal(t, now.Add(time.Hour), d.NextAttempt)
	q = claimAndStart(t, &d, d.NextAttempt)
	require.NoError(t, d.Complete(q, Outcome{Kind: Absent}, q.Created))
	require.Equal(t, RetryWait, d.State)
	require.True(t, d.Unresolved)
	l = claimAndStart(t, &d, d.NextAttempt)
	require.NoError(t, d.Complete(l, Outcome{Kind: Revoked}, l.Created))
	require.Equal(t, Unknown, d.State)
	require.Zero(t, d.RetryNotBefore)
	d = ready(now)
	l = claimAndStart(t, &d, now)
	require.NoError(t, d.Complete(l, Outcome{Kind: Revoked}, now))
	require.Equal(t, Unknown, d.State, "写出中撤权不证明未交付")
}

func TestAbortNeverErasesUncertainty(t *testing.T) {
	now := time.Unix(1800000000, 0)
	for _, state := range []string{Ready, RetryWait, Verifying} {
		d := ready(now)
		d.State = state
		d.Unresolved = state == Verifying
		require.NoError(t, d.Abort("DISABLED", now))
		if state == Verifying {
			require.Equal(t, Unknown, d.State)
		} else {
			require.Equal(t, Canceled, d.State)
		}
		require.ErrorIs(t, d.Abort("DISABLED", now), ErrConflict)
	}
}
