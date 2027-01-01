package biz

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestIntentValidation(t *testing.T) {
	b := newBook()
	now := time.Unix(1712345678, 123000000).UTC()
	r := b.registrar(clock.NewFake(now), 10)
	item := Intent{
		TenantID: idgen.New(), IntentID: idgen.NewV7At(now), FireAt: now,
		Key: Key{"wait", idgen.NewString()}, Version: 1,
	}
	for _, tc := range []struct {
		field  string
		change func(*Intent)
	}{
		{"intent_id", func(i *Intent) { i.IntentID = uuid.Nil }},
		{"intent_id", func(i *Intent) { i.IntentID[8] = 0 }},
		{"timer.key", func(i *Intent) { i.Key.Name = "bad" }},
		{"timer.version", func(i *Intent) { i.Version = 0 }},
		{"timer.tenant_id", func(i *Intent) { i.TenantID = uuid.Nil }},
		{"intent_id", func(i *Intent) { i.FireAt = now.Add(MaxDelay + 1) }},
		{"intent_id", func(i *Intent) { i.Key.Name = idgen.NewString() }},
		{"intent_id", func(i *Intent) { i.Key.Kind = "delay" }},
		{"intent_id", func(i *Intent) { i.Version++ }},
		{"intent_id", func(i *Intent) { i.Payload = []byte{0} }},
		{"intent_id", func(i *Intent) { i.FireAt = now.Add(time.Microsecond) }},
	} {
		bad := item
		tc.change(&bad)
		_, err := r.ScheduleIntents(t.Context(), "rule", []Intent{item, bad})
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		require.Contains(t, errorx.From(err).Metadata(), "field.intents[1]."+tc.field)
	}
	require.Zero(t, b.txCalls)
}

type claimProbe struct {
	*testBook
	clk         *clock.Fake
	lockDelay   time.Duration
	retainUntil time.Time
}

func (b *claimProbe) ClaimIntents(context.Context, uuid.UUID, string, []IntentClaim, time.Time) (map[uuid.UUID]Receipt, error) {
	return map[uuid.UUID]Receipt{}, nil
}

func (b *claimProbe) FinishIntents(_ context.Context, _ uuid.UUID, _ string, _ []Receipt, _, until time.Time) error {
	b.retainUntil = until
	return nil
}

func (b *claimProbe) Lock(ctx context.Context, tenant uuid.UUID, owner string, keys []Key) ([]*Timer, error) {
	b.clk.Advance(b.lockDelay)
	return b.testBook.Lock(ctx, tenant, owner, keys)
}

func TestIntentDeadlineAfterLock(t *testing.T) {
	issued := time.Unix(1712345678, 123000000).UTC()
	for _, tc := range []struct {
		start, delay time.Duration
		accept       bool
	}{
		{-time.Hour - time.Microsecond, 0, false},
		{-time.Hour, 0, true},
		{25*time.Hour - time.Microsecond, 0, true},
		{25*time.Hour - time.Microsecond, time.Microsecond, false},
	} {
		clk := clock.NewFake(issued.Add(tc.start))
		b := &claimProbe{testBook: newBook(), clk: clk, lockDelay: tc.delay}
		r := b.registrar(clk, 10)
		r.opts.Repo = b
		item := Intent{
			TenantID: idgen.New(), IntentID: idgen.NewV7At(issued), FireAt: issued,
			Key: Key{"resend", "abc"},
		}
		_, err := r.ScheduleIntents(t.Context(), "command", []Intent{item})
		if tc.accept {
			require.NoError(t, err)
			require.Len(t, b.rows, 1)
			require.Equal(t, clk.Now().Add(24*time.Hour), b.retainUntil)
		} else {
			require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			require.Contains(t, errorx.From(err).Metadata(), "field.intents[0].intent_id")
			require.Empty(t, b.rows)
			require.Empty(t, b.retainUntil)
		}
	}
}

func TestIntentMaturityBoundary(t *testing.T) {
	now := time.Unix(1712345678, 0)
	a := &Timer{State: Pending, Version: 1, FireAt: now}
	b := Spec{Version: 1, FireAt: now.Add(time.Second)}
	require.Equal(t, Decision{Replaced, 1, true, false, false}, decideIntent(a, b, now.Add(-time.Microsecond)))
	require.Equal(t, Decision{Replaced, 1, true, false, true}, decideIntent(a, b, now))
	require.Equal(t, Decision{Unchanged, 1, false, false, false},
		decideIntent(a, Spec{Version: 1, FireAt: now.Add(999)}, now))
}

func TestIntentMaxDelayAtMicrosecondPrecision(t *testing.T) {
	now := time.Unix(1712345678, 123000000).UTC()
	clk := clock.NewFake(now)
	b := &claimProbe{testBook: newBook(), clk: clk}
	r := b.registrar(clk, 10)
	r.opts.Repo = b
	item := Intent{
		TenantID: idgen.New(), IntentID: idgen.NewV7At(now), FireAt: now.Add(MaxDelay + 999*time.Nanosecond),
		Key: Key{"resend", "cmd"},
	}
	items := []Intent{item}
	_, err := r.ScheduleIntents(t.Context(), "command", items)
	require.NoError(t, err)
	require.Equal(t, item, items[0])
	require.Equal(t, now.Add(MaxDelay), b.rows[identity{account{"command", item.TenantID}, item.Key}].FireAt)
	late := item
	late.IntentID, late.FireAt = idgen.NewV7At(now), now.Add(MaxDelay+time.Microsecond)
	_, err = r.ScheduleIntents(t.Context(), "command", []Intent{late})
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.intents[0].timer.fire_time")
}
