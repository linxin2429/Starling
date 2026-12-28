package biz

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func newResendFixture(t *testing.T) (*ruleFixture, Command) {
	t.Helper()
	r := newRuleFixture(t, Custom)
	online := r.session
	r.session = Session{}
	c := r.issue(t)
	require.Equal(t, Queued, c.State)
	r.session = online
	require.NoError(t, r.resend(ruleContext(t), c.device(), uuid.Nil, r.session.Epoch))
	require.Equal(t, c.ID, r.store.page.Start)
	require.Equal(t, 1, r.permits, "定时器只登记补发")
	return r, c
}

func TestRuleResendPending(t *testing.T) {
	t.Parallel()
	r, c := newResendFixture(t)
	ctx := ruleContext(t)
	page := r.store.page.Ref
	r.store.row.Attempts = 2
	r.store.row.Rule.ReviewAt, r.store.row.Rule.ReviewTrigger = r.clk.Now(), RetryTrigger
	_, err := r.Fire(ctx, Intent{Kind: TimerRetry, TenantID: c.TenantID, Key: c.ID.String(), Version: 2})
	require.ErrorAs(t, err, new(*Deferred))
	require.NoError(t, r.ReviewRule(ctx, c.Ref))
	require.Equal(t, 1, r.permits)
	r.store.row.DispatchUntil = r.clk.Now().Add(500 * time.Millisecond)
	require.NoError(t, r.ReviewResend(ctx, page))
	require.Equal(t, c.ID, r.store.page.Start)
	r.clk.Advance(999 * time.Millisecond)
	require.NoError(t, r.ReviewResend(ctx, page))
	require.Empty(t, r.sent)
	r.clk.Advance(time.Millisecond)
	require.NoError(t, r.ReviewResend(ctx, page))
	require.Len(t, r.sent, 1)
	require.Equal(t, c.ID, r.sent[0].ID)
	require.Empty(t, r.store.page.Start)
	require.Empty(t, r.store.row.Rule.ReviewAt)
	require.NoError(t, r.ReviewResend(ctx, page))
	require.NoError(t, r.ReviewRule(ctx, c.Ref))
	require.Len(t, r.sent, 1)
}

func TestRuleResendRecovery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		interrupt func(*ruleFixture)
		stale     bool
	}{
		{"offline", func(r *ruleFixture) { r.session = Session{} }, true},
		{"newer session", func(r *ruleFixture) { r.session.Epoch++ }, true},
		{"queue failed", func(r *ruleFixture) { r.queue.addErr = ErrUnavailable }, false},
		{"session failed", func(r *ruleFixture) { r.sessionErr = ErrUnavailable }, false},
		{"claim failed", func(r *ruleFixture) { r.store.changeErr = ErrUnavailable }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c := newResendFixture(t)
			page := r.store.page.Ref
			original := r.session
			ctx := ruleContext(t)
			tc.interrupt(r)
			err := r.ReviewResend(ctx, page)
			if tc.stale {
				require.NoError(t, err)
				require.Empty(t, r.store.page.Start)
			} else {
				require.ErrorIs(t, err, ErrUnavailable)
				require.Equal(t, c.ID, r.store.page.Start)
				require.NotEmpty(t, r.store.page.Owner)
			}
			require.Empty(t, r.sent)
			r.session, r.queue.addErr, r.sessionErr, r.store.changeErr = original, nil, nil, nil
			r.queue.entries = nil
			require.NoError(t, r.ReviewResend(ctx, page))
			require.Empty(t, r.sent, "未过期的旧领取不能重新写出")
			r.clk.Advance(lease + time.Second)
			if tc.stale {
				r.session.Epoch += 2
				require.NoError(t, r.resend(ctx, c.device(), uuid.Nil, r.session.Epoch))
				page = r.store.page.Ref
			}
			require.NoError(t, r.ReviewResend(ctx, page))
			require.Len(t, r.sent, 1)
			require.Equal(t, c.ID, r.sent[0].ID)
			require.Equal(t, 2, r.permits)
			require.Empty(t, r.queue.entries)
		})
	}
}

func TestRuleResendCanceled(t *testing.T) {
	t.Parallel()
	r, c := newResendFixture(t)
	ctx, cancel := context.WithCancel(ruleContext(t))
	cancel()
	require.ErrorIs(t, r.ReviewResend(ctx, r.store.page.Ref), context.Canceled)
	require.Empty(t, r.sent)
	r.clk.Advance(lease + time.Second)
	_, err := r.Store.Change(ruleContext(t), c.Ref, func(m *Change) error { return m.Cancel(r.clk.Now()) })
	require.NoError(t, err)
	require.NoError(t, r.ReviewResend(ruleContext(t), r.store.page.Ref))
	require.Empty(t, r.store.page.Start)
	require.Empty(t, r.sent)
}
