package biz

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func (f *fixture) settle(ctx context.Context, u dispatch.Update) error {
	return f.Tx(ctx, f.editor.TenantID, func(ctx context.Context) error { return f.s.Settle(ctx, u) })
}

func (f *fixture) webhook(t *testing.T) (*Resource, *Intent, dispatch.Job) {
	t.Helper()
	d := Definition{
		DisplayName: "签收渠道", ChannelType: dispatch.Webhook, RequireReceipt: true,
		Endpoint: dispatch.Endpoint{
			URL: "https://hooks.example.test/receive", QueryURL: "https://hooks.example.test/query",
			SigningKey: []byte(rand.Text() + rand.Text()), ReceiptKey: []byte(rand.Text() + rand.Text()),
		},
	}
	ch := f.publish(t, f.create(t, Channel, d))
	route := f.buildRoute(t, ch, 0, Selector{Kind: Endpoint})
	in := f.resolve(t, route)
	f.run(t)
	job := f.last(t, "BUSINESS")
	require.Equal(t, "TRIGGER", job.Content.Event)
	require.Equal(t, 3, job.Content.Count)
	return ch, in, job
}

func TestDispatchRollbackAndReadOnlyQuery(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	ch, in, job := f.webhook(t)
	p := f.authorized(t, job)
	require.Len(t, p.QueryGrant, 32)
	f.s.gate = rollout.Gate{}
	denied, err := f.s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, denied.Allowed)
	require.ErrorIs(t, f.s.CheckCurrent(ctx, job.Ref, p), ErrDenied)
	require.ErrorIs(t, f.s.CheckCredential(ctx, job.Ref, p.CredentialRevision), ErrDenied)
	now := f.clock.Now()
	update := dispatch.Update{
		Ref: job.Ref, State: "UNKNOWN", Reason: "REPORT_LOST",
		ReceiptPending: true, ReconcileUntil: now.Add(72 * time.Hour),
	}
	require.NoError(t, f.settle(ctx, update))
	pending, err := f.s.Result(ctx, f.editor.TenantID, in.ID, in.ActionID, SourceAlarm)
	require.NoError(t, err)
	require.Equal(t, Unknown, pending.State)
	require.Equal(t, int32(1), pending.ReceiptPending)
	f.clock.Advance(2 * time.Hour)
	f.revoke = true
	job.Operation = dispatch.Query
	job.ExpiresAt = update.ReconcileUntil
	query := f.authorized(t, job)
	require.Equal(t, p.QueryGrant, query.QueryGrant)
	require.LessOrEqual(t, query.ValidUntil.Sub(f.clock.Now()), time.Second)
	delivered := dispatch.Update{
		Ref: job.Ref, State: "DELIVERED", AcceptedAt: now,
		DeliveredAt: f.clock.Now(), EvidenceKind: "SIGNED",
	}
	require.NoError(t, f.settle(ctx, delivered))
	require.NoError(t, f.settle(ctx, update))
	final := f.results[in.ID]
	require.Equal(t, Delivered, final.State)
	require.Equal(t, update.ReconcileUntil, final.ReconcileUntil)
	require.Zero(t, final.ReceiptPending)
	_, err = f.s.Retry(ctx, &Call{
		Actor:  Actor{TenantID: f.editor.TenantID},
		Source: SourceAlarm, RequestID: uuid.New(),
	}, in.ID, in.ActionID, final.Revision)
	require.ErrorIs(t, err, ErrDenied)
	require.Zero(t, f.retries)
	f.denial = "notify:channel:publish"
	denied, err = f.s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, denied.Allowed)
	f.denial = ""
	f.configs[ch.Reference].Approval.Query = nil
	denied, err = f.s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, denied.Allowed)
}

func TestRetryRequiresNonAcceptance(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	_, in, job := f.webhook(t)
	f.authorized(t, job)
	tenant := f.editor.TenantID
	call := &Call{Actor: Actor{TenantID: tenant}, Source: SourceAlarm, Method: "retry"}
	retry := func(expected int64) error {
		_, err := f.s.Retry(ctx, call, in.ID, in.ActionID, expected)
		return err
	}
	require.Error(t, retry(1))
	call.RequestID = uuid.New()
	require.ErrorIs(t, retry(1), ErrRetry)
	require.NoError(t, f.settle(ctx, dispatch.Update{
		Ref: job.Ref, State: "FAILED",
		Reason: "NOT_SENT", Retryable: true,
	}))
	failed := f.results[in.ID]
	require.Equal(t, Failed, failed.State)
	require.Equal(t, int32(1), failed.Counts.Retryable)
	require.ErrorIs(t, retry(1), ErrConflict)
	f.revoke = true
	require.ErrorIs(t, retry(failed.Revision), ErrDenied)
	f.revoke = false
	require.NoError(t, retry(failed.Revision))
	require.NoError(t, retry(failed.Revision))
	require.Equal(t, 1, f.retries)
	require.Equal(t, Processing, f.results[in.ID].State)
	require.NoError(t, f.settle(ctx, dispatch.Update{Ref: job.Ref, State: "ACCEPTED", AcceptedAt: f.clock.Now()}))
	req := f.results[in.ID]
	call.RequestID = uuid.New()
	require.ErrorIs(t, retry(req.Revision), ErrRetry)
	require.ErrorIs(t, f.settle(ctx, dispatch.Update{Ref: job.Ref, State: "FAILED", Retryable: true}), ErrIntegrity)
	_, err := f.s.Result(ctx, tenant, in.ID, idgen.New(), SourceAlarm)
	require.ErrorIs(t, err, ErrMissingResult)
	_, err = f.s.Result(ctx, tenant, idgen.New(), in.ActionID, SourceAlarm)
	require.ErrorIs(t, err, ErrMissingResult)
}

func TestResultVisibilityAndAttempts(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	_, in, _ := f.webhook(t)
	f.denial = "notify:notification:read"
	_, err := f.s.Notifications(ctx, f.editor, Page{})
	require.ErrorIs(t, err, ErrDenied)
	f.denial = "alarm:alarm:read"
	_, err = f.s.Notification(ctx, f.editor, in.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.results[in.ID].Category = CategorySecurity
	f.denial = "alarm:security:read"
	_, err = f.s.Notification(ctx, f.editor, in.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.denial = ""
	notices, err := f.s.Notifications(ctx, f.editor, Page{})
	require.NoError(t, err)
	require.Len(t, notices, 1)
	targets, err := f.s.Targets(ctx, f.editor, in.ID, Page{})
	require.NoError(t, err)
	require.Len(t, targets, 1)
	now := f.clock.Now()
	f.attempts = []dispatch.Attempt{
		{ID: idgen.NewString(), CreateTime: now.Add(-time.Second)},
		{ID: idgen.NewString(), CreateTime: now},
		{ID: idgen.NewString(), CreateTime: now},
	}
	list := func(p Page) ([]dispatch.Attempt, error) { return f.s.Attempts(ctx, f.editor, in.ID, targets[0].ID, p) }
	first, err := list(Page{Limit: 1})
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, now, first[0].CreateTime)
	next, err := list(Page{Before: now, LastID: uuid.MustParse(first[0].ID), Limit: 2})
	require.NoError(t, err)
	require.Len(t, next, 2)
	require.Less(t, next[0].ID, first[0].ID)
	require.True(t, next[1].CreateTime.Before(now))
	f.attempts = []dispatch.Attempt{{ID: "bad"}}
	_, err = list(Page{Limit: 1})
	require.ErrorIs(t, err, ErrIntegrity)
}

func TestPermitsAndControllerIntegrity(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	ch, _, job := f.webhook(t)
	_, err := f.s.Authorize(ctx, dispatch.Ref{})
	require.ErrorIs(t, err, ErrIntegrity)
	bad := job.Ref
	bad.PolicyRevision = 0
	_, err = f.s.Authorize(ctx, bad)
	require.ErrorIs(t, err, ErrIntegrity)
	p := f.authorized(t, job)
	f.closed = true
	require.ErrorIs(t, f.s.CheckCurrent(ctx, job.Ref, p), ErrUnavailable)
	f.closed = false
	f.guard = []byte{9}
	require.ErrorIs(t, f.s.CheckCurrent(ctx, job.Ref, p), ErrConflict)
	require.ErrorIs(t, f.s.CheckCredential(ctx, job.Ref, 2), ErrDenied)
	require.ErrorIs(t, f.s.CheckCredential(ctx, job.Ref, 0), ErrDenied)
	require.ErrorIs(t, f.s.CheckCredential(ctx, dispatch.Ref{}, 1), ErrIntegrity)
	f.clock.Advance(time.Second)
	require.ErrorIs(t, f.s.CheckCurrent(ctx, job.Ref, p), ErrDenied)
	bad = job.Ref
	bad.Purpose = "OTHER"
	require.ErrorIs(t, f.s.Settle(ctx, dispatch.Update{Ref: bad}), ErrIntegrity)
	_, err = f.s.Authorize(ctx, bad)
	require.NoError(t, err)
	bad = job.Ref
	bad.MemberCount = 2
	require.ErrorIs(t, f.s.Settle(ctx, dispatch.Update{Ref: bad}), ErrIntegrity)
	denied, err := f.s.Authorize(ctx, bad)
	require.NoError(t, err)
	require.False(t, denied.Allowed)
	f.sourceErr = ErrUnavailable
	_, err = f.s.Authorize(ctx, job.Ref)
	require.ErrorIs(t, err, ErrUnavailable)
	f.sourceErr = nil
	f.configs[ch.Reference].State = Disabled
	denied, err = f.s.Authorize(ctx, job.Ref)
	require.NoError(t, err)
	require.False(t, denied.Allowed)
	require.ErrorIs(t, f.s.CheckCredential(ctx, job.Ref, 1), ErrDenied)
}

func TestReduceMutuallyExclusiveStates(t *testing.T) {
	cases := []struct {
		states []State
		want   State
	}{
		{nil, Failed},
		{[]State{Failed}, Failed},
		{[]State{Accepted, Delivered}, Accepted},
		{[]State{Suppressed}, Suppressed},
		{[]State{Queued, Unknown}, Processing},
		{[]State{Delivered, Suppressed}, Partial},
		{[]State{Unknown, Unknown}, Unknown},
	}
	for _, tc := range cases {
		targets := make([]*Target, 0, len(tc.states))
		for _, state := range tc.states {
			targets = append(targets, &Target{State: state})
		}
		out, err := Reduce(targets)
		require.NoError(t, err)
		require.Equal(t, tc.want, out.State)
		c := out.Counts
		require.Equal(t, c.Total, c.Accepted+c.Delivered+c.Pending+c.Suppressed+c.Unknown+c.Failed)
	}
	for _, target := range []*Target{
		{State: "invalid"},
		{State: Failed, ReceiptPending: true},
		{State: Accepted, Retryable: true},
	} {
		_, err := Reduce([]*Target{target})
		require.ErrorIs(t, err, ErrIntegrity)
	}
}
