package biz

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
)

func (f *fixture) intent(r *Resource) *Intent {
	now := f.clock.Now()
	return &Intent{
		MID: idgen.New(), ID: idgen.New(), ActionID: idgen.New(), Source: SourceAlarm, Route: r.Reference,
		BusinessKey: "test", Digest: []byte("digest"), IntakeAt: now, OccurredAt: now,
		ExpiresAt: now.Add(time.Hour),
		Variables: []Value{{Key: "count", Type: "INTEGER", Integer: 3}},
	}
}

func (f *fixture) stage(t *testing.T, in *Intent) {
	t.Helper()
	require.NoError(t, f.s.Stage(t.Context(), f.editor.TenantID, in))
}

func (f *fixture) next(t *testing.T) Work {
	t.Helper()
	work, err := f.s.Claim(t.Context(), 1)
	require.NoError(t, err)
	require.Len(t, work, 1)
	return work[0]
}

func (f *fixture) run(t *testing.T) {
	t.Helper()
	require.NoError(t, f.s.Process(t.Context(), f.next(t)))
}

func (f *fixture) resolve(t *testing.T, r *Resource) *Intent {
	t.Helper()
	in := f.intent(r)
	f.stage(t, in)
	f.run(t)
	return in
}

func TestImmediateNotification(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	tenant := f.editor.TenantID
	s := f.s
	route := f.inboxRoute(t, 0)
	snap, err := s.RouteSnapshot(ctx, tenant, route.Reference, SourceAlarm)
	require.NoError(t, err)
	require.True(t, snap.Approval.DeliveryCapable)
	_, err = s.RouteSnapshot(ctx, tenant, route.Reference, SourceRule)
	require.ErrorIs(t, err, ErrNotFound)
	in := f.intent(route)
	f.stage(t, in)
	f.stage(t, in)
	conflict := *in
	conflict.Digest = []byte("conflict")
	f.stage(t, &conflict)
	require.Equal(t, 1, f.integrity)
	require.Len(t, f.work, 1)
	f.run(t)
	n, err := s.Result(ctx, tenant, in.ID, in.ActionID, in.Source)
	require.NoError(t, err)
	require.Equal(t, Processing, n.State)
	require.Equal(t, int32(1), n.Counts.Pending)
	f.run(t)
	n, err = s.Result(ctx, tenant, in.ID, in.ActionID, in.Source)
	require.NoError(t, err)
	require.Equal(t, Delivered, n.State)
	require.Equal(t, int64(2), n.Revision)
	require.Equal(t, int32(1), n.Counts.Delivered)
	require.Equal(t, int32(1), n.Counts.EverAccepted)
	require.Empty(t, f.jobs)
	require.Len(t, f.messages, 1)
	m := f.messages[0]
	require.Equal(t, "共 3 项", m.Body)
	require.Equal(t, f.editor.UserID, m.UserID)
	targets, err := s.Targets(ctx, f.editor, n.ID, Page{})
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.Equal(t, in.IntakeAt.Add(2*time.Second), targets[0].SLIDueAt)
	attempts, err := s.Attempts(ctx, f.editor, n.ID, targets[0].ID, Page{})
	require.NoError(t, err)
	require.Empty(t, attempts)
	_, err = s.Attempts(ctx, f.editor, n.ID, idgen.New(), Page{})
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.Attempts(ctx, f.editor, n.ID, targets[0].ID, Page{Filter: "other"})
	require.Error(t, err)
	_, err = s.Targets(ctx, f.editor, n.ID, Page{Filter: "other"})
	require.Error(t, err)
	require.NoError(t, s.OrphanCheck(ctx, idgen.New(), f.clock.Now()))
	require.NoError(t, s.Reconcile(ctx))
	f.inboxActions(t, m.ID)
}

func (f *fixture) inboxActions(t *testing.T, id uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	s := f.s
	count, _, _, err := s.Unread(ctx, f.editor)
	require.NoError(t, err)
	require.Equal(t, int32(1), count)
	rows, err := s.Inboxes(ctx, f.editor, Page{Limit: 5})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	_, err = s.Inbox(ctx, f.reviewer, id)
	require.ErrorIs(t, err, ErrNotFound)
	got, err := s.Inbox(ctx, f.editor, id)
	require.NoError(t, err)
	require.True(t, got.ReadAt.IsZero())
	f.closed = true
	read, err := s.MarkInbox(ctx, new(request(f.editor)), id, false)
	require.NoError(t, err)
	require.Equal(t, f.clock.Now(), read.ReadAt)
	require.Equal(t, 1, f.signalFailure)
	again, err := s.MarkInbox(ctx, new(request(f.editor)), id, false)
	require.NoError(t, err)
	require.Equal(t, read.Revision, again.Revision)
	f.closed = false
	remove, err := s.MarkInbox(ctx, new(request(f.editor)), id, true)
	require.NoError(t, err)
	require.Empty(t, remove.Body)
	require.Empty(t, remove.Title)
	_, err = s.MarkInbox(ctx, new(request(f.editor)), id, false)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.Inbox(ctx, f.editor, id)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.MarkInbox(ctx, new(request(f.editor)), id, true)
	require.NoError(t, err)
	count, _, _, err = s.Unread(ctx, f.editor)
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestTimeOfSendAndRollback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action func(*fixture)
		state  State
		reason string
	}{
		{"失权", func(f *fixture) { f.revoke = true }, Suppressed, "SOURCE_REVOKED"},
		{"人员更换", func(f *fixture) { f.revision++ }, Suppressed, "RECIPIENT_REVOKED"},
		{"人员移除", func(f *fixture) { f.users = nil }, Suppressed, "RECIPIENT_REVOKED"},
		{"回退", func(f *fixture) { f.s.gate = rollout.Gate{} }, Suppressed, "ROUTE_DISABLED"},
		{"授权过期", func(f *fixture) { f.denial = "notify:route:publish" }, Suppressed, "ROUTE_DISABLED"},
		{"到期", func(f *fixture) { f.clock.Advance(time.Hour) }, Failed, "EXPIRED"},
		{"撤回再启用", func(f *fixture) {
			f.prefs[f.editor.UserID] = &Preference{
				UserID: f.editor.UserID, Revision: 3, Withdrawals: map[string]int64{"ALARM/inbox": 2},
			}
		}, Suppressed, "RECIPIENT_REVOKED"},
		{"改为静默", func(f *fixture) {
			f.prefs[f.editor.UserID] = &Preference{
				UserID: f.editor.UserID, Revision: 2, Quiet: Schedule{Windows: []Window{{
					Day:   4,
					Start: 23 * 60, End: 60,
				}}},
			}
		}, Suppressed, "QUIET_UNTIL_EXPIRED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			r := f.inboxRoute(t, 0)
			in := f.resolve(t, r)
			tc.action(f)
			f.run(t)
			n := f.results[in.ID]
			require.Equal(t, tc.state, n.State)
			require.Equal(t, tc.reason, n.Reason)
			require.Empty(t, f.messages)
			require.Empty(t, f.jobs)
			old, err := f.s.Result(t.Context(), f.editor.TenantID, n.ID, n.ActionID, n.Source)
			require.NoError(t, err)
			require.Equal(t, n.Revision, old.Revision)
		})
	}
}

func TestStagedAuthorityAndLease(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	r := f.inboxRoute(t, 0)
	in := f.intent(r)
	f.stage(t, in)
	f.sourceErr = ErrUnavailable
	require.ErrorIs(t, f.s.Process(ctx, f.next(t)), ErrUnavailable)
	require.Empty(t, f.results)
	require.Len(t, f.work, 1)
	require.Equal(t, f.clock.Now().Add(time.Second), f.work[0].DueAt)
	f.sourceErr = ErrDenied
	f.run(t)
	require.Empty(t, f.results)
	require.Equal(t, 1, f.integrity)
	f.sourceErr = nil
	f.revoke = true
	in = f.resolve(t, r)
	require.Equal(t, Suppressed, f.results[in.ID].State)
	f.revoke = false
	in = f.intent(r)
	in.ExpiresAt = f.clock.Now()
	f.stage(t, in)
	f.run(t)
	require.Equal(t, Failed, f.results[in.ID].State)
	f.s.gate = rollout.Gate{}
	in = f.resolve(t, r)
	require.Equal(t, Suppressed, f.results[in.ID].State)
	rest, err := f.s.RouteSnapshot(ctx, f.editor.TenantID, r.Reference, SourceAlarm)
	require.NoError(t, err)
	require.Equal(t, Disabled, rest.State)
	require.ErrorIs(t, f.s.Process(ctx, Work{Kind: "bad"}), ErrIntegrity)
}

func TestPlanFailures(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	r := f.inboxRoute(t, 0)
	f.errorAtRead = ErrUnavailable
	_, _, err := f.s.plan(ctx, f.editor.TenantID, &Notification{Intent: *f.intent(r)})
	require.ErrorIs(t, err, ErrUnavailable)
	f.errorAtRead = nil
	for _, tc := range []struct {
		reason   string
		err      error
		expected State
	}{
		{"NO_ROUTE", ErrNotFound, Failed},
		{"TEMPLATE_INVALID", templateError("k", "v"), Failed},
		{"RECIPIENT_LIMIT", ErrSelector, Failed},
		{"ROUTE_DISABLED", ErrDisabled, Suppressed},
	} {
		n := &Notification{}
		_, _, err := rejectPlan(n, tc.err)
		require.NoError(t, err)
		require.Equal(t, tc.expected, n.State)
		require.Equal(t, tc.reason, n.Reason)
	}
	in := f.intent(r)
	in.Variables = nil
	f.stage(t, in)
	f.run(t)
	f.run(t)
	require.Equal(t, "TEMPLATE_INVALID", f.results[in.ID].Reason)
	require.Empty(t, f.messages)
	f.denial = "notify:channel:publish"
	snap, err := f.s.RouteSnapshot(ctx, f.editor.TenantID, r.Reference, SourceAlarm)
	require.NoError(t, err)
	require.Equal(t, Disabled, snap.State)
}

func TestSelectorProjection(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	group := idgen.New()
	missing := idgen.New()
	f.duties = []uuid.UUID{f.editor.UserID, missing, f.editor.UserID}
	r := f.inboxRoute(t, 0, Selector{Kind: OnCall, ID: group}, Selector{Kind: User, ID: f.editor.UserID})
	in := f.resolve(t, r)
	rows, err := f.s.Targets(ctx, f.editor, in.ID, Page{})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Recipient.Selectors, 2)
	duty := f.results[in.ID].Duties[group]
	require.Equal(t, in.OccurredAt, duty.At)
	require.Equal(t, int64(9), duty.Revision)
	f.duties[0] = f.reviewer.UserID
	require.ElementsMatch(t, []uuid.UUID{missing, f.editor.UserID}, duty.UserIDs)
	f.duties = []uuid.UUID{f.reviewer.UserID}
	f.run(t)
	require.Len(t, f.messages, 1)
	require.Equal(t, f.editor.UserID, f.messages[0].UserID)
	empty := newFixture(t)
	onCall := empty.inboxRoute(t, 0, Selector{Kind: OnCall, ID: group})
	failure := empty.resolve(t, onCall)
	require.Equal(t, "NO_ON_CALL", empty.results[failure.ID].Reason)
	require.Equal(t, DutyEvidence{At: failure.OccurredAt, Revision: 9}, empty.results[failure.ID].Duties[group])
	empty.duties = make([]uuid.UUID, 501)
	_, err = empty.s.people(ctx, empty.editor.TenantID, "", []Selector{{
		Kind: OnCall,
		ID:   group,
	}}, empty.clock.Now(), nil)
	require.ErrorIs(t, err, ErrSelector)
	recipients := make([]Recipient, 0, 501)
	for range 501 {
		recipients = append(recipients, Recipient{UserID: idgen.New(), Revision: 1, Selectors: []int32{0}})
	}
	out := map[uuid.UUID]*person{}
	require.ErrorIs(t, mergePeople(out, recipients, []Selector{{Kind: Role}}, nil), ErrSelector)
	one := recipients[0]
	one.Available = true
	require.ErrorIs(t, mergePeople(out, []Recipient{one}, nil, nil), ErrUnavailable)
	one.Available = false
	one.Revision++
	require.ErrorIs(t, mergePeople(out, []Recipient{one}, nil, nil), ErrUnavailable)
	one.UserID = idgen.New()
	require.ErrorIs(t, mergePeople(out, []Recipient{one}, nil, nil), ErrIntegrity)
	one.Selectors = nil
	require.ErrorIs(t, mergePeople(out, []Recipient{one}, nil, nil), ErrIntegrity)
}

func TestMergingAndDelays(t *testing.T) {
	f := newFixture(t)
	r := f.inboxRoute(t, time.Minute)
	first, second := f.intent(r), f.intent(r)
	f.stage(t, first)
	f.stage(t, second)
	f.run(t)
	f.run(t)
	require.Len(t, f.work, 1)
	require.Equal(t, f.clock.Now().Add(time.Minute), f.work[0].DueAt)
	f.clock.Advance(time.Minute)
	f.delay = f.clock.Now().Add(15 * time.Second)
	f.run(t)
	require.Empty(t, f.messages)
	require.Len(t, f.work, 1)
	f.clock.Advance(15 * time.Second)
	f.delay = time.Time{}
	f.run(t)
	require.Len(t, f.messages, 1)
	require.Equal(t, "共 2 条", f.messages[0].Body)
	require.Equal(t, Delivered, f.results[first.ID].State)
	require.Equal(t, Delivered, f.results[second.ID].State)
	for _, item := range f.targets {
		require.True(t, item.SLIDueAt.IsZero())
	}
	item := &Target{ID: idgen.New(), DueAt: f.clock.Now(), ExpiresAt: f.clock.Now().Add(10 * time.Second)}
	n := &Notification{Intent: *first, Origin: f.results[first.ID].Origin}
	key := f.s.bucket(f.editor.TenantID, n, item, &Snapshot{Route: r})
	require.Equal(t, item.DueAt, key.Due)
	item.ExpiresAt = f.clock.Now().Add(time.Hour)
	n.Variables = []Value{{Key: "event", Text: "OPEN"}, {Key: "severity", Integer: 1}}
	key = f.s.bucket(f.editor.TenantID, n, item, &Snapshot{Route: r})
	n.Variables[1].Integer = 2
	changed := f.s.bucket(f.editor.TenantID, n, item, &Snapshot{Route: r})
	require.NotEqual(t, key.Digest, changed.Digest)
}

func TestMixedSelectorEvidence(t *testing.T) {
	f := newFixture(t)
	group := idgen.New()
	route := f.inboxRoute(t, 0, Selector{Kind: OnCall, ID: group},
		Selector{Kind: User, ID: f.editor.UserID}, Selector{Kind: User, ID: idgen.New()})
	in := f.resolve(t, route)
	n := f.results[in.ID]
	require.Equal(t, int32(1), n.Counts.Total)
	require.Equal(t, []Selection{
		{Branch: 0, Index: 0, Reason: "NO_ON_CALL", ScheduleRevision: 9},
		{Branch: 0, Index: 2, Reason: "NO_RECIPIENT"},
	}, n.Unmatched)
	rows, err := f.s.Targets(t.Context(), f.editor, n.ID, Page{})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, []Selection{{Branch: 0, Index: 1}}, rows[0].Recipient.Matched)
	f.duties = []uuid.UUID{f.reviewer.UserID}
	f.run(t)
	require.Len(t, f.messages, 1)
	require.Equal(t, f.editor.UserID, f.messages[0].UserID)
}

func TestResolveRechecksLockedGenerations(t *testing.T) {
	f := newFixture(t)
	r := f.inboxRoute(t, 0)
	in := f.intent(r)
	f.stage(t, in)
	w := f.next(t)
	now := f.clock.Now()
	n := &Notification{Intent: *in, CreatedAt: now, UpdatedAt: now, Outcome: Outcome{State: Queued, Revision: 1}}
	ctx := t.Context()
	snap, targets, err := f.s.plan(ctx, f.editor.TenantID, n)
	require.NoError(t, err)
	require.NotNil(t, snap)
	err = f.s.commitPlan(ctx, w, n, snap, targets, func() bool { return false })
	require.ErrorIs(t, err, ErrUnavailable)
	f.guard = []byte("permission-changed")
	err = f.s.commitPlan(ctx, w, n, snap, targets, func() bool { return true })
	require.ErrorIs(t, err, ErrUnavailable)
	require.Empty(t, f.results)
	require.Empty(t, f.targets)
}
