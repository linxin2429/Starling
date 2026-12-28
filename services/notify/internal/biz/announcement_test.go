package biz

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func TestAnnouncementsRequireContinuousEligibility(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	a := f.editor
	s := f.s
	s.gate = allowInternal(t, a.TenantID)
	r := f.publish(t, f.create(t, Announcement, Definition{
		DisplayName: "维护窗口", Audience: []Selector{{Kind: Department, ID: idgen.New(), Descendants: true}},
		EndAt: f.clock.Now().Add(time.Hour), Texts: []AnnouncementText{
			{Locale: "zh-CN", Title: "维护", Body: "系统即将维护"},
			{Locale: "en", Title: "Maintenance", Body: "Scheduled update"},
		},
	}))
	require.Len(t, r.Approval.Targets, 2)
	_, err := s.UpdatePreference(ctx, new(request(a)), &Preference{
		UserID: a.UserID,
		Locale: "en-GB",
	}, []string{"locale"}, 1)
	require.NoError(t, err)
	m, err := s.Announcement(ctx, a, r.ID)
	require.NoError(t, err)
	require.Equal(t, r.ApprovedAt, m.StartAt)
	require.Equal(t, "Maintenance", m.Title)
	_, unread, _, err := s.Unread(ctx, a)
	require.NoError(t, err)
	require.Equal(t, int32(1), unread)
	call := request(a)
	read, err := s.MarkAnnouncement(ctx, &call, r.ID)
	require.NoError(t, err)
	require.Equal(t, f.clock.Now(), read.ReadAt)
	_, unread, _, err = s.Unread(ctx, a)
	require.NoError(t, err)
	require.Zero(t, unread)
	announcements, err := s.Announcements(ctx, a, Page{Limit: 1})
	require.NoError(t, err)
	require.Len(t, announcements, 1)
	_, err = s.Announcements(ctx, a, Page{Filter: "actor"})
	require.Error(t, err)
	moved := Actor{TenantID: a.TenantID, UserID: idgen.New()}
	f.users = []uuid.UUID{f.reviewer.UserID, moved.UserID}
	_, err = s.Announcement(ctx, moved, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = s.MarkAnnouncement(ctx, &call, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.denial = "notify:announcement:publish"
	_, err = s.Announcement(ctx, f.reviewer, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.denial = ""
	_, err = s.Edit(ctx, op(a, r, "update"))
	require.ErrorIs(t, err, ErrDisabled)
	withdrawn, err := s.Edit(ctx, op(a, r, "withdraw"))
	require.NoError(t, err)
	_, err = s.Edit(ctx, op(a, withdrawn, "withdraw"))
	require.NoError(t, err)
	_, err = s.Announcement(ctx, f.reviewer, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	require.Empty(t, f.jobs)
	require.Empty(t, f.messages)
}

func allowInternal(t *testing.T, id uuid.UUID) rollout.Gate {
	t.Helper()
	g, err := (rollout.Config{Internal: id.String()}).Compile("prod")
	require.NoError(t, err)
	return g
}

func TestAnnouncementDatesAndTexts(t *testing.T) {
	f := newFixture(t)
	now := f.clock.Now()
	d := Definition{
		DisplayName: "提醒", AllUsers: true, StartAt: now.Add(time.Hour), EndAt: now.Add(2 * time.Hour),
		Texts: []AnnouncementText{{Locale: "zh-CN", Title: "提醒", Body: "系统维护"}},
	}
	r := f.publish(t, f.create(t, Announcement, d))
	_, err := f.s.Announcement(t.Context(), f.editor, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.clock.Advance(time.Hour)
	_, err = f.s.Announcement(t.Context(), f.editor, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.run(t)
	v, err := f.s.Announcement(t.Context(), f.editor, r.ID)
	require.NoError(t, err)
	require.Equal(t, d.StartAt, v.StartAt)
	f.clock.Advance(time.Hour)
	_, err = f.s.Announcement(t.Context(), f.editor, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	for _, bad := range []func(*Definition){
		func(n *Definition) { n.AllUsers = false }, func(n *Definition) { n.Texts = nil },
		func(n *Definition) { n.EndAt = now }, func(n *Definition) { n.EndAt = now.Add(100 * 24 * time.Hour) },
		func(n *Definition) { n.Texts = append(n.Texts, n.Texts[0]) },
		func(n *Definition) { n.AllUsers = false; n.Audience = []Selector{{Kind: External}} },
		func(n *Definition) { n.Texts = []AnnouncementText{{Locale: "en", Body: "", Title: "bad"}} },
	} {
		n := d
		bad(&n)
		require.Error(t, n.announcement(now))
	}
}

func TestPatchesAndRollback(t *testing.T) {
	f := newFixture(t)
	s := f.s
	ctx := t.Context()
	mail := f.publish(t, f.create(t, Channel, mailDefinition()))
	probeJob := f.last(t, "PROBE")
	p := f.probes[uuid.MustParse(probeJob.ObjectID)]
	p.Result = "INCONCLUSIVE"
	f.authorized(t, probeJob)
	p.CredentialRevision++
	permit, err := s.Authorize(ctx, probeJob.Ref)
	require.NoError(t, err)
	require.False(t, permit.Allowed)
	rotate := op(f.editor, mail, "rotateSecret")
	rotate.Content = mailDefinition()
	rotate.Content.Endpoint.Username = "different"
	_, err = s.Edit(ctx, rotate)
	require.Error(t, err)
	rotate.Content.Endpoint.Username = mail.Definition.Endpoint.Username
	newDraft, err := s.Edit(ctx, rotate)
	require.NoError(t, err)
	require.True(t, newDraft.Approval.Rotate)
	require.Greater(t, newDraft.Approval.CredentialRevision, mail.Approval.CredentialRevision)
	patch := op(f.editor, newDraft, "update")
	_, err = s.Edit(ctx, patch)
	require.Error(t, err)
	patch.Mask = []string{"state"}
	_, err = s.Edit(ctx, patch)
	require.Error(t, err)
	patch.Mask = []string{
		"display_name", "endpoint", "rate_limit", "require_receipt", "verification",
		"verification_template", "test_template",
	}
	patch.Content = mailDefinition()
	patched, err := s.Edit(ctx, patch)
	require.NoError(t, err)
	require.True(t, patched.Approval.Rotate)
	require.Equal(t, patched.Definition, patch.Content)
	old := s.gate
	r := f.inboxRoute(t, 0)
	s.gate = rollout.Gate{}
	in := f.intent(r)
	f.stage(t, in)
	s.gate = old
	f.run(t)
	require.Equal(t, Suppressed, f.results[in.ID].State)
	require.Empty(t, f.messages)
}

func TestSameAddressAmbiguousAndSuppressed(t *testing.T) {
	f := newFixture(t)
	ch := f.publish(t, f.create(t, Channel, mailDefinition()))
	r := f.buildRoute(t, ch, 0, Selector{Kind: Role, ID: idgen.New()})
	in := f.resolve(t, r)
	require.Equal(t, "AMBIGUOUS_TARGET", f.results[in.ID].Reason)
	require.Equal(t, int32(1), f.results[in.ID].Counts.Total)
	f.users = []uuid.UUID{f.editor.UserID}
	in = f.resolve(t, r)
	require.Equal(t, "OPTED_OUT", f.results[in.ID].Reason)
	f.mail = "not-an-address"
	in = f.resolve(t, r)
	require.Equal(t, "NO_ADDRESS", f.results[in.ID].Reason)
	require.Len(t, f.jobs, 1)
	f.mail = "owner@example.test"
	proof := f.verifySelf(t, f.editor)
	_, err := f.s.UpdatePreference(t.Context(), new(request(f.editor)),
		&Preference{UserID: f.editor.UserID, Subscriptions: []Subscription{{
			Category: CategoryAlarm,
			Channel:  dispatch.SMTP,
		}}},
		[]string{"subscriptions"}, 1)
	require.NoError(t, err)
	require.True(t, f.rejected["email"+string(proof.AddressHash)])
}
