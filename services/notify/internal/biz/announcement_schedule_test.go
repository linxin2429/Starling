package biz

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
)

func (f *fixture) PendingAnnouncement(_ context.Context, tenant, revision uuid.UUID) (*Resource, error) {
	if f.errorAtRead != nil {
		return nil, f.errorAtRead
	}
	if _, ok := f.activated[revision]; !ok && tenant == f.editor.TenantID {
		for _, r := range f.configs {
			if r.RevisionID == revision && r.State == Published {
				return new(*r), nil
			}
		}
	}
	return nil, ErrNotFound
}

func (f *fixture) SettleAnnouncement(ctx context.Context, tenant uuid.UUID, r *Resource, at time.Time,
	result Activation,
) error {
	if !f.active || tenant != f.editor.TenantID {
		return ErrIntegrity
	}
	if f.errorAtSave != nil {
		return f.errorAtSave
	}
	if result != Activated {
		disabled := *r
		disabled.State, disabled.UpdatedAt = Disabled, at
		disabled.Sequence++
		return f.Save(ctx, tenant, r, &disabled, false)
	}
	if f.activated == nil {
		f.activated = make(map[uuid.UUID][]uuid.UUID)
	}
	f.activated[r.RevisionID] = slices.Clone(r.Approval.Targets)
	return nil
}

func (f *fixture) appointment(t *testing.T) *Resource {
	t.Helper()
	f.users = []uuid.UUID{f.editor.UserID}
	r := f.submit(t, f.create(t, Announcement, Definition{
		DisplayName: "定时公告", Audience: []Selector{{Kind: Role, ID: idgen.New()}},
		StartAt: f.clock.Now().Add(time.Hour), EndAt: f.clock.Now().Add(2 * time.Hour),
		Texts: []AnnouncementText{{Title: "维护", Locale: "zh-CN", Body: "定时维护"}},
	}))
	require.Empty(t, r.Approval.Targets)
	r = f.publish(t, r)
	require.Empty(t, r.Approval.Targets)
	require.Len(t, f.work, 1)
	require.Equal(t, "activate", f.work[0].Kind)
	require.Equal(t, r.StartTime(), f.work[0].DueAt)
	require.Equal(t, r.RevisionID, f.work[0].ObjectID)
	return r
}

func TestAnnouncementFreezesAtActivation(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	r := f.appointment(t)
	f.run(t)
	require.Empty(t, f.activated)
	require.Equal(t, r.StartTime(), f.work[0].DueAt)
	f.clock.Advance(time.Hour)
	_, err := f.s.MarkAnnouncement(ctx, new(request(f.editor)), r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	_, unread, _, err := f.s.Unread(ctx, f.editor)
	require.NoError(t, err)
	require.Zero(t, unread)
	f.users = []uuid.UUID{f.reviewer.UserID}
	w := f.next(t)
	require.NoError(t, f.s.Process(ctx, w))
	require.Equal(t, f.users, f.activated[r.RevisionID])
	f.users = append(f.users, f.editor.UserID)
	require.NoError(t, f.s.Process(ctx, w))
	_, err = f.s.Announcement(ctx, f.editor, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = f.s.Announcement(ctx, f.reviewer, r.ID)
	require.NoError(t, err)
	f.users = []uuid.UUID{f.editor.UserID}
	_, err = f.s.Announcement(ctx, f.reviewer, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	require.Empty(t, f.work)
	require.Empty(t, f.messages)
	require.Empty(t, f.jobs)
}

func TestAnnouncementTerminalDecisions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*fixture, *Resource)
	}{
		{"无人", func(f *fixture, _ *Resource) { f.users = nil }},
		{"超限", func(f *fixture, _ *Resource) { f.users = make([]uuid.UUID, 501) }},
		{"成员无效", func(f *fixture, _ *Resource) { f.users = []uuid.UUID{uuid.Nil} }},
		{"重复成员", func(f *fixture, _ *Resource) { f.users = append(f.users, f.users[0]) }},
		{"撤销审批权", func(f *fixture, _ *Resource) { f.denial = "notify:announcement:publish" }},
		{"撤销提交权", func(f *fixture, _ *Resource) { f.denial = "notify:announcement:submit" }},
		{"关闭放量", func(f *fixture, _ *Resource) { f.s.gate = rollout.Gate{} }},
		{"缺少原代次", func(_ *fixture, r *Resource) { r.Grants[1].GrantEpoch = 0 }},
		{"缺失审批", func(_ *fixture, r *Resource) { r.Grants = r.Grants[:1] }},
		{"不能自审", func(_ *fixture, r *Resource) { r.Approver = r.Submitter }},
		{"摘要不符", func(_ *fixture, r *Resource) { r.Definition.DisplayName += "变化" }},
		{"到期", func(f *fixture, _ *Resource) { f.clock.Advance(time.Hour) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			r := f.appointment(t)
			f.clock.Advance(time.Hour)
			tc.change(f, f.configs[r.Reference])
			f.run(t)
			require.Equal(t, Disabled, f.configs[r.Reference].State)
			require.Empty(t, f.activated)
			require.Empty(t, f.work)
			f.denial = ""
			f.s.gate = allowInternal(t, f.editor.TenantID)
			f.users = []uuid.UUID{f.editor.UserID}
			_, err := f.s.Announcement(t.Context(), f.editor, r.ID)
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

type announcementAuthority struct {
	Authority
	checkErr, recipientsErr error
	beforeRecipients        func()
}

func (a announcementAuthority) Check(ctx context.Context, t uuid.UUID, g []Grant) ([]Grant, error) {
	if a.checkErr != nil {
		return nil, a.checkErr
	}
	return a.Authority.Check(ctx, t, g)
}

func (a announcementAuthority) Recipients(ctx context.Context, t uuid.UUID, selectors []Selector, field string,
	only []uuid.UUID,
) ([]Recipient, error) {
	if a.beforeRecipients != nil {
		a.beforeRecipients()
	}
	if a.recipientsErr != nil {
		return nil, a.recipientsErr
	}
	return a.Authority.Recipients(ctx, t, selectors, field, only)
}

func TestAnnouncementUnavailableDoesNotPublish(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(*fixture)
	}{
		{"审批回源失败", func(f *fixture) {
			f.s.auth = announcementAuthority{Authority: f, checkErr: ErrUnavailable}
		}},
		{"受众回源失败", func(f *fixture) {
			f.s.auth = announcementAuthority{Authority: f, recipientsErr: ErrUnavailable}
		}},
		{"锁内许可失效", func(f *fixture) { f.stale = true }},
		{"人群解析超出授权窗口", func(f *fixture) {
			f.s.auth = announcementAuthority{Authority: f, beforeRecipients: func() {
				f.clock.Advance(5 * time.Second)
			}}
		}},
		{"读取暂时失败", func(f *fixture) { f.errorAtRead = ErrUnavailable }},
		{"提交暂时失败", func(f *fixture) { f.errorAtSave = ErrUnavailable }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			r := f.appointment(t)
			f.clock.Advance(time.Hour)
			tc.fail(f)
			ctx := t.Context()
			require.ErrorIs(t, f.s.Process(ctx, f.next(t)), ErrUnavailable)
			require.Empty(t, f.activated)
			require.Len(t, f.work, 1)
			require.Equal(t, f.clock.Now().Add(time.Second), f.work[0].DueAt)
			f.s.auth, f.stale, f.errorAtRead, f.errorAtSave = f, false, nil, nil
			_, err := f.s.Announcement(ctx, f.editor, r.ID)
			require.ErrorIs(t, err, ErrNotFound)
			f.users = []uuid.UUID{f.reviewer.UserID}
			f.clock.Advance(time.Second)
			f.run(t)
			_, err = f.s.Announcement(ctx, f.editor, r.ID)
			require.ErrorIs(t, err, ErrNotFound)
			_, err = f.s.Announcement(ctx, f.reviewer, r.ID)
			require.NoError(t, err)
		})
	}
}

func TestAnnouncementExpiresWhileRechecking(t *testing.T) {
	f := newFixture(t)
	r := f.appointment(t)
	f.clock.Advance(time.Hour)
	f.s.auth = announcementAuthority{Authority: f, beforeRecipients: func() { f.clock.Advance(time.Hour) }}
	require.ErrorIs(t, f.s.Process(t.Context(), f.next(t)), ErrUnavailable)
	require.Empty(t, f.activated)
	f.clock.Advance(time.Second)
	f.run(t)
	require.Equal(t, Disabled, f.configs[r.Reference].State)
	require.Empty(t, f.work)
	require.Empty(t, f.activated)
}

func TestAnnouncementClipsRetryToDisplayEnd(t *testing.T) {
	f := newFixture(t)
	r := f.appointment(t)
	f.clock.Advance(2*time.Hour - 500*time.Millisecond)
	f.s.auth = announcementAuthority{Authority: f, checkErr: ErrUnavailable}
	require.ErrorIs(t, f.s.Process(t.Context(), f.next(t)), ErrUnavailable)
	require.Len(t, f.work, 1)
	require.Equal(t, r.Definition.EndAt, f.work[0].DueAt)
	f.clock.Advance(500 * time.Millisecond)
	f.s.auth = f
	f.run(t)
	require.Equal(t, Disabled, f.configs[r.Reference].State)
	require.Empty(t, f.activated)
}

func TestAnnouncementRequiresFreshReadAuthority(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	r := f.appointment(t)
	f.clock.Advance(time.Hour)
	f.run(t)
	f.s.auth = announcementAuthority{Authority: f, recipientsErr: ErrDenied}
	_, err := f.s.Announcement(ctx, f.editor, r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	f.s.auth = announcementAuthority{Authority: f, recipientsErr: ErrUnavailable}
	_, err = f.s.Announcements(ctx, f.editor, Page{Limit: 1})
	require.ErrorIs(t, err, ErrUnavailable)
	f.s.auth = announcementAuthority{Authority: f, checkErr: ErrUnavailable}
	_, err = f.s.MarkAnnouncement(ctx, new(request(f.editor)), r.ID)
	require.ErrorIs(t, err, ErrUnavailable)
	f.s.auth, f.stale = f, true
	_, err = f.s.Announcement(ctx, f.editor, r.ID)
	require.ErrorIs(t, err, ErrUnavailable)
	f.stale = false
	f.s.auth = announcementAuthority{Authority: f, beforeRecipients: func() { f.clock.Advance(time.Hour) }}
	_, err = f.s.MarkAnnouncement(ctx, new(request(f.editor)), r.ID)
	require.ErrorIs(t, err, ErrNotFound)
	require.Empty(t, f.reads)
}
