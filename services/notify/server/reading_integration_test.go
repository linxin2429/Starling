//go:build integration

package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

func (f *flow) counts(ctx context.Context, t *testing.T, messages, announcements int32) {
	t.Helper()
	out, err := f.CountUnreadInboxMessages(ctx, nil)
	requireOK(t, err)
	require.Equal(t, messages, out.GetUnreadCount())
	require.Equal(t, announcements, out.GetAnnouncementCount())
}

func (f *flow) result(t *testing.T, r *eventv1.NotificationRequested) *v1.DeliveryChanged {
	t.Helper()
	key := &v1.GetNotificationResultRequest{
		TenantId: f.tenant.String(), NotificationId: r.GetNotificationId(), ActionId: r.GetActionId(),
	}
	_, err := f.GetNotificationResult(internal(t.Context(), "rule"), key)
	require.ErrorIs(t, err, biz.ErrMissingResult)
	out, err := f.GetNotificationResult(internal(t.Context(), "alarm"), key)
	requireOK(t, err)
	return out
}

func readFlow(t *testing.T, f *flow, r *eventv1.NotificationRequested, m *v1.InboxMessage) {
	ctx := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	name := m.GetName()
	for _, other := range []context.Context{review, user(t.Context(), idgen.New(), f.owner)} {
		_, err := f.GetInboxMessage(other, &v1.GetInboxMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrNotFound)
		_, err = f.MarkInboxMessageRead(other, &v1.MarkInboxMessageReadRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrNotFound)
		_, err = f.DeleteInboxMessage(other, &v1.DeleteInboxMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrNotFound)
		f.counts(other, t, 0, 0)
	}
	f.counts(ctx, t, 1, 0)
	read, err := f.GetInboxMessage(ctx, &v1.GetInboxMessageRequest{Name: name})
	requireOK(t, err)
	require.True(t, proto.Equal(read, m))
	list, err := f.ListNotifications(ctx, &v1.ListNotificationsRequest{Filter: "source = ALARM"})
	requireOK(t, err)
	require.Len(t, list.GetNotifications(), 1)
	notice := list.GetNotifications()[0]
	require.Equal(t, "notifications/"+r.GetNotificationId(), notice.GetName())
	targets, err := f.ListDeliveries(ctx, &v1.ListDeliveriesRequest{Parent: notice.GetName()})
	requireOK(t, err)
	require.Len(t, targets.GetDeliveries(), 1)
	target := targets.GetDeliveries()[0]
	require.Equal(t, inboxType, target.GetChannelType())
	attempts, err := f.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: target.GetName()})
	requireOK(t, err)
	require.Empty(t, attempts.GetAttempts())
	outcome := f.result(t, r)
	require.Equal(t, notice.GetRevision(), outcome.GetRevision())
	require.Equal(t, v1.NotificationState_NOTIFICATION_STATE_DELIVERED, outcome.GetState())
	_, err = f.RetryNotification(internal(ctx, "alarm"), &v1.RetryNotificationRequest{
		TenantId: f.tenant.String(), NotificationId: r.GetNotificationId(), ActionId: r.GetActionId(),
		RequestId: uuid.NewString(), ExpectedRevision: notice.GetRevision(),
	})
	require.ErrorIs(t, err, biz.ErrRetry)
	f.deny = "alarm:alarm:read"
	_, err = f.GetNotification(ctx, &v1.GetNotificationRequest{Name: notice.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.deny = ""
	markRead(t, f, m)
}

func markRead(t *testing.T, f *flow, m *v1.InboxMessage) {
	ctx := user(t.Context(), f.tenant, f.owner)
	req := &v1.MarkInboxMessageReadRequest{Name: m.GetName(), RequestId: uuid.NewString()}
	read, err := f.MarkInboxMessageRead(ctx, req)
	requireOK(t, err)
	require.NotNil(t, read.GetReadTime())
	again, err := f.MarkInboxMessageRead(ctx, req)
	requireOK(t, err)
	require.True(t, proto.Equal(again, read))
	f.counts(ctx, t, 0, 0)
	list, err := f.ListInboxMessages(ctx, &v1.ListInboxMessagesRequest{Filter: "read = true AND category = ALARM"})
	requireOK(t, err)
	require.Len(t, list.GetInboxMessages(), 1)
	del, err := f.DeleteInboxMessage(ctx, &v1.DeleteInboxMessageRequest{Name: m.GetName()})
	requireOK(t, err)
	require.NotNil(t, del.GetDeleteTime())
	require.Empty(t, del.GetBody())
	_, err = f.DeleteInboxMessage(ctx, &v1.DeleteInboxMessageRequest{Name: m.GetName()})
	requireOK(t, err)
	_, err = f.MarkInboxMessageRead(ctx, req)
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = f.GetInboxMessage(ctx, &v1.GetInboxMessageRequest{Name: m.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	require.Len(t, f.hints, 3)
}

func announcementFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	p, err := f.GetMyPreference(ctx, nil)
	requireOK(t, err)
	require.Equal(t, int64(1), p.GetRevision())
	req := &v1.UpdateMyPreferenceRequest{
		MyPreference: &v1.MyPreference{
			Name: p.GetName(), Locale: "zh-CN", TimeZone: "Asia/Shanghai",
			Etag: p.GetEtag(),
		},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"locale", "time_zone"}},
	}
	_, err = f.UpdateMyPreference(review, req)
	require.ErrorIs(t, err, biz.ErrNotFound)
	updated, err := f.UpdateMyPreference(ctx, req)
	requireOK(t, err)
	require.Equal(t, "zh-CN", updated.GetLocale())
	_, err = f.UpdateMyPreference(ctx, req)
	require.ErrorIs(t, err, biz.ErrConflict)
	d, err := f.CreateAnnouncement(ctx, &v1.CreateAnnouncementRequest{Announcement: &v1.Announcement{
		DisplayName: "维护", Audience: &v1.Audience{Selectors: []*v1.Selector{byUser(f.owner)}},
		Localizations: []*v1.AnnouncementText{
			{Locale: "en", Title: "Maintenance", Body: "Scheduled maintenance"},
			{Locale: "zh-CN", Title: "机房维护", Body: "请先关闭设备"},
		},
		EndTime: timestamppb.New(f.clock.Now().Add(time.Hour)),
	}})
	requireOK(t, err)
	d, err = f.SubmitAnnouncement(ctx, &v1.SubmitAnnouncementRequest{Name: d.GetName(), Etag: d.GetEtag()})
	requireOK(t, err)
	check := &v1.PublishAnnouncementRequest{
		Name: d.GetName(), Etag: d.GetEtag(),
		CandidateDigest: d.GetCandidateDigest(),
	}
	_, err = f.PublishAnnouncement(ctx, check)
	require.ErrorIs(t, err, biz.ErrApproval)
	f.counts(ctx, t, 0, 0)
	item, err := f.PublishAnnouncement(review, check)
	requireOK(t, err)
	require.Equal(t, published, item.GetState())
	f.counts(ctx, t, 0, 1)
	f.counts(review, t, 0, 0)
	readAnnouncement(t, f, item)
}

func readAnnouncement(t *testing.T, f *flow, item *v1.Announcement) {
	ctx := user(t.Context(), f.tenant, f.owner)
	review := user(t.Context(), f.tenant, f.reviewer)
	list, err := f.ListMyAnnouncements(ctx, &v1.ListMyAnnouncementsRequest{})
	requireOK(t, err)
	require.Len(t, list.GetMyAnnouncements(), 1)
	mine := list.GetMyAnnouncements()[0]
	require.Equal(t, "机房维护", mine.GetTitle())
	key := &v1.GetMyAnnouncementRequest{Name: mine.GetName()}
	_, err = f.GetMyAnnouncement(review, key)
	require.ErrorIs(t, err, biz.ErrNotFound)
	for range 2 {
		r, err := f.MarkMyAnnouncementRead(ctx, &v1.MarkMyAnnouncementReadRequest{Name: mine.GetName()})
		requireOK(t, err)
		require.NotNil(t, r.GetReadTime())
	}
	f.counts(ctx, t, 0, 0)
	admin, err := f.GetAnnouncement(review, &v1.GetAnnouncementRequest{Name: item.GetName()})
	requireOK(t, err)
	require.Equal(t, int32(1), admin.GetReadCount())
	all, err := f.ListAnnouncements(review, &v1.ListAnnouncementsRequest{})
	requireOK(t, err)
	require.Equal(t, int32(1), all.GetTotalSize())
	f.users = []uuid.UUID{f.reviewer}
	_, err = f.GetMyAnnouncement(ctx, key)
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.users = []uuid.UUID{f.owner, f.reviewer}
	_, err = f.WithdrawAnnouncement(ctx, &v1.WithdrawAnnouncementRequest{Name: item.
		GetName(), Etag: admin.GetEtag()})
	requireOK(t, err)
	_, err = f.GetMyAnnouncement(ctx, key)
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.counts(ctx, t, 0, 0)
	requireOK(t, f.system.Reconcile(t.Context()))
}

func channelFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	ch := f.channel(t)
	p, err := f.TestChannel(ctx, &v1.TestChannelRequest{Name: ch.GetName(), Etag: ch.GetEtag()})
	requireOK(t, err)
	require.Equal(t, "CONNECTED", p.GetResult())
	f.counts(ctx, t, 0, 0)
	p, err = f.GetChannelTest(ctx, &v1.GetChannelTestRequest{Name: p.GetName()})
	requireOK(t, err)
	_, err = f.GetChannelTest(user(ctx, f.tenant, f.reviewer), &v1.GetChannelTestRequest{Name: p.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	for range 2 {
		n, err := f.SendChannelTest(ctx, &v1.SendChannelTestRequest{
			Name: ch.GetName(), Revision: ch.GetRevision(), Recipient: byUser(f.owner),
			ConfirmBilling: true, RequestId: uuid.NewString(),
		})
		requireOK(t, err)
		require.Equal(t, biz.SourceTest, n.GetSource())
		require.Equal(t, int32(1), n.GetCounts().GetDelivered())
	}
	f.counts(ctx, t, 2, 0)
	readPage(t, f)
	list, err := f.ListChannels(ctx, &v1.ListChannelsRequest{Filter: "state = PUBLICATION_STATE_PUBLISHED"})
	requireOK(t, err)
	require.Len(t, list.GetChannels(), 1)
	edit, err := f.UpdateChannel(ctx, &v1.UpdateChannelRequest{
		Channel:    &v1.Channel{Name: ch.GetName(), DisplayName: "改名", Etag: ch.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	requireOK(t, err)
	require.Greater(t, edit.GetRevision(), ch.GetRevision())
	prior, err := f.GetChannel(ctx, &v1.GetChannelRequest{Name: ch.GetName(), Revision: ch.GetRevision()})
	requireOK(t, err)
	require.Equal(t, ch.GetDisplayName(), prior.GetDisplayName())
	_, err = f.DisableChannel(ctx, &v1.DisableChannelRequest{
		Name:     ch.GetName(),
		Revision: ch.GetRevision(), Etag: edit.GetEtag(),
	})
	requireOK(t, err)
}

func readPage(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	in := &v1.ListInboxMessagesRequest{PageSize: 1}
	page, err := f.ListInboxMessages(ctx, in)
	requireOK(t, err)
	require.NotEmpty(t, page.GetNextPageToken())
	in.PageToken = page.GetNextPageToken()
	_, err = f.ListInboxMessages(user(ctx, f.tenant, f.reviewer), in)
	require.Error(t, err)
	page2, err := f.ListInboxMessages(ctx, in)
	requireOK(t, err)
	require.Empty(t, page2.GetNextPageToken())
	require.Len(t, page2.GetInboxMessages(), 1)
	require.NotEqual(t, page.GetInboxMessages()[0].GetName(), page2.GetInboxMessages()[0].GetName())
	in.Filter = "read = true"
	_, err = f.ListInboxMessages(ctx, in)
	require.Error(t, err)
}

func mergeFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	route := f.route(t, f.channel(t), f.template(t))
	edited, err := f.UpdateNotificationRoute(ctx, &v1.UpdateNotificationRouteRequest{
		NotificationRoute: &v1.NotificationRoute{Name: route.GetName(), Etag: route.
			GetEtag(), MergeWindow: durationpb.New(5 * time.Second)},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"merge_window"}},
	})
	requireOK(t, err)
	submit, err := f.SubmitNotificationRoute(ctx, &v1.SubmitNotificationRouteRequest{Name: edited.
		GetName(), Etag: edited.GetEtag()})
	requireOK(t, err)
	approved, err := f.PublishNotificationRoute(ctx, &v1.PublishNotificationRouteRequest{
		Name: submit.GetName(), Etag: submit.GetEtag(), CandidateDigest: submit.GetCandidateDigest(),
	})
	requireOK(t, err)
	group := make([]*eventv1.NotificationRequested, 10)
	for i := range group {
		group[i] = f.request(approved)
		f.accept(t, group[i])
	}
	f.drain(t, len(group))
	f.drain(t, 0)
	f.clock.Advance(5 * time.Second)
	f.drain(t, 1)
	require.Len(t, f.hints, 1)
	require.Equal(t, "共 10 条", f.hints[0].Body)
	for _, r := range group {
		require.Equal(t, int32(1), f.result(t, r).GetCounts().GetDelivered())
	}
	replay := proto.CloneOf(group[0])
	replay.Mid = idgen.NewString()
	f.accept(t, replay)
	f.drain(t, 1)
	replay.Mid = idgen.NewString()
	replay.BusinessKey = "alarm:changed"
	f.accept(t, replay)
	f.drain(t, 1)
	conflict := f.request(approved)
	f.accept(t, conflict)
	conflict.BusinessKey += "-changed"
	f.accept(t, conflict)
	f.drain(t, 0)
	require.Len(t, f.hints, 1)
	requireOK(t, f.system.Reconcile(t.Context()))
}

func withdrawFlow(t *testing.T, f *flow) {
	ctx := user(t.Context(), f.tenant, f.owner)
	ch := f.channel(t)
	route := f.route(t, ch, f.template(t))
	r := f.request(route)
	f.accept(t, r)
	f.revoked = true
	f.drain(t, 1)
	require.Equal(t, v1.NotificationState_NOTIFICATION_STATE_SUPPRESSED, f.result(t, r).GetState())
	f.revoked = false
	another := f.request(route)
	f.accept(t, another)
	f.drain(t, 1)
	_, err := f.DisableNotificationRoute(ctx, &v1.DisableNotificationRouteRequest{Name: route.
		GetName(), Etag: route.GetEtag()})
	requireOK(t, err)
	f.drain(t, 1)
	require.Empty(t, f.hints)
	require.Equal(t, int32(1), f.result(t, another).GetCounts().GetSuppressed())
	out, err := f.GetRoute(internal(t.Context(), "alarm"), &v1.GetRouteRequest{
		TenantId: f.tenant.String(), RouteId: strings.TrimPrefix(route.GetName(), "notificationRoutes/"),
		RouteRevision: route.GetRevision(),
	})
	requireOK(t, err)
	require.False(t, out.GetEnabled())
	require.Error(t, f.platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
		return f.platform.Conn(ctx).Exec("SELECT id FROM notification LIMIT 1").Error
	}, db.ReadOnly()))
	require.ErrorIs(t, f.store.Tx(db.WithTenant(t.Context(), f.tenant.String()), idgen.
		New(), func(context.Context) error { return nil }), db.ErrTenantMismatch)
}
