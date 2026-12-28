//go:build e2e

package e2e

import (
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	p3Inbox         = notifyv1.ChannelType_CHANNEL_TYPE_INBOX
	p3Published     = notifyv1.PublicationState_PUBLICATION_STATE_PUBLISHED
	p3Category      = notifyv1.Category_CATEGORY_ALARM
	p3Locale        = "zh-CN"
	p3Title         = "冷柜告警提醒"
	p3Body          = "等级 3，共 1 件，请登录查看。"
	p3NotifyMissing = "NOTIFY_RESOURCE_NOT_FOUND"
)

func (p tenantAPI) p3Post(t *testing.T, resource string, in, out proto.Message) {
	t.Helper()
	p.call(t, http.MethodPost, "/api/v1/"+resource, in).decodePrivate(t, out)
}

func p3Selector(id string) *notifyv1.Selector {
	return &notifyv1.Selector{Target: &notifyv1.Selector_UserId{UserId: id}}
}

func (p tenantAPI) p3Channel(t *testing.T) *notifyv1.Channel {
	t.Helper()
	var c notifyv1.Channel
	p.p3Post(t, "notificationChannels", &notifyv1.Channel{
		DisplayName: "本人站内信", ChannelType: p3Inbox,
	}, &c)
	require.Equal(t, notifyv1.PublicationState_PUBLICATION_STATE_DRAFT, c.GetState())
	p.p3Post(t, c.GetName()+":submit", &notifyv1.SubmitChannelRequest{Etag: c.GetEtag()}, &c)
	require.NotEmpty(t, c.GetCandidateDigest())
	p.p3Post(t, c.GetName()+":publish", &notifyv1.PublishChannelRequest{
		Etag: c.GetEtag(), CandidateDigest: c.GetCandidateDigest(),
	}, &c)
	require.Equal(t, p3Published, c.GetState())
	require.Positive(t, c.GetRevision())
	require.True(t, c.GetDeliveryCapable())
	return &c
}

func p3Integer(key string, maxValue int64) *notifyv1.Variable {
	return &notifyv1.Variable{
		Key: key, Type: notifyv1.VariableType_VARIABLE_TYPE_INTEGER, Required: true, Minimum: 1, Maximum: maxValue,
		Sources: []eventv1.NotificationSource{eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM},
	}
}

func (p tenantAPI) p3Template(t *testing.T) *notifyv1.Template {
	t.Helper()
	var template notifyv1.Template
	p.p3Post(t, "notificationTemplates", &notifyv1.Template{
		DisplayName: "冷柜等级和数量", Category: p3Category, DefaultLocale: p3Locale,
		Variables: []*notifyv1.Variable{p3Integer("count", 1000), p3Integer("severity", 5)},
		Localizations: []*notifyv1.Localization{
			{Locale: p3Locale, Inbox: &notifyv1.TextVariant{Title: p3Title, Body: "等级 {{severity}}，共 {{count}} 件，请登录查看。"}},
			{Locale: "en", Inbox: &notifyv1.TextVariant{Title: "Freezer alert", Body: "Severity {{severity}}, {{count}} incidents. Sign in for details."}},
		},
	}, &template)
	var preview notifyv1.PreviewTemplateResponse
	sample := &notifyv1.PreviewTemplateRequest{
		ChannelType: p3Inbox, Locale: "en", TimeZone: "UTC", MemberCount: 1,
		Variables: []*eventv1.NotificationVariable{
			{Key: "count", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: 2}},
			{Key: "severity", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: 3}},
		},
	}
	p.p3Post(t, template.GetName()+":preview", sample, &preview)
	require.Equal(t, "en", preview.GetLocale())
	require.Equal(t, "Freezer alert", preview.GetTitle())
	require.Equal(t, "Severity 3, 2 incidents. Sign in for details.", preview.GetBody())
	require.Empty(t, preview.GetMissingKeys())
	for requested, want := range map[string]string{"en-GB": "en", "fr-FR": p3Locale, p3Locale: p3Locale} {
		sample.Locale = requested
		p.p3Post(t, template.GetName()+":preview", sample, &preview)
		require.Equal(t, want, preview.GetLocale())
		if want == p3Locale {
			require.Equal(t, p3Title, preview.GetTitle())
			require.Equal(t, "等级 3，共 2 件，请登录查看。", preview.GetBody())
		}
	}
	sample.Variables = sample.Variables[:1]
	p.p3Post(t, template.GetName()+":preview", sample, &preview)
	require.Equal(t, []string{"severity"}, preview.GetMissingKeys())
	require.Empty(t, preview.GetBody())
	sample.Variables[0].Key = "unapproved"
	bad := p.call(t, http.MethodPost, "/api/v1/"+template.GetName()+":preview", sample)
	require.Equal(t, http.StatusBadRequest, bad.status)
	require.Equal(t, "NOTIFY_TEMPLATE_INVALID", bad.body.Reason)
	p.p3Post(t, template.GetName()+":submit", &notifyv1.SubmitTemplateRequest{Etag: template.GetEtag()}, &template)
	require.NotEmpty(t, template.GetCandidateDigest())
	p.p3Post(t, template.GetName()+":publish", &notifyv1.PublishTemplateRequest{
		Etag: template.GetEtag(), CandidateDigest: template.GetCandidateDigest(),
	}, &template)
	require.Equal(t, p3Published, template.GetState())
	require.Positive(t, template.GetRevision())
	return &template
}

// 三份修订逐级发布，唯一可达目标是当前租户指定用户的站内信。
func (p tenantAPI) p3InboxRoute(t *testing.T, recipient string) *notifyv1.NotificationRoute {
	t.Helper()
	channel := p.p3Channel(t)
	template := p.p3Template(t)
	var route notifyv1.NotificationRoute
	p.p3Post(t, "notificationRoutes", &notifyv1.NotificationRoute{
		DisplayName: "冷柜单人站内信", Category: p3Category, DefaultLocale: p3Locale,
		Sources: []eventv1.NotificationSource{eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM},
		Bindings: []*notifyv1.Binding{{
			Channel: channel.GetName(), ChannelRevision: channel.GetRevision(),
			Template: template.GetName(), TemplateRevision: template.GetRevision(),
			Selectors: []*notifyv1.Selector{p3Selector(recipient)},
		}},
	}, &route)
	p.p3Post(t, route.GetName()+":submit", &notifyv1.SubmitNotificationRouteRequest{Etag: route.GetEtag()}, &route)
	require.NotEmpty(t, route.GetCandidateDigest())
	p.p3Post(t, route.GetName()+":publish", &notifyv1.PublishNotificationRouteRequest{
		Etag: route.GetEtag(), CandidateDigest: route.GetCandidateDigest(),
	}, &route)
	require.Equal(t, p3Published, route.GetState())
	require.Positive(t, route.GetRevision())
	require.True(t, route.GetDeliveryCapable())
	require.Len(t, route.GetBindings(), 1)
	require.Equal(t, template.GetRevision(), route.GetBindings()[0].GetTemplateRevision())
	require.Equal(t, channel.GetRevision(), route.GetBindings()[0].GetChannelRevision())
	return &route
}

func (p tenantAPI) p3Unread(t *testing.T, inbox, bulletins int32) {
	t.Helper()
	var counts notifyv1.CountUnreadInboxMessagesResponse
	p.call(t, http.MethodGet, "/api/v1/inboxMessages:countUnread", nil).decodePrivate(t, &counts)
	require.Equal(t, inbox, counts.GetUnreadCount())
	require.Equal(t, bulletins, counts.GetAnnouncementCount())
}

func (p tenantAPI) p3CheckInbox(t *testing.T, message *notifyv1.InboxMessage, denied ...tenantAPI) {
	t.Helper()
	resource := message.GetName()
	for _, other := range denied {
		other.p3Hidden(t, resource, p3NotifyMissing)
		for _, r := range []gwReply{
			other.call(t, http.MethodPost, "/api/v1/"+resource+":markRead", &notifyv1.MarkInboxMessageReadRequest{}),
			other.call(t, http.MethodDelete, "/api/v1/"+resource, nil),
		} {
			require.Equal(t, http.StatusNotFound, r.status)
			require.Equal(t, p3NotifyMissing, r.body.Reason)
		}
	}
	var before, read, again, deleted notifyv1.InboxMessage
	p.call(t, http.MethodGet, "/api/v1/"+resource, nil).decodePrivate(t, &before)
	require.Nil(t, before.GetReadTime())
	require.Equal(t, p3Title, before.GetTitle())
	require.Equal(t, p3Body, before.GetBody())
	require.Equal(t, p3Category, before.GetCategory())
	req := &notifyv1.MarkInboxMessageReadRequest{RequestId: uuid.NewV4().String()}
	p.p3Post(t, resource+":markRead", req, &read)
	require.NotNil(t, read.GetReadTime())
	require.Greater(t, read.GetRevision(), before.GetRevision())
	p.p3Post(t, resource+":markRead", req, &again)
	require.True(t, proto.Equal(&read, &again))
	p.call(t, http.MethodDelete, "/api/v1/"+resource, nil).decodePrivate(t, &deleted)
	require.NotNil(t, deleted.GetDeleteTime())
	require.Greater(t, deleted.GetRevision(), read.GetRevision())
	p.p3Hidden(t, resource, p3NotifyMissing)
}

func TestP3Announcement(t *testing.T) {
	g := newGateway(t)
	tenant, owner := g.tenantAdmin(t)
	_, outsider := g.tenantAdmin(t)
	reviewer := owner.tenantOperator(t, tenant, &iamv1.Role{
		Code: "reviewer", DisplayName: "公告审核", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"notify:announcement:read", "notify:announcement:publish"},
	})
	owner.p3CheckPreference(t, reviewer)
	var draft notifyv1.Announcement
	owner.p3Post(t, "announcements", &notifyv1.Announcement{
		DisplayName:   "冷柜维护公告",
		Localizations: []*notifyv1.AnnouncementText{{Locale: p3Locale, Title: "定向公告", Body: "冷柜即将维护。"}},
		Audience:      &notifyv1.Audience{Selectors: []*notifyv1.Selector{p3Selector(owner.p3User(t))}},
		EndTime:       timestamppb.New(clock.Real().Now().Add(time.Hour)),
	}, &draft)
	resource := draft.GetName()
	outsider.p3Hidden(t, resource, p3NotifyMissing)
	owner.p3Post(t, resource+":submit", &notifyv1.SubmitAnnouncementRequest{Etag: draft.GetEtag()}, &draft)
	require.NotEmpty(t, draft.GetCandidateDigest())
	approval := &notifyv1.PublishAnnouncementRequest{Etag: draft.GetEtag(), CandidateDigest: draft.GetCandidateDigest()}
	self := owner.call(t, http.MethodPost, "/api/v1/"+resource+":publish", approval)
	require.Equal(t, http.StatusBadRequest, self.status)
	require.Equal(t, "NOTIFY_APPROVAL_REQUIRED", self.body.Reason)
	tampered := proto.CloneOf(approval)
	tampered.CandidateDigest[0] ^= 1
	invalid := reviewer.call(t, http.MethodPost, "/api/v1/"+resource+":publish", tampered)
	require.Equal(t, http.StatusBadRequest, invalid.status)
	require.Equal(t, "NOTIFY_APPROVAL_REQUIRED", invalid.body.Reason)
	owner.p3Unread(t, 0, 0)
	var published notifyv1.Announcement
	reviewer.p3Post(t, resource+":publish", approval, &published)
	require.Equal(t, p3Published, published.GetState())
	var mine notifyv1.ListMyAnnouncementsResponse
	owner.p3Await(t, "myAnnouncements", &mine, func() bool { return len(mine.GetMyAnnouncements()) > 0 })
	require.Len(t, mine.GetMyAnnouncements(), 1)
	item := mine.GetMyAnnouncements()[0]
	require.Equal(t, "定向公告", item.GetTitle())
	require.Equal(t, "冷柜即将维护。", item.GetBody())
	require.Nil(t, item.GetReadTime())
	owner.p3Unread(t, 0, 1)
	for _, other := range []tenantAPI{reviewer, outsider} {
		other.p3Hidden(t, item.GetName(), p3NotifyMissing)
		other.p3Unread(t, 0, 0)
		var list notifyv1.ListMyAnnouncementsResponse
		other.call(t, http.MethodGet, "/api/v1/myAnnouncements", nil).decodePrivate(t, &list)
		require.Empty(t, list.GetMyAnnouncements())
	}
	var read notifyv1.MyAnnouncement
	for range 2 {
		owner.p3Post(t, item.GetName()+":markRead", &notifyv1.MarkMyAnnouncementReadRequest{}, &read)
		require.NotNil(t, read.GetReadTime())
	}
	owner.p3Unread(t, 0, 0)
	var current notifyv1.Announcement
	owner.p3Await(t, resource, &current, func() bool { return current.GetReadCount() == 1 })
	owner.p3Post(t, resource+":withdraw", &notifyv1.WithdrawAnnouncementRequest{Etag: current.GetEtag()}, &current)
	owner.p3Hidden(t, item.GetName(), p3NotifyMissing)
}

func (p tenantAPI) p3CheckPreference(t *testing.T, other tenantAPI) {
	t.Helper()
	var before, after, baseline notifyv1.MyPreference
	const mine = "/api/v1/notificationPreferences:mine"
	p.call(t, http.MethodGet, mine, nil).decodePrivate(t, &before)
	other.call(t, http.MethodGet, mine, nil).decodePrivate(t, &baseline)
	require.NotEqual(t, before.GetName(), baseline.GetName())
	path := "/api/v1/" + before.GetName() + "?updateMask=locale,time_zone"
	req := &notifyv1.MyPreference{Locale: p3Locale, TimeZone: "Asia/Shanghai", Etag: before.GetEtag()}
	rejected := other.call(t, http.MethodPatch, path, req)
	require.Equal(t, http.StatusNotFound, rejected.status)
	require.Equal(t, p3NotifyMissing, rejected.body.Reason)
	// 异人的请求必须在查地址或创建挑战前拒绝。这里只使用虚构挑战，绝不申请本人实际外发。
	target := "/api/v1/" + before.GetName()
	for _, field := range []notifyv1.AddressType{notifyv1.AddressType_ADDRESS_TYPE_EMAIL, notifyv1.AddressType_ADDRESS_TYPE_PHONE} {
		denied := other.call(t, http.MethodPost, target+":requestVerification", &notifyv1.RequestMyAddressVerificationRequest{
			AddressType: field, RequestId: uuid.NewV4().String(),
		})
		require.Equal(t, http.StatusNotFound, denied.status)
		require.Equal(t, p3NotifyMissing, denied.body.Reason)
	}
	denied := other.call(t, http.MethodPost, target+":verify", &notifyv1.VerifyMyAddressRequest{
		ChallengeId: idgen.NewString(), Code: "00000000", RequestId: uuid.NewV4().String(),
	})
	require.Equal(t, http.StatusNotFound, denied.status)
	require.Equal(t, p3NotifyMissing, denied.body.Reason)
	p.call(t, http.MethodPatch, path, req).decodePrivate(t, &after)
	require.Equal(t, p3Locale, after.GetLocale())
	require.Equal(t, req.GetTimeZone(), after.GetTimeZone())
	require.Greater(t, after.GetRevision(), before.GetRevision())
	stale := p.call(t, http.MethodPatch, path, req)
	require.Equal(t, http.StatusConflict, stale.status)
	other.call(t, http.MethodGet, mine, nil).decodePrivate(t, &after)
	require.True(t, proto.Equal(&baseline, &after))
}
