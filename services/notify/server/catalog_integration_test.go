//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

const (
	draft   = v1.PublicationState_PUBLICATION_STATE_DRAFT
	retired = v1.PublicationState_PUBLICATION_STATE_RETIRED
)

func displayMask() *fieldmaskpb.FieldMask {
	return &fieldmaskpb.FieldMask{Paths: []string{"display_name"}}
}

func catalogFlow(t *testing.T, f *flow) {
	ch, tpl := f.channel(t), f.template(t)
	catalogChannel(t, f)
	catalogContact(t, f, f.smtp(t))
	catalogAnnouncement(t, f)
	catalogRoute(t, f, ch, tpl)
	catalogTemplate(t, f, tpl)
}

func catalogChannel(t *testing.T, f *flow) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	draftChannel := &v1.Channel{DisplayName: "副本", ChannelType: inboxType}
	c, err := f.CreateChannel(ctx, &v1.CreateChannelRequest{Channel: draftChannel})
	requireOK(t, err)
	_, err = f.CreateChannel(ctx, &v1.CreateChannelRequest{Channel: draftChannel})
	require.ErrorIs(t, err, biz.ErrName)
	_, err = f.UpdateChannel(ctx, &v1.UpdateChannelRequest{
		Channel: &v1.Channel{
			Name: c.GetName(), Etag: c.GetEtag(), ChannelType: smtpType,
			DisplayName: "改类型",
		},
		UpdateMask: displayMask(),
	})
	require.Error(t, err)
	c, err = f.SubmitChannel(ctx, &v1.SubmitChannelRequest{Name: c.GetName(), Etag: c.GetEtag()})
	requireOK(t, err)
	c, err = f.RejectChannel(user(ctx, f.tenant, f.reviewer), &v1.RejectChannelRequest{
		Name: c.GetName(), Etag: c.GetEtag(), CandidateDigest: c.GetCandidateDigest(), Reason: "DUPLICATE",
	})
	requireOK(t, err)
	require.Equal(t, draft, c.GetState())
	c, err = f.DeleteChannel(ctx, &v1.DeleteChannelRequest{Name: c.GetName(), Etag: c.GetEtag()})
	requireOK(t, err)
	require.Equal(t, retired, c.GetState())
	_, err = f.GetChannel(ctx, &v1.GetChannelRequest{Name: c.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func catalogTemplate(t *testing.T, f *flow, original *v1.Template) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	tpl, err := f.GetTemplate(ctx, &v1.GetTemplateRequest{Name: original.GetName()})
	requireOK(t, err)
	patch := &v1.UpdateTemplateRequest{
		Template:   &v1.Template{Name: tpl.GetName(), DisplayName: "警报等级", Etag: tpl.GetEtag()},
		UpdateMask: displayMask(),
	}
	tpl, err = f.UpdateTemplate(ctx, patch)
	requireOK(t, err)
	_, err = f.UpdateTemplate(ctx, patch)
	require.ErrorIs(t, err, biz.ErrConflict)
	require.Equal(t, original.GetCategory(), tpl.GetCategory())
	require.Equal(t, "警报等级", tpl.GetDisplayName())
	list, err := f.ListTemplates(ctx, &v1.ListTemplatesRequest{Filter: "category = CATEGORY_ALARM"})
	requireOK(t, err)
	require.Len(t, list.GetTemplates(), 1)
	tpl, err = f.SubmitTemplate(ctx, &v1.SubmitTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	tpl, err = f.RejectTemplate(user(ctx, f.tenant, f.reviewer), &v1.RejectTemplateRequest{
		Name: tpl.GetName(), Etag: tpl.GetEtag(), CandidateDigest: tpl.GetCandidateDigest(), Reason: "REFINE",
	})
	requireOK(t, err)
	require.Equal(t, draft, tpl.GetState())
	_, err = f.DeleteTemplate(ctx, &v1.DeleteTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	require.ErrorIs(t, err, biz.ErrDisabled)
	tpl, err = f.DisableTemplate(ctx, &v1.DisableTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	f.clock.Advance(91 * 24 * time.Hour)
	tpl, err = f.DeleteTemplate(ctx, &v1.DeleteTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	requireOK(t, err)
	require.Equal(t, retired, tpl.GetState())
}

func catalogContact(t *testing.T, f *flow, ch *v1.Channel) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	c, err := f.CreateContact(ctx, &v1.CreateContactRequest{Contact: &v1.Contact{
		DisplayName: "轮班主管", Address: "supervisor@example.test",
		Consent: &v1.Consent{
			Categories: []v1.Category{alarmCategory}, Channels: []v1.ChannelType{smtpType},
			ExpireTime: timestamppb.New(f.clock.Now().Add(time.Hour)),
		},
	}})
	requireOK(t, err)
	c, err = f.UpdateContact(ctx, &v1.UpdateContactRequest{
		Contact:    &v1.Contact{Name: c.GetName(), DisplayName: "值班主管", Etag: c.GetEtag()},
		UpdateMask: displayMask(),
	})
	requireOK(t, err)
	c, err = f.GetContact(ctx, &v1.GetContactRequest{Name: c.GetName()})
	requireOK(t, err)
	require.Empty(t, c.GetAddress())
	require.Equal(t, "值班主管", c.GetDisplayName())
	list, err := f.ListContacts(ctx, &v1.ListContactsRequest{})
	requireOK(t, err)
	require.Len(t, list.GetContacts(), 1)
	require.Empty(t, list.GetContacts()[0].GetAddress())
	c, err = f.SubmitContact(ctx, &v1.SubmitContactRequest{
		Name: c.GetName(), Etag: c.GetEtag(), VerificationChannel: ch.GetName(),
		ChannelRevision: ch.GetRevision(),
	})
	requireOK(t, err)
	c, err = f.RejectContact(user(ctx, f.tenant, f.reviewer), &v1.RejectContactRequest{
		Name: c.GetName(), Etag: c.GetEtag(), Reason: "NO_CONSENT", CandidateDigest: c.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, draft, c.GetState())
	c, err = f.DeleteContact(ctx, &v1.DeleteContactRequest{Name: c.GetName(), Etag: c.GetEtag()})
	requireOK(t, err)
	require.Equal(t, retired, c.GetState())
}

func catalogRoute(t *testing.T, f *flow, ch *v1.Channel, tpl *v1.Template) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	r, err := f.CreateNotificationRoute(ctx,
		&v1.CreateNotificationRouteRequest{NotificationRoute: &v1.NotificationRoute{
			DisplayName: "抽检路线", Category: alarmCategory, DefaultLocale: "zh-CN",
			Sources: []eventv1.NotificationSource{alarmSource},
			Bindings: []*v1.Binding{{
				Channel: ch.GetName(), ChannelRevision: ch.GetRevision(),
				Template: tpl.GetName(), TemplateRevision: tpl.GetRevision(),
				Selectors: []*v1.Selector{byUser(f.owner)},
			}},
		}})
	requireOK(t, err)
	r, err = f.UpdateNotificationRoute(ctx, &v1.UpdateNotificationRouteRequest{
		NotificationRoute: &v1.NotificationRoute{Name: r.GetName(), DisplayName: "定点抽检", Etag: r.GetEtag()},
		UpdateMask:        displayMask(),
	})
	requireOK(t, err)
	r, err = f.GetNotificationRoute(ctx, &v1.GetNotificationRouteRequest{Name: r.GetName()})
	requireOK(t, err)
	require.Equal(t, "定点抽检", r.GetDisplayName())
	list, err := f.ListNotificationRoutes(ctx, &v1.ListNotificationRoutesRequest{})
	requireOK(t, err)
	require.Len(t, list.GetNotificationRoutes(), 1)
	r, err = f.SubmitNotificationRoute(ctx, &v1.SubmitNotificationRouteRequest{Name: r.
		GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	r, err = f.RejectNotificationRoute(user(ctx, f.tenant, f.reviewer), &v1.RejectNotificationRouteRequest{
		Name: r.GetName(), Etag: r.GetEtag(), Reason: "SCOPE", CandidateDigest: r.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, draft, r.GetState())
	r, err = f.DeleteNotificationRoute(ctx, &v1.DeleteNotificationRouteRequest{Name: r.
		GetName(), Etag: r.GetEtag()})
	requireOK(t, err)
	require.Equal(t, retired, r.GetState())
}

func catalogAnnouncement(t *testing.T, f *flow) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	a, err := f.CreateAnnouncement(ctx, &v1.CreateAnnouncementRequest{Announcement: &v1.Announcement{
		DisplayName: "安全通知", Audience: &v1.Audience{AllUsers: true},
		Localizations: []*v1.AnnouncementText{{Locale: "zh-CN", Title: "登录提醒", Body: "请及时更新密码"}},
		EndTime:       timestamppb.New(f.clock.Now().Add(24 * time.Hour)),
	}})
	requireOK(t, err)
	a, err = f.UpdateAnnouncement(ctx, &v1.UpdateAnnouncementRequest{
		Announcement: &v1.Announcement{Name: a.GetName(), DisplayName: "安全公告", Etag: a.GetEtag()},
		UpdateMask:   displayMask(),
	})
	requireOK(t, err)
	a, err = f.GetAnnouncement(ctx, &v1.GetAnnouncementRequest{Name: a.GetName()})
	requireOK(t, err)
	require.Equal(t, "安全公告", a.GetDisplayName())
	list, err := f.ListAnnouncements(ctx, &v1.ListAnnouncementsRequest{})
	requireOK(t, err)
	require.Len(t, list.GetAnnouncements(), 1)
	a, err = f.SubmitAnnouncement(ctx, &v1.SubmitAnnouncementRequest{Name: a.GetName(), Etag: a.GetEtag()})
	requireOK(t, err)
	a, err = f.RejectAnnouncement(user(ctx, f.tenant, f.reviewer), &v1.RejectAnnouncementRequest{
		Name: a.GetName(), Etag: a.GetEtag(), Reason: "SCOPE", CandidateDigest: a.GetCandidateDigest(),
	})
	requireOK(t, err)
	require.Equal(t, draft, a.GetState())
	a, err = f.DeleteAnnouncement(ctx, &v1.DeleteAnnouncementRequest{Name: a.GetName(), Etag: a.GetEtag()})
	requireOK(t, err)
	require.Equal(t, retired, a.GetState())
}
