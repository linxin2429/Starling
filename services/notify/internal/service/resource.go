package service

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

func timestamp(x *timestamppb.Timestamp) time.Time {
	if x == nil {
		return time.Time{}
	}
	return x.AsTime()
}

func channel(v v1.ChannelType) dispatch.Channel {
	return dispatch.Channel(strings.TrimPrefix(v.String(), "CHANNEL_TYPE_"))
}

func channelType(v dispatch.Channel) v1.ChannelType {
	return v1.ChannelType(v1.ChannelType_value["CHANNEL_TYPE_"+string(v)])
}
func category(v v1.Category) string     { return strings.TrimPrefix(v.String(), "CATEGORY_") }
func categoryType(v string) v1.Category { return v1.Category(v1.Category_value["CATEGORY_"+v]) }
func source(v eventv1.NotificationSource) string {
	return strings.TrimPrefix(v.String(), "NOTIFICATION_SOURCE_")
}

func sourceType(v string) eventv1.NotificationSource {
	return eventv1.NotificationSource(eventv1.NotificationSource_value["NOTIFICATION_SOURCE_"+v])
}

func status(v biz.Phase) v1.PublicationState {
	return v1.PublicationState(v1.PublicationState_value["PUBLICATION_STATE_"+strings.ToUpper(string(v))])
}

func window(v *v1.TimeWindow) biz.Window {
	return biz.Window{Day: v.GetWeekday(), Start: v.GetStartMinute(), End: v.GetEndMinute()}
}

func windowView(v biz.Window) *v1.TimeWindow {
	return &v1.TimeWindow{Weekday: v.Day, StartMinute: v.Start, EndMinute: v.End}
}

func schedule(v *v1.Availability) biz.Schedule {
	return biz.Schedule{Zone: v.GetTimeZone(), Windows: convert(v.GetWindows(), window)}
}

func availability(v biz.Schedule) *v1.Availability {
	if len(v.Windows) == 0 && v.Zone == "" {
		return nil
	}
	return &v1.Availability{TimeZone: v.Zone, Windows: convert(v.Windows, windowView)}
}

func selector(v *v1.Selector) (biz.Selector, error) {
	item := biz.Selector{Descendants: v.GetIncludeDescendants()}
	var raw string
	switch x := v.GetTarget().(type) {
	case *v1.Selector_UserId:
		item.Kind, raw = biz.User, x.UserId
	case *v1.Selector_RoleId:
		item.Kind, raw = biz.Role, x.RoleId
	case *v1.Selector_DepartmentId:
		item.Kind, raw = biz.Department, x.DepartmentId
	case *v1.Selector_OnCallGroupId:
		item.Kind, raw = biz.OnCall, x.OnCallGroupId
	case *v1.Selector_Contact:
		item.Kind, item.Version = biz.External, x.Contact.GetRevision()
		id, err := idFromName(x.Contact.GetContact(), collection(biz.Contact))
		if err != nil {
			return item, biz.ErrSelector
		}
		item.ID = id
	case *v1.Selector_Endpoint:
		if !x.Endpoint {
			return item, biz.ErrSelector
		}
		item.Kind = biz.Endpoint
	default:
		return item, biz.ErrSelector
	}
	if item.Descendants && item.Kind != biz.Department {
		return item, biz.ErrSelector
	}
	if item.Kind != biz.Endpoint && item.Kind != biz.External {
		id, err := objectID(raw)
		if err != nil {
			return item, biz.ErrSelector
		}
		item.ID = id
	}
	return item, nil
}

func selectorView(v biz.Selector) *v1.Selector {
	out := &v1.Selector{IncludeDescendants: v.Descendants}
	switch v.Kind {
	case biz.User:
		out.Target = &v1.Selector_UserId{UserId: v.ID.String()}
	case biz.Role:
		out.Target = &v1.Selector_RoleId{RoleId: v.ID.String()}
	case biz.Department:
		out.Target = &v1.Selector_DepartmentId{DepartmentId: v.ID.String()}
	case biz.OnCall:
		out.Target = &v1.Selector_OnCallGroupId{OnCallGroupId: v.ID.String()}
	case biz.External:
		out.Target = &v1.Selector_Contact{Contact: &v1.ContactReference{
			Contact: nameOf(biz.Contact, v.ID), Revision: v.Version,
		}}
	case biz.Endpoint:
		out.Target = &v1.Selector_Endpoint{Endpoint: true}
	}
	return out
}

func binding(v *v1.Binding) (biz.Binding, error) {
	ch, err := idFromName(v.GetChannel(), collection(biz.Channel))
	if err != nil {
		return biz.Binding{}, err
	}
	tpl, err := idFromName(v.GetTemplate(), collection(biz.Template))
	if err != nil {
		return biz.Binding{}, err
	}
	selectors, err := parseList(v.GetSelectors(), selector)
	if err != nil {
		return biz.Binding{}, err
	}
	return biz.Binding{
		Channel:  biz.Reference{ID: ch, Version: v.GetChannelRevision()},
		Template: biz.Reference{ID: tpl, Version: v.GetTemplateRevision()}, Selectors: selectors,
	}, nil
}

func bindingView(v biz.Binding) *v1.Binding {
	return &v1.Binding{
		Channel: nameOf(biz.Channel, v.Channel.ID), ChannelRevision: v.Channel.Version,
		Template: nameOf(biz.Template, v.Template.ID), TemplateRevision: v.Template.Version,
		Selectors: convert(v.Selectors, selectorView),
	}
}

func readRoute(v *v1.NotificationRoute) (biz.Definition, error) {
	branches, err := parseList(v.GetBindings(), binding)
	if err != nil {
		return biz.Definition{}, err
	}
	return biz.Definition{
		DisplayName: v.GetDisplayName(), Category: category(v.GetCategory()), Sources: convert(v.
				GetSources(), source),
		Bindings: branches, Availability: schedule(v.GetAvailability()), MaxAge: v.GetMaxAge().AsDuration(),
		MergeWindow: v.GetMergeWindow().AsDuration(), DefaultLocale: v.GetDefaultLocale(),
	}, nil
}

func routeView(r *biz.Resource) *v1.NotificationRoute {
	d := &r.Definition
	return &v1.NotificationRoute{
		Name: nameOf(r.Kind, r.ID), DisplayName: d.DisplayName, Category: categoryType(d.Category),
		Sources: convert(d.Sources, sourceType), Bindings: convert(d.Bindings, bindingView),
		Availability: availability(d.Availability),
		MergeWindow:  durationpb.New(d.MergeWindow), MaxAge: durationpb.New(d.MaxAge),
		DefaultLocale:   d.DefaultLocale,
		DeliveryCapable: r.Approval.DeliveryCapable, State: status(r.State),
		CandidateDigest: r.Digest, Revision: r.Version,
		CreateTime: mapping.Timestamp(r.CreatedAt), UpdateTime: mapping.Timestamp(r.UpdatedAt),
		Etag: aip.Etag(r.Sequence),
	}
}

func channelView(r *biz.Resource) *v1.Channel {
	d := &r.Definition
	return &v1.Channel{
		Name: nameOf(r.Kind, r.ID), DisplayName: d.DisplayName, ChannelType: channelType(d.ChannelType),
		RateLimit:      d.RateLimit,
		RequireReceipt: d.RequireReceipt, Verification: d.Verification, EndpointHint: r.Approval.EndpointHint,
		VerificationTemplate: d.VerificationTemplate, TestTemplate: d.TestTemplate,
		DeliveryCapable:    r.Approval.DeliveryCapable,
		CredentialRevision: r.Approval.CredentialRevision, State: status(r.State),
		CandidateDigest: r.Digest, Revision: r.Version,
		CreateTime: mapping.Timestamp(r.CreatedAt), UpdateTime: mapping.Timestamp(r.UpdatedAt),
		Etag: aip.Etag(r.Sequence),
	}
}

func readContact(v *v1.Contact) biz.Definition {
	c := v.GetConsent()
	return biz.Definition{
		DisplayName: v.GetDisplayName(), Address: v.GetAddress(), Locale: v.GetLocale(),
		Availability: schedule(v.GetAvailability()),
		Consent: biz.Consent{
			Categories: convert(c.GetCategories(), category),
			Channels:   convert(c.GetChannels(), channel),
			ExpiresAt:  timestamp(c.GetExpireTime()),
		},
	}
}

func contactView(r *biz.Resource) *v1.Contact {
	d := &r.Definition
	return &v1.Contact{
		Name: nameOf(r.Kind, r.ID), DisplayName: d.DisplayName, AddressHint: r.Approval.AddressHint,
		Locale: d.Locale, Availability: availability(d.Availability), Consent: &v1.Consent{
			Categories: convert(d.Consent.Categories, categoryType),
			Channels:   convert(d.Consent.Channels, channelType),
			ExpireTime: mapping.Timestamp(d.Consent.ExpiresAt),
		}, VerificationChannel: nameOf(biz.Channel, r.Approval.Verification.ID),
		ChannelRevision: r.Approval.Verification.Version,
		State:           status(r.State), CandidateDigest: r.Digest, Revision: r.Version,
		CreateTime: mapping.Timestamp(r.CreatedAt),
		UpdateTime: mapping.Timestamp(r.UpdatedAt), Etag: aip.Etag(r.Sequence),
	}
}

func readAnnouncement(v *v1.Announcement) (biz.Definition, error) {
	selectors, err := parseList(v.GetAudience().GetSelectors(), selector)
	if err != nil {
		return biz.Definition{}, err
	}
	return biz.Definition{
		DisplayName: v.GetDisplayName(), AllUsers: v.GetAudience().GetAllUsers(), Audience: selectors,
		StartAt: timestamp(v.GetStartTime()), EndAt: timestamp(v.GetEndTime()),
		Texts: convert(v.GetLocalizations(), func(t *v1.AnnouncementText) biz.AnnouncementText {
			return biz.AnnouncementText{Locale: t.GetLocale(), Title: t.GetTitle(), Body: t.GetBody()}
		}),
	}, nil
}

func announcementView(r *biz.Resource) *v1.Announcement {
	d := &r.Definition
	return &v1.Announcement{
		Name: nameOf(r.Kind, r.ID), DisplayName: d.DisplayName, State: status(r.State),
		Audience: &v1.Audience{AllUsers: d.AllUsers, Selectors: convert(d.Audience, selectorView)},
		Localizations: convert(d.Texts, func(t biz.AnnouncementText) *v1.AnnouncementText {
			return &v1.AnnouncementText{Locale: t.Locale, Title: t.Title, Body: t.Body}
		}),
		StartTime: mapping.Timestamp(r.StartTime()), EndTime: mapping.Timestamp(d.EndAt),
		ReadCount:       r.Approval.ReadCount,
		CandidateDigest: r.Digest, Revision: r.Version, CreateTime: mapping.Timestamp(r.CreatedAt),
		UpdateTime: mapping.Timestamp(r.UpdatedAt), Etag: aip.Etag(r.Sequence),
	}
}
