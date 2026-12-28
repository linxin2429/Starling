package service

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

func TestPublicMethodsRequireUser(t *testing.T) {
	a, _ := newService(t)
	for _, svc := range []*grpc.ServiceDesc{
		&v1.ChannelService_ServiceDesc, &v1.TemplateService_ServiceDesc, &v1.ContactService_ServiceDesc,
		&v1.RouteService_ServiceDesc, &v1.AnnouncementService_ServiceDesc, &v1.PreferenceService_ServiceDesc,
		&v1.InboxService_ServiceDesc, &v1.MyAnnouncementService_ServiceDesc,
		&v1.NotificationService_ServiceDesc,
	} {
		for _, method := range svc.Methods {
			t.Run(method.MethodName, func(t *testing.T) {
				for _, actor := range []*principal.Principal{
					nil,
					{Type: principal.TypeService, ID: "alarm", IssuedBy: "alarm"},
					{Type: principal.TypeApp, ID: idgen.NewString(), TenantID: idgen.
						NewString(), DataScope: principal.ScopeAll},
					{
						Type: principal.TypeUser, ID: idgen.NewString(), TenantID: idgen.
							NewString(), DataScope: principal.ScopeAll,
						HomeTenantID: idgen.NewString(),
					},
				} {
					ctx := principal.WithPrincipal(t.Context(), actor)
					_, err := method.Handler(a, ctx, func(any) error { return nil }, nil)
					require.ErrorIs(t, err, biz.ErrDenied)
				}
			})
		}
	}
}

func TestSourceMethodsRequireIssuer(t *testing.T) {
	a, r := newService(t)
	s := NewInternal(a.system, nil)
	for _, id := range []string{"", "notify", "rule", "alarm", "notify-egress"} {
		ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
			Type: principal.TypeService,
			ID:   id, IssuedBy: "apigw",
		})
		_, err := s.GetRoute(ctx, nil)
		require.ErrorIs(t, err, biz.ErrDenied)
		_, err = s.GetNotificationResult(ctx, nil)
		require.ErrorIs(t, err, biz.ErrDenied)
		_, err = s.RetryNotification(ctx, nil)
		require.ErrorIs(t, err, biz.ErrDenied)
	}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeService,
		ID:   "rule", IssuedBy: "rule",
	})
	_, _, err := sourceActor(ctx, uuid.NewString())
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = s.GetRoute(ctx, &v1.GetRouteRequest{TenantId: r.tenant.String(), RouteId: uuid.NewString()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = s.GetNotificationResult(ctx, &v1.GetNotificationResultRequest{TenantId: r.tenant.String()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = s.RetryNotification(ctx, &v1.RetryNotificationRequest{
		TenantId: r.tenant.String(), NotificationId: idgen.NewString(), ActionId: idgen.
				NewString(), RequestId: idgen.NewString(),
	})
	require.Error(t, err)
}

func TestInvalidResourceNamesAndMasks(t *testing.T) {
	a, r := newService(t)
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, TenantID: r.tenant.String(), ID: idgen.NewString(),
		DataScope: principal.ScopeAll,
	})
	for _, name := range []string{
		"", "notifications/" + idgen.NewString(), "inboxMessages/" + uuid.NewString(),
		"inboxMessages/" + strings.ToUpper("019f0000-0000-7000-8000-00000000000a"),
	} {
		_, err := a.GetInboxMessage(ctx, &v1.GetInboxMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrNotFound)
		_, err = a.DeleteInboxMessage(ctx, &v1.DeleteInboxMessageRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrNotFound)
		_, err = a.MarkInboxMessageRead(ctx, &v1.MarkInboxMessageReadRequest{Name: name})
		require.ErrorIs(t, err, biz.ErrNotFound)
	}
	_, err := a.UpdateTemplate(ctx, &v1.UpdateTemplateRequest{
		Template:   &v1.Template{Name: "notificationTemplates/" + idgen.NewString()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	})
	require.Error(t, err)
	_, err = a.SubmitContact(ctx, &v1.SubmitContactRequest{
		Name: "notificationContacts/" + idgen.NewString(), VerificationChannel: "invalid",
	})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = a.CreateTemplate(ctx, &v1.CreateTemplateRequest{RequestId: idgen.NewString()})
	require.Error(t, err)
	_, err = a.CreateChannel(ctx, &v1.CreateChannelRequest{Channel: &v1.Channel{
		ChannelType: v1.ChannelType_CHANNEL_TYPE_INBOX, Endpoint: &v1.DispatchEndpoint{},
	}})
	require.Error(t, err)
	_, err = a.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: "notifications/" + idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = a.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: "other/" + idgen.
		NewString() + "/deliveries/" + idgen.NewString()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = a.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: "notifications/" + idgen.
		NewString() + "/deliveries/not-an-id"})
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func TestSignedCursorScope(t *testing.T) {
	a, r := newService(t)
	actor := biz.Actor{TenantID: r.tenant, UserID: idgen.New()}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type:     principal.TypeUser,
		TenantID: actor.TenantID.String(), ID: actor.UserID.String(),
	})
	in := &v1.ListNotificationsRequest{PageSize: 1, OrderBy: "create_time desc, name desc"}
	c, err := a.page(ctx, actor, "notifications", in)
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, c.End.Sub(c.Start))
	id := idgen.New()
	first := &v1.Notification{Name: "notifications/" + id.String(), CreateTime: timestamppb.New(a.clock.Now())}
	items, token, err := finish(c, []*v1.Notification{first, first})
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.NotEmpty(t, token)
	in.PageToken = token
	next, err := a.page(ctx, actor, "notifications", in)
	require.NoError(t, err)
	require.Equal(t, id, next.LastID)
	require.Equal(t, c.End, next.End)
	_, err = a.page(ctx, actor, "deliveries", in)
	require.Error(t, err)
	_, err = a.page(ctx, biz.Actor{TenantID: r.tenant, UserID: idgen.New()}, "notifications", in)
	require.Error(t, err)
	for _, keys := range [][]string{
		{"one"},
		{"bad", "bad", "bad", "bad"},
		{
			c.Start.Format(time.RFC3339), c.End.Format(time.RFC3339), c.End.Format(time.RFC3339),
			uuid.NewString(),
		},
	} {
		in.PageToken, err = c.codec.NextKeyset(true, keys, c.hash)
		require.NoError(t, err)
		_, err = a.page(ctx, actor, "notifications", in)
		require.Error(t, err)
	}
	in.PageToken = ""
	in.OrderBy = "name asc"
	_, err = a.page(ctx, actor, "notifications", in)
	require.Error(t, err)
	in.OrderBy = ""
	in.StartTime = timestamppb.New(a.clock.Now().Add(-32 * 24 * time.Hour))
	_, err = a.page(ctx, actor, "notifications", in)
	require.Error(t, err)
}

func TestSelectorAndScheduleRoundTrip(t *testing.T) {
	id := idgen.New()
	for _, sel := range []biz.Selector{
		{Kind: biz.User, ID: id},
		{Kind: biz.Role, ID: id},
		{Kind: biz.Department, ID: id, Descendants: true},
		{Kind: biz.OnCall, ID: id},
		{Kind: biz.External, ID: id, Version: 23},
		{Kind: biz.Endpoint},
	} {
		got, err := selector(selectorView(sel))
		require.NoError(t, err)
		require.Equal(t, sel, got)
	}
	for _, s := range []*v1.Selector{
		nil,
		{},
		{Target: &v1.Selector_UserId{UserId: uuid.NewString()}},
		{Target: &v1.Selector_Endpoint{}},
		{Target: &v1.Selector_RoleId{RoleId: id.String()}, IncludeDescendants: true},
		{Target: &v1.Selector_Contact{}},
	} {
		_, err := selector(s)
		require.ErrorIs(t, err, biz.ErrSelector)
	}
	hours := biz.Schedule{Zone: "UTC", Windows: []biz.Window{{Day: 1, Start: 5, End: 10}}}
	require.Equal(t, hours, schedule(availability(hours)))
	bad := &v1.Binding{}
	for range 3 {
		_, err := readRoute(&v1.NotificationRoute{Bindings: []*v1.Binding{bad}})
		require.Error(t, err)
		if bad.GetChannel() == "" {
			bad.Channel = nameOf(biz.Channel, id)
			continue
		}
		bad.Template = nameOf(biz.Template, id)
		bad.Selectors = []*v1.Selector{{}}
	}
}

func TestVariableTypes(t *testing.T) {
	for _, v := range []*biz.Value{
		{Key: "n", Type: "INTEGER", Integer: -13},
		{Key: "id", Type: "ID", Text: "valve-3"},
		{Key: "when", Type: "TIME", Time: time.Unix(1700000000, 1223).UTC()},
		{Key: "state", Type: "ENUM", Text: "READY"},
	} {
		def := biz.Variable{Key: v.Key, Type: v.Type, Default: v}
		got, err := variable(variableView(def))
		require.NoError(t, err)
		require.Equal(t, def, got)
	}
	for _, bad := range []*eventv1.NotificationVariable{{}, {Value: &eventv1.NotificationVariable_TimeValue{}}} {
		raw := &v1.Template{Variables: []*v1.Variable{{Key: "bad", DefaultValue: bad}}}
		_, err := readTemplate(raw)
		require.Error(t, err)
	}
	text := &v1.Localization{Locale: "en", Webhook: &v1.TextVariant{Title: "Title", Body: "Body"}}
	require.True(t, proto.Equal(text, localizationView(localization(text))))
}
