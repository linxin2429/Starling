//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/notify/conf"
)

type approvalIAM struct {
	iamv1.UnimplementedInternalServiceServer
}

func (approvalIAM) ResolveRolePermissions(_ context.Context,
	req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	out := &iamv1.ResolveRolePermissionsResponse{PermVersion: 1}
	if req.GetRole() == "manager" {
		out.Permissions = []string{"notify:*:*"}
	}
	return out, nil
}

func (approvalIAM) BatchCheckGrants(_ context.Context,
	req *iamv1.BatchCheckGrantsRequest,
) (*iamv1.BatchCheckGrantsResponse, error) {
	out := &iamv1.BatchCheckGrantsResponse{
		TenantId: req.GetTenantId(), TenantEpoch: 1, GrantEpoch: 2, Enabled: true,
		TenantRevision: 1, Pv: 1, OrgTreeVersion: 1, CheckTime: timestamppb.Now(),
	}
	for _, g := range req.GetChecks() {
		scope := iamv1.DataScope_DATA_SCOPE_ALL
		if g.GetPurpose() == iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY {
			scope = iamv1.DataScope_DATA_SCOPE_SELF
		}
		out.Results = append(out.Results, &iamv1.GrantResult{
			CheckId: g.GetCheckId(), Purpose: g.GetPurpose(),
			Allowed: true, PrincipalEpoch: 3, Uv: 1, Scope: scope,
		})
	}
	return out, nil
}

func (approvalIAM) ResolveNotificationRecipients(_ context.Context,
	req *iamv1.ResolveNotificationRecipientsRequest,
) (*iamv1.ResolveNotificationRecipientsResponse, error) {
	out := &iamv1.ResolveNotificationRecipientsResponse{Enabled: true, TenantId: req.GetTenantId(), TenantEpoch: 1}
	if len(req.GetSelectors()) == 1 {
		out.Recipients = []*iamv1.NotificationRecipient{{
			UserId: req.GetSelectors()[0].GetUserId(), Available: true,
			Revision: 1, MatchedSelectorIndexes: []int32{0},
		}}
	}
	return out, nil
}

const controlMID = "0193682c-fac8-74b4-b7d4-c402465c4d50"

type approvalAlarm struct {
	alarmv1.UnimplementedInternalServiceServer
}

func (approvalAlarm) CheckNotificationAuthorization(_ context.Context,
	req *alarmv1.CheckNotificationAuthorizationRequest,
) (*alarmv1.CheckNotificationAuthorizationResponse, error) {
	return &alarmv1.CheckNotificationAuthorizationResponse{
		Authorized: len(req.GetRequestDigest()) == 32,
		EventType:  "TRIGGER", MergeScope: req.GetRouteId(), OriginalMid: controlMID,
		ValidUntil: timestamppb.New(clock.Real().Now().Add(5 * time.Second)),
	}, nil
}

type notifyKeys struct{ gateway, alarm *authn.PrincipalTokenIssuer }

func apiSigner(t *testing.T, cfg *conf.Config, service, kind string) *authn.PrincipalTokenIssuer {
	t.Helper()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig,
		ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
	require.NoError(t, err)
	cfg.PrincipalToken.Keys[key.ID] = authn.VerifierKeyConfig{
		PublicKey: string(pub),
		Service:   service, PrincipalTypes: []string{kind},
	}
	return issuer
}

func signed(t *testing.T, issuer *authn.PrincipalTokenIssuer, p *principal.Principal) context.Context {
	t.Helper()
	token, _, err := issuer.Issue(p)
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, token)
}

func peerVerifier(t *testing.T, cfg *conf.Config, audience string) *authn.PrincipalTokenVerifier {
	t.Helper()
	bag, err := cfg.ServiceToken.SigningKeys()
	require.NoError(t, err)
	public, err := bag.PublicKey(t.Context(), cfg.ServiceToken.Active)
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(public)
	require.NoError(t, err)
	keys, policies, err := authn.NewVerifierKeys(map[string]authn.VerifierKeyConfig{
		cfg.ServiceToken.Active: {
			PublicKey: string(pub), Service: conf.Name,
			PrincipalTypes: []string{"service"},
		},
	})
	require.NoError(t, err)
	pt := cfg.PrincipalToken.PrincipalTokenConfig
	pt.Audience = audience
	verifier, err := authn.NewPrincipalTokenVerifier(pt, keys, clock.Real(), authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	return verifier
}

func peers(t *testing.T, cfg *conf.Config) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	iam := peerVerifier(t, cfg, authn.AudienceInternalIAM)
	service := peerVerifier(t, cfg, cfg.PrincipalToken.Audience)
	check := func(ctx context.Context, req any, info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		verifier := service
		if strings.HasPrefix(info.FullMethod, "/"+iamv1.InternalService_ServiceDesc.ServiceName+"/") {
			verifier = iam
		}
		values := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
		if len(values) != 1 {
			return nil, status.Error(codes.Unauthenticated, "缺少唯一身份")
		}
		p, err := verifier.VerifyPrincipalToken(ctx, values[0])
		if err != nil || p.Type != principal.TypeService || p.ID != conf.Name {
			return nil, status.Error(codes.Unauthenticated, "控制面未签发本方服务令牌")
		}
		return handler(ctx, req)
	}
	gs := grpc.NewServer(grpc.UnaryInterceptor(check))
	iamv1.RegisterInternalServiceServer(gs, approvalIAM{})
	alarmv1.RegisterInternalServiceServer(gs, approvalAlarm{})
	done := make(chan error, 1)
	go func() { done <- gs.Serve(ln) }()
	t.Cleanup(func() { gs.Stop(); require.NoError(t, <-done) })
	return ln.Addr().String()
}

func notificationBus(t *testing.T, cfg *conf.Config) *mq.Conn {
	t.Helper()
	settings := mq.DefaultConfig()
	settings.Servers = []string{mqtest.StartNATS(t)}
	settings.Name = "notify-test"
	conn, err := mq.Connect(t.Context(), settings)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(), mq.DomainStream(o), mq.AuditStream(o),
		mq.NotifyStream(o), mq.TimerStream(o), mq.DLQStream(o)))
	_, err = leader.EnsureBucket(t.Context(), conn.JetStream(), cfg.Leader)
	require.NoError(t, err)
	cfg.NATS = settings
	cfg.NATS.Name = conf.Name
	cfg.NATS.User = "notify-api"
	return conn
}

func database(t *testing.T, cfg *conf.Config) {
	t.Helper()
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	cfg.DB.DSN, cfg.DB.Password = d.AppDSN, d.Password
	cfg.DBPlatform.DSN, cfg.DBPlatform.Password = d.PlatformDSN, d.Password
	cfg.DEKDB.DSN, cfg.DEKDB.Password = d.AppDSN, d.Password
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Migrate.DSN, cfg.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, RunMigrate(t.Context(), cfg, []string{db.MigrateUp}, io.Discard))
	require.NoError(t, RunMigrate(t.Context(), cfg, []string{"partitions"}, io.Discard))
	require.NoError(t, RunMigrate(t.Context(), cfg, []string{"status"}, io.Discard))
	cfg.Migrate.Password = ""
}

func controlConfig(t *testing.T, tenant uuid.UUID) (*conf.Config, notifyKeys, *mq.Conn) {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Log.Level = "error"
	cfg.App.Admin.Addr = "localhost:0"
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Shutdown.Timeout = 10 * time.Second
	cfg.Rollout.Internal = tenant.String()
	cfg.Pagination.Key = rand.Text() + rand.Text()
	cfg.PIIHMACKey = rand.Text() + rand.Text()
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	control, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	key, err := control.MarshalPEM()
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "testcontrol", Keys: map[string]conf.ServiceKey{
		"testcontrol": {PrivateKey: string(key)},
	}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	keys := notifyKeys{gateway: apiSigner(t, &cfg, "apigw", "user"), alarm: apiSigner(t, &cfg, "alarm", "service")}
	addr := peers(t, &cfg)
	cfg.IAM.Target, cfg.Rule.Target, cfg.Alarm.Target = addr, addr, addr
	database(t, &cfg)
	bus := notificationBus(t, &cfg)
	require.NoError(t, cfg.Validate())
	return &cfg, keys, bus
}

func runControl(t *testing.T, cfg *conf.Config) *grpc.ClientConn {
	t.Helper()
	h, err := New(t.Context(), cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Error("通知服务未按时停止")
		}
	})
	require.Eventually(t, func() bool {
		if h.AdminAddr() == "" {
			return false
		}
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+h.
			AdminAddr()+"/readyz", http.NoBody)
		if err != nil {
			return false
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 15*time.Second, 100*time.Millisecond)
	client := grpcx.DefaultClientConfig(h.GRPCAddr())
	client.MaxAttempts = 1
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func TestNotifyControl(t *testing.T) {
	tenant, owner := idgen.New(), idgen.New()
	cfg, keys, bus := controlConfig(t, tenant)
	conn := runControl(t, cfg)
	actor := &principal.Principal{
		Type: principal.TypeUser, ID: owner.String(), TenantID: tenant.String(),
		Roles: []string{"manager"}, PermVersion: 1, DataScope: principal.ScopeAll,
	}
	ctx := signed(t, keys.gateway, actor)
	router := v1.NewRouteServiceClient(conn)
	_, err := router.ListNotificationRoutes(t.Context(), &v1.ListNotificationRoutesRequest{})
	require.Error(t, err)
	ch := v1.NewChannelServiceClient(conn)
	channel, err := ch.CreateChannel(ctx,
		&v1.CreateChannelRequest{Channel: &v1.Channel{DisplayName: "组装站内信", ChannelType: inboxType}})
	require.NoError(t, err)
	submit, err := ch.SubmitChannel(ctx, &v1.SubmitChannelRequest{Name: channel.GetName(), Etag: channel.GetEtag()})
	require.NoError(t, err)
	active, err := ch.PublishChannel(ctx, &v1.PublishChannelRequest{Name: submit.
		GetName(), Etag: submit.GetEtag(), CandidateDigest: submit.GetCandidateDigest()})
	require.NoError(t, err)
	route := controlRoute(ctx, t, conn, owner, active)
	alarm := signed(t, keys.alarm, &principal.Principal{Type: principal.TypeService, ID: "alarm"})
	completeControl(ctx, alarm, t, conn, bus, tenant, route)
}

func controlRoute(ctx context.Context, t *testing.T, conn *grpc.ClientConn,
	owner uuid.UUID, ch *v1.Channel,
) *v1.NotificationRoute {
	t.Helper()
	templates := v1.NewTemplateServiceClient(conn)
	tpl, err := templates.CreateTemplate(ctx, &v1.CreateTemplateRequest{Template: &v1.Template{
		DisplayName: "组装模板", Category: alarmCategory, DefaultLocale: "zh-CN", Localizations: []*v1.Localization{
			{Locale: "zh-CN", Inbox: &v1.TextVariant{Title: "告警", Body: "请登录查看"}},
		},
	}})
	require.NoError(t, err)
	tpl, err = templates.SubmitTemplate(ctx, &v1.SubmitTemplateRequest{Name: tpl.GetName(), Etag: tpl.GetEtag()})
	require.NoError(t, err)
	tpl, err = templates.PublishTemplate(ctx, &v1.PublishTemplateRequest{Name: tpl.
		GetName(), Etag: tpl.GetEtag(), CandidateDigest: tpl.GetCandidateDigest()})
	require.NoError(t, err)
	router := v1.NewRouteServiceClient(conn)
	route, err := router.CreateNotificationRoute(ctx,
		&v1.CreateNotificationRouteRequest{NotificationRoute: &v1.NotificationRoute{
			DisplayName: "组装路由", Sources: []eventv1.NotificationSource{alarmSource},
			Category: alarmCategory, DefaultLocale: "zh-CN",
			Bindings: []*v1.Binding{{
				Channel: ch.GetName(), ChannelRevision: ch.GetRevision(), Template: tpl.GetName(),
				TemplateRevision: tpl.GetRevision(), Selectors: []*v1.Selector{byUser(owner)},
			}},
		}})
	require.NoError(t, err)
	route, err = router.SubmitNotificationRoute(ctx, &v1.SubmitNotificationRouteRequest{Name: route.
		GetName(), Etag: route.GetEtag()})
	require.NoError(t, err)
	route, err = router.PublishNotificationRoute(ctx, &v1.PublishNotificationRouteRequest{
		Name: route.GetName(), Etag: route.GetEtag(),
		CandidateDigest: route.GetCandidateDigest(),
	})
	require.NoError(t, err)
	return route
}

func completeControl(owner, alarm context.Context, t *testing.T, conn *grpc.ClientConn,
	bus *mq.Conn, tenant uuid.UUID, route *v1.NotificationRoute,
) {
	t.Helper()
	back := v1.NewInternalServiceClient(conn)
	routeID := strings.TrimPrefix(route.GetName(), "notificationRoutes/")
	key := &v1.GetRouteRequest{TenantId: tenant.String(), RouteId: routeID, RouteRevision: route.GetRevision()}
	_, err := back.GetRoute(owner, key)
	require.Error(t, err)
	snapshot, err := back.GetRoute(alarm, key)
	require.NoError(t, err)
	require.True(t, snapshot.GetEnabled())
	now := clock.Real().Now().UTC().Truncate(time.Microsecond)
	req := &eventv1.NotificationRequested{
		Mid: controlMID, TenantId: tenant.String(), NotificationId: idgen.NewString(),
		Source: alarmSource, ActionId: idgen.NewString(), BusinessKey: "alarm:" + idgen.
			NewString(), RouteId: routeID,
		RouteRevision: route.GetRevision(), OccurredAt: timestamppb.New(now),
		ExpiresAt: timestamppb.New(now.Add(time.Hour)),
		RootMid:   idgen.NewString(), CausationMid: idgen.NewString(), Hop: 1,
	}
	pub := mq.NewPublisher(bus, mq.PublisherOptions{Service: "alarm"})
	_, err = pub.Publish(alarm, mq.Event{
		Subject: mq.NotifySubject(tenant, "request"), Tenant: tenant, Time: now,
		ID: uuid.MustParse(req.GetMid()), Type: mq.CETypeNotificationRequested, Payload: req,
	})
	require.NoError(t, err)
	inbox := v1.NewInboxServiceClient(conn)
	require.Eventually(t, func() bool {
		list, err := inbox.ListInboxMessages(owner, &v1.ListInboxMessagesRequest{})
		return err == nil && len(list.GetInboxMessages()) == 1 && list.GetInboxMessages()[0].
			GetBody() == "请登录查看"
	}, 15*time.Second, 100*time.Millisecond)
	out, err := back.GetNotificationResult(alarm, &v1.GetNotificationResultRequest{
		TenantId:       tenant.String(),
		NotificationId: req.GetNotificationId(), ActionId: req.GetActionId(),
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), out.GetCounts().GetDelivered())
}
