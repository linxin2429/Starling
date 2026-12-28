//go:build integration

package p3

import (
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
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
	alarmconf "github.com/linxin2429/Starling/services/alarm/conf"
	alarmserver "github.com/linxin2429/Starling/services/alarm/server"
	ruleconf "github.com/linxin2429/Starling/services/rule/conf"
	ruleserver "github.com/linxin2429/Starling/services/rule/server"
)

// 两个服务和授权检查共享业务时间，后台任务继续用真实定时器。
type signalClock struct {
	clock.Clock
	offset atomic.Int64
}

func (c *signalClock) Now() time.Time                  { return c.Clock.Now().Add(time.Duration(c.offset.Load())) }
func (c *signalClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }
func (c *signalClock) Until(t time.Time) time.Duration { return t.Sub(c.Now()) }

type signalStack struct {
	tenant, user  string
	now           *signalClock
	issuer        *authn.PrincipalTokenIssuer
	bus           *mq.Conn
	rules, alarms *db.DB
	policies      alarmv1.AlarmPolicyServiceClient
	incidents     alarmv1.AlarmServiceClient
}

func (s *signalStack) actor(t *testing.T) context.Context {
	t.Helper()
	tok, _, err := s.issuer.Issue(&principal.Principal{
		ID: s.user, TenantID: s.tenant, Type: principal.TypeUser, DataScope: principal.ScopeAll,
		Roles: []string{"operator"}, PermVersion: 1,
	})
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, tok)
}

type signalIAM struct {
	iamv1.UnimplementedInternalServiceServer
	*signalStack
}

func (p *signalIAM) ResolveRolePermissions(
	_ context.Context,
	in *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	var perms []string
	if in.GetRole() == "operator" && in.GetTenantId() == p.tenant {
		perms = []string{"alarm:*:*", "rule:*:*"}
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: perms, PermVersion: 1}, nil
}

func (p *signalIAM) BatchCheckGrants(
	_ context.Context,
	in *iamv1.BatchCheckGrantsRequest,
) (*iamv1.BatchCheckGrantsResponse, error) {
	out := &iamv1.BatchCheckGrantsResponse{
		TenantId: in.GetTenantId(), Enabled: in.GetTenantId() == p.tenant, TenantEpoch: 1, GrantEpoch: 1, CheckTime: timestamppb.New(p.now.Now()),
		Pv: 1, TenantRevision: 1, OrgTreeVersion: 1,
	}
	for _, item := range in.GetChecks() {
		r := &iamv1.GrantResult{
			CheckId:        item.GetCheckId(),
			Purpose:        item.GetPurpose(),
			PrincipalEpoch: 1,
			Uv:             1,
			AppRevision:    item.GetAppRevision(),
			Allowed:        out.Enabled,
			Scope:          iamv1.DataScope_DATA_SCOPE_ALL,
		}
		if !r.GetAllowed() {
			r.Scope = 0
		}
		out.Results = append(out.Results, r)
	}
	return out, nil
}

func signalListener(t *testing.T) net.Listener {
	t.Helper()
	var config net.ListenConfig
	l, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return l
}

type signalDirectory struct {
	devicev1.UnimplementedInternalServiceServer
	tenant string
}

func (d *signalDirectory) ListRuleScope(_ context.Context, r *devicev1.ListRuleScopeRequest) (
	*devicev1.ListRuleScopeResponse, error,
) {
	if r.GetTenantId() != d.tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant")
	}
	out := &devicev1.ListRuleScopeResponse{BaseSeq: 1}
	if r.GetSection() < devicev1.RuleScopeSection_RULE_SCOPE_SECTION_MEMBER {
		out.NextSection = r.GetSection() + 1
		out.NextPageToken = out.NextSection.String()
	}
	return out, nil
}

func (d *signalDirectory) ListRuleScopeChanges(_ context.Context, r *devicev1.ListRuleScopeChangesRequest) (
	*devicev1.ListRuleScopeChangesResponse, error,
) {
	if r.GetTenantId() != d.tenant {
		return nil, status.Error(codes.PermissionDenied, "tenant")
	}
	return &devicev1.ListRuleScopeChangesResponse{HeadSeq: 1, ThroughSeq: 1}, nil
}

func (s *signalStack) peers(t *testing.T) string {
	t.Helper()
	ln := signalListener(t)
	g := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(g, &signalIAM{signalStack: s})
	devicev1.RegisterInternalServiceServer(g, &signalDirectory{tenant: s.tenant})
	var group errgroup.Group
	group.Go(func() error { return g.Serve(ln) })
	t.Cleanup(func() { g.Stop(); require.NoError(t, group.Wait()) })
	return ln.Addr().String()
}

func signalKeys(t *testing.T, name string, types ...string) (authn.SigningKey, authn.VerifierKeyConfig) {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	k.ID = name + "it"
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	return k, authn.VerifierKeyConfig{Service: name, PublicKey: string(pub), PrincipalTypes: types}
}

func (s *signalStack) signers(t *testing.T, r *ruleconf.Config, a *alarmconf.Config) {
	t.Helper()
	gateway, gv := signalKeys(t, "apigw", "user", "app")
	set, err := authn.NewKeySet(&gateway)
	require.NoError(t, err)
	s.issuer, err = authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), set, s.now, idgen.V7{})
	require.NoError(t, err)
	rule, rv := signalKeys(t, "rule", "service")
	alarm, av := signalKeys(t, "alarm", "service")
	notify, nv := signalKeys(t, "notify", "service")
	r.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{gateway.ID: gv, alarm.ID: av}
	a.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{gateway.ID: gv, rule.ID: rv, notify.ID: nv}
	rp, err := rule.MarshalPEM()
	require.NoError(t, err)
	ap, err := alarm.MarshalPEM()
	require.NoError(t, err)
	r.ServiceToken = ruleconf.ServiceTokenConfig{
		Active: rule.ID, Keys: map[string]ruleconf.ServiceKey{rule.ID: {PrivateKey: string(rp)}},
	}
	a.ServiceToken = alarmconf.ServiceTokenConfig{
		Active: alarm.ID, Keys: map[string]alarmconf.ServiceKey{alarm.ID: {PrivateKey: string(ap)}},
	}
	r.Internal.Callers = map[string][]string{"alarm": {
		"rule:managedRule:upsert", "rule:managedRule:preview", "rule:managedRule:disable", "rule:managedRule:read",
		"rule:managedRule:checkObjects", "rule:alarmSignal:read",
	}}
}

func (s *signalStack) messaging(t *testing.T, r *ruleconf.Config, a *alarmconf.Config) {
	t.Helper()
	ctx := t.Context()
	endpoint := mqtest.StartNATS(t)
	r.NATS.Partitions, r.NATS.User, r.NATS.Servers = 1, "", []string{endpoint}
	a.NATS.Partitions, a.NATS.User, a.NATS.Servers = 1, "", []string{endpoint}
	bus, err := mq.Connect(ctx, r.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	s.bus = bus
	o := mq.StreamOptions{}
	require.NoError(t, mq.EnsureStreams(ctx, bus.JetStream(),
		mq.DomainStream(o), mq.AuditStream(o), mq.DLQStream(o), mq.TimerStream(o),
		mq.TasksStream(o), mq.SubStream(o), mq.NotifyStream(o), mq.RuleExecStream(o), mq.EventsStream(0, o),
	))
	a.Leader.Bucket = "alarm_tests"
	for _, cfg := range []leader.Config{r.Leader, a.Leader} {
		_, err = leader.EnsureBucket(ctx, bus.JetStream(), cfg)
		require.NoError(t, err)
	}
}

func signalDB(t *testing.T, d *testutil.Database, appDB, dek, platform *db.Config) *db.DB {
	t.Helper()
	appDB.DSN, appDB.Password = d.AppDSN, d.Password
	dek.DSN, dek.Password = d.AppDSN, d.Password
	platform.DSN, platform.Password = d.PlatformDSN, d.Password
	h, err := db.Open(t.Context(), *appDB)
	require.NoError(t, err)
	t.Cleanup(h.Close)
	return h
}

func (s *signalStack) storage(t *testing.T, r *ruleconf.Config, a *alarmconf.Config) {
	t.Helper()
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	rd, ad := pg.NewDatabase(t), pg.NewDatabase(t)
	s.rules = signalDB(t, rd, &r.DB, &r.DEKDB, &r.DBPlatform)
	s.alarms = signalDB(t, ad, &a.DB, &a.DEKDB, &a.DBPlatform)
	r.Migrate.DSN, r.Migrate.Password = rd.MigratorDSN, rd.Password
	r.Migrate.AppRole, r.Migrate.PlatformRole, r.Migrate.SinkRole = rd.AppRole(), rd.PlatformRole(), ""
	require.NoError(t, ruleserver.RunMigrate(ctx, r, []string{db.MigrateUp}, io.Discard))
	r.Migrate = ruleconf.DefaultConfig().Migrate
	a.Migrate.DSN, a.Migrate.Password = ad.MigratorDSN, ad.Password
	a.Migrate.AppRole, a.Migrate.PlatformRole = ad.AppRole(), ad.PlatformRole()
	am := a.Migration()
	require.NoError(t, am.Validate())
	for _, cmd := range []string{"up", "partitions"} {
		require.NoError(t, alarmserver.RunMigrate(ctx, &am, []string{cmd}, io.Discard))
	}
	vk, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, vk.Terminate()) })
	r.Cache.Addrs, r.Cache.Username, r.Cache.Password = []string{vk.Addr}, "", vk.Password
	s3, err := testutil.StartSeaweedFS(ctx, "iot-exports")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s3.Terminate(context.WithoutCancel(ctx))) })
	a.OSS.Endpoint, a.OSS.AccessKey, a.OSS.SecretKey = s3.Endpoint, s3.AppAccessKey, s3.AppSecretKey
	a.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	r.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
}

func (s *signalStack) config(t *testing.T) (*ruleconf.Config, *alarmconf.Config) {
	t.Helper()
	r, a := ruleconf.DefaultConfig(), alarmconf.DefaultConfig()
	for _, cfg := range []*app.Config{&r.App, &a.App} {
		cfg.Env, cfg.Admin.Addr, cfg.Log.Level = "test", "127.0.0.1:0", "warn"
		cfg.Shutdown.DrainDelay = 0
	}
	r.Rollout.Internal, a.Rollout.Internal = s.tenant, s.tenant
	r.Pagination.Key, a.Pagination.Key = rand.Text()+rand.Text(), rand.Text()+rand.Text()
	r.Latest.ProofEpoch = idgen.NewString()
	a.Features = alarmconf.Features{Publish: true}
	a.GRPC.Addr = "127.0.0.1:0"
	peer := s.peers(t)
	r.IAM.Target, r.Product.Target, r.Device.Target = peer, peer, peer
	r.Command.Target, r.Scheduler.Target, r.Data.Target, r.Notify.Target = peer, peer, peer, peer
	r.Script.Pools = map[string]grpcx.ClientConfig{"r0": {Target: peer, Timeout: time.Second, MaxAttempts: 1}}
	a.IAM.Target, a.Product.Target, a.Device.Target, a.Notify.Target, a.Scheduler.Target = peer, peer, peer, peer, peer
	s.signers(t, &r, &a)
	s.storage(t, &r, &a)
	s.messaging(t, &r, &a)
	return &r, &a
}

func signalReady(t *testing.T, addr func() string) {
	t.Helper()
	require.Eventually(t, func() bool {
		if addr() == "" {
			return false
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr()+"/readyz", http.NoBody)
		if err != nil {
			return false
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		return resp.Body.Close() == nil && resp.StatusCode == http.StatusOK
	}, 20*time.Second, 100*time.Millisecond)
}

func startSignalStack(t *testing.T) *signalStack {
	t.Helper()
	s := &signalStack{
		tenant: idgen.NewString(), user: idgen.NewString(), now: &signalClock{Clock: clock.Real()},
	}
	r, a := s.config(t)
	ctx, cancel := context.WithCancel(t.Context())
	var group errgroup.Group
	t.Cleanup(func() { cancel(); require.NoError(t, group.Wait()) })
	opts := []app.Option{app.WithClock(s.now), app.WithoutDefaultLogger()}
	// 先启动告警服务。保留规则端口，避免系统把两个地址分给同一个监听器。
	rpc := signalListener(t)
	r.GRPC.Addr = rpc.Addr().String()
	a.Rule.Target = r.GRPC.Addr
	ah, err := alarmserver.New(ctx, a, opts...)
	require.NoError(t, err)
	group.Go(func() error { return ah.Run(ctx) })
	r.Alarm.Target = ah.GRPCAddr()
	ws := signalListener(t)
	r.Subscription.WSAddr = ws.Addr().String()
	require.NoError(t, ws.Close())
	require.NoError(t, rpc.Close())
	rh, err := ruleserver.New(ctx, r, opts...)
	require.NoError(t, err)
	group.Go(func() error { return rh.Run(ctx) })
	signalReady(t, rh.AdminAddr)
	signalReady(t, ah.AdminAddr)
	client := grpcx.DefaultClientConfig(ah.GRPCAddr())
	client.Timeout, client.MaxAttempts = 10*time.Second, 1
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	s.policies = alarmv1.NewAlarmPolicyServiceClient(conn)
	s.incidents = alarmv1.NewAlarmServiceClient(conn)
	return s
}
