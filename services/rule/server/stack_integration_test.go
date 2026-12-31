//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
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
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/rule/conf"
)

type iamPeer struct {
	iamv1.UnimplementedInternalServiceServer
	revoked atomic.Bool
}

func (*iamPeer) BatchGetTenantQuotas(
	_ context.Context, in *iamv1.BatchGetTenantQuotasRequest,
) (*iamv1.BatchGetTenantQuotasResponse, error) {
	out := &iamv1.BatchGetTenantQuotasResponse{}
	for _, tenant := range in.GetTenantIds() {
		limits := make(map[string]int64)
		for _, key := range quota.Keys() {
			limits[key] = 100
		}
		out.Quotas = append(out.Quotas, &iamv1.TenantQuota{
			TenantId: tenant, Plan: "plans/standard", Revision: 1, Quotas: limits,
		})
	}
	return out, nil
}

func (*iamPeer) ResolveRolePermissions(
	_ context.Context,
	in *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	var perms []string
	if in.GetRole() == "operator" {
		perms = []string{"rule:*:*"}
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: perms, PermVersion: 1}, nil
}

func (p *iamPeer) BatchCheckGrants(
	_ context.Context,
	in *iamv1.BatchCheckGrantsRequest,
) (*iamv1.BatchCheckGrantsResponse, error) {
	out := &iamv1.BatchCheckGrantsResponse{
		TenantId: in.GetTenantId(), Enabled: true, TenantEpoch: 1, GrantEpoch: 1, CheckTime: timestamppb.Now(),
		Pv: 1, TenantRevision: 1, OrgTreeVersion: 1,
	}
	for _, item := range in.GetChecks() {
		r := &iamv1.GrantResult{
			CheckId:        item.GetCheckId(),
			Purpose:        item.GetPurpose(),
			PrincipalEpoch: 1,
			Uv:             1,
			AppRevision:    item.GetAppRevision(),
			Allowed:        !p.revoked.Load(),
			Scope:          iamv1.DataScope_DATA_SCOPE_ALL,
		}
		if !r.GetAllowed() {
			r.Scope = 0
		}
		out.Results = append(out.Results, r)
	}
	return out, nil
}

func local(t *testing.T) net.Listener {
	t.Helper()
	var config net.ListenConfig
	l, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return l
}

type stack struct {
	iam             *iamPeer
	scope           *stackScope
	device, product string
	tenant, user    string
	gateway, alarm  *authn.PrincipalTokenIssuer
	rules           rulev1.RuleServiceClient
	internal        rulev1.InternalServiceClient
}

func (s *stack) serve(t *testing.T) string {
	t.Helper()
	l := local(t)
	server := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(server, s.iam)
	s.serveDevice(t, server)
	var group sync.WaitGroup
	group.Go(func() {
		if err := server.Serve(l); err != nil {
			t.Errorf("IAM 测试端异常 %v", err)
		}
	})
	t.Cleanup(func() { server.Stop(); group.Wait() })
	return l.Addr().String()
}

func sign(t *testing.T, cfg *conf.Config, name string, types ...string) *authn.PrincipalTokenIssuer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	cfg.PrincipalToken.Keys[k.ID] = authn.VerifierKeyConfig{
		Service:        name,
		PublicKey:      string(pub),
		PrincipalTypes: types,
	}
	keys, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), keys, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	return issuer
}

func signed(t *testing.T, issuer *authn.PrincipalTokenIssuer, p *principal.Principal) context.Context {
	t.Helper()
	tok, _, err := issuer.Issue(p)
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, tok)
}

func (s *stack) actor(t *testing.T, tenant, user string) context.Context {
	t.Helper()
	return signed(t, s.gateway, &principal.Principal{
		ID: user, TenantID: tenant, Type: principal.TypeUser, DataScope: principal.ScopeAll,
		Roles: []string{"operator"}, PermVersion: 1,
	})
}

func (s *stack) ctx(t *testing.T) context.Context {
	t.Helper()
	return s.actor(t, s.tenant, s.user)
}

func stackBus(t *testing.T, c *conf.Config) {
	t.Helper()
	c.NATS.Partitions, c.NATS.User, c.NATS.Servers = 1, "", []string{mqtest.StartNATS(t)}
	bus, err := mq.Connect(t.Context(), c.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	require.NoError(t, mq.EnsureStreams(t.Context(), bus.JetStream(), requiredStreams(1)...))
	_, err = leader.EnsureBucket(t.Context(), bus.JetStream(), c.Leader)
	require.NoError(t, err)
}

func (s *stack) config(t *testing.T) *conf.Config {
	t.Helper()
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	valkey, err := testutil.StartValkey(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, valkey.Terminate()) })
	c := conf.DefaultConfig()
	c.App.Admin.Addr, c.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	c.App.Shutdown.DrainDelay = 0
	c.App.Log.Level = "warn"
	ws := local(t)
	c.Subscription.WSAddr = ws.Addr().String()
	require.NoError(t, ws.Close())
	c.Rollout.Internal = s.tenant
	c.Latest.ProofEpoch = idgen.NewString()
	c.DB.DSN, c.DB.Password = d.AppDSN, d.Password
	c.DEKDB.DSN, c.DEKDB.Password = d.AppDSN, d.Password
	c.DBPlatform.DSN, c.DBPlatform.Password = d.PlatformDSN, d.Password
	c.Migrate.DSN, c.Migrate.Password = d.MigratorDSN, d.Password
	c.Migrate.AppRole, c.Migrate.PlatformRole, c.Migrate.SinkRole = d.AppRole(), d.PlatformRole(), ""
	require.NoError(t, RunMigrate(t.Context(), &c, []string{db.MigrateUp}, io.Discard))
	c.Migrate = conf.DefaultConfig().Migrate
	c.Cache.Addrs, c.Cache.Username, c.Cache.Password = []string{valkey.Addr}, "", valkey.Password
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	c.Pagination.Key = rand.Text() + rand.Text()
	c.PrincipalToken.Keys = make(map[string]authn.VerifierKeyConfig)
	s.gateway = sign(t, &c, "apigw", "user", "app")
	s.alarm = sign(t, &c, "alarm", "service")
	c.Internal.Callers = map[string][]string{"alarm": {
		"rule:managedRule:upsert", "rule:managedRule:preview", "rule:managedRule:disable", "rule:managedRule:read",
		"rule:managedRule:checkObjects", "rule:alarmSignal:read",
	}}
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	raw, err := key.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = conf.ServiceTokenConfig{
		Active: "ruleit",
		Keys:   map[string]conf.ServiceKey{"ruleit": {PrivateKey: string(raw)}},
	}
	peers := s.serve(t)
	c.IAM.Target, c.Product.Target, c.Device.Target, c.Alarm.Target = peers, peers, peers, peers
	c.Command.Target, c.Scheduler.Target, c.Data.Target, c.Notify.Target = peers, peers, peers, peers
	c.Script.Pools = map[string]grpcx.ClientConfig{"r0": {Target: peers, Timeout: time.Second, MaxAttempts: 1}}
	stackBus(t, &c)
	require.NoError(t, c.Validate())
	return &c
}

func newStack(t *testing.T) *stack {
	t.Helper()
	s := &stack{iam: &iamPeer{}, tenant: idgen.NewString(), user: idgen.NewString(), device: idgen.NewString(), product: idgen.NewString()}
	h, err := New(t.Context(), s.config(t), app.WithoutDefaultLogger())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stop := make(chan error, 1)
	var group sync.WaitGroup
	group.Go(func() { stop <- h.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-stop:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Fatal("规则服务未在指定时间退出")
		}
		group.Wait()
	})
	require.NotEmpty(t, h.GRPCAddr())
	require.Eventually(t, func() bool {
		select {
		case err := <-stop:
			stop <- err
			return true
		default:
			return h.AdminAddr() != ""
		}
	}, 15*time.Second, 50*time.Millisecond)
	select {
	case err := <-stop:
		stop <- err
		t.Fatalf("服务提前退出 %v", err)
	default:
	}
	cfg := grpcx.DefaultClientConfig(h.GRPCAddr())
	cfg.Timeout, cfg.MaxAttempts = 10*time.Second, 1
	conn, err := grpcx.Dial(cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	s.rules = rulev1.NewRuleServiceClient(conn)
	s.internal = rulev1.NewInternalServiceClient(conn)
	return s
}
