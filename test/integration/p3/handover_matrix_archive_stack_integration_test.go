//go:build integration

package p3

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	alarmconf "github.com/linxin2429/Starling/services/alarm/conf"
	alarmserver "github.com/linxin2429/Starling/services/alarm/server"
	dataconf "github.com/linxin2429/Starling/services/data/conf"
	dataserver "github.com/linxin2429/Starling/services/data/server"
	ruleconf "github.com/linxin2429/Starling/services/rule/conf"
	ruleserver "github.com/linxin2429/Starling/services/rule/server"
)

type archiveMatrix struct {
	*signalStack
	writer dataconf.Config
	data   datav1.InternalServiceClient
}

type archiveTenantState struct {
	iamv1.UnimplementedInternalServiceServer
	tenant string
}

func (s *archiveTenantState) ListTenantStates(context.Context, *iamv1.ListTenantStatesRequest) (
	*iamv1.ListTenantStatesResponse, error,
) {
	return &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{{
		TenantId: s.tenant, StorageTier: iamv1.StorageTier_STORAGE_TIER_D30, AggregateVersion: 1,
	}}}, nil
}

func (m *archiveMatrix) configureData(t *testing.T, r *ruleconf.Config, a *alarmconf.Config) *dataconf.Config {
	t.Helper()
	ln := signalListener(t)
	g := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(g, &archiveTenantState{tenant: m.tenant})
	var group errgroup.Group
	group.Go(func() error { return g.Serve(ln) })
	t.Cleanup(func() { g.Stop(); require.NoError(t, group.Wait()) })
	c := dataconf.DefaultConfig()
	c.App.Env, c.App.Admin.Addr, c.App.Log.Level = app.EnvTest, "127.0.0.1:0", "warn"
	c.App.Shutdown.DrainDelay = 0
	c.App.InstanceID = "archive-api"
	c.GRPC.Addr = "127.0.0.1:0"
	c.Rollout.Internal = m.tenant
	c.Leader = leader.Config{Bucket: "archive_it", TTL: 5 * time.Second}
	_, err := leader.EnsureBucket(t.Context(), m.bus.JetStream(), c.Leader)
	require.NoError(t, err)
	c.NATS.Servers, c.NATS.Partitions, c.NATS.User = r.NATS.Servers, 1, ""
	c.Cache.Addrs, c.Cache.Username, c.Cache.Password = r.Cache.Addrs, "", r.Cache.Password
	c.IAM.Target = ln.Addr().String()
	c.Device.Target, c.Scheduler.Target, c.Product.Target = r.Device.Target, r.Scheduler.Target, r.Product.Target
	c.Pagination.Key = rand.Text() + rand.Text()
	c.Route.RefreshInterval = 100 * time.Millisecond
	c.Route.ReconcileInterval = 20 * time.Second
	c.Schema.CheckInterval = 5 * time.Second
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	for id, key := range a.PrincipalToken.Keys {
		if key.Service == "rule" || key.Service == "apigw" {
			c.PrincipalToken.Keys[id] = key
		}
	}
	signer, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := signer.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = dataconf.ServiceTokenConfig{Active: "datait", Keys: map[string]dataconf.ServiceKey{
		"datait": {PrivateKey: string(pem)},
	}}
	writerDSN := archiveMatrixDB(t, &c)
	archiveMatrixTD(t, &c)
	archiveMatrixIngest(t, m.bus, &c)
	m.writer = c
	m.writer.Units = []string{dataconf.UnitWriter}
	m.writer.DB.DSN = writerDSN
	m.writer.App.InstanceID = "archive-writer"
	c.TDengine.Config = c.TDReader
	c.Units = []string{dataconf.UnitAPI}
	return &c
}

// 独立观察者使用本用例临时生成的 rule 服务身份，查询与核销任务相同的 data 权威库。
func (m *archiveMatrix) openQuery(t *testing.T, r *ruleconf.Config) {
	t.Helper()
	id := r.ServiceToken.Active
	keys, err := authn.NewKeySetFromConfig(authn.KeySetConfig{Active: id, Keys: []authn.KeyConfig{
		{ID: id, PrivateKey: r.ServiceToken.Keys[id].PrivateKey},
	}})
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(r.PrincipalToken.PrincipalTokenConfig, keys, m.now, idgen.V7{})
	require.NoError(t, err)
	tokens, err := authn.NewServiceTokenSource(issuer, "rule", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	conn, err := grpcx.Dial(r.Data, tokens)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	m.data = datav1.NewInternalServiceClient(conn)
}

type archiveComponent interface {
	Run(context.Context) error
	AdminAddr() string
}

func runArchiveUnit(t *testing.T, h archiveComponent) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var group errgroup.Group
	group.Go(func() error { return h.Run(ctx) })
	t.Cleanup(func() { cancel(); require.NoError(t, group.Wait()) })
	signalReady(t, h.AdminAddr)
}

func (m *archiveMatrix) startWriter(t *testing.T) {
	t.Helper()
	// writer 的接入证据须与 JetStream 服务端 INFO 同钟。仅核销及其鉴权使用受控业务时间。
	writer, err := dataserver.New(t.Context(), &m.writer, app.WithClock(clock.Real()), app.WithoutDefaultLogger())
	require.NoError(t, err)
	runArchiveUnit(t, writer)
	// schema leader 完成固定表初始化才会创建物模型订阅，等待该事实后再做首次可读查询。
	require.Eventually(t, func() bool {
		_, err := m.bus.JetStream().Consumer(t.Context(), mq.StreamDomain, "data-dom-tsl")
		return err == nil
	}, 25*time.Second, 100*time.Millisecond)
}

func startArchiveMatrix(t *testing.T) *archiveMatrix {
	t.Helper()
	m := &archiveMatrix{signalStack: &signalStack{
		tenant: idgen.NewString(), user: idgen.NewString(), now: &signalClock{Clock: clock.Real()},
	}}
	r, a := m.config(t)
	r.Workflow.ArchiveReplayPolicy = 1
	cfg := m.configureData(t, r, a)
	ctx := t.Context()
	opts := []app.Option{app.WithClock(m.now), app.WithoutDefaultLogger()}
	api, err := dataserver.New(ctx, cfg, opts...)
	require.NoError(t, err)
	runArchiveUnit(t, api)
	r.Data.Target = api.GRPCAddr()
	m.openQuery(t, r)
	rpc, ws := signalListener(t), signalListener(t)
	r.GRPC.Addr, r.Subscription.WSAddr = rpc.Addr().String(), ws.Addr().String()
	a.Rule.Target = r.GRPC.Addr
	alarm, err := alarmserver.New(ctx, a, opts...)
	require.NoError(t, err)
	r.Alarm.Target = alarm.GRPCAddr()
	require.NoError(t, rpc.Close())
	require.NoError(t, ws.Close())
	rule, err := ruleserver.New(ctx, r, opts...)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(ctx)
	var group errgroup.Group
	group.Go(func() error { return rule.Run(ctx) })
	group.Go(func() error { return alarm.Run(ctx) })
	t.Cleanup(func() { cancel(); require.NoError(t, group.Wait()) })
	signalReady(t, rule.AdminAddr)
	signalReady(t, alarm.AdminAddr)
	client := grpcx.DefaultClientConfig(alarm.GRPCAddr())
	client.Timeout, client.MaxAttempts = 10*time.Second, 1
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	m.policies = alarmv1.NewAlarmPolicyServiceClient(conn)
	m.incidents = alarmv1.NewAlarmServiceClient(conn)
	return m
}
