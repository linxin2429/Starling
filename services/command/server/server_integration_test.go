//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/command/conf"
	"github.com/linxin2429/Starling/services/command/internal/biz"
	"github.com/linxin2429/Starling/services/command/internal/testutil"
)

type stack struct {
	ruleSigner *testutil.Signer
	internal   commandv1.InternalServiceClient
	inventory
	signer     *testutil.Signer
	scheduler  *schedulerStub
	script     scriptStub
	vk         *redis.Client
	migrator   db.Config
	broker     *mq.Conn
	network    *mqtest.Proxy
	pub        *mq.Publisher
	handle     *Handle
	stopServer context.CancelFunc
	grpcAddr   string
	commands   commandv1.CommandServiceClient
	broadcasts commandv1.BroadcastServiceClient
	circuits   commandv1.CommandScriptCircuitServiceClient
}

func TestStack(t *testing.T) {
	env := startStack(t)
	t.Run("offline", env.offline)
	t.Run("resend", env.resend)
	t.Run("retry", env.retry)
	t.Run("syncCall", env.syncCall)
	t.Run("failedScheduler", env.failedScheduler)
	t.Run("broadcast", env.broadcast)
	t.Run("authorization", env.authorization)
	t.Run("scripts", env.scripts)
	t.Run("ackLost", env.ackLost)
	t.Run("serviceAckLost", env.serviceAckLost)
	t.Run("noResponders", env.noResponders)
	t.Run("resultRollback", env.resultRollback)
	t.Run("commitFailure", env.commitFailure)
	t.Run("broadcastResults", env.broadcastResults)
	t.Run("valkeyPaused", env.valkeyPaused)
	t.Run("scriptLimit", env.scriptLimit)
	t.Run("orderedResend", env.orderedResend)
	t.Run("serviceDisconnected", env.serviceDisconnected)
	t.Run("serviceEarlyRetry", env.serviceEarlyRetry)
}

func startStack(t *testing.T) *stack {
	t.Helper()
	return startStackWithRollout(t, true, 100)
}

func startStackWithRollout(t *testing.T, external bool, capacity int) *stack {
	t.Helper()
	e := &stack{inventory: newInventory(), scheduler: &schedulerStub{}}
	cfg := e.config(t)
	cfg.Queue.MaxLength = capacity
	if !external {
		cfg.Rollout.External = ""
	}
	start := t.Context()
	// 已部署的规则动作映射保持原迁移版本，补发游标通过后续独立迁移接入。
	require.NoError(t, RunMigrate(start, cfg, []string{db.MigrateUpTo, "20261227132800"}, io.Discard))
	for range 2 {
		require.NoError(t, RunMigrate(start, cfg, []string{db.MigrateUp}, io.Discard))
	}
	require.NoError(t, RunMigrate(start, cfg, []string{"status"}, io.Discard))
	var err error
	e.broker, err = mq.Connect(start, cfg.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.broker.Close(context.WithoutCancel(start))) })
	e.pub = mq.NewPublisher(e.broker, mq.PublisherOptions{Service: "processor"})
	require.NoError(t, mq.EnsureStreams(start, e.broker.JetStream(), requiredStreams(cfg.Partitions())...))
	_, err = leader.EnsureBucket(start, e.broker.JetStream(), cfg.Leader)
	require.NoError(t, err)
	// 被测服务经代理连接 NATS，测试侧保持直连，以便只断开服务一侧。
	e.network = mqtest.NewProxy(t, strings.TrimPrefix(cfg.NATS.Servers[0], "nats://"))
	cfg.NATS.Servers = []string{"nats://" + e.network.Addr()}
	h, err := New(start, cfg, app.WithoutDefaultLogger())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(start)
	e.handle, e.stopServer, e.grpcAddr = h, cancel, h.GRPCAddr()
	done := make(chan error, 1)
	var group sync.WaitGroup
	group.Go(func() { done <- h.Run(ctx) })
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(45 * time.Second):
			t.Fatal("command 未能按时停止")
		}
		group.Wait()
	})
	require.Eventually(t, func() bool { return ready(start, h) }, 20*time.Second, 50*time.Millisecond)
	client := grpcx.DefaultClientConfig(h.GRPCAddr())
	client.MaxAttempts, client.Timeout = 1, 10*time.Second
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	e.internal = commandv1.NewInternalServiceClient(conn)
	e.commands = commandv1.NewCommandServiceClient(conn)
	e.broadcasts = commandv1.NewBroadcastServiceClient(conn)
	e.circuits = commandv1.NewCommandScriptCircuitServiceClient(conn)
	return e
}

func (e *stack) config(t *testing.T) *conf.Config {
	t.Helper()
	ctx := t.Context()
	pg, err := pkgtestutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	v, err := pkgtestutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, v.Terminate()) })
	e.vk = v.NewClient(t)
	cfg := conf.DefaultConfig()
	cfg.App.Admin.Addr, cfg.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Log.Level = "warn"
	cfg.DB = testutil.Config(d.AppDSN, d.Password, nil)
	cfg.DBPlatform = testutil.Config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true })
	cfg.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	e.migrator = cfg.Migrate.Config
	cfg.Finalize.Interval, cfg.Finalize.Grace = time.Second, 3*time.Second
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Cache.Addrs, cfg.Cache.Username, cfg.Cache.Password = []string{v.Addr}, "", v.Password
	cfg.NATS.Partitions, cfg.NATS.User, cfg.NATS.Servers = 1, "", []string{mqtest.StartNATS(t)}
	cfg.Pagination.Key = rand.Text() + rand.Text()
	e.signer = testutil.NewSigner(t, "apigw", []string{"user", "app", "service"}, "iot-internal")
	e.ruleSigner = testutil.NewSigner(t, "rule", []string{"service"}, "iot-internal")
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		e.signer.Key.ID: e.signer.Verifier, e.ruleSigner.Key.ID: e.ruleSigner.Verifier,
	}
	cfg.Internal.Callers = map[string][]string{"rule": {"command:ruleCommand:issue", "command:ruleCommand:read"}}
	cfg.RuleCommandTargets = e.approvedTargets()
	cfg.Rollout.Internal, cfg.Rollout.External = e.tenant.String(), e.tenant.String()
	sk, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := sk.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "commandit1", Keys: map[string]conf.ServiceKey{
		"commandit1": {PrivateKey: string(priv)},
	}}
	addr := startUpstreams(t, e.inventory, e.scheduler, &e.script, string(pub))
	cfg.Rule.Target = addr
	cfg.Product.Target, cfg.IAM.Target, cfg.Scheduler.Target, cfg.Device.Target = addr, addr, addr, addr
	cfg.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: addr, Timeout: 2 * time.Second, MaxAttempts: 1}}
	require.NoError(t, cfg.Validate())
	return &cfg
}

func ready(ctx context.Context, h *Handle) bool {
	if h.AdminAddr() == "" {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+h.AdminAddr()+"/readyz", http.NoBody)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (e *stack) identity(t *testing.T, p *principal.Principal) context.Context {
	t.Helper()
	return principal.WithToken(t.Context(), e.signer.Token(t, p))
}

func (e *stack) user(t *testing.T) context.Context {
	return e.identity(t, &principal.Principal{
		ID: idgen.NewString(), Type: principal.TypeUser, TenantID: e.tenant.String(),
		DataScope: principal.ScopeAll, Roles: []string{"writer"},
	})
}

func (e *stack) set() *commandv1.SetDevicePropertiesRequest {
	return &commandv1.SetDevicePropertiesRequest{
		Device: "devices/" + e.device.String(), RequestId: idgen.NewString(),
		Properties: &structpb.Struct{Fields: map[string]*structpb.Value{"light": structpb.NewBoolValue(true)}},
	}
}

func (e *stack) offline(t *testing.T) {
	ctx := e.user(t)
	req := e.set()
	c, err := e.commands.SetDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
	require.False(t, c.GetDeliveryUnconfirmed())
	duplicate, err := e.commands.SetDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, c.GetName(), duplicate.GetName())
	canceled, err := e.commands.CancelCommand(ctx, &commandv1.CancelCommandRequest{Name: c.GetName()})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_CANCELED, canceled.GetState())
	items, err := e.commands.ListCommands(ctx, &commandv1.ListCommandsRequest{Filter: `state="STATE_CANCELED"`})
	require.NoError(t, err)
	require.Len(t, items.GetCommands(), 1)
	_, err = e.commands.FetchDeviceProperties(ctx, &commandv1.FetchDevicePropertiesRequest{Device: req.GetDevice()})
	require.ErrorIs(t, err, biz.ErrOffline)
}
