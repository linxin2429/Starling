//go:build integration

package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/service"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type writerRig struct {
	cfg                     conf.Config
	tenant, product, device uuid.UUID
	node                    *pkgtest.TDengine
	admin                   *tdx.Client
	kv                      *cache.Client
	live                    *latest.Reader
	pg                      *testutil.DB
	pgAdminDSN              string
	conn                    *mq.Conn
	publish                 *mq.Publisher
	products                *sourceModels
	issuer                  *authn.PrincipalTokenIssuer
}

type sourceStates struct {
	iamv1.UnimplementedInternalServiceServer
	tenant uuid.UUID
}

func (i *sourceStates) ListTenantStates(context.Context, *iamv1.ListTenantStatesRequest) (*iamv1.ListTenantStatesResponse, error) {
	return &iamv1.ListTenantStatesResponse{TenantStates: []*iamv1.TenantState{{
		TenantId: i.tenant.String(), StorageTier: iamv1.StorageTier_STORAGE_TIER_D30, AggregateVersion: 1,
	}}}, nil
}

type sourceModels struct {
	productv1.UnimplementedInternalServiceServer
	version atomic.Int64
	down    atomic.Bool
}

func modelColumns(version int64) *productv1.StorageSchema {
	s := &productv1.StorageSchema{Version: version, Columns: []*productv1.StorageColumn{
		{ColumnName: "c_rpm", Type: productv1.StorageColumn_COLUMN_TYPE_INT, FirstVersion: 1},
		{ColumnName: "c_text", Type: productv1.StorageColumn_COLUMN_TYPE_VARCHAR, LengthBytes: 8, FirstVersion: 1},
	}, RowBytes: 22}
	if version > 1 {
		s.Columns[1].LengthBytes = 128
		s.Columns = append(s.Columns, &productv1.StorageColumn{
			ColumnName: "c_voltage", Type: productv1.StorageColumn_COLUMN_TYPE_INT, FirstVersion: 2,
		})
		s.RowBytes = 146
	}
	if version == 3 {
		addV3Columns(s)
	}
	return s
}

func (m *sourceModels) ResolveStorageSchema(context.Context, *productv1.ResolveStorageSchemaRequest) (
	*productv1.StorageSchema, error,
) {
	if m.down.Load() {
		return nil, status.Error(codes.Unavailable, "product offline")
	}
	return modelColumns(m.version.Load()), nil
}

func (m *sourceModels) ResolveThingModel(_ context.Context, req *productv1.ResolveThingModelRequest) (
	*productv1.ResolveThingModelResponse, error,
) {
	if m.down.Load() {
		return nil, status.Error(codes.Unavailable, "product offline")
	}
	const head = `{"schema":"starling.tsl/v1","properties":[` +
		`{"identifier":"rpm","name":"rpm","accessMode":"r","dataType":{"type":"int"}},` +
		`{"identifier":"text","name":"text","accessMode":"r","dataType":{"type":"text","specs":{"maxLength":`
	doc := head + `8}}}]}`
	if req.GetVersion() > 1 {
		doc = head + `128}}},{"identifier":"voltage","name":"v","accessMode":"r","dataType":{"type":"int"}}]}`
	}
	if req.GetVersion() == 3 {
		body, err := modelV3()
		if err != nil {
			return nil, err
		}
		doc = string(body)
	}
	return &productv1.ResolveThingModelResponse{
		Version: req.GetVersion(), Content: doc, ContentSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(doc))),
	}, nil
}

func newWriterRig(t *testing.T, opts ...pkgtest.TDengineOption) *writerRig {
	t.Helper()
	ctx := t.Context()
	r := &writerRig{cfg: conf.DefaultConfig(), tenant: idgen.New(), product: idgen.New(), device: idgen.New()}
	cfg := &r.cfg
	cfg.Units = []string{conf.UnitWriter, conf.UnitAPI}
	cfg.App.Env = app.EnvTest
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.Leader = leader.Config{Bucket: "data_it", TTL: 3 * time.Second}
	cfg.NATS.Partitions = 1
	cfg.Route.RefreshInterval = 100 * time.Millisecond
	cfg.Route.ReconcileInterval = 20 * time.Second
	cfg.Schema.CheckInterval = 5 * time.Second
	cfg.TDengine.Breaker.ProbeInterval = 200 * time.Millisecond
	cfg.TDengine.Breaker.ProbeMaxInterval = 2 * time.Second
	cfg.Writer.ProductBreaker.ProbeInterval = 200 * time.Millisecond
	cfg.Latest.Breaker.ProbeInterval = 200 * time.Millisecond
	cfg.Writer.SchemaBreaker.ProbeInterval = 200 * time.Millisecond
	cfg.Pagination.Key = rand.Text() + rand.Text()
	r.keys(t)
	r.grpc(t)
	pg, err := pkgtest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, pg.Terminate()) })
	r.pgAdminDSN = pg.AdminDSN()
	r.pg = testutil.NewDB(t, pg, clock.Real())
	d := r.pg.Database
	cfg.DB = testutil.Config(d.AppDSN, d.Password, nil)
	cfg.DBPlatform = testutil.Config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true })
	cfg.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Migrate.WriterRole = r.pg.Roles.Writer
	require.NoError(t, RunMigrate(ctx, cfg, []string{db.MigrateUp}, io.Discard))
	vk, err := pkgtest.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, vk.Terminate()) })
	cfg.Cache.Addrs, cfg.Cache.Password = []string{vk.Addr}, vk.Password
	r.kv, err = cache.Open(cfg.Cache, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.kv.Close()) })
	r.live = latest.NewReader(r.kv)
	r.nats(t)
	r.td(t, opts...)
	return r
}

func (r *writerRig) keys(t *testing.T) {
	t.Helper()
	priv, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := priv.MarshalPEM()
	require.NoError(t, err)
	r.cfg.ServiceToken = conf.ServiceTokenConfig{Active: "data1", Keys: map[string]conf.ServiceKey{"data1": {PrivateKey: string(pem)}}}
	gateway, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	set, err := authn.NewKeySet(&gateway)
	require.NoError(t, err)
	r.issuer, err = authn.NewPrincipalTokenIssuer(r.cfg.PrincipalToken.PrincipalTokenConfig, set, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	key, err := authn.MarshalPublicKeyPEM(gateway.Public().Key)
	require.NoError(t, err)
	r.cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		gateway.ID: {Service: "apigw", PublicKey: string(key), PrincipalTypes: []string{"user", "app", "service"}},
	}
}

func (r *writerRig) grpc(t *testing.T) {
	t.Helper()
	r.products = &sourceModels{}
	r.products.version.Store(1)
	srv := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime: 10 * time.Second, PermitWithoutStream: true,
	}))
	iamv1.RegisterInternalServiceServer(srv, &sourceStates{tenant: r.tenant})
	productv1.RegisterInternalServiceServer(srv, r.products)
	devicev1.RegisterInternalServiceServer(srv, &visibleDevices{
		tenant: r.tenant.String(), device: r.device.String(), product: r.product.String(),
	})
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	t.Cleanup(func() { srv.Stop(); assert.NoError(t, <-done) })
	addr := "passthrough:///" + l.Addr().String()
	r.cfg.IAM.Target, r.cfg.Product.Target, r.cfg.Device.Target = addr, addr, addr
}

func (r *writerRig) nats(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	n, err := tcnats.Run(ctx, pkgtest.NATSImage, testcontainers.WithCmd("-js"), pkgtest.NATSReady())
	testcontainers.CleanupContainer(t, n)
	require.NoError(t, err)
	url, err := n.ConnectionString(ctx)
	require.NoError(t, err)
	r.cfg.NATS.Servers = []string{url}
	r.conn, err = mq.Connect(ctx, r.cfg.NATS, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.conn.Close(context.Background())) })
	require.NoError(t, mq.EnsureStreams(ctx, r.conn.JetStream(), requiredStreams(&r.cfg)...))
	r.publish = mq.NewPublisher(r.conn, mq.PublisherOptions{Service: "processor"})
}

func (r *writerRig) td(t *testing.T, opts ...pkgtest.TDengineOption) {
	t.Helper()
	ctx := t.Context()
	node, err := pkgtest.StartTDengine(ctx, opts...)
	require.NoError(t, err)
	r.node = node
	t.Cleanup(func() { assert.NoError(t, node.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{node.Endpoint}
	cfg.User, cfg.Password = pkgtest.TDengineUser, pkgtest.TDenginePassword
	r.admin, err = tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, r.admin.Close()) })
	for _, s := range tdx.DatabaseSpecs() {
		options := tdx.DatabaseOptions{
			Name: s.Name, KeepDays: s.KeepDays,
			DurationDays: s.DurationDays, Replica: 1, CacheModel: tdx.CacheModelBoth, VGroups: 1,
		}
		_, err := r.admin.EnsureDatabase(ctx, options)
		require.NoError(t, err)
	}
	for name, c := range map[string]*tdx.Config{tdx.WriterAccount: &r.cfg.TDengine.Config, tdx.ReaderAccount: &r.cfg.TDReader} {
		c.Endpoints = []string{node.Endpoint}
		c.User, c.Password = name, rand.Text()+"aA1!"
		_, err := r.admin.CreateBusinessAccount(ctx, c.User, c.Password)
		require.NoError(t, err)
	}
}

type runningUnit struct {
	*Handle
	stop        func()
	transitions *tdTransitionLog
}

func (r *writerRig) run(t *testing.T, name string, units ...string) *runningUnit {
	t.Helper()
	cfg := r.cfg
	cfg.Units = units
	cfg.App.InstanceID = name
	if !cfg.Has(conf.UnitWriter) {
		cfg.TDengine.Config = cfg.TDReader
	}
	trace := &tdTransitionLog{}
	h, err := New(t.Context(), &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(trace))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(50 * time.Second):
			t.Error("关闭服务超时")
		}
	})
	t.Cleanup(stop)
	require.Eventually(t, func() bool { return h.AdminAddr() != "" }, 5*time.Second, 20*time.Millisecond)
	return &runningUnit{Handle: h, stop: stop, transitions: trace}
}

func (r *writerRig) ready(t *testing.T) {
	t.Helper()
	for stream, names := range map[string][]string{
		mq.StreamDomain:            {service.DomainTenant, service.DomainTSL},
		mq.EventsStreamNames(1)[0]: {service.WriterTD, service.WriterLatest, service.WriterCommand},
		mq.TraceStreamNames(1)[0]:  {service.WriterTrace},
	} {
		for _, name := range names {
			require.Eventually(t, func() bool {
				_, err := r.conn.JetStream().Consumer(t.Context(), stream, name)
				return err == nil
			}, 25*time.Second, 100*time.Millisecond, "等待 %s/%s 创建", stream, name)
		}
	}
}

func TestDataIntegration(t *testing.T) {
	t.Parallel()
	r := newWriterRig(t)
	first := r.run(t, "writer1", conf.UnitWriter)
	require.Empty(t, first.GRPCAddr())
	r.ready(t)
	api := r.run(t, "query", conf.UnitAPI)
	require.NotEmpty(t, api.GRPCAddr())
	r.ensureModel(t, 1)
	r.properties(t)
	r.fixed(t)
	r.trace(t)
	r.checkAPI(t, api)
	mid, at := idgen.New(), time.Now().UTC().Truncate(time.Millisecond)
	r.command(t, mid, at, 3, 3)
	r.command(t, mid, at, 2, 2, 3)
	second := r.run(t, "writer2", conf.UnitWriter)
	first.stop()
	r.command(t, mid, at, 1, 1, 2, 3)
	r.command(t, mid, at, 4, 1, 2, 3, 4)
	r.lateCommand(t, mid, at)
	r.checkReplays(t, api)
	second.stop()
	r.changedTier(t, api)
	require.Empty(t, r.deadLetters(t))
	r.badPublish(t)
}
