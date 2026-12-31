package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/command/conf"
	"github.com/linxin2429/Starling/services/command/internal/biz"
	"github.com/linxin2429/Starling/services/command/internal/data"
	"github.com/linxin2429/Starling/services/command/internal/data/migrations"
	"github.com/linxin2429/Starling/services/command/internal/service"
)

type wiring struct {
	leases        *iamclient.GrantLeases
	app           *app.App
	cfg           *conf.Config
	infra         *infra
	grpc          *grpcx.Server
	devices       *data.Devices
	publisher     *mq.Publisher
	repository    *data.Repository
	queue         *data.Queue
	partman       *db.Partman
	use           *biz.UseCase
	consumers     *service.Consumers
	replies       *mq.Consumer
	subscriptions []<-chan struct{}
}

func wire(a *app.App, cfg *conf.Config, in *infra) (*wiring, error) {
	w := &wiring{app: a, cfg: cfg, infra: in}
	auth, err := w.server()
	if err != nil {
		return nil, err
	}
	w.devices, err = data.NewDevices(in.devices, auth, a.Metrics(), a.Clock())
	if err != nil {
		return nil, err
	}
	a.OnStop("device-cache", w.devices.Close)
	pools := data.Pools{
		App: in.db, Query: in.query, Platform: in.platform,
		StatementTimeout: cfg.Query.StatementTimeout,
	}
	ids := idgen.V7{}
	w.publisher = mq.NewPublisher(in.nats, mq.PublisherOptions{Service: conf.Name, IDs: ids})
	writer := outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: a.Clock(), IDs: ids})
	events, err := data.NewEvents(writer, w.publisher, cfg.Partitions(), a.Clock(), ids, in.metrics)
	if err != nil {
		return nil, err
	}
	w.repository = data.NewRepository(pools, a.Clock(), ids, events)
	w.queue = data.NewQueue(in.cache, a.Clock(), cfg.Broadcast.Rate)
	breaker := cfg.Scheduler.Breaker
	models := productclient.CompiledOptions{
		MaxEntries: cfg.ProductCache.CompiledMaxEntries, MaxBytes: cfg.ProductCache.CompiledMaxBytes,
	}
	targets, err := cfg.RuleCommandTargets.Compile()
	if err != nil {
		return nil, err
	}
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	if err != nil {
		return nil, err
	}
	w.leases = iamclient.NewGrantLeases(in.iam, a.Clock())
	w.use = biz.New(biz.Dependencies{
		RuleExternal: gate.External,
		Targets:      targets, Rules: data.NewRuleAuthority(in.devices, in.rules, w.leases),
		Store: w.repository, Queue: w.queue, Devices: w.devices,
		Products: data.NewProducts(in.productSource, in.products, models),
		Sessions: data.NewSessions(in.cache, a.Clock()), Encoder: data.NewEncoder(in.scripts),
		Outbound:  data.NewDownlink(in.nats, a.Clock(), a.Logger()),
		Scheduler: data.NewScheduler(in.scheduler, breaker.Failures, breaker.Timeout),
		Metrics:   in.metrics, Clock: a.Clock(), IDs: ids,
	}, options(cfg))
	a.OnStop("command-dispatch", func(context.Context) error { w.use.Wait(); return nil })
	pager, err := pagination.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey)
	if err != nil {
		return nil, err
	}
	handlers := service.New(w.use, pager.Codec())
	commandv1.RegisterInternalServiceServer(w.grpc.GRPC(), handlers)
	commandv1.RegisterCommandServiceServer(w.grpc.GRPC(), handlers)
	commandv1.RegisterBroadcastServiceServer(w.grpc.GRPC(), handlers)
	commandv1.RegisterCommandScriptCircuitServiceServer(w.grpc.GRPC(), handlers)
	w.consumers = service.NewConsumers(w.use, events, in.metrics)
	roles := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole}
	specs := migrations.PartitionSpecs(roles, cfg.Retention, cfg.Jobs.Retention, in.platform)
	w.partman, err = db.NewPartman(in.migrator, specs, db.WithPartmanClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	if err := w.partman.Register(a.Metrics()); err != nil {
		return nil, err
	}
	return w, nil
}

func options(c *conf.Config) biz.Options {
	return biz.Options{
		DispatchTTL: c.Grant.DispatchTTL, RuleRetention: c.RuleAction.Retention,
		DefaultTimeout: c.Sync.DefaultTimeout, DefaultTTL: c.Async.DefaultTTL, Retention: c.Retention,
		MaxSync: c.Sync.MaxInflight, MaxSyncPerTenant: c.Sync.MaxInflightPerTenant,
		MaxListsPerTenant: c.Query.ConcurrencyPerTenant, QueueCapacity: c.Queue.MaxLength,
		ResendBatch: c.Resend.Batch, ResendDelay: c.Resend.Delay, ResendInterval: c.Resend.Interval,
		MaxAttempts: c.Finalize.MaxAttempts,
	}
}

func (w *wiring) server() (*authz.Authorizer, error) {
	cfg, a := w.cfg, w.app
	keys, policies, err := authn.NewVerifierKeys(cfg.PrincipalToken.Keys)
	if err != nil {
		return nil, err
	}
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, keys,
		a.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return nil, fmt.Errorf("command: 创建内部令牌校验器: %w", err)
	}
	metrics, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	az := authz.New(w.infra.iam, authz.WithStrictServiceScopes(), authz.WithMetrics(metrics),
		authz.WithClock(a.Clock()))
	methods := []string{
		commandv1.InternalService_IssueRuleCommand_FullMethodName,
		commandv1.InternalService_GetRuleCommand_FullMethodName,
	}
	callers, err := authz.NewCallerAuthorizer(az, cfg.Internal.Callers, methods, w.infra.metrics.InternalCall)
	if err != nil {
		return nil, fmt.Errorf("command: internal.callers: %w", err)
	}
	for caller, method := range callers.Series() {
		w.infra.metrics.InitInternalCallDenial(caller, method)
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	authn.RegisterMessages(messages)
	w.grpc, err = grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier,
		Authorizer: callers, Catalog: messages, Domain: conf.Name + ".iot",
		TrustedClientInfoIssuers: cfg.PrincipalToken.TrustedClientInfoIssuers,
	}, grpc.ChainUnaryInterceptor(traceRPC))
	if err != nil {
		return nil, fmt.Errorf("command: 创建 gRPC 服务端: %w", err)
	}
	return az, nil
}
