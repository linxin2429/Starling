package server

import (
	"context"

	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/data"
	"github.com/linxin2429/Starling/services/notify/internal/service"
)

func (i *infrastructure) wire(ctx context.Context, a *app.App, cfg *conf.Config) (*grpcx.Server, error) {
	ids := idgen.V7{}
	store, err := data.New(i.business, i.platform, i.envelope, a.Clock(), ids, cfg.App.InstanceID)
	if err != nil {
		return nil, err
	}
	a.OnStop("notify-scans", store.CloseScans)
	store.SetMetrics(i.metrics)
	key, err := store.LoadPrivacyKey(ctx, cfg.PIIHMACKey, cfg.PIIHMACPreviousKey)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	signals := data.Signals{Publisher: i.publisher}
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	if err != nil {
		return nil, err
	}
	system := biz.New(store, i.authority, a.Clock(), ids, key, signals, i.metrics, cfg.Egress.PolicyRevision, gate)
	jobs, err := newDelivery(i.business, i.platform, i.envelope, a.Clock(), ids, key,
		system, i.metrics, cfg.Delivery, gate, cfg.App.InstanceID)
	if err != nil {
		return nil, err
	}
	a.OnStop("notify-dispatch-scans", jobs.Worker.CloseScans)
	system.SetQueue(jobs.Queue)
	store.SetPurge(jobs.Purge)
	api, err := service.New(system, a.Clock(), cfg.Pagination.Key, cfg.Pagination.PreviousKey)
	if err != nil {
		return nil, err
	}
	gs, err := i.transport(a, cfg)
	if err != nil {
		return nil, err
	}
	register(gs.GRPC(), api, service.NewInternal(system, jobs.Server))
	relay, err := outbox.NewRelay(i.business.Gorm(), i.publisher, i.elector, conf.Name, cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(i.conn.Metrics()))
	if err != nil {
		return nil, err
	}
	consumers, err := newInputs(i.conn, i.business, api.ConsumerSpecs(), a.Clock())
	if err != nil {
		return nil, err
	}
	a.Health().Register(consumers)
	a.Add(relay, consumers, jobs.Worker, newWorker(a, system, cfg.Worker), maintenance(a, system, i.elector))
	return gs, nil
}

func register(gs grpc.ServiceRegistrar, n *service.API, internal *service.Internal) {
	v1.RegisterChannelServiceServer(gs, n)
	v1.RegisterTemplateServiceServer(gs, n)
	v1.RegisterRouteServiceServer(gs, n)
	v1.RegisterContactServiceServer(gs, n)
	v1.RegisterAnnouncementServiceServer(gs, n)
	v1.RegisterPreferenceServiceServer(gs, n)
	v1.RegisterInboxServiceServer(gs, n)
	v1.RegisterMyAnnouncementServiceServer(gs, n)
	v1.RegisterNotificationServiceServer(gs, n)
	v1.RegisterInternalServiceServer(gs, internal)
}

func (i *infrastructure) transport(a *app.App, cfg *conf.Config) (*grpcx.Server, error) {
	keys, policy, err := authn.NewVerifierKeys(cfg.PrincipalToken.Keys)
	if err != nil {
		return nil, err
	}
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, keys, a.Clock(),
		authn.WithKeyPolicies(policy))
	if err != nil {
		return nil, err
	}
	metrics, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	users := authz.New(i.authority.IAM, authz.WithStrictServiceScopes(), authz.
		WithMetrics(metrics), authz.WithClock(a.Clock()))
	desc := v1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, m := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+m.MethodName)
	}
	az, err := authz.NewCallerAuthorizer(users, cfg.Internal.Callers, methods, i.metrics.InternalCall)
	if err != nil {
		return nil, err
	}
	handlers := []iamclient.Handler{iamclient.NewPermissionHandler(users, nil, 0)}
	for _, h := range i.authority.Grants.Handlers() {
		// 通知审批只接受直接用户，服务身份固定；这里不订阅 APP 变动。
		if h.Subject() != iamclient.SubjectAppChanged {
			handlers = append(handlers, h)
		}
	}
	broadcast, err := iamclient.NewBroadcast(i.conn, a.Logger(), handlers, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}
	a.Add(broadcast)
	catalog := errorx.NewCatalog()
	authn.RegisterMessages(catalog)
	service.RegisterMessages(catalog)
	return grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier,
		Authorizer: az, Catalog: catalog,
		Domain: conf.Name + ".iot", TrustedClientInfoIssuers: cfg.PrincipalToken.TrustedClientInfoIssuers,
	}, grpc.ChainUnaryInterceptor(dispatchTrace))
}
