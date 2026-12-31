package server

import (
	"context"
	"fmt"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/data"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
	"github.com/linxin2429/Starling/services/rule/internal/service"
)

func (w *wiring) assemble(ctx context.Context) error {
	if err := w.rpc(); err != nil {
		return err
	}
	if err := w.domain(); err != nil {
		return err
	}
	if err := wireWorkflow(ctx, w); err != nil {
		return err
	}
	w.catalog.Attach(w.workflow)
	if err := wireSink(ctx, w); err != nil {
		return err
	}
	if err := wireSubscription(ctx, w); err != nil {
		return err
	}
	w.access.Sink = w.sinkTargets.Lookup
	w.access.Subscription = w.subscriptionTargets.Lookup
	c := w.cfg.Pagination
	pager, err := pagination.NewPager(c.Key, c.PreviousKey, pagination.WithPageSizeLimits(50, 100))
	if err != nil {
		return err
	}
	svc := &service.Service{
		Catalog: w.catalog, Runtime: w.workflow, Pages: w.pager, Cursor: pager.Codec(), Archive: w.dataAPI,
		Auth: w.auth, Sink: w.authorizer, Clock: w.app.Clock(), Callbacks: make(chan struct{}, 32),
		Limits: ratelimit.NewValkey(w.cache, ratelimit.WithKeyPrefix("iot:rl:rule:")),
	}
	rulev1.RegisterRuleServiceServer(w.grpc.GRPC(), svc)
	rulev1.RegisterInternalServiceServer(w.grpc.GRPC(), svc)
	return nil
}

func (w *wiring) terminal(ctx context.Context, tx *gorm.DB, t *lro.Task, to lro.State) error {
	switch t.Kind {
	case "publish":
		return w.store.PublishTerminal(ctx, tx, t, to)
	case "recompute":
		return w.recomputeTerminal(ctx, tx, t, to)
	default:
		return fmt.Errorf("rule: 未登记的任务类型 %q", t.Kind)
	}
}

func (w *wiring) domain() error {
	a, c := w.app, w.cfg
	recorder, err := audit.NewRecorder(conf.Name, w.outbox, audit.WithClock(a.Clock()))
	if err != nil {
		return err
	}
	w.tasks, err = lro.NewStore("rule_task", w.outbox, lro.StoreOptions{
		Service:     conf.Name,
		Clock:       a.Clock(),
		IDs:         idgen.V7{},
		Metrics:     lro.NewMetrics(a.Metrics()),
		Logger:      a.Logger(),
		OnTerminal:  w.terminal,
		NotifyTask:  func(t *lro.Task) bool { return strings.HasPrefix(t.CreatedBy, "user:") },
		Publisher:   w.publisher,
		Collections: map[string]string{"publish": "rulePublishTasks", "recompute": "ruleRecomputeTasks"},
	})
	if err != nil {
		return err
	}
	w.tenantSources, err = tenantlist.New(w.db, w.platform, recorder, w.identity)
	if err != nil {
		return err
	}
	a.OnStop("rule-tenant-discovery", w.tenantSources.Close)
	w.store = &data.Store{
		DB:        w.db,
		Directory: &w.tenantSources.Catalog,
		Envelope:  w.env,
		Records:   recorder,
		Jobs:      w.tasks,
		Clock:     a.Clock(),
	}
	commands, err := c.RuleCommandTargets.Compile()
	if err != nil {
		return err
	}
	w.access = &data.Access{
		Leases: w.leases, Quotas: w.quotas, Scope: w.device, Devices: w.devices, Products: w.product, Cache: w.products,
		Commands: commands, Notifications: w.notify, Alarms: w.alarm, Scripts: w.script,
	}
	w.catalog = catalog.NewWithRuntime(w.store, w.access, a.Clock(), w.identity, w.metrics,
		ruleengine.Runtime{Advanced: c.AdvancedRules})
	w.catalog.SetRollout(w.internal, w.external)
	return nil
}

func (w *wiring) rpc() error {
	c, a := w.cfg, w.app
	keys, policies, err := authn.NewVerifierKeys(c.PrincipalToken.Keys)
	if err != nil {
		return err
	}
	verifier, err := authn.NewPrincipalTokenVerifier(
		c.PrincipalToken.PrincipalTokenConfig,
		keys,
		a.Clock(),
		authn.WithKeyPolicies(policies),
	)
	if err != nil {
		return fmt.Errorf("rule: 校验入站令牌: %w", err)
	}
	metrics, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return err
	}
	w.auth = authz.New(w.iam, authz.WithStrictServiceScopes(), authz.WithMetrics(metrics), authz.WithClock(a.Clock()))
	callers, err := w.callers()
	if err != nil {
		return err
	}
	w.messages = errorx.NewCatalog()
	authn.RegisterMessages(w.messages)
	service.RegisterMessages(w.messages)
	w.grpc, err = grpcx.NewServer(c.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier,
		Authorizer: callers, Catalog: w.messages, Domain: conf.Name + ".iot",
		TrustedClientInfoIssuers: c.PrincipalToken.TrustedClientInfoIssuers,
	})
	if err != nil {
		return fmt.Errorf("rule: 创建 gRPC 服务端: %w", err)
	}
	w.pager, err = pagination.NewPager(c.Pagination.Key, c.Pagination.PreviousKey)
	return err
}

func (w *wiring) callers() (*authz.CallerAuthorizer, error) {
	desc := &rulev1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, m := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+m.MethodName)
	}
	count := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "iot_rule_internal_calls_total", Help: "规则内部方法的授权结果。",
	}, []string{"caller", "method", "result"})
	if err := w.app.Metrics().Register(count); err != nil {
		return nil, err
	}
	az, err := authz.NewCallerAuthorizer(w.auth, w.cfg.Internal.Callers, methods, func(caller, method, result string) {
		count.WithLabelValues(caller, method, result).Inc()
	})
	if err != nil {
		return nil, err
	}
	for caller, method := range az.Series() {
		count.WithLabelValues(caller, method, "denied")
	}
	return az, nil
}
