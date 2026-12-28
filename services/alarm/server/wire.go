package server

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/data/migrations"
	"github.com/linxin2429/Starling/services/alarm/internal/observe"
	"github.com/linxin2429/Starling/services/alarm/internal/service"
)

type wiring struct {
	app       *app.App
	cfg       *conf.Config
	in        *infra
	engine    *biz.Engine
	store     *data.Repository
	grpc      *grpcx.Server
	auth      *authz.Authorizer
	publisher *mq.Publisher
	exports   *data.Exports
	repairs   *data.Repairs
	metrics   *observe.Metrics
	starts    []<-chan struct{}
}

func wire(a *app.App, c *conf.Config, in *infra) (*wiring, error) {
	gate, err := c.Rollout.Compile(c.App.Env)
	if err != nil {
		return nil, err
	}
	w := &wiring{app: a, cfg: c, in: in, metrics: observe.New(a.Metrics())}
	if err := w.server(); err != nil {
		return nil, err
	}
	pub := mq.NewPublisher(in.bus, mq.PublisherOptions{Service: conf.Name, IDs: idgen.V7{}})
	w.publisher = pub
	writer := outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: a.Clock(), IDs: idgen.V7{}})
	aud, err := audit.NewRecorder(conf.Name, writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	w.store = &data.Repository{
		App: in.db, Platform: in.platform, Clock: a.Clock(),
		Writer: writer, Audit: aud, Metrics: w.metrics,
	}
	if err := w.store.EnableScanAudit(in.identity); err != nil {
		return nil, err
	}
	w.engine = &biz.Engine{
		Gate: gate, Config: options(c), Clock: a.Clock(), Store: w.store, Peers: in.clients,
		Push: &data.Realtime{Publisher: pub, Metrics: w.metrics}, Notes: data.Notes{Envelope: in.envelope},
	}
	w.exports = &data.Exports{Repo: w.store, Bucket: in.bucket, Verify: w.engine.CheckExport}
	w.exports.Store, err = lro.NewStore(migrations.TaskTable, writer, lro.StoreOptions{
		Service: conf.Name, OnTerminal: w.exports.OnTerminal, AfterTerminal: w.exports.AfterTerminal,
		Publisher: pub, Collections: map[string]string{"export": "alarmExportTasks"}, Clock: a.Clock(),
		Metrics: lro.NewMetrics(a.Metrics()), Logger: a.Logger(),
	})
	if err != nil {
		return nil, err
	}
	w.engine.Exports = w.exports
	w.repairs = &data.Repairs{
		Repo: w.store, Engine: w.engine, Approvals: c.Repairs, Publish: pub.PublishMsgs,
		Missing: func(ctx context.Context, a biz.Repair) error {
			return data.MissingMessage(ctx,
				in.bus.JetStream(), a)
		},
	}
	w.engine.Repairs = w.repairs
	pager, err := pagination.NewPager(c.Pagination.Key, c.Pagination.PreviousKey)
	if err != nil {
		return nil, err
	}
	handler := &service.Server{Engine: w.engine, Pager: pager, Metrics: w.metrics, SignalBytes: c.Signal.MaxBytes}
	handler.Register(w.grpc.GRPC())
	return w, nil
}

func options(c *conf.Config) biz.Config {
	q, s := c.Quota, c.Signal
	return biz.Config{
		Publish: c.Features.Publish, Notify: c.Features.Notify, Export: c.Features.Export,
		PolicyLimit: q.Policies, OverrideLimit: q.OverridesPerPolicy, GapLimit: s.MaxGapPerKey,
		WaitingLimit:  s.MaxWaitingPerTenant,
		Storm:         biz.Storm{Window: c.Storm.Window, Threshold: c.Storm.Threshold, MaxMembers: c.Storm.MaxMembers},
		ActiveExports: q.ActiveExports, DailyExports: q.ExportsPerDay, MaxRows: c.Export.MaxRows,
		Lease: c.Worker.Lease, ClaimSize: c.Worker.ClaimSize, GapTimeout: s.ReconcileAfter, ManualAfter: s.ManualAfter,
		OverdueGrace: c.Timer.OverdueGrace, Retention: time.Duration(c.Retention.Records) * 24 * time.Hour,
	}
}

func (w *wiring) server() error {
	c, a := w.cfg, w.app
	keys, policies, err := authn.NewVerifierKeys(c.PrincipalToken.Keys)
	if err != nil {
		return err
	}
	verifier, err := authn.NewPrincipalTokenVerifier(c.PrincipalToken.PrincipalTokenConfig, keys,
		a.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return fmt.Errorf("alarm: 验证器: %w", err)
	}
	m, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return err
	}
	w.auth = authz.New(w.in.iam, authz.WithStrictServiceScopes(), authz.WithMetrics(m), authz.WithClock(a.Clock()))
	desc := v1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, method := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+method.MethodName)
	}
	callers, err := authz.NewCallerAuthorizer(w.auth, c.Internal.Callers, methods, w.metrics.InternalCall)
	if err != nil {
		return fmt.Errorf("alarm: internal.callers: %w", err)
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	authn.RegisterMessages(messages)
	gates := newRPCBudget()
	w.grpc, err = grpcx.NewServer(c.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier,
		Authorizer: callers, Catalog: messages, Domain: "alarm.iot", TrustedClientInfoIssuers: []string{"apigw"},
	}, grpc.ChainUnaryInterceptor(gates.authorized))
	return err
}

type rpcBudget struct {
	signals, general chan struct{}
	mu               sync.Mutex
	reports, writes  map[string]int
}

func newRPCBudget() *rpcBudget {
	return &rpcBudget{
		signals: make(chan struct{}, 12), general: make(chan struct{}, 4),
		reports: map[string]int{}, writes: map[string]int{},
	}
}

func (b *rpcBudget) reserve(used map[string]int, tenant string, delta, limit int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if delta > 0 && used[tenant] >= limit {
		return false
	}
	used[tenant] += delta
	if used[tenant] == 0 {
		delete(used, tenant)
	}
	return true
}

func (b *rpcBudget) authorized(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler,
) (any, error) {
	gate := b.general
	switch info.FullMethod {
	case v1.InternalService_ApplySignal_FullMethodName:
		in, ok := req.(*v1.ApplySignalRequest)
		if !ok || !b.reserve(b.writes, in.GetTenantId(), 1, 8) {
			return nil, errorx.ResourceExhausted(errorx.ReasonRateLimited, "租户信号并发超限")
		}
		defer b.reserve(b.writes, in.GetTenantId(), -1, 8)
		gate = b.signals
		call, span := otel.Tracer("alarm").Start(ctx, "alarm.apply_signal")
		defer span.End()
		ctx = call
	case v1.AlarmService_GetAlarmStatistics_FullMethodName:
		p, ok := principal.From(ctx)
		if !ok || !b.reserve(b.reports, p.TenantID, 1, 2) {
			return nil, errorx.ResourceExhausted(errorx.ReasonRateLimited, "统计并发超限")
		}
		defer b.reserve(b.reports, p.TenantID, -1, 2)
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
	}
	select {
	case gate <- struct{}{}:
		defer func() { <-gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return next(ctx, req)
}
