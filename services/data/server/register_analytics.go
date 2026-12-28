package server

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/archive"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/data/stage"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

func (w *wiring) internalAuthorizer() (*authz.CallerAuthorizer, error) {
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "iot_data_internal_calls_total",
		Help: "data 内部服务方法的调用方鉴权判定次数。",
	}, []string{"caller", "method", "result"})
	if err := w.app.Metrics().Register(counter); err != nil {
		return nil, fmt.Errorf("data: 注册内部调用指标: %w", err)
	}
	methods := []string{
		datav1.InternalService_QueryRuleAggregate_FullMethodName,
		datav1.InternalService_ListRuleExecutionRecords_FullMethodName,
		datav1.InternalService_BatchCheckRuleExecutionRecords_FullMethodName,
	}
	az, err := authz.NewCallerAuthorizer(w.authorizer, w.cfg.Internal.Callers, methods, func(caller, method,
		result string,
	) {
		counter.WithLabelValues(caller, method, result).Inc()
	})
	if err != nil {
		return nil, fmt.Errorf("data: 内部调用方权限: %w", err)
	}
	for caller, method := range az.Series() {
		counter.WithLabelValues(caller, method, authz.CallDenied).Add(0)
	}
	return az, nil
}

func (w *wiring) registerAnalytics(base *service.QueryService, q *query.Service) error {
	if err := w.openObjects(); err != nil {
		return err
	}
	if w.am == nil {
		w.am = newAnalyticsMetrics(w.app.Metrics())
	}
	w.access = grant.Service{
		IAM: client.Grants{Client: w.iam, Leases: w.leases}, Visibility: q.Visibility,
		Observe: w.am.Grant,
	}
	reader := w.queries()
	w.analytics = &analytics.Service{
		Query: q, Source: w.source, Proofs: w.evidence, Store: reader,
		Scanned: w.am.Scanned,
	}
	w.control = &pg.Control{
		Evidence: w.evidence, Audit: w.audit, Platform: w.platform, Instance: w.identity,
		MaxPolicies: w.cfg.Rollup.MaxPolicies, MaxSeries: w.cfg.Rollup.MaxSeries,
	}
	w.rollups = rollup.Reader{Query: q, Pointers: w.control, Store: reader, Integrity: w.am.RollupIntegrity}
	pager, err := pagination.NewPager(w.cfg.Pagination.Key, w.cfg.Pagination.PreviousKey)
	if err != nil {
		return err
	}
	catalog := client.DeviceCatalog{Configs: w.products, Schemas: w.schemas}
	policies := &service.RollupPolicyService{Policies: rollup.Policies{
		Internal: w.rollout.Internal,
		Access:   w.access, Products: catalog,
		Store: w.control,
	}, Pager: pager}
	public := &service.AnalysisService{Base: base, Analytics: w.analytics, Access: w.access, Rollups: w.rollups}
	records := archive.Service{
		Query: q, Store: reader, Proof: w.control.ArchiveProof,
		Observe: w.am.ArchiveCheck, Scanned: w.am.Scanned,
	}
	internal, err := service.NewInternalService(base, records)
	if err != nil {
		return err
	}
	objects := stage.Aggregates{}
	if w.bucket != nil {
		objects.Bucket = w.bucket
	}
	internal.Aggregate = &ruleagg.Service{
		Query: q, Evidence: w.evidence, Ledger: pg.AggregateLedger{Evidence: w.evidence},
		Stage: objects, Store: reader, Observe: w.am.AggregatePart, Scanned: w.am.Scanned,
	}
	datav1.RegisterRollupPolicyServiceServer(w.grpc.GRPC(), policies)
	datav1.RegisterAnalysisServiceServer(w.grpc.GRPC(), public)
	datav1.RegisterInternalServiceServer(w.grpc.GRPC(), internal)
	return nil
}
