package server

import (
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// registerInternal 注册 InternalService（各子领域钩子已为它补充依赖之后调用）。
func registerInternal(w *wireCtx) {
	service.RegisterRecipientAudit(w.auditCodec)
	reader := data.NewGrantRepo(w.data)
	resolver := biz.NewRecipientResolver(w.tx, w.tenants, reader, w.sealer, w.auditor)
	w.internal.SetRecipients(resolver, int(w.cfg.DB.MaxConns)/4)
	w.internal.SetGrants(biz.NewGrantReviewer(biz.GrantReviewDeps{
		Tx: w.tx, Tenants: w.tenants, Settings: data.NewVersionRepo(w.data), Reader: reader,
		Composer: biz.NewDataScopeComposer(w.infra.metrics), Catalog: w.catalog, Features: w.features, Clock: w.clock,
	}), w.infra.metrics, int(w.cfg.DB.MaxConns)/2)
	iamv1.RegisterInternalServiceServer(w.grpc.GRPC(), w.internal)
}
