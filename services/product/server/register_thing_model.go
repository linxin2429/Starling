package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// registerThingModel 装配物模型服务 ThingModelService（草稿、试算、发布、回溯、导入、版本与导出，设计第 5.4、5.5、6.2 节），
// 并注册 tsl.published 的载荷编码（tsl.Ledger → StorageSchema）与物模型审计值（摘要）的编码。
func registerThingModel(w *wireCtx) ([]app.Component, error) {
	q := w.cfg.Quota
	uc := biz.NewThingModelUsecase(biz.ThingModelDeps{
		Tx: w.tx, Events: w.events, Auditor: w.auditor, Clock: w.clock, IDs: w.ids,
		Products: data.NewProductRepo(w.data), ThingModels: data.NewThingModelRepo(w.data),
		Usage: data.NewUsageRepo(w.data, w.metrics), Schemas: service.StorageSchemaSizer{},
		Compute: w.tslCompute, Publish: w.tslPublish, Metrics: w.metrics,
		Quota: biz.Quota{
			ProductsPerTenant: q.ProductsPerTenant, TSLBytesPerTenant: q.TSLBytesPerTenant,
			ThingModelVersionsPerProduct: q.ThingModelVersionsPerProduct,
		},
		TextExtThreshold: w.cfg.TSL.TextExtThreshold,
	})
	service.RegisterThingModelEvents(w.eventCodec)
	service.RegisterThingModelAudit(w.auditCodec)
	productv1.RegisterThingModelServiceServer(w.grpc.GRPC(), service.NewThingModelService(uc, w.pager))
	return nil, nil
}
