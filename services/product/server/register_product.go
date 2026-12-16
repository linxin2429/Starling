package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// registerProduct 装配产品服务 ProductService（产品、配置、状态机、复制、删除与密钥，设计第 5.2、6.1、6.5、6.6 节），
// 并注册产品的审计值编码。删除前由 device 核实产品下的设备数（D13）。
func registerProduct(w *wireCtx) ([]app.Component, error) {
	secrets, err := data.NewProductSecrets(w.envelope)
	if err != nil {
		return nil, err
	}
	q := w.cfg.Quota
	uc := biz.NewProductUsecase(biz.ProductDeps{
		Tx: w.tx, Events: w.events, Auditor: w.auditor, Clock: w.clock, IDs: w.ids,
		Products: data.NewProductRepo(w.data), Routes: data.NewRouteRepo(w.data, w.metrics),
		Init: data.NewProductInitRepo(w.data), Usage: data.NewUsageRepo(w.data, w.metrics),
		Categories: data.NewCategoryRepo(w.data), Secrets: secrets,
		Devices: data.NewDeviceCounter(w.infra.device, w.cfg.Device.Timeout),
		Metrics: w.metrics,
		Quota: biz.Quota{
			ProductsPerTenant: q.ProductsPerTenant, TSLBytesPerTenant: q.TSLBytesPerTenant,
			ThingModelVersionsPerProduct: q.ThingModelVersionsPerProduct,
		},
	})
	service.RegisterProductAudit(w.auditCodec)
	productv1.RegisterProductServiceServer(w.grpc.GRPC(), service.NewProductService(uc, w.pager))
	return nil, nil
}
