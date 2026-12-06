package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// registerCategory 装配品类服务 CategoryService（平台级两级树与标准模板，设计 D3），并注册品类的审计值编码。
func registerCategory(w *wireCtx) ([]app.Component, error) {
	uc := biz.NewCategoryUsecase(biz.CategoryDeps{
		Tx: w.tx, Auditor: w.auditor, Categories: data.NewCategoryRepo(w.data),
	})
	service.RegisterCategoryAudit(w.auditCodec)
	productv1.RegisterCategoryServiceServer(w.grpc.GRPC(), service.NewCategoryService(uc, w.pager))
	return nil, nil
}
