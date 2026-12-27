package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// registerInternal 装配内部接口 InternalService（设计第 6.3、6.4、9.2 节，ADR-0033）：下游以服务身份读取已发布配置、
// 物模型与存储 schema，以及校验动态注册签名。调用方白名单由 authorizer.go 的鉴权器按 internal.callers 判定并计数。
func registerInternal(w *wireCtx) ([]app.Component, error) {
	secrets, err := data.NewProductSecrets(w.envelope)
	if err != nil {
		return nil, err
	}
	uc := biz.NewInternalUsecase(biz.InternalDeps{
		Tx: w.tx, Routes: data.NewRouteReader(w.data), Products: data.NewProductRepo(w.data),
		TopicClasses: data.NewTopicClassRepo(w.data), ThingModels: data.NewThingModelRepo(w.data), Secrets: secrets,
		Scripts: data.NewScriptRepo(w.data), Metrics: w.metrics,
	})
	productv1.RegisterInternalServiceServer(w.grpc.GRPC(), service.NewInternalService(uc))
	return nil, nil
}
