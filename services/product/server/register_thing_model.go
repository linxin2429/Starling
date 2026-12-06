package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerThingModel 装配物模型服务 ThingModelService（T3 替换为真实实现）：T1 桩，全部方法经鉴权后返回 UNIMPLEMENTED。
func registerThingModel(w *wireCtx) ([]app.Component, error) {
	productv1.RegisterThingModelServiceServer(w.grpc.GRPC(), productv1.UnimplementedThingModelServiceServer{})
	return nil, nil
}
