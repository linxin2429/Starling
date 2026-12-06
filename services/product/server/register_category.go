package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerCategory 装配品类服务 CategoryService（T2 替换为真实实现）：T1 桩，全部方法经鉴权后返回 UNIMPLEMENTED。
func registerCategory(w *wireCtx) ([]app.Component, error) {
	productv1.RegisterCategoryServiceServer(w.grpc.GRPC(), productv1.UnimplementedCategoryServiceServer{})
	return nil, nil
}
