package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerProduct 装配产品服务 ProductService（T2 替换为真实实现）：T1 桩，全部方法经鉴权后返回 UNIMPLEMENTED。
func registerProduct(w *wireCtx) ([]app.Component, error) {
	productv1.RegisterProductServiceServer(w.grpc.GRPC(), productv1.UnimplementedProductServiceServer{})
	return nil, nil
}
