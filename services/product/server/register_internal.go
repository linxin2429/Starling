package server

import (
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerInternal 装配内部接口 InternalService（T5 替换为真实实现）：T1 桩，全部方法经调用方白名单鉴权后返回 UNIMPLEMENTED。
// 鉴权器预置拒绝序列使用的内部方法全名取自 InternalService_ServiceDesc（authorizer.go 的 internalMethods）。
func registerInternal(w *wireCtx) ([]app.Component, error) {
	productv1.RegisterInternalServiceServer(w.grpc.GRPC(), productv1.UnimplementedInternalServiceServer{})
	return nil, nil
}
