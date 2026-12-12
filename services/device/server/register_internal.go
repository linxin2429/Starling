package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerInternal 装配内部接口 InternalService（T2 替换本桩并实现 CountProductDevices，T6 追加认证上下文、设备集合与
// 设备身份，设计第 6.5、6.7、6.11、6.12 节）。调用方白名单由 authorizer.go 的鉴权器按 internal.callers 判定并计数。
// 桩注册 UnimplementedInternalServiceServer。
func registerInternal(w *wireCtx) ([]app.Component, error) {
	devicev1.RegisterInternalServiceServer(w.grpc.GRPC(), devicev1.UnimplementedInternalServiceServer{})
	return nil, nil
}
