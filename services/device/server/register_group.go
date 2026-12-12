package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerGroup 装配分组服务 DeviceGroupService（T4 替换本桩，设计第 5.6 节）。
// 桩注册 UnimplementedDeviceGroupServiceServer：鉴权照常生效，通过鉴权的调用返回 UNIMPLEMENTED。
func registerGroup(w *wireCtx) ([]app.Component, error) {
	devicev1.RegisterDeviceGroupServiceServer(w.grpc.GRPC(), devicev1.UnimplementedDeviceGroupServiceServer{})
	return nil, nil
}
