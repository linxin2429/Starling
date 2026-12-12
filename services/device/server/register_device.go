package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerDevice 装配设备服务 DeviceService（T2 替换本桩：设备、凭证、DSL 列表，设计第 6.1～6.4 节）。
// 桩注册 UnimplementedDeviceServiceServer：鉴权照常生效，通过鉴权的调用返回 UNIMPLEMENTED。
func registerDevice(w *wireCtx) ([]app.Component, error) {
	devicev1.RegisterDeviceServiceServer(w.grpc.GRPC(), devicev1.UnimplementedDeviceServiceServer{})
	return nil, nil
}
