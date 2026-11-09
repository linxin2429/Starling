package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
)

// registerApp 装配 AppService（T1 桩：注册 Unimplemented 服务，所有方法返回 UNIMPLEMENTED；由对应的实现任务替换）。
func registerApp(w *wireCtx) ([]app.Component, error) {
	iamv1.RegisterAppServiceServer(w.grpc.GRPC(), iamv1.UnimplementedAppServiceServer{})
	return nil, nil
}
