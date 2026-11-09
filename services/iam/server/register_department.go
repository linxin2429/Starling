package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
)

// registerDepartment 装配 DepartmentService（T1 桩：注册 Unimplemented 服务，所有方法返回 UNIMPLEMENTED；由对应的实现任务替换）。
func registerDepartment(w *wireCtx) ([]app.Component, error) {
	iamv1.RegisterDepartmentServiceServer(w.grpc.GRPC(), iamv1.UnimplementedDepartmentServiceServer{})
	return nil, nil
}
