package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
)

// registerTask 装配导入导出任务服务 DeviceImportTaskService 与 DeviceExportTaskService（T5 替换本桩：lro.Store 与终态钩子、
// 两个任务执行者与任务清理组件经返回值加入 app，设计第 6.8～6.10 节）。桩注册两个 Unimplemented*Server，不创建 consumer
// 与清理组件（避免桩处理函数丢消息或把消息送进 DLQ）。
func registerTask(w *wireCtx) ([]app.Component, error) {
	devicev1.RegisterDeviceImportTaskServiceServer(w.grpc.GRPC(), devicev1.UnimplementedDeviceImportTaskServiceServer{})
	devicev1.RegisterDeviceExportTaskServiceServer(w.grpc.GRPC(), devicev1.UnimplementedDeviceExportTaskServiceServer{})
	return nil, nil
}
