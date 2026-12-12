package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// registerInternal 装配内部接口 InternalService（设计第 6.5、6.7、6.11、6.12 节）：T2 的 CountProductDevices 使用内部池
// （internalTx，点查询与北向查询、消费者隔离）；T6 追加认证上下文、设备集合与设备身份的依赖。调用方白名单由 authorizer.go
// 的鉴权器按 internal.callers 判定并计数。
func registerInternal(w *wireCtx) ([]app.Component, error) {
	count := biz.NewInternalCountUsecase(biz.InternalCountDeps{
		Tx: w.internalTx, Counter: data.NewProductDeviceCounter(w.internalData),
	})
	devicev1.RegisterInternalServiceServer(w.grpc.GRPC(), service.NewInternalService(count))
	return nil, nil
}
