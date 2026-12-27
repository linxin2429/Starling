package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/topic"
)

//go:generate mockgen -source=debug_ports.go -destination=mock/mock_debug.go -package=mock

// DebugDeviceReader 读取调用方可见的设备，复用 DeviceUsecase.Get 的租户与数据范围检查。
type DebugDeviceReader interface {
	Get(ctx context.Context, tenantID, id uuid.UUID) (*Device, error)
}

// TopicClasses 提供设备所属产品的自定义 Topic 类。产品不存在时返回 ErrProductNotInCatalog。
type TopicClasses interface {
	// Classes 从产品配置缓存读取，系统 Topic 也须先核实产品。
	Classes(ctx context.Context, device *Device) ([]topic.Class, error)
	// RecheckClasses 只在本设备自定义 Topic 没有发布权限时调用一次，回源频率由缓存限制。
	RecheckClasses(ctx context.Context, device *Device) ([]topic.Class, bool, error)
}

// PublishUplink 发布一条已校验的模拟上行并等待 PubAck。无确认返回带 mid 的 TIMEOUT，明确拒绝返回 UNAVAILABLE。
type PublishUplink func(ctx context.Context) error

// UplinkInjector 组装并校验模拟上行信封。准备阶段不能发布，调用方在审计提交后才执行发布函数。
type UplinkInjector interface {
	Prepare(device *Device, mid uuid.UUID, name string, payload []byte) (PublishUplink, error)
}
