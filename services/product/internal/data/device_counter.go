package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// noDeviceService 实现 biz.DeviceCounter 的过渡实现（设计 D13、第 6.5 节）：仓库中尚无 device 服务，平台中不存在设备，
// 恒返回 0。device 首个实现任务在同一提交中把它替换为 device 内部接口的客户端（以 SERVICE(product) 身份调用，
// 不可达时返回 UNAVAILABLE、不放行），并交付 device-dom-product 消费者（附录 A P-N-1、P-N-2）。
type noDeviceService struct{}

var _ biz.DeviceCounter = noDeviceService{}

// NewDeviceCounter 返回删除产品前使用的设备计数端口（当前为 noDeviceService）。
func NewDeviceCounter() biz.DeviceCounter { return noDeviceService{} }

// CountProductDevices 实现 biz.DeviceCounter。
func (noDeviceService) CountProductDevices(context.Context, uuid.UUID, uuid.UUID) (int64, error) {
	return 0, nil
}
