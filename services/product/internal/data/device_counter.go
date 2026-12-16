package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

type deviceCounter struct {
	client  devicev1.InternalServiceClient
	timeout time.Duration
}

// NewDeviceCounter 创建产品删除前使用的设备计数端口（D13）。
func NewDeviceCounter(client devicev1.InternalServiceClient, timeout time.Duration) biz.DeviceCounter {
	return &deviceCounter{client: client, timeout: timeout}
}

// CountProductDevices 清除上游令牌，让 grpcx 使用 product 的服务身份（ADR-0027）。
// 即使入站请求已有更长的截止时间，计数也不能超过配置的单次超时。
func (c *deviceCounter) CountProductDevices(ctx context.Context, tenantID, productID uuid.UUID) (int64, error) {
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), c.timeout)
	defer cancel()
	resp, err := c.client.CountProductDevices(ctx, &devicev1.CountProductDevicesRequest{
		TenantId: tenantID.String(), ProductId: productID.String(),
	})
	if err != nil {
		return 0, biz.ErrUnavailable.WithCause(err)
	}
	if resp == nil || resp.GetDeviceCount() < 0 {
		return 0, biz.ErrUnavailable.WithCause(errors.New("device 返回无效设备计数"))
	}
	return resp.GetDeviceCount(), nil
}
