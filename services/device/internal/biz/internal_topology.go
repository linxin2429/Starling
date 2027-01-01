package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// SubDeviceKey 是网关报文中子设备的身份。
type SubDeviceKey struct {
	ProductKey, DeviceName string
}

// SubDevice 是子设备身份和归属的同一快照，不含密钥。
type SubDevice struct {
	DeviceID, ProductID uuid.UUID
	Attached, Enabled   bool
	Revision            int64
}

// DeviceGateway 是设备的当前归属。Revision 为零表示未找到。
type DeviceGateway struct {
	GatewayID, GatewayProductID uuid.UUID
	Revision                    int64
}

// TopologyReader 在内部主库池中读取同序结果，保留缺失和重复的键。
type TopologyReader interface {
	ResolveSubDevices(ctx context.Context, tenant, gateway uuid.UUID, keys []SubDeviceKey) ([]SubDevice, error)
	AttachedProducts(ctx context.Context, tenant, gateway uuid.UUID, keys []string) ([]bool, error)
	DeviceGateways(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) ([]DeviceGateway, error)
}

func readTopology[T any](ctx context.Context, tx Transactor, tenant uuid.UUID,
	read func(context.Context) ([]T, error),
) ([]T, error) {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	var rows []T
	err := tx.InReadOnly(ctx, tenant, func(ctx context.Context) error {
		var err error
		rows, err = read(ctx)
		return err
	})
	return rows, err
}

// ResolveSubDevices 批查 processor 指定的子设备是否属于本网关。
func (uc *InternalAuthUsecase) ResolveSubDevices(ctx context.Context, tenant, gateway uuid.UUID,
	keys []SubDeviceKey,
) ([]SubDevice, error) {
	return readTopology(ctx, uc.d.Tx, tenant, func(ctx context.Context) ([]SubDevice, error) {
		return uc.d.Topology.ResolveSubDevices(ctx, tenant, gateway, keys)
	})
}

// AttachedProducts 核对 connector 广播订阅所需的产品集合。
func (uc *InternalAuthUsecase) AttachedProducts(ctx context.Context, tenant, gateway uuid.UUID,
	keys []string,
) ([]bool, error) {
	return readTopology(ctx, uc.d.Tx, tenant, func(ctx context.Context) ([]bool, error) {
		return uc.d.Topology.AttachedProducts(ctx, tenant, gateway, keys)
	})
}

// DeviceGateways 向 alarm 提供设备与网关产品的同一快照。
func (uc *InternalAuthUsecase) DeviceGateways(ctx context.Context, tenant uuid.UUID,
	ids []uuid.UUID,
) ([]DeviceGateway, error) {
	return readTopology(ctx, uc.d.Tx, tenant, func(ctx context.Context) ([]DeviceGateway, error) {
		return uc.d.Topology.DeviceGateways(ctx, tenant, ids)
	})
}
