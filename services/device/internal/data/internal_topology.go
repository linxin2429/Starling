package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ResolveSubDevices 在同一语句中先找产品，再按产品和名称核对未删除设备。
func (r *AuthContextRepo) ResolveSubDevices(ctx context.Context, tenant, gateway uuid.UUID,
	keys []biz.SubDeviceKey,
) ([]biz.SubDevice, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	products := make([]string, len(keys))
	names := make([]string, len(keys))
	for i, key := range keys {
		products[i], names[i] = key.ProductKey, key.DeviceName
	}
	var rows []biz.SubDevice
	err = tx.Raw(`SELECT d.id AS device_id,d.product_id,d.enabled,d.revision, COALESCE(gw.id=?,false) AS attached
FROM unnest(?::text[],?::text[]) WITH ORDINALITY AS k(product_key,name,n)
LEFT JOIN device_product_state s ON s.tenant_id=? AND s.product_key=k.product_key AND s.tombstone_time IS NULL
LEFT JOIN device d ON d.tenant_id=s.tenant_id AND d.product_id=s.product_id AND d.name=k.name AND d.deleted_at IS NULL`+
		liveGatewayJoin+" ORDER BY k.n", gateway, db.Array(products), db.Array(names), tenant).Scan(&rows).Error
	return rows, wrap("核对子设备身份", err)
}

// AttachedProducts 按输入顺序判定每个产品是否仍有挂载设备。
func (r *AuthContextRepo) AttachedProducts(ctx context.Context, tenant, gateway uuid.UUID,
	keys []string,
) ([]bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []bool
	err = tx.Raw(`SELECT EXISTS (SELECT 1 FROM device d
JOIN device gw ON gw.tenant_id=d.tenant_id AND gw.id=d.gateway_id AND gw.deleted_at IS NULL
WHERE d.tenant_id=? AND d.gateway_id=? AND d.product_key=k.product_key AND d.deleted_at IS NULL) AS attached
FROM unnest(?::text[]) WITH ORDINALITY AS k(product_key,n) ORDER BY k.n`,
		tenant, gateway, db.Array(keys)).Scan(&rows).Error
	return rows, wrap("核对网关下的产品", err)
}

// DeviceGateways 左连接使已删除的网关按未挂载返回，设备自身被删除时整行为空。
func (r *AuthContextRepo) DeviceGateways(ctx context.Context, tenant uuid.UUID,
	ids []uuid.UUID,
) ([]biz.DeviceGateway, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []biz.DeviceGateway
	err = tx.Raw(`SELECT gw.id AS gateway_id,gw.product_id AS gateway_product_id,d.revision
FROM unnest(?::uuid[]) WITH ORDINALITY AS k(id,n)
LEFT JOIN device d ON d.tenant_id=? AND d.id=k.id AND d.deleted_at IS NULL`+liveGatewayJoin+" ORDER BY k.n",
		db.Array(ids), tenant).Scan(&rows).Error
	return rows, wrap("读取设备网关", err)
}
