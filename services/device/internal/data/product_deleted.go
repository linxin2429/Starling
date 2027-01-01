package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 产品删除处理的仓储方法（设计第 6.5、7.3 节，P-N-2）：在 T1 的产品目录适配上追加按 productKey 的核实，在 T2 的产品状态行
// 仓储上追加墓碑写入，在设备仓储上追加窗口内设备的按 id 排序加锁、整批设备所在分组的排序加锁与保留设备计数。

var (
	_ biz.DeletedProductVerifier = (*ProductCatalog)(nil)
	_ biz.ProductTombstoneRepo   = (*ProductStateRepo)(nil)
	_ biz.ProductDevicesRepo     = (*DeviceRepo)(nil)
)

const (
	// lockWindowDevicesSQL 读取并锁定窗口内的设备：子查询按 (created_at, id) 在 idx_device_tenant_id_created_at_id 上从
	// 窗口起点范围扫描（产品过滤）取前 limit 台，外层按主键取回后按 id 排序加锁。不写成「ORDER BY d.id LIMIT」：规划器
	// 会选按 pk_device 顺序扫描全表再过滤，UUIDv7 的窗口内设备 id 最大、最后才遇到（100 万设备上 2.9s，改动记录 0065）。
	// 等锁期间被删除的设备被外层过滤，空批仍需用新语句复核 LIMIT 之后的余项。
	lockWindowDevicesSQL = ` WHERE d.tenant_id = ? AND d.deleted_at IS NULL AND d.id IN (
SELECT w.id FROM device w WHERE w.tenant_id = ? AND w.product_id = ? AND w.deleted_at IS NULL AND w.created_at > ?
ORDER BY w.created_at, w.id LIMIT ?) ORDER BY d.id FOR UPDATE OF d`
	// 保留有序子查询，直接 EXISTS 会按产品名索引先过滤数万台窗口外设备（0304）。
	hasWindowDevicesSQL = `SELECT EXISTS (SELECT 1 FROM (
SELECT id FROM device WHERE tenant_id = ? AND product_id = ? AND deleted_at IS NULL AND created_at > ?
ORDER BY created_at, id LIMIT 1) candidate)`
	// countRetainedDevicesSQL 统计保留设备：计划由规划器按产品的设备数选择（uk_device_tenant_id_product_id_name 范围扫描
	// 或并行顺序扫描）。只读、每个删除事件一次，受业务池语句超时约束（EXPLAIN 见改动记录 0065）。
	countRetainedDevicesSQL = `SELECT count(*) FROM device WHERE tenant_id = ? AND product_id = ? AND deleted_at IS NULL
AND created_at <= ?`
	// lockDeviceGroupsSQL 对一批设备所在的未删除分组按 id 排序加锁（成员表按设备的索引探测 + 分组主键）。
	lockDeviceGroupsSQL = `SELECT g.id FROM device_group g WHERE g.tenant_id = ? AND g.deleted_at IS NULL AND g.id IN (
SELECT m.group_id FROM device_group_member m WHERE m.tenant_id = ? AND m.device_id = ANY(?))
ORDER BY g.id FOR UPDATE OF g`
)

// VerifyProductKey 实现 biz.DeletedProductVerifier：绕过缓存按 productKey 读取产品（租户未知，productKey 全局唯一）。
func (c *ProductCatalog) VerifyProductKey(ctx context.Context, productKey string) (biz.Product, error) {
	cfg, err := c.client.ResolveProductConfig(ctx, productclient.ByProductKey(productKey))
	return toProduct(cfg, err, uuid.Nil)
}

// Tombstone 实现 biz.ProductTombstoneRepo：取排队锁 → INSERT … ON CONFLICT DO NOTHING（处理时尚无状态行则直接写入带墓碑的新行，
// 第 7.3 节）→ FOR UPDATE 读取（与建设备的 FOR SHARE 串行化）→ 墓碑为空时写入。productKey 已被同租户的另一产品占用时
// 没有本产品的行，返回 INTERNAL（biz 已核实该键不属于存活的产品，出现即数据不一致）。
func (r *ProductStateRepo) Tombstone(ctx context.Context, tenantID, productID uuid.UUID, productKey string,
	deleteTime time.Time,
) (time.Time, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if err := queueProduct(tx, "pg_advisory_xact_lock", tenantID, productID); err != nil {
		return time.Time{}, err
	}
	now, by, deleteTime := r.d.now(), biz.CreatedBy(ctx), deleteTime.UTC().Truncate(time.Microsecond)
	err = tx.Exec(`INSERT INTO device_product_state (id, tenant_id, product_id, product_key, tombstone_time,
product_delete_time, created_at, updated_at, created_by, updated_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT DO NOTHING`, r.d.ids.New(), tenantID, productID, productKey, now, deleteTime, now, now, by, by).Error
	if err != nil {
		return time.Time{}, wrap("写入产品墓碑行", err)
	}
	var rows []struct {
		ID                uuid.UUID
		ProductDeleteTime *time.Time
	}
	err = tx.Raw(`SELECT id, product_delete_time FROM device_product_state WHERE tenant_id = ? AND product_id = ?
FOR UPDATE`, tenantID, productID).Scan(&rows).Error
	if err != nil {
		return time.Time{}, wrap("锁定产品状态行", err)
	}
	if len(rows) != 1 {
		return time.Time{}, errorx.Internal(errorx.ReasonInternal, "产品状态行的 productKey 与产品不一致").
			WithMetadata("product", "products/"+productID.String())
	}
	if rows[0].ProductDeleteTime != nil {
		return rows[0].ProductDeleteTime.UTC(), nil
	}
	err = tx.Exec(`UPDATE device_product_state SET tombstone_time = ?, product_delete_time = ?, updated_at = ?,
updated_by = ? WHERE tenant_id = ? AND id = ?`, now, deleteTime, now, by, tenantID, rows[0].ID).Error
	if err != nil {
		return time.Time{}, wrap("写入产品墓碑", err)
	}
	return deleteTime, nil
}

// LockWindowDevices 实现 biz.ProductDevicesRepo（第 6.1 节：设备行按 id 升序 FOR UPDATE；本批取窗口内最早创建的 limit 台）。
func (r *DeviceRepo) LockWindowDevices(ctx context.Context, tenantID, productID uuid.UUID, since time.Time, limit int,
) ([]*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []deviceRow
	// 一批最多锁一台带成员的网关，其他设备继续使用窗口批次。
	var gateways []uuid.UUID
	err = tx.Raw(`SELECT w.id FROM (
SELECT tenant_id,id FROM device WHERE tenant_id=? AND product_id=? AND deleted_at IS NULL AND created_at>?
ORDER BY created_at,id LIMIT ?) w WHERE EXISTS (SELECT 1 FROM device m
WHERE m.tenant_id=w.tenant_id AND m.gateway_id=w.id AND m.deleted_at IS NULL) LIMIT 1`,
		tenantID, productID, since.UTC(), limit).Scan(&gateways).Error
	if err != nil {
		return nil, wrap("查找待删除的网关", err)
	}
	if len(gateways) > 0 {
		gateway, err := r.lockForDeletion(ctx, tx, tenantID, gateways[0])
		if errors.Is(err, biz.ErrDeviceNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return []*biz.Device{gateway}, nil
	}
	err = tx.Raw("SELECT "+deviceSelectColumns+deviceFrom+lockWindowDevicesSQL, tenantID, tenantID, productID,
		since.UTC(), limit).Scan(&rows).Error
	if err != nil {
		return nil, wrap("锁定窗口内的设备", err)
	}
	out := make([]*biz.Device, 0, len(rows))
	ids := make([]uuid.UUID, 0, len(rows))
	for i := range rows {
		dv, err := deviceFromRow(&rows[i])
		if err != nil {
			return nil, err
		}
		out = append(out, dv)
		ids = append(ids, dv.ID)
	}
	if len(ids) > 0 {
		var changed bool
		err = tx.Raw(`SELECT EXISTS (SELECT 1 FROM device
WHERE tenant_id=? AND gateway_id=ANY(?) AND deleted_at IS NULL)`,
			tenantID, db.Array(ids)).Row().Scan(&changed)
		if err != nil {
			return nil, wrap("复核待删除设备的挂载", err)
		}
		if changed {
			return nil, errMembershipChanged
		}
	}
	return out, nil
}

// HasWindowDevices 独立于候选查询执行，READ COMMITTED 下能看到等锁期间提交的删除。
func (r *DeviceRepo) HasWindowDevices(ctx context.Context, tenantID, productID uuid.UUID, since time.Time,
) (bool, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return false, err
	}
	var remaining bool
	err = tx.Raw(hasWindowDevicesSQL, tenantID, productID, since.UTC()).Row().Scan(&remaining)
	return remaining, wrap("复核窗口内的设备", err)
}

// LockDeviceGroups 实现 biz.ProductDevicesRepo（第 6.1 节：分组行按 id 升序 FOR UPDATE，跳过已删除的分组）。
func (r *DeviceRepo) LockDeviceGroups(ctx context.Context, tenantID uuid.UUID, deviceIDs []uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	var groups []uuid.UUID
	err = tx.Raw(lockDeviceGroupsSQL, tenantID, tenantID, db.Array(deviceIDs)).Scan(&groups).Error
	if err != nil {
		return wrap("锁定设备所在的分组", err)
	}
	return nil
}

// CountRetainedDevices 实现 biz.ProductDevicesRepo。
func (r *DeviceRepo) CountRetainedDevices(ctx context.Context, tenantID, productID uuid.UUID, since time.Time,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.Raw(countRetainedDevicesSQL, tenantID, productID, since.UTC()).Row().Scan(&n)
	if err != nil {
		return 0, wrap("统计保留设备", err)
	}
	return n, nil
}
