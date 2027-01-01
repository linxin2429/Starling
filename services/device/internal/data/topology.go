package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

var errMembershipChanged = errors.New("锁定网关期间有新的子设备挂载")

// lockForDeletion 先锁小于网关 ID 的子设备，再锁网关和较大 ID 的子设备。
// 取得网关锁后不会再增加挂载。发现较小的漏锁行时只能重开事务，不能反向补锁。
func (r *DeviceRepo) lockForDeletion(ctx context.Context, tx *gorm.DB, tenant, id uuid.UUID) (*biz.Device, error) {
	const members = "SELECT id FROM device WHERE tenant_id=? AND gateway_id=? AND deleted_at IS NULL"
	var smaller, larger []uuid.UUID
	err := tx.Raw(members+" AND id<? ORDER BY id FOR NO KEY UPDATE", tenant, id, id).Scan(&smaller).Error
	if err != nil {
		return nil, wrap("锁定网关之前的子设备", err)
	}
	d, err := r.GetDevice(ctx, tenant, id, biz.LockUpdate)
	if err != nil {
		return nil, err
	}
	err = tx.Raw(members+" AND id>? ORDER BY id FOR NO KEY UPDATE", tenant, id, id).Scan(&larger).Error
	if err != nil {
		return nil, wrap("锁定网关之后的子设备", err)
	}
	var changed bool
	err = tx.Raw("SELECT EXISTS ("+members+" AND id<? AND NOT (id=ANY(?)))",
		tenant, id, id, db.Array(smaller)).Row().Scan(&changed)
	if err != nil {
		return nil, wrap("复核网关归属", err)
	}
	if changed {
		return nil, errMembershipChanged
	}
	return d, nil
}

// TopologyDevices 合并网关和成员后按主键升序加锁，不锁连接状态或旧网关。
func (r *DeviceRepo) TopologyDevices(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID,
	lock bool,
) (map[uuid.UUID]*biz.Device, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	const where = " WHERE d.tenant_id=? AND d.id=ANY(?) AND d.deleted_at IS NULL"
	sql := "SELECT " + deviceSelectColumns + deviceFrom + where
	if lock {
		// 等锁后联表读取必须另取快照，否则 LEFT JOIN 仍可能返回挂载之前的旧网关。
		var locked []uuid.UUID
		err := tx.Raw("SELECT d.id FROM device d"+where+" ORDER BY d.id FOR NO KEY UPDATE",
			tenant, db.Array(ids)).Scan(&locked).Error
		if err != nil {
			return nil, wrap("锁定拓扑设备", err)
		}
		ids = locked
	}
	var rows []deviceRow
	if err := tx.Raw(sql, tenant, db.Array(ids)).Scan(&rows).Error; err != nil {
		return nil, wrap("读取拓扑设备", err)
	}
	result := make(map[uuid.UUID]*biz.Device, len(rows))
	for i := range rows {
		d, err := deviceFromRow(&rows[i])
		if err != nil {
			return nil, err
		}
		result[d.ID] = d
	}
	return result, nil
}

// CountAttached 必须在锁住网关后另起语句，读取之前持锁者的提交。
func (r *DeviceRepo) CountAttached(ctx context.Context, tenant, gateway uuid.UUID) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	var n int64
	err = tx.Raw("SELECT count(*) FROM device WHERE tenant_id=? AND gateway_id=? AND deleted_at IS NULL",
		tenant, gateway).Row().Scan(&n)
	return n, wrap("统计已挂载设备", err)
}

// WriteTopology 对无变化的成员只推进请求水位，保留它们的 revision 和挂载时间。
func (r *DeviceRepo) WriteTopology(ctx context.Context, in biz.TopologyChange,
	changed []uuid.UUID, at time.Time,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	var gateway *uuid.UUID
	if in.Attach {
		gateway = &in.Gateway
	}
	if len(changed) > 0 {
		res := tx.Exec(`UPDATE device SET gateway_id=?, gateway_changed_at=?,
topology_request_at=GREATEST(topology_request_at,?), revision=revision+1, updated_at=?, updated_by=?
WHERE tenant_id=? AND id=ANY(?) AND deleted_at IS NULL`, gateway, at, at, at,
			biz.CreatedBy(ctx), in.Tenant, db.Array(changed))
		if res.Error != nil {
			return wrap("修改设备归属", res.Error)
		}
		if res.RowsAffected != int64(len(changed)) {
			return biz.ErrConflict
		}
	}
	if len(changed) == len(in.Members) {
		return nil
	}
	err = tx.Exec(`UPDATE device SET topology_request_at=?
WHERE tenant_id=? AND id=ANY(?) AND deleted_at IS NULL AND (topology_request_at IS NULL OR topology_request_at<?)`,
		at, in.Tenant, db.Array(in.Members), at).Error
	return wrap("更新拓扑请求水位", err)
}

// ListAttached 使用相同快照中的网关权限与成员范围，限制 ID 游标只影响当页。
func (r *DeviceQueryRepo) ListAttached(ctx context.Context, tenant, gateway, after uuid.UUID,
	scope authz.ScopeFilter, limit int32,
) (*biz.DeviceList, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	sc, err := scopeCondition(scope)
	if err != nil {
		return nil, err
	}
	where := " WHERE d.tenant_id=? AND d.deleted_at IS NULL AND (" + sc.SQL + ")"
	args := append([]any{tenant}, sc.Args...)
	var visible bool
	err = tx.Raw("SELECT EXISTS(SELECT 1 FROM device d"+where+" AND d.id=?)",
		append(args, gateway)...).Row().Scan(&visible)
	if err != nil {
		return nil, wrap("检查网关可见性", err)
	}
	if !visible {
		return nil, deviceNotFound(gateway)
	}
	where += " AND d.gateway_id=?"
	args = append(args, gateway)
	list := &biz.DeviceList{}
	if err := tx.Raw("SELECT count(*) FROM device d"+where, args...).Row().Scan(&list.Total); err != nil {
		return nil, wrap("统计可见子设备", err)
	}
	if after != uuid.Nil {
		where += " AND d.id>?"
		args = append(args, after)
	}
	query := "SELECT " + deviceSelectColumns + deviceFrom + where + " ORDER BY d.id LIMIT ?"
	list.Devices, err = queryDevicePage(ctx, tx, query, append(args, limit), limit, "列出子设备", true)
	return list, err
}
