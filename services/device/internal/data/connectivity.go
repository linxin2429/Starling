package data

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 连接状态仓储（设计第 5.3、6.6、8.2 节）：设备行按激活需要选择行锁（与删除设备的 FOR UPDATE
// 串行化）→ 连接状态的条件 UPSERT → 激活时间的条件 UPDATE。全部语句带显式的 tenant_id 条件。

// connRankSQL 返回连接状态的秩表达式（与 biz.ConnState.Rank 相同：online 1 < sleeping 2 < offline 3）。
func connRankSQL(col string) string {
	return "(CASE " + col + " WHEN 'online' THEN 1 WHEN 'sleeping' THEN 2 WHEN 'offline' THEN 3 ELSE 0 END)"
}

// mergeConnectivitySQL 是连接状态的条件 UPSERT（第 5.3 节合并规则写在 WHERE 中）：并发投递与重投得到相同结果；
// 返回本次写入生效（插入或覆盖）的设备。按输入顺序逐行写入，使各批以相同顺序锁定连接状态行。
var mergeConnectivitySQL = `INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, reason, protocol,
change_time, created_at, updated_at, created_by, updated_by)
SELECT v.id, ?::uuid, v.device_id, v.state, v.epoch, v.reason, v.protocol, v.change_time,
?::timestamptz, ?::timestamptz, ?::text, ?::text
FROM unnest(?::uuid[], ?::uuid[], ?::text[], ?::bigint[], ?::text[], ?::text[], ?::timestamptz[])
WITH ORDINALITY AS v(id, device_id, state, epoch, reason, protocol, change_time, n) ORDER BY v.n
ON CONFLICT (tenant_id, device_id) DO UPDATE SET state = EXCLUDED.state, epoch = EXCLUDED.epoch,
reason = EXCLUDED.reason, protocol = EXCLUDED.protocol, change_time = EXCLUDED.change_time,
updated_at = EXCLUDED.updated_at, updated_by = EXCLUDED.updated_by
WHERE device_connectivity.epoch < EXCLUDED.epoch OR (device_connectivity.epoch = EXCLUDED.epoch AND ` +
	connRankSQL("device_connectivity.state") + " < " + connRankSQL("EXCLUDED.state") + `)
RETURNING device_id`

// ConnectivityRepo 实现 biz.ConnectivityRepo（业务池）。
type ConnectivityRepo struct{ d *Data }

var _ biz.ConnectivityRepo = (*ConnectivityRepo)(nil)

// NewConnectivityRepo 创建连接状态仓储；d 为业务池的数据层。
func NewConnectivityRepo(d *Data) *ConnectivityRepo { return &ConnectivityRepo{d: d} }

// LockDevices 实现 biz.ConnectivityRepo：按 ID 升序加锁。等锁结束后数据库重新检查 deleted_at，设备在等锁期间被删除时
// 不在结果中。
func (r *ConnectivityRepo) LockDevices(ctx context.Context, tenantID uuid.UUID, deviceIDs []uuid.UUID,
	first map[uuid.UUID]time.Time,
) (map[uuid.UUID]*time.Time, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	// 已有激活时间只会提前。若预读判断整个批次均无需写入，取锁后仍无需写入。
	// 未找到的行也按需写入处理，避免等待期间新设备提交造成锁升级。
	times := make([]time.Time, len(deviceIDs))
	for i, id := range deviceIDs {
		times[i] = first[id]
	}
	var pending bool
	err = tx.Raw(`SELECT EXISTS (SELECT 1 FROM unnest(?::uuid[],?::timestamptz[]) v(id,at)
LEFT JOIN device d ON d.tenant_id=? AND d.id=v.id AND d.deleted_at IS NULL
WHERE d.activate_time IS NULL OR d.activate_time>v.at)`,
		db.Array(deviceIDs), db.Array(times), tenantID).Row().Scan(&pending)
	if err != nil {
		return nil, wrap("预读设备激活时间", err)
	}
	lock := " FOR KEY SHARE"
	if pending {
		lock = " FOR NO KEY UPDATE"
	}
	var rows []struct {
		ID           uuid.UUID
		ActivateTime *time.Time
	}
	err = tx.Raw(`SELECT id, activate_time FROM device WHERE tenant_id = ? AND id = ANY(?) AND deleted_at IS NULL
ORDER BY id`+lock, tenantID, db.Array(deviceIDs)).Scan(&rows).Error
	if err != nil {
		return nil, wrap("锁定设备行", err)
	}
	found := make(map[uuid.UUID]*time.Time, len(rows))
	for _, row := range rows {
		found[row.ID] = utcPtr(row.ActivateTime)
	}
	return found, nil
}

// MergeConnectivity 实现 biz.ConnectivityRepo。
func (r *ConnectivityRepo) MergeConnectivity(ctx context.Context, tenantID uuid.UUID, evs []biz.StatusEvent,
) ([]uuid.UUID, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	n := len(evs)
	ids, devices, epochs := make([]uuid.UUID, n), make([]uuid.UUID, n), make([]int64, n)
	states, reasons, protocols := make([]string, n), make([]string, n), make([]string, n)
	times := make([]time.Time, n)
	for i, ev := range evs {
		ids[i], devices[i], epochs[i] = r.d.ids.New(), ev.DeviceID, ev.Epoch
		states[i], reasons[i], protocols[i], times[i] = string(ev.State), ev.Reason, ev.Protocol, ev.EventTime.UTC()
	}
	now, by := r.d.now(), biz.CreatedBy(ctx)
	var applied []uuid.UUID
	err = tx.Raw(mergeConnectivitySQL, tenantID, now, now, by, by, db.Array(ids), db.Array(devices), db.Array(states),
		db.Array(epochs), db.Array(reasons), db.Array(protocols), db.Array(times)).Scan(&applied).Error
	if err != nil {
		return nil, wrap("写入连接状态", err)
	}
	return applied, nil
}

// SetActivateTimes 实现 biz.ConnectivityRepo：激活时间是事件记录的事实，不是用户修改，不改变 revision、updated_at 与
// updated_by（稳态下不写设备行，PG-62）。同一设备的写入已由 MergeConnectivity 锁定的连接状态行串行化，这里不需要排序。
func (r *ConnectivityRepo) SetActivateTimes(ctx context.Context, tenantID uuid.UUID, activations []biz.Activation,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	ids, times := make([]uuid.UUID, len(activations)), make([]time.Time, len(activations))
	for i, a := range activations {
		ids[i], times[i] = a.DeviceID, a.Time.UTC()
	}
	err = tx.Exec(`UPDATE device d SET activate_time = v.activate_time
FROM unnest(?::uuid[], ?::timestamptz[]) AS v(id, activate_time)
WHERE d.tenant_id = ? AND d.id = v.id AND d.deleted_at IS NULL
AND (d.activate_time IS NULL OR d.activate_time > v.activate_time)`, db.Array(ids), db.Array(times), tenantID).Error
	return wrap("写入激活时间", err)
}
