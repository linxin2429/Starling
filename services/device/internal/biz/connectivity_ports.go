package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 本文件定义状态落库（device-status，T3）的仓储与指标端口（设计第 5.3、6.6 节）。

//go:generate mockgen -source=connectivity_ports.go -destination=mock/mock_connectivity.go -package=mock

// Activation 是一台设备待写入的激活时间。
type Activation struct {
	DeviceID uuid.UUID
	Time     time.Time
}

// ConnectivityRepo 是连接状态与激活时间的仓储（业务池）。全部方法只在 Transactor 的事务内工作，按第 6.1 节「状态事件」的
// 顺序调用：LockDevices → MergeConnectivity → 需要时 SetActivateTimes。每次调用中设备 ID 不重复且按升序排列，
// 使包含相同设备的两批以相同顺序加锁。
type ConnectivityRepo interface {
	// LockDevices 以 FOR KEY SHARE 锁定未删除的设备行并返回其激活时间（nil 表示未激活）；设备不存在或已删除（含等锁期间
	// 被删除）时不在返回值中。
	LockDevices(ctx context.Context, tenantID uuid.UUID, deviceIDs []uuid.UUID) (map[uuid.UUID]*time.Time, error)
	// MergeConnectivity 以条件 UPSERT 写入同一租户的连接状态：没有行时插入；已有行时只在 StatusSupersedes 成立时覆盖。
	// 返回本次写入（插入或覆盖）生效的设备。
	MergeConnectivity(ctx context.Context, tenantID uuid.UUID, evs []StatusEvent) (applied []uuid.UUID, err error)
	// SetActivateTimes 在激活时间为空或晚于给定时间时写入（条件写在 SQL 中），不改变 revision。
	SetActivateTimes(ctx context.Context, tenantID uuid.UUID, activations []Activation) error
}

// 状态事件的处理结果（iot_device_status_events_total 的 result）。
const (
	// StatusApplied 表示连接状态已按合并规则写入。
	StatusApplied = "applied"
	// StatusStale 表示被合并规则丢弃（乱序到达的旧事件或重复事件）。
	StatusStale = "stale"
	// StatusIgnored 表示设备不存在或已删除。
	StatusIgnored = "ignored"
	// StatusInvalid 表示事件格式非法或租户不一致（进入 DLQ）。
	StatusInvalid = "invalid"
)

// ConnectivityMetrics 是状态落库的业务指标（data.ConnectivityMetrics 实现）。
type ConnectivityMetrics interface {
	// StatusEvent 记录处理结果（result 取 Status*）与事件状态，非法事件传 ConnNone。
	StatusEvent(result string, state ConnState)
}
