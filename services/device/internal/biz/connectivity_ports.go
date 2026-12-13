package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 本文件定义状态落库（device-status，T3）的仓储与指标端口（设计第 5.3、6.6 节）。

//go:generate mockgen -source=connectivity_ports.go -destination=mock/mock_connectivity.go -package=mock

// ConnectivityRepo 是连接状态与激活时间的仓储（业务池）。全部方法只在 Transactor 的事务内工作，按第 6.1 节「状态事件」的
// 顺序调用：LockDevice → MergeConnectivity → 需要时 SetActivateTime。
type ConnectivityRepo interface {
	// LockDevice 以 FOR KEY SHARE 锁定未删除的设备行并返回其激活时间（nil 表示未激活）；设备不存在或已删除（含等锁期间
	// 被删除）时 found 为 false。
	LockDevice(ctx context.Context, tenantID, deviceID uuid.UUID) (activateTime *time.Time, found bool, err error)
	// MergeConnectivity 以条件 UPSERT 写入连接状态：没有行时插入；已有行时只在 StatusSupersedes 成立时覆盖。
	// applied 表示本次写入（插入或覆盖）生效。
	MergeConnectivity(ctx context.Context, ev StatusEvent) (applied bool, err error)
	// SetActivateTime 在激活时间为空或晚于 t 时把它设为 t（条件写在 SQL 中），不改变 revision。
	SetActivateTime(ctx context.Context, tenantID, deviceID uuid.UUID, t time.Time) error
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

// StatusResults 是全部处理结果（指标预置用）。
var StatusResults = []string{StatusApplied, StatusStale, StatusIgnored, StatusInvalid}

// ConnectivityMetrics 是状态落库的业务指标（data.ConnectivityMetrics 实现）。
type ConnectivityMetrics interface {
	// StatusEvent 记录一条状态事件的处理结果（result 取 Status*）。
	StatusEvent(result string)
}
