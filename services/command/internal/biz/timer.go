package biz

import (
	"time"

	"github.com/google/uuid"
)

// 定时器种类对应 timer.command.<kind>。
const (
	TimerExpire = "expire"
	TimerRPC    = "rrpc"
	TimerRetry  = "retry"
	TimerResend = "resend"
)

// Intent 以租户、种类、键、版本和操作为幂等键。ID 只在持久化后有效。
type Intent struct {
	ID, TenantID uuid.UUID
	Kind, Key    string
	Version      int64
	FireAt       time.Time
	Cancel       bool
	Attempts     int64
	CreatedAt    time.Time
}

// DeadlineIntent 返回与指令创建同事务写入的截止意图。
func (c *Command) DeadlineIntent() Intent {
	kind := TimerExpire
	if c.Mode == Sync {
		kind = TimerRPC
	}
	return Intent{TenantID: c.TenantID, Kind: kind, Key: c.ID.String(), FireAt: c.Deadline}
}
