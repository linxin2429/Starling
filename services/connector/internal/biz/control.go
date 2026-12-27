// Package biz 定义接入节点内部共用的值对象与端口。协议转换、网络和存储在适配层完成。
package biz

import (
	"context"

	"github.com/google/uuid"
)

// Action 是节点控制请求的动作。
type Action string

// 节点间只交换以下五种动作，不接收任意主题或指令。
const (
	KickSession     Action = "kick_session"
	KickDevice      Action = "kick_device"
	KickTenant      Action = "kick_tenant"
	KickCertificate Action = "kick_certificate"
	Drain           Action = "drain"
)

// Control 描述一次踢线或摘流请求。会话接管比较 Epoch，吊销设备比较 Revision，
// 管理员踢线的 Revision 为零，仍然必须匹配租户及设备 ID。
type Control struct {
	Action                        Action
	TenantID, DeviceID            uuid.UUID
	ClientID, Fingerprint, Reason string
	Epoch, Revision               int64
}

// Outcome 表示执行节点的应答或发起端观测到的传输结果。
type Outcome string

// 明确未执行（Rejected、NoResponder）与执行结果未知（Timeout）的重试语义不同。
const (
	Done        Outcome = "done"
	NotFound    Outcome = "not_found"
	Rejected    Outcome = "rejected"
	NoResponder Outcome = "no_responder"
	Timeout     Outcome = "timeout"
)

// Controller 把控制请求发送到指定节点，调用上限包含传输时间。
type Controller interface {
	Send(ctx context.Context, node string, request Control) Outcome
}
