// Package downlink 按会话身份、连接状态和 Topic 权限决定是否投递接入节点上的下行消息。
package downlink

import "github.com/linxin2429/Starling/services/connector/internal/biz"

// Target 是一次连接的只读快照与定向投递端口。Deliver 必须在连接锁内再次核实状态。
type Target interface {
	Session() biz.Session
	Closing() biz.Reason
	CanSubscribe(filter string) bool
	Deliver(m *biz.Outbound, limited bool) biz.Receipt
}

// Sessions 分别按设备和连接 ID 查找当前可用的投递目标，未找到时返回 nil。
type Sessions interface {
	Current(k biz.Key) Target
	Connection(connectionID string) Target
}

// Subscribers 提供主题树中已去重的匹配连接 ID 快照。
type Subscribers interface {
	Subscribers(name string) []string
}
