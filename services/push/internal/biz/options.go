// Package biz 实现推送的授权状态机、租户订阅、可见性解析与有界分发。
package biz

import "time"

// Capacity 是单副本上的连接和订阅限额，设备按（会话，设备）去重，含不可见的设备。
type Capacity struct {
	// Connections 限制整个副本的连接数。
	Connections int `koanf:"connections"`
	// Unauthenticated 限制未认证连接数。
	Unauthenticated int `koanf:"unauthenticated"`
	// ConnectionsPerTenant 限制同一租户的连接数。
	ConnectionsPerTenant int `koanf:"connections_per_tenant"`
	// ConnectionsPerUser 限制同一用户的连接数。
	ConnectionsPerUser int `koanf:"connections_per_user"`
	// DeviceSubscriptions 限制副本的设备订阅对数。
	DeviceSubscriptions int `koanf:"device_subscriptions"`
	// DeviceSubscriptionsPerTenant 限制同一租户的设备订阅对数。
	DeviceSubscriptionsPerTenant int `koanf:"device_subscriptions_per_tenant"`
	// SubscriptionsPerConnection 限制每个连接的独立订阅个数。
	SubscriptionsPerConnection int `koanf:"subscriptions_per_connection"`
	// DevicesPerConnection 限制每个连接合计请求的不同设备个数。
	DevicesPerConnection int `koanf:"devices_per_connection"`
}

// SessionOptions 为连接的等待、心跳、慢消费者保护与分散关闭参数。
type SessionOptions struct {
	// AuthenticateTimeout 只累计等待客户端提交令牌的时间。
	AuthenticateTimeout time.Duration `koanf:"authenticate_timeout"`
	// AuthenticateProcessingTimeout 包括验签、权限加载与订阅确认。
	AuthenticateProcessingTimeout time.Duration `koanf:"authenticate_processing_timeout"`
	// ReauthenticateTimeout 从提交换令牌通知时起算。
	ReauthenticateTimeout time.Duration `koanf:"reauthenticate_timeout"`
	// PingInterval 是协议级 ping 的间隔。
	PingInterval time.Duration `koanf:"ping_interval"`
	// ReceiveTimeout 是未收到客户端数据的断开时限。
	ReceiveTimeout time.Duration `koanf:"receive_timeout"`
	// WSHeartbeat 是 WebSocket 空闲时发送心跳帧的间隔。
	WSHeartbeat time.Duration `koanf:"ws_heartbeat"`
	// SSEHeartbeat 是 SSE 空闲时发送注释行的间隔。
	SSEHeartbeat time.Duration `koanf:"sse_heartbeat"`
	// SendBuffer 为套接字发送缓冲字节数。
	SendBuffer int `koanf:"send_buffer"`
	// WriteTimeout 是单帧写入的时限。
	WriteTimeout time.Duration `koanf:"write_timeout"`
	// SlowCloseAfter 为第一次溢出后等待排空的时长，暂停时不计。
	SlowCloseAfter time.Duration `koanf:"slow_close_after"`
	// SuspendNoticeAfter 为发送暂停通知前的等待。
	SuspendNoticeAfter time.Duration `koanf:"suspend_notice_after"`
	// DrainWindow 是实例退出时分散关闭连接的时间窗。
	DrainWindow time.Duration `koanf:"drain_window"`
}

// QueueOptions 是连接、租户与副本的排队预算。
type QueueOptions struct {
	// Frames 是每个发送队列的帧上限，控制队列固定 64 帧。
	Frames int `koanf:"frames"`
	// Bytes 为每个发送或控制队列的字节上限。
	Bytes int64 `koanf:"bytes"`
	// TotalBytes 为全部连接的排队字节上限。
	TotalBytes int64 `koanf:"total_bytes"`
	// TenantBytes 为同一租户的排队字节上限。
	TenantBytes int64 `koanf:"tenant_bytes"`
}

// VisibilityOptions 是设备可见性缓存与权限核对的刷新策略。
type VisibilityOptions struct {
	// TTL 为每台设备从解析发起算起的有效期。
	TTL time.Duration `koanf:"ttl"`
	// RefreshAfter 为周期刷新间隔，另加随机抖动。
	RefreshAfter time.Duration `koanf:"refresh_after"`
	// MaxConcurrency 分别约束权限及可见性的全局并发。
	MaxConcurrency int `koanf:"max_concurrency"`
	// OrgTreeDelay 是部门树变更后等待 device 处理广播的时间。
	OrgTreeDelay time.Duration `koanf:"org_tree_delay"`
	// OrgTreeJitter 是等待的抖动上限。
	OrgTreeJitter time.Duration `koanf:"org_tree_jitter"`
	// OrgTreeRecheckAfter 是部门树变更后额外刷新一次的间隔。
	OrgTreeRecheckAfter time.Duration `koanf:"org_tree_recheck_after"`
}

// RealtimeOptions 是每租户订阅的待处理预算和退订、暂停时限。
type RealtimeOptions struct {
	// PendingMessages 为上游待处理消息数上限。
	PendingMessages int `koanf:"pending_messages"`
	// PendingBytes 为上游待处理字节上限。
	PendingBytes int `koanf:"pending_bytes"`
	// UnsubscribeDelay 是最后一个会话退出到退订的延迟。
	UnsubscribeDelay time.Duration `koanf:"unsubscribe_delay"`
	// DownAfter 为上游断开后暂停会话的等待时长。
	DownAfter time.Duration `koanf:"down_after"`
}

// RevocationOptions 为独立于租户存活的副本级吊销记录策略。
type RevocationOptions struct {
	// Retention 从最后一次收到事件起算。
	Retention time.Duration `koanf:"retention"`
	// MaxRecords 为吊销、授权版本及停用记录的合计上限。
	MaxRecords int `koanf:"max_records"`
}

// Options 由 server 从校验完成的配置中提取。
type Options struct {
	Capacity         Capacity
	Session          SessionOptions
	Queue            QueueOptions
	Visibility       VisibilityOptions
	Realtime         RealtimeOptions
	Revocation       RevocationOptions
	NoticesPerSecond int
}
