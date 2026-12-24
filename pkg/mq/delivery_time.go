package mq

import "time"

// PublishedAt 返回消息最初写入 JetStream 的服务器时间，重投仍返回同一时间。
// 消费延迟按此时间计算，避免把补报事件的原始采样时间计入。缺少元数据时返回零值。
func (d *Delivery) PublishedAt() time.Time {
	if d.meta == nil {
		return time.Time{}
	}
	return d.meta.Timestamp
}
