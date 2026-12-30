package session

import (
	"bytes"
	"strings"
)

// 只计遗嘱的主题、正文和属性键值，登记前的握手报文另受待定连接数和包长限制。
const willBudget = 64 << 20

func (l *link) reserveWill() bool {
	if l.will == nil || l.willBytes != 0 {
		// 刷新认证上下文后设备 ID 可能变化，同一次握手不重复申请。
		return true
	}
	w := *l.will
	size := int64(len(w.Topic) + len(w.Payload))
	for k, v := range w.Properties {
		size += int64(len(k) + len(v))
	}
	if !l.hub.wills.TryAcquire(size) {
		return false
	}
	l.willBytes = size
	l.hub.Metrics.WillBytes.Add(float64(size))

	// 仅长期保留已计量的数据，切断对 CONNECT 原始缓冲区的引用。
	w.Topic = strings.Clone(w.Topic)
	w.Payload = bytes.Clone(w.Payload)
	if len(w.Properties) > 0 {
		w.Properties = make(map[string]string, len(l.will.Properties))
		for k, v := range l.will.Properties {
			w.Properties[strings.Clone(k)] = strings.Clone(v)
		}
	} else {
		w.Properties = nil
	}
	l.will = &w
	return true
}

// 登记失败由 Connect 归还。成功后所有权转交给唯一完成关闭的路径，必要时等到异步发布结束。
func (l *link) releaseWill() {
	l.will = nil
	if l.willBytes != 0 {
		l.hub.Metrics.WillBytes.Sub(float64(l.willBytes))
		l.hub.wills.Release(l.willBytes)
		l.willBytes = 0
	}
}
