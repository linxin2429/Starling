package engine

import (
	"encoding/base64"
	"strings"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const propertyPrefix = "mqtt.user."

func message(name string, qos byte, payload []byte, props *packets.Properties) *biz.Message {
	m := &biz.Message{Topic: name, QoS: qos, Payload: payload}
	if len(name) > topic.MaxTopicBytes || strings.Count(strings.TrimPrefix(name, "/"), "/") >= topic.MaxTopicLevels {
		m.Problem = biz.TopicTooLong
		return m
	}
	properties, ok := uplinkProperties(props)
	if !ok {
		m.Problem = biz.UserPropertyTooLarge
		return m
	}
	m.Properties = properties
	return m
}

func uplinkProperties(p *packets.Properties) (map[string]string, bool) {
	if len(p.User) == 0 && p.ContentType == "" && p.ResponseTopic == "" && len(p.CorrelationData) == 0 {
		return nil, true
	}
	if len(p.User) > 16 {
		return nil, false
	}
	values := make(map[string]string, len(p.User)+4)
	size := 0
	for _, prop := range p.User {
		size += len(prop.Key) + len(prop.Val)
		if size > 4096 {
			return nil, false
		}
		k := propertyKey(prop.Key)
		if _, ok := values[k]; !ok {
			values[k] = prop.Val
		}
	}
	if p.ContentType != "" {
		values["mqtt.content_type"] = p.ContentType
	}
	if p.ResponseTopic != "" {
		values["mqtt.response_topic"] = p.ResponseTopic
	}
	if len(p.CorrelationData) > 0 {
		values["mqtt.correlation_data"] = base64.StdEncoding.EncodeToString(p.CorrelationData)
	}
	return values, true
}

// 先按 Unicode 小写，再逐字符映射到 ASCII。跨字节字符只替换为一个下划线。
func propertyKey(key string) string {
	var b strings.Builder
	b.Grow(64)
	b.WriteString(propertyPrefix)
	for _, v := range strings.ToLower(key) {
		if b.Len() == 64 {
			break
		}
		if (v < 'a' || v > 'z') && (v < '0' || v > '9') && v != '.' && v != '_' {
			v = '_'
		}
		b.WriteByte(byte(v))
	}
	return b.String()
}
