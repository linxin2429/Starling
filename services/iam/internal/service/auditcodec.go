package service

import (
	"fmt"
	"reflect"
	"sync"

	"google.golang.org/protobuf/proto"
)

// AuditCodec 是审计前后值的编码注册表：领域对象 → API 表示（proto），供 data.Auditor 按 sensitivity 脱敏
// （ADR-0028 第 2 条）。各子领域在 server 的 register_<domain>.go 中注册自己的类型。并发安全。
type AuditCodec struct {
	mu  sync.RWMutex
	fns map[reflect.Type]func(any) proto.Message
}

// NewAuditCodec 创建空的注册表。
func NewAuditCodec() *AuditCodec {
	return &AuditCodec{fns: map[reflect.Type]func(any) proto.Message{}}
}

// RegisterAuditValue 注册类型 T（通常为领域对象的指针类型）的编码函数。
func RegisterAuditValue[T any](c *AuditCodec, fn func(T) proto.Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fns[reflect.TypeFor[T]()] = func(v any) proto.Message {
		t, _ := v.(T) // 按类型索引，断言必然成功
		return fn(t)
	}
}

// EncodeAuditValue 实现 data.ValueEncoder；proto 消息原样返回，未注册的类型返回错误（不得静默丢失审计值）。
func (c *AuditCodec) EncodeAuditValue(v any) (proto.Message, error) {
	if m, ok := v.(proto.Message); ok {
		return m, nil
	}
	c.mu.RLock()
	fn, ok := c.fns[reflect.TypeOf(v)]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("iam: 审计值类型 %T 未注册编码", v)
	}
	return fn(v), nil
}
