package aip

import (
	"fmt"
	"reflect"
	"sync"

	"google.golang.org/protobuf/proto"
)

// Codec 是「领域对象 → API 表示（proto）」的编码注册表，按值的动态类型分派。服务通常在装配时创建两个实例：
//
//   - 审计前后值（data 层的 Auditor 据 API 表示按 sensitivity 脱敏，ADR-0028 第 2 条）；
//   - data 层不直接编码的事件载荷。
//
// 各子领域在 server 的 register_<domain>.go 中注册自己的类型。并发安全。
type Codec struct {
	kind string
	mu   sync.RWMutex
	fns  map[reflect.Type]func(any) (proto.Message, error)
}

// NewCodec 创建空的注册表；kind 为用途说明（出现在错误中，如「审计值」「事件载荷」）。
func NewCodec(kind string) *Codec {
	return &Codec{kind: kind, fns: map[reflect.Type]func(any) (proto.Message, error){}}
}

// Register 注册类型 T（领域对象或其指针类型）的编码函数；同一类型重复注册时后者覆盖前者。
func Register[T any](c *Codec, fn func(T) (proto.Message, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fns[reflect.TypeFor[T]()] = func(v any) (proto.Message, error) {
		t, _ := v.(T) // 按类型索引，断言必然成功
		return fn(t)
	}
}

// Encode 把 v 编码为 API 表示：proto 消息原样返回；未注册的类型、编码函数返回错误或 nil 消息时返回错误
// （不得静默丢失审计值或事件内容）。
func (c *Codec) Encode(v any) (proto.Message, error) {
	if m, ok := v.(proto.Message); ok {
		return m, nil
	}
	c.mu.RLock()
	fn, ok := c.fns[reflect.TypeOf(v)]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("aip: %s类型 %T 未注册编码", c.kind, v)
	}
	m, err := fn(v)
	if err != nil {
		return nil, fmt.Errorf("aip: 编码%s %T: %w", c.kind, v, err)
	}
	if m == nil {
		return nil, fmt.Errorf("aip: 编码%s %T: 编码结果为空", c.kind, v)
	}
	return m, nil
}
