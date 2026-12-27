// Package inbound 负责检查下行、按类型分派、去重与应答。
package inbound

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
)

// PropertySet 保留属性设置的原始 JSON，避免大整数精度损失。
type PropertySet struct {
	ID     string
	Time   time.Time
	Params map[string]json.RawMessage
}

// ServiceCall 是已完成结构校验的服务调用。
type ServiceCall struct {
	ID      string
	Service string
	Time    time.Time
	Params  json.RawMessage
}

// Service 保存一个服务的处理函数和执行时限。
type Service struct {
	Handle  func(context.Context, ServiceCall) (any, error)
	Timeout time.Duration
}

// Raw 保存一个透传处理器以及应用提供的帧解析和错误编码函数。
type Raw struct {
	Handle func(context.Context, []byte) ([]byte, error)
	ID     func([]byte) (string, bool)
	Error  func([]byte, int) ([]byte, bool)
}

// User 保存一个自定义订阅。
type User struct {
	Filter string
	Handle func(context.Context, string, []byte)
}

// Handlers 是启动客户端前登记的下行处理函数，启动后只读。
type Handlers struct {
	Set       func(context.Context, PropertySet) error
	Get       func(context.Context, []string) (map[string]any, error)
	Services  map[string]Service
	Raw       Raw
	RawReply  func(context.Context, []byte)
	Users     []User
	Broadcast func(context.Context, string, []byte)
}

// Failure 是允许写回应答的、显式声明的设备错误。
type Failure struct {
	Code    alink.Code
	Message string
}

// Error 返回业务错误消息，供本地调用者读取。
func (f *Failure) Error() string { return f.Message }

// Error 给下行应答指定协议码或设备自定义码。
func Error(code int, msg string) error {
	if code < 400 || code > 19999 || (code >= 10000 && code < 10100) {
		return errors.New("device: 无效或保留的设备错误码")
	}
	return &Failure{Code: alink.Code(code), Message: msg}
}
