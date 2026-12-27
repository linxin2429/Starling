package device

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/sdk/device-go/internal/inbound"
)

// PropertySet 是一次属性设置，参数保留原始 JSON。
type PropertySet = inbound.PropertySet

// ServiceCall 是一次服务调用，参数保留原始 JSON。
type ServiceCall = inbound.ServiceCall

// Error 给下行应答指定协议错误码或 10100～19999 的设备自定义码。
// msg 会原样发给平台，请勿写入敏感数据。
func Error(code int, msg string) error { return inbound.Error(code, msg) }

// ServiceOption 是针对单项服务的配置。
type ServiceOption func(*inbound.Service)

// WithHandlerTimeout 设置服务的执行时限，可用于长时间执行的异步服务。
func WithHandlerTimeout(d time.Duration) ServiceOption {
	return func(s *inbound.Service) { s.Timeout = d }
}

// RawOption 自定义透传帧的业务行为。
type RawOption func(*inbound.Raw)

// WithRawID 从自定义帧中提取稳定的请求 ID。未提供时每次下行都执行。
func WithRawID(f func(payload []byte) (id string, ok bool)) RawOption {
	return func(r *inbound.Raw) { r.ID = f }
}

// WithRawErrorEncoder 将透传处理错误编码为应用自定义的应答帧。
func WithRawErrorEncoder(f func(payload []byte, code int) (reply []byte, ok bool)) RawOption {
	return func(r *inbound.Raw) { r.Error = f }
}

var errHandler = errors.New("device: 处理函数不能为空或重复登记")

func (c *Client) register(ok bool, fn func(*inbound.Handlers) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.running {
		return ErrRunning
	}
	if !ok {
		return errHandler
	}
	return fn(&c.handlers)
}

// HandlePropertySet 注册属性设置处理函数。属性设置、获取和透传按到达顺序串行执行。
func (c *Client) HandlePropertySet(h func(ctx context.Context, req PropertySet) error) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		if r.Set != nil {
			return errHandler
		}
		r.Set = h
		return nil
	})
}

// HandlePropertyGet 注册属性获取处理函数。空列表表示读取全部属性。
func (c *Client) HandlePropertyGet(h func(ctx context.Context, ids []string) (map[string]any, error)) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		if r.Get != nil {
			return errHandler
		}
		r.Get = h
		return nil
	})
}

// HandleService 注册某项服务的处理函数。多个请求可并发执行。
func (c *Client) HandleService(id string, h func(ctx context.Context, call ServiceCall) (any, error),
	opts ...ServiceOption,
) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		if !c.validID(topic.KindService, id) {
			return ErrTopicNotAllowed
		}
		if r.Services == nil {
			r.Services = make(map[string]inbound.Service)
		}
		if _, exists := r.Services[id]; exists {
			return errHandler
		}
		s := inbound.Service{Handle: h, Timeout: c.cfg.HandlerTimeout}
		for _, opt := range opts {
			if opt != nil {
				opt(&s)
			}
		}
		if err := bounded("HandlerTimeout", s.Timeout, time.Second, 24*time.Hour); err != nil {
			return err
		}
		r.Services[id] = s
		return nil
	})
}

// HandleRaw 注册透传下行处理函数。成功返回空切片时不应答。
func (c *Client) HandleRaw(h func(ctx context.Context, payload []byte) ([]byte, error), opts ...RawOption) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		if r.Raw.Handle != nil {
			return errHandler
		}
		r.Raw.Handle = h
		for _, opt := range opts {
			if opt != nil {
				opt(&r.Raw)
			}
		}
		return nil
	})
}

// HandleRawReply 注册透传上行的应答处理函数，应用负责解析和配对。
func (c *Client) HandleRawReply(h func(ctx context.Context, payload []byte)) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		if r.RawReply != nil {
			return errHandler
		}
		r.RawReply = h
		return nil
	})
}

// HandleUser 注册自定义 Topic 处理函数。filter 可为相对于 user 的路径或本设备的完整过滤器。
func (c *Client) HandleUser(filter string, h func(ctx context.Context, topic string, payload []byte)) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		prefix := topic.UserTopic(c.cfg.ProductKey, c.cfg.DeviceName, "")
		path := strings.TrimPrefix(filter, prefix)
		if topic.ValidateUserClass(c.cfg.ProductKey, path, topic.AccessSub) != nil {
			return ErrTopicNotAllowed
		}
		for _, u := range r.Users {
			if u.Filter == prefix+path {
				return errHandler
			}
		}
		if len(c.filters()) >= 100 {
			return errors.New("device: 订阅数超过 100")
		}
		r.Users = append(r.Users, inbound.User{Filter: prefix + path, Handle: h})
		return nil
	})
}

// HandleBroadcast 注册产品广播处理函数，接收广播路径与原始负载。
func (c *Client) HandleBroadcast(h func(ctx context.Context, path string, payload []byte)) error {
	return c.register(h != nil, func(r *inbound.Handlers) error {
		if r.Broadcast != nil {
			return errHandler
		}
		if len(c.filters()) >= 100 {
			return errors.New("device: 订阅数超过 100")
		}
		r.Broadcast = h
		return nil
	})
}

func (c *Client) filters() []string {
	filters := []string{"/sys/" + c.cfg.ProductKey + "/" + c.cfg.DeviceName + "/#"}
	if c.handlers.Broadcast != nil {
		filters = append(filters, topic.BroadcastTopic(c.cfg.ProductKey, "#"))
	}
	for _, u := range c.handlers.Users {
		filters = append(filters, u.Filter)
	}
	return filters
}

func (c *Client) validID(kind topic.Kind, id string) bool {
	i, err := topic.Classify(topic.Build(kind, c.cfg.ProductKey, c.cfg.DeviceName, id))
	return err == nil && i.Kind == kind && !i.Reply && i.Identifier == id
}
