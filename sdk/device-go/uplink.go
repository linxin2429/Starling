package device

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/json/jsontext"
	"errors"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/sdk/device-go/internal/outbox"
)

type reportSettings struct {
	publicationID string
	timestamp     time.Time
	noReply, qos0 bool
	complete      func(*Receipt, error)
}

// ReportOption 自定义单次上报行为。
type ReportOption func(*reportSettings) error

// WithTimestamp 指定上报的采样时间，默认取当前设备时间。
func WithTimestamp(t time.Time) ReportOption {
	return func(o *reportSettings) error {
		if t.IsZero() || t.UnixMilli() < 0 {
			return alink.ErrInvalidTimestamp
		}
		o.timestamp = t
		return nil
	}
}

// WithoutReply 只等待平台的 MQTT 确认，无须等待应用应答。
func WithoutReply() ReportOption {
	return func(o *reportSettings) error { o.noReply = true; return nil }
}

// WithQoS0 直接写出，不排队，不等待确认或应答。
func WithQoS0() ReportOption {
	return func(o *reportSettings) error { o.noReply = true; o.qos0 = true; return nil }
}

// WithPublicationID 为 Publish、PublishRaw、PublishUser 的回执与回调关联应用标识。
// 该标识不进入报文，也不用于匹配应答。
func WithPublicationID(id string) ReportOption {
	return func(o *reportSettings) error {
		if id == "" || o.publicationID != "" {
			return errReportOption
		}
		o.publicationID = id
		return nil
	}
}

// WithCompletion 使方法在入队后立即返回报文 ID，结束时恰好回调一次，回调不可阻塞。
// 入队失败时不调用 f。不可与 WithQoS0 合用。
func WithCompletion(f func(*Receipt, error)) ReportOption {
	return func(o *reportSettings) error {
		if f == nil || o.complete != nil {
			return errReportOption
		}
		o.complete = f
		return nil
	}
}

var errReportOption = errors.New("device: 无效的上报选项组合")

func reportOptions(opts []ReportOption, publish bool) (reportSettings, error) {
	var r reportSettings
	for _, opt := range opts {
		if opt == nil {
			return r, errReportOption
		}
		if err := opt(&r); err != nil {
			return r, err
		}
	}
	if (publish && (r.noReply || !r.timestamp.IsZero())) || (!publish && r.publicationID != "") ||
		(r.qos0 && r.complete != nil) {
		return r, errReportOption
	}
	return r, nil
}

func newPrefix() string {
	var b [7]byte
	rand.Read(b[:])
	return base32.StdEncoding.EncodeToString(b[:])[:10] + "-"
}

func (c *Client) nextID() string { return c.prefix + strconv.FormatUint(c.serial.Add(1), 36) }

// ReportProperties 上报属性，默认等待持久化确认和应用应答。
func (c *Client) ReportProperties(ctx context.Context, props Properties, opts ...ReportOption) (*Receipt, error) {
	params, err := c.propertyParams(props)
	if err != nil {
		return nil, err
	}
	return c.report(ctx, topic.KindPropertyPost, "", params, opts)
}

// ReportEvent 上报一个事件，params 为事件输出参数。
func (c *Client) ReportEvent(ctx context.Context, eventID string, params any, opts ...ReportOption) (*Receipt, error) {
	data, err := c.eventParams(eventID, params)
	if err != nil {
		return nil, err
	}
	return c.report(ctx, topic.KindEventPost, eventID, data, opts)
}

// ReportBatch 上报一批最多 500 个属性或事件采样点。
func (c *Client) ReportBatch(ctx context.Context, batch *Batch, opts ...ReportOption) (*Receipt, error) {
	data, err := c.batchParams(batch)
	if err != nil {
		return nil, err
	}
	return c.report(ctx, topic.KindBatchPost, "", data, opts)
}

func (c *Client) report(ctx context.Context, kind topic.Kind, id string, params jsontext.Value,
	opts []ReportOption,
) (*Receipt, error) {
	o, err := reportOptions(opts, false)
	if err != nil {
		return nil, err
	}
	if o.timestamp.IsZero() {
		o.timestamp = c.o.clock()
	}
	name := topic.Build(kind, c.cfg.ProductKey, c.cfg.DeviceName, id)
	info, err := topic.Classify(name)
	if err != nil {
		return nil, ErrTopicNotAllowed
	}
	r := alink.Request{ID: c.nextID(), Timestamp: alink.NewTimestamp(o.timestamp), Params: params, NoReply: o.noReply}
	payload, err := alink.EncodeRequest(r)
	if err != nil {
		return nil, err
	}
	msg := outbox.Message{Topic: name, Method: info.Method, ID: r.ID, Payload: payload, WaitReply: !o.noReply}
	if o.qos0 {
		return c.out.QoS0(ctx, msg)
	}
	return c.out.Submit(ctx, msg, o.complete)
}

// PublishRaw 上报透传帧，只等待 MQTT 确认。透传应答由 HandleRawReply 接收。
func (c *Client) PublishRaw(ctx context.Context, payload []byte, opts ...ReportOption) (*Receipt, error) {
	return c.Publish(ctx, topic.Build(topic.KindUpRaw, c.cfg.ProductKey, c.cfg.DeviceName, ""), payload, opts...)
}

// PublishUser 向自定义 Topic 发布内容。path 为 user 之后的相对路径。
func (c *Client) PublishUser(ctx context.Context, path string, payload []byte, opts ...ReportOption) (*Receipt, error) {
	return c.Publish(ctx, topic.UserTopic(c.cfg.ProductKey, c.cfg.DeviceName, path), payload, opts...)
}

// Publish 写入本设备的上行 Topic，不解析报文 ID，只等待 MQTT 确认。可用 WithCompletion 和 WithPublicationID。
func (c *Client) Publish(ctx context.Context, name string, payload []byte, opts ...ReportOption) (*Receipt, error) {
	o, err := reportOptions(opts, true)
	if err != nil {
		return nil, err
	}
	info, err := topic.Classify(name)
	if err != nil || info.ProductKey != c.cfg.ProductKey || info.DeviceName != c.cfg.DeviceName ||
		(info.Kind != topic.KindUser && (info.Direction != topic.DirectionUp || info.Kind == topic.KindRegister)) {
		return nil, ErrTopicNotAllowed
	}
	if len(payload) > alink.MaxPayloadBytes {
		return nil, ErrPayloadTooLarge
	}
	msg := outbox.Message{Topic: name, Method: info.Method, ID: o.publicationID, Payload: bytes.Clone(payload)}
	return c.out.Submit(ctx, msg, o.complete)
}
