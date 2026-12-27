package device

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// Properties 的键是属性标识符，可写成 module:identifier，值为可编码成 JSON 的取值或 PropertyValue。
type Properties map[string]any

// PropertyValue 指定一个属性的取值与采样时间。
type PropertyValue struct {
	Value any
	Time  time.Time
}

type point struct {
	Value jsontext.Value `json:"value"`
	Time  int64          `json:"time"`
}

type sample struct {
	id    string
	value any
	at    time.Time
	event bool
}

// Batch 组合属性与事件采样点，每个点都有独立采样时间。构造时应由一个 goroutine 持有。
type Batch struct{ samples []sample }

// NewBatch 创建可复用的空批次。
func NewBatch() *Batch { return &Batch{} }

// AddProperties 将同一个采样时刻的属性加入批次。值不可再使用 PropertyValue。
func (b *Batch) AddProperties(t time.Time, props Properties) *Batch {
	for id, v := range props {
		b.samples = append(b.samples, sample{id: id, value: v, at: t})
	}
	return b
}

// AddEvent 加入一个事件及其输出参数。
func (b *Batch) AddEvent(t time.Time, eventID string, params any) *Batch {
	b.samples = append(b.samples, sample{id: eventID, value: params, at: t, event: true})
	return b
}

func (c *Client) batchParams(batch *Batch) (jsontext.Value, error) {
	if batch == nil {
		return nil, errors.New("device: 批次不能为空指针")
	}
	if len(batch.samples) > 500 {
		return nil, ErrPayloadTooLarge
	}
	var params struct {
		Properties map[string][]point `json:"properties,omitempty"`
		Events     map[string][]point `json:"events,omitempty"`
	}
	params.Properties = make(map[string][]point)
	params.Events = make(map[string][]point)
	for _, s := range batch.samples {
		if s.at.IsZero() || s.at.UnixMilli() < 0 {
			return nil, alink.ErrInvalidTimestamp
		}
		values := params.Properties
		var raw jsontext.Value
		var err error
		if s.event {
			raw, err = c.eventValue(s.id, s.value)
			values = params.Events
		} else {
			raw, err = property(c.cfg.ThingModel, s.id, s.value)
		}
		if err != nil {
			return nil, err
		}
		values[s.id] = append(values[s.id], point{Value: raw, Time: s.at.UnixMilli()})
	}
	return encode(params)
}

func (c *Client) propertyParams(props Properties) (jsontext.Value, error) {
	if len(props) > 200 {
		return nil, ErrPayloadTooLarge
	}
	// 无物模型且没有独立采样时间时，整张表一次编码即可，不需要为每个点分配中间 JSON。
	if c.cfg.ThingModel == nil && simpleProperties(props) {
		return encode(props)
	}
	values := make(map[string]jsontext.Value, len(props))
	for k, v := range props {
		var at time.Time
		if x, ok := v.(PropertyValue); ok {
			at, v = x.Time, x.Value
			if at.IsZero() || at.UnixMilli() < 0 {
				return nil, alink.ErrInvalidTimestamp
			}
		}
		b, err := property(c.cfg.ThingModel, k, v)
		if err != nil {
			return nil, err
		}
		if !at.IsZero() {
			b, err = encode(point{Value: b, Time: at.UnixMilli()})
			if err != nil {
				return nil, err
			}
		}
		values[k] = b
	}
	return encode(values)
}

func simpleProperties(props Properties) bool {
	for _, v := range props {
		switch v.(type) {
		case PropertyValue, *PropertyValue:
			return false
		}
	}
	return true
}

func property(m *tsl.Validator, id string, v any) (jsontext.Value, error) {
	switch v.(type) {
	case PropertyValue, *PropertyValue:
		return nil, errors.New("device: 不可重复指定采样时间")
	}
	raw, err := encode(v)
	if err != nil || m == nil {
		return raw, err
	}
	val, err := m.Property(id, raw)
	if err != nil {
		return nil, err
	}
	return val.AppendJSON(nil), nil
}

func (c *Client) eventValue(id string, params any) (jsontext.Value, error) {
	if !c.validID(topic.KindEventPost, id) {
		return nil, ErrTopicNotAllowed
	}
	if params == nil {
		params = struct{}{}
	}
	raw, err := encode(params)
	if err != nil || c.cfg.ThingModel == nil {
		return raw, err
	}
	_, data, err := c.cfg.ThingModel.Event(id, raw)
	return data, err
}

func (c *Client) eventParams(id string, params any) (jsontext.Value, error) {
	raw, err := c.eventValue(id, params)
	if err != nil {
		return nil, err
	}
	return encode(struct {
		Value jsontext.Value `json:"value"`
	}{raw})
}

func encode(v any) (jsontext.Value, error) {
	b, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return nil, errors.New("device: 参数无法编码为 JSON")
	}
	return b, nil
}
