package sdkdevice

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strconv"
	"strings"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/load"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

type event struct {
	N int64 `json:"n"`
}

func properties(m load.Message, i int) device.Properties {
	seq := m.Seq + int64(i)
	p := make(device.Properties, m.Width)
	p["seq"] = seq
	if m.PlannedMS != 0 {
		p["temp"] = m.Temperature
		return p
	}
	for n := 1; n < m.Width; n++ {
		p["v"+strconv.Itoa(n)] = value(seq, n)
	}
	if m.Extra {
		p["extra"] = strings.Repeat("s", 8192)
	}
	return p
}

func batch(m load.Message) *device.Batch {
	b := device.NewBatch()
	for i := range m.Properties {
		b.AddProperties(time.UnixMilli(m.PropertyTime(i)), properties(m, i))
	}
	for j := range m.Events {
		b.AddEvent(time.UnixMilli(m.EventTime(j)), "sample", event{m.EventNo + int64(j)})
	}
	return b
}

func (d *driver) supplement(id string) (string, []byte, error) {
	name := topic.Build(topic.KindPropertySet, d.slot.Product.ProductKey, d.slot.Credential.DeviceName, "")
	info, err := topic.Classify(name)
	if err != nil {
		return "", nil, err
	}
	b, err := alink.EncodeReply(alink.Reply{ID: id, Code: alink.CodeOK, Data: jsontext.Value("{}")})
	return info.ReplyTopic(), b, err
}

// 与 SDK 的 point 字段顺序相同。确定性编码保证平台收到的是已经应答的原报文。
type point struct {
	Value any   `json:"value"`
	Time  int64 `json:"time"`
}

func points(m load.Message) any {
	var data struct {
		Properties map[string][]point `json:"properties,omitempty"`
		Events     map[string][]point `json:"events,omitempty"`
	}
	data.Properties = map[string][]point{}
	for i := range m.Properties {
		for k, v := range properties(m, i) {
			data.Properties[k] = append(data.Properties[k], point{v, m.PropertyTime(i)})
		}
	}
	data.Events = map[string][]point{}
	for i := range m.Events {
		data.Events["sample"] = append(data.Events["sample"], point{event{m.EventNo + int64(i)}, m.EventTime(i)})
	}
	return data
}

func original(m load.Message, id, pk, dn string) (string, []byte, error) {
	var payload any
	var kind topic.Kind
	var key string
	switch m.Kind {
	case load.Property:
		kind = topic.KindPropertyPost
		payload = properties(m, 0)
	case load.Event:
		kind = topic.KindEventPost
		key = "sample"
		payload = map[string]event{"value": {m.EventNo}}
	case load.Batch:
		kind = topic.KindBatchPost
		payload = points(m)
	default:
		return "", nil, errFrame
	}
	params, err := json.Marshal(payload, json.Deterministic(true))
	if err != nil {
		return "", nil, err
	}
	b, err := alink.EncodeRequest(alink.Request{
		ID:        id,
		Timestamp: alink.NewTimestamp(time.UnixMilli(m.Timestamp)), Params: params,
	})
	return topic.Build(kind, pk, dn, key), b, err
}

func (d *driver) replay(ctx context.Context, m load.Message, id string) {
	name, b, err := original(m, id, d.slot.Product.ProductKey, d.slot.Credential.DeviceName)
	if err != nil {
		d.slot.ReplayFailed()
		return
	}
	d.wg.Add(1)
	finish := device.WithCompletion(func(r *device.Receipt, err error) {
		defer d.wg.Done()
		if replayConfirmed(r, err) {
			d.slot.Replayed(m)
		} else {
			d.slot.ReplayFailed()
		}
	})
	if _, err := d.client.Publish(ctx, name, b, finish); err != nil {
		d.wg.Done()
		d.slot.ReplayFailed()
	}
}

// 场景重发必须成功获得 PUBACK，发起尝试或停机时确认结果未知都不能计为成功。
func replayConfirmed(r *device.Receipt, err error) bool {
	return err == nil && r != nil && r.Attempts > 0 && r.Committed
}
