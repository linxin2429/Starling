package telemetry

import (
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protowire"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Identity 是一条记录的主体，直接从编码中读取，不解码载荷。
type Identity struct {
	MID, TenantID, ProductID, DeviceID uuid.UUID
	Type                               eventv1.DeviceEventType
	EventTime                          time.Time
}

// ParseIdentity 读取 DeviceEvent 的主体字段。重复字段、非规范 ID 和缺失字段都按损坏处理，
// 避免不同读者对同一条记录得出不同的租户。
func ParseIdentity(event []byte) (Identity, error) {
	var id Identity
	seen := 0
	for rest := event; len(rest) > 0; {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return Identity{}, ErrCorrupt
		}
		rest = rest[n:]
		if num > 5 && num != 7 {
			if n = protowire.ConsumeFieldValue(num, typ, rest); n < 0 {
				return Identity{}, ErrCorrupt
			}
			rest = rest[n:]
			continue
		}
		if seen&(1<<num) != 0 {
			return Identity{}, fmt.Errorf("%w: 主体字段重复", ErrCorrupt)
		}
		seen |= 1 << num
		if n = id.field(num, typ, rest); n < 0 {
			return Identity{}, ErrCorrupt
		}
		rest = rest[n:]
	}
	const required = 1<<1 | 1<<2 | 1<<3 | 1<<4 | 1<<5 | 1<<7
	if seen&required != required {
		return Identity{}, fmt.Errorf("%w: 缺少主体字段", ErrCorrupt)
	}
	return id, nil
}

func (id *Identity) field(num protowire.Number, typ protowire.Type, data []byte) int {
	if num == 2 {
		return id.kind(typ, data)
	}
	raw, n := protowire.ConsumeBytes(data)
	if typ != protowire.BytesType || n < 0 {
		return -1
	}
	if num == 7 {
		at, ok := timestamp(raw)
		if !ok {
			return -1
		}
		id.EventTime = at
		return n
	}
	value, err := idgen.Parse(string(raw))
	if err != nil || value == uuid.Nil || value.String() != string(raw) {
		return -1
	}
	switch num {
	case 1:
		id.MID = value
	case 3:
		id.TenantID = value
	case 4:
		id.ProductID = value
	case 5:
		id.DeviceID = value
	default:
		return -1
	}
	return n
}

func (id *Identity) kind(typ protowire.Type, data []byte) int {
	v, n := protowire.ConsumeVarint(data)
	if typ != protowire.VarintType || v > math.MaxInt32 {
		return -1
	}
	id.Type = eventv1.DeviceEventType(v)
	return n
}

func timestamp(data []byte) (time.Time, bool) {
	var seconds, nanos uint64
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 || typ != protowire.VarintType {
			return time.Time{}, false
		}
		data = data[n:]
		v, n := protowire.ConsumeVarint(data)
		if n < 0 {
			return time.Time{}, false
		}
		data = data[n:]
		switch num {
		case 1:
			seconds = v
		case 2:
			nanos = v
		default:
			return time.Time{}, false
		}
	}
	if nanos >= uint64(time.Second) {
		return time.Time{}, false
	}
	return time.Unix(int64(seconds), int64(nanos)).UTC(), true
}

// route 返回记录的事件类型段与 ce-type。遥测日志只产生属性和设备事件。
func (id *Identity) route() (token, ceType string, ok bool) {
	switch id.Type {
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY:
		return mq.EventTypeProp, mq.CETypePropertyReported, true
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT:
		return mq.EventTypeEvent, mq.CETypeEventReported, true
	default:
		return "", "", false
	}
}

// Expand 还原记录在 EVENTS 上应有的 subject 与标准头，使两条链路共用同一套解码、写库和规则求值代码。
// 租户取自该条记录，不沿用帧或上一条的取值。设备不属于该分区时按损坏处理。
func Expand(partition, partitions int, r *eventv1.TelemetryRecord) (*mq.Message, Identity, error) {
	id, err := ParseIdentity(r.GetEvent())
	if err != nil {
		return nil, Identity{}, err
	}
	token, ceType, ok := id.route()
	if !ok || mq.Partition(id.DeviceID, partitions) != partition {
		return nil, id, fmt.Errorf("%w: 事件类型或分区不符", ErrCorrupt)
	}
	mid := id.MID.String()
	h := make(nats.Header, 10)
	for _, kv := range [...][2]string{
		{mq.HeaderMsgID, mid},
		{mq.HeaderSpecVersion, mq.SpecVersion},
		{mq.HeaderID, mid},
		{mq.HeaderType, ceType},
		{mq.HeaderSource, mq.SourceOf("processor")},
		{mq.HeaderTime, id.EventTime.Format(mq.TimeLayout)},
		{mq.HeaderTenant, id.TenantID.String()},
		{mq.HeaderContentType, mq.ContentTypeProto},
	} {
		h[kv[0]] = []string{kv[1]}
	}
	if tp := r.GetTraceparent(); tp != "" {
		h[mq.HeaderTraceparent] = []string{tp}
	}
	return &mq.Message{
		Subject: mq.EventSubject(partition, token, id.TenantID, id.ProductID), Header: h, Data: r.GetEvent(),
	}, id, nil
}
