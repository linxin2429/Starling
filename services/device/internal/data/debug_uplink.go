package data

import (
	"context"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// uplinkPublisher 是调试注入所需的同步发布接口（*mq.Publisher 实现）。
type uplinkPublisher interface {
	Publish(ctx context.Context, event mq.Event) (mq.PubAck, error)
}

// DebugUplink 将调试注入限制在设备所在分区的模拟上行主题（设计第 6.13 节）。
type DebugUplink struct {
	publisher  uplinkPublisher
	partitions int
}

var _ biz.UplinkInjector = (*DebugUplink)(nil)

// NewDebugUplink 创建调试发布器。partitions 与真实设备上行相同。
func NewDebugUplink(publisher uplinkPublisher, partitions int) *DebugUplink {
	return &DebugUplink{publisher: publisher, partitions: partitions}
}

// Prepare 校验信封后返回待执行的发布操作。接收时间取自 mid 的毫秒前缀，使按 mid 查询始终能定位该消息。
func (u *DebugUplink) Prepare(d *biz.Device, mid uuid.UUID, name string, payload []byte) (biz.PublishUplink, error) {
	at, ok := idgen.Timestamp(mid)
	if !ok {
		return nil, errorx.Internal(errorx.ReasonInternal, "模拟上行 mid 不是 UUIDv7")
	}
	envelope := &eventv1.UplinkEnvelope{
		Mid: mid.String(), Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, Simulated: true,
		TenantId: d.TenantID.String(), ProductId: d.ProductID.String(), DeviceId: d.ID.String(),
		ProductKey: d.ProductKey, DeviceName: d.Name, Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		Topic: name, Payload: payload, Qos: 1, ReceiveTime: timestamppb.New(at),
	}
	if err := protovalidate.Validate(envelope); err != nil {
		return nil, errorx.Internal(errorx.ReasonInternal, "模拟上行信封非法").WithCause(err)
	}
	event := mq.Event{
		Subject: mq.UplinkSimSubject(mq.Partition(d.ID, u.partitions)), Type: mq.CETypeUplinkReceived,
		ID: mid, Source: "/iot/device", Tenant: d.TenantID, Time: at, Payload: envelope,
	}
	return func(ctx context.Context) error {
		_, err := u.publisher.Publish(ctx, event)
		if mq.IsNoPubAck(err) {
			return errorx.DeadlineExceeded(errorx.ReasonTimeout, "未收到发布确认，请按 mid 查询报文记录").
				WithMetadata("mid", mid.String()).WithCause(err)
		}
		if err != nil {
			return biz.ErrUnavailable.WithCause(err)
		}
		return nil
	}, nil
}
