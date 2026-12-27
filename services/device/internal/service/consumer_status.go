package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// StatusEventType 是设备状态事件的 ce-type（messaging-nats.md 的事件表，processor 产出，设计第 6.6 节）。
const StatusEventType = "iot.device.status.changed.v1"

// statusStates 把消息体的连接状态映射为 device_connectivity.state 的取值。
var statusStates = map[eventv1.ConnectivityState]biz.ConnState{
	eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE:  biz.ConnOnline,
	eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE: biz.ConnOffline,
	eventv1.ConnectivityState_CONNECTIVITY_STATE_SLEEP:   biz.ConnSleeping,
}

// statusProtocols 把接入协议映射为小写协议名（Device.connectivity.protocol，未指定为空串）。
var statusProtocols = map[eventv1.Protocol]string{
	eventv1.Protocol_PROTOCOL_UNSPECIFIED: "",
	eventv1.Protocol_PROTOCOL_MQTT:        "mqtt",
	eventv1.Protocol_PROTOCOL_HTTP:        "http",
	eventv1.Protocol_PROTOCOL_COAP:        "coap",
	eventv1.Protocol_PROTOCOL_LWM2M:       "lwm2m",
	eventv1.Protocol_PROTOCOL_TCP:         "tcp",
	eventv1.Protocol_PROTOCOL_UDP:         "udp",
	eventv1.Protocol_PROTOCOL_GB28181:     "gb28181",
	eventv1.Protocol_PROTOCOL_CLOUD:       "cloud",
}

// StatusConsumer 是 device-status 的消息处理器（传输层，MQ-02，设计第 6.6 节）：校验并解码 EVENTS 流上的状态事件，交给
// biz.ConnectivityUsecase 落库，并把结果映射为 pkg/mq 的确认语义。按批处理，span 由 pkg/mq 按批建立并关联各条消息；
// 高频路径不逐条打日志（LOG-60），失败由 pkg/mq 在重投与转入 DLQ 时记录。
type StatusConsumer struct {
	uc *biz.ConnectivityUsecase
}

// NewStatusConsumer 创建状态事件处理器。
func NewStatusConsumer(uc *biz.ConnectivityUsecase) *StatusConsumer { return &StatusConsumer{uc: uc} }

// HandleBatch 实现 mq.BatchHandler：非状态事件与模拟事件跳过（MQ-51，Ack 并计为 skipped）；格式非法、租户不一致与字段
// 非法以 mq.Permanent 返回（计为 invalid，进 dlq.device.device-status）。其余事件按租户分组，每个租户一个事务，数据库
// 错误只作用于该租户的事件，由 pkg/mq 退避重投。
func (c *StatusConsumer) HandleBatch(ctx context.Context, ds []*mq.Delivery) []error {
	errs := make([]error, len(ds))
	evs := make([]biz.StatusEvent, len(ds))
	var tenants []uuid.UUID
	groups := make(map[uuid.UUID][]int)
	for i, d := range ds {
		if evs[i], errs[i] = c.decode(d); errs[i] != nil {
			continue
		}
		tenant := evs[i].TenantID
		if _, ok := groups[tenant]; !ok {
			tenants = append(tenants, tenant)
		}
		groups[tenant] = append(groups[tenant], i)
	}
	for _, tenant := range tenants {
		indexes := groups[tenant]
		batch := make([]biz.StatusEvent, len(indexes))
		for j, i := range indexes {
			batch[j] = evs[i]
		}
		if _, err := c.uc.Apply(systemContext(ctx, tenant), tenant, batch); err != nil {
			for _, i := range indexes {
				errs[i] = err
			}
		}
	}
	return errs
}

func (c *StatusConsumer) decode(d *mq.Delivery) (biz.StatusEvent, error) {
	if d.Type() != StatusEventType {
		return biz.StatusEvent{}, mq.ErrSkip
	}
	ev, err := decodeStatus(&d.Message)
	switch {
	case errors.Is(err, mq.ErrSkip):
		return ev, err
	case err != nil:
		return ev, mq.Permanent(c.uc.Reject(err))
	}
	if err = c.uc.Check(ev); err != nil {
		return ev, mq.Permanent(err)
	}
	return ev, nil
}

// decodeStatus 校验 subject（iot.evt.{p}.status.{tenant}.{pid}）、ce-tenant 与消息体（DeviceEvent STATUS）的租户一致，
// 并转换为领域事件；字段取值的校验在 biz（StatusEvent.Validate）。
func decodeStatus(m *mq.Message) (biz.StatusEvent, error) {
	tenant := m.Tenant()
	if tenant == uuid.Nil {
		return biz.StatusEvent{}, errors.New("缺少 ce-tenant")
	}
	tokens := strings.Split(m.Subject, ".")
	if len(tokens) != 6 || tokens[0] != "iot" || tokens[1] != "evt" || tokens[3] != mq.EventTypeStatus {
		return biz.StatusEvent{}, fmt.Errorf("subject %q 不是状态事件", m.Subject)
	}
	if tokens[4] != idgen.Compact(tenant) {
		return biz.StatusEvent{}, errors.New("subject 的租户段与 ce-tenant 不一致")
	}
	var pb eventv1.DeviceEvent
	if err := m.Unmarshal(&pb); err != nil {
		return biz.StatusEvent{}, err
	}
	if pb.GetType() != eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS {
		return biz.StatusEvent{}, fmt.Errorf("事件类型为 %s，期望 STATUS", pb.GetType())
	}
	if pb.GetTenantId() != tenant.String() {
		return biz.StatusEvent{}, errors.New("消息体 tenant_id 与 ce-tenant 不一致")
	}
	// 模拟上行不会生成状态事件。即使上游误发，也不能激活设备或改变真实在线状态。
	if pb.GetSimulated() {
		return biz.StatusEvent{}, mq.ErrSkip
	}
	return statusFromProto(tenant, &pb)
}

func statusFromProto(tenant uuid.UUID, pb *eventv1.DeviceEvent) (biz.StatusEvent, error) {
	deviceID, err := uuid.Parse(pb.GetDeviceId())
	if err != nil {
		return biz.StatusEvent{}, fmt.Errorf("device_id 非法: %w", err)
	}
	conn := pb.GetConnectivity()
	if conn == nil {
		return biz.StatusEvent{}, errors.New("缺少 connectivity")
	}
	if err := pb.GetEventTime().CheckValid(); err != nil {
		return biz.StatusEvent{}, fmt.Errorf("event_time 非法: %w", err)
	}
	state, ok := statusStates[conn.GetState()]
	if !ok {
		return biz.StatusEvent{}, fmt.Errorf("连接状态 %s 未知", conn.GetState())
	}
	protocol, ok := statusProtocols[conn.GetProtocol()]
	if !ok {
		return biz.StatusEvent{}, fmt.Errorf("接入协议 %d 未知", conn.GetProtocol())
	}
	return biz.StatusEvent{
		TenantID: tenant, DeviceID: deviceID, State: state, Epoch: conn.GetEpoch(), Reason: conn.GetReason(),
		Protocol: protocol, EventTime: pb.GetEventTime().AsTime(),
	}, nil
}
