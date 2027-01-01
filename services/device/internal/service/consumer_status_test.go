package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// resultCounts 记录消费者用例的结果计数（biz.ConnectivityMetrics 与 biz.ProductDeletedMetrics）。
type resultCounts struct {
	counts   map[string]int
	retained int64
}

func (m *resultCounts) StatusEvent(result string, _ biz.ConnState) { m.counts[result]++ }
func (m *resultCounts) ProductDeletion(result string)              { m.counts[result]++ }
func (m *resultCounts) RetainedDevices(n int64)                    { m.retained += n }

var statusTime = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)

// statusEvent 返回合法状态事件的消息体。
func statusEvent() *eventv1.DeviceEvent {
	return &eventv1.DeviceEvent{
		Mid: "m-1", Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS, TenantId: convTenant.String(),
		ProductId: convOrg.String(), DeviceId: convID.String(), EventTime: timestamppb.New(statusTime),
		Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
			State: eventv1.ConnectivityState_CONNECTIVITY_STATE_SLEEP, Epoch: 7, Reason: "keepalive_timeout",
			Protocol: eventv1.Protocol_PROTOCOL_LWM2M,
		}},
	}
}

// delivery 构造一次投递：subject、ce-type、ce-tenant 与消息体。
func delivery(t *testing.T, subject, ceType string, tenant uuid.UUID, body proto.Message) *mq.Delivery {
	t.Helper()
	data, err := proto.Marshal(body)
	require.NoError(t, err)
	h := nats.Header{}
	h[mq.HeaderType] = []string{ceType}
	if tenant != uuid.Nil {
		h[mq.HeaderTenant] = []string{tenant.String()}
	}
	h[mq.HeaderTime] = []string{statusTime.Format(mq.TimeLayout)}
	return &mq.Delivery{Message: mq.Message{Subject: subject, Header: h, Data: data}}
}

func statusSubject(tenant uuid.UUID) string {
	return mq.EventSubject(3, mq.EventTypeStatus, tenant, convOrg)
}

func newStatusConsumer(t *testing.T) (*StatusConsumer, *mock.MockConnectivityRepo, *resultCounts) {
	t.Helper()
	repo := mock.NewMockConnectivityRepo(gomock.NewController(t))
	m := &resultCounts{counts: map[string]int{}}
	uc := biz.NewConnectivityUsecase(biz.ConnectivityDeps{Tx: directTx{}, Repo: repo, Metrics: m})
	return NewStatusConsumer(uc), repo, m
}

// TestStatusConsumerApplies 覆盖正常路径：字段映射（休眠、LwM2M）、以 device 的服务主体写入（created_by 为 system:device）。
func TestStatusConsumerApplies(t *testing.T) {
	c, repo, m := newStatusConsumer(t)
	repo.EXPECT().LockDevices(gomock.Any(), convTenant, []uuid.UUID{convID}, map[uuid.UUID]time.Time{convID: statusTime}).
		Return(map[uuid.UUID]*time.Time{convID: nil}, nil)
	repo.EXPECT().MergeConnectivity(gomock.Any(), convTenant, []biz.StatusEvent{{
		TenantID: convTenant, DeviceID: convID, State: biz.ConnSleeping, Epoch: 7, Reason: "keepalive_timeout",
		Protocol: "lwm2m", EventTime: statusTime,
	}}).DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ []biz.StatusEvent) ([]uuid.UUID, error) {
		assert.Equal(t, "system:device", biz.CreatedBy(ctx), "消费者以 device 的服务主体写入")
		return []uuid.UUID{convID}, nil
	})
	repo.EXPECT().SetActivateTimes(gomock.Any(), convTenant,
		[]biz.Activation{{DeviceID: convID, Time: statusTime}}).Return(nil)
	err := handle(t.Context(), c, delivery(t, statusSubject(convTenant), StatusEventType, convTenant, statusEvent()))
	require.NoError(t, err)
	assert.Equal(t, map[string]int{biz.StatusApplied: 1}, m.counts)
}

// handle 处理只有一条消息的批。
func handle(ctx context.Context, c *StatusConsumer, d *mq.Delivery) error {
	return c.HandleBatch(ctx, []*mq.Delivery{d})[0]
}

// TestStatusConsumerIsolation 覆盖同批消息互不影响：非法与不认识的消息各自返回结果，一个租户写入失败时只有它的事件重投。
func TestStatusConsumerIsolation(t *testing.T) {
	c, repo, m := newStatusConsumer(t)
	failing, errDB := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ee"), errors.New("db")
	event := func(tenant uuid.UUID, epoch int64) *mq.Delivery {
		ev := statusEvent()
		ev.TenantId, ev.GetConnectivity().Epoch = tenant.String(), epoch
		return delivery(t, statusSubject(tenant), StatusEventType, tenant, ev)
	}
	ds := []*mq.Delivery{
		event(failing, 1), event(convTenant, 1), event(convTenant, -1),
		delivery(t, statusSubject(convTenant), "iot.device.status.changed.v2", convTenant, statusEvent()),
		event(failing, 2), event(convTenant, 2),
	}
	repo.EXPECT().LockDevices(gomock.Any(), failing, []uuid.UUID{convID}, map[uuid.UUID]time.Time{convID: statusTime}).Return(nil, errDB)
	repo.EXPECT().LockDevices(gomock.Any(), convTenant, []uuid.UUID{convID}, map[uuid.UUID]time.Time{convID: statusTime}).
		Return(map[uuid.UUID]*time.Time{convID: &statusTime}, nil)
	repo.EXPECT().MergeConnectivity(gomock.Any(), convTenant, gomock.Len(1)).Return([]uuid.UUID{convID}, nil)
	errs := c.HandleBatch(t.Context(), ds)
	require.Len(t, errs, len(ds))
	require.ErrorIs(t, errs[0], errDB)
	require.NoError(t, errs[1])
	require.True(t, mq.IsPermanent(errs[2]))
	require.ErrorIs(t, errs[3], mq.ErrSkip)
	require.ErrorIs(t, errs[4], errDB)
	require.NoError(t, errs[5])
	assert.Equal(t, map[string]int{biz.StatusApplied: 2, biz.StatusInvalid: 1}, m.counts)
}

func TestStatusConsumerSkipsSimulated(t *testing.T) {
	c, _, m := newStatusConsumer(t)
	ev := statusEvent()
	ev.Simulated = true
	err := handle(t.Context(), c, delivery(t, statusSubject(convTenant), StatusEventType, convTenant, ev))
	require.ErrorIs(t, err, mq.ErrSkip)
	assert.Empty(t, m.counts)
}

func TestStatusConsumerSkipsUnknownType(t *testing.T) {
	c, _, m := newStatusConsumer(t)
	err := handle(t.Context(), c, delivery(t, statusSubject(convTenant), "iot.device.status.changed.v2",
		convTenant, statusEvent()))
	require.ErrorIs(t, err, mq.ErrSkip)
	assert.Empty(t, m.counts)
}

// TestStatusConsumerPermanent 覆盖按永久错误转入 DLQ 的输入（计为 invalid）：格式错误、subject / ce-tenant / 消息体的租户
// 不一致与字段非法。
func TestStatusConsumerPermanent(t *testing.T) {
	other := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ff")
	tests := []struct {
		name    string
		subject string
		tenant  uuid.UUID
		mutate  func(ev *eventv1.DeviceEvent)
		raw     []byte
	}{
		{name: "missing_ce_tenant", tenant: uuid.Nil},
		{name: "subject_not_status", subject: "iot.evt.3.prop." + convTenant.String() + ".x"},
		{name: "subject_tenant_mismatch", subject: statusSubject(other)},
		{name: "body_tenant_mismatch", mutate: func(ev *eventv1.DeviceEvent) { ev.TenantId = other.String() }},
		{name: "not_status_type", mutate: func(ev *eventv1.DeviceEvent) {
			ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY
		}},
		{name: "bad_device_id", mutate: func(ev *eventv1.DeviceEvent) { ev.DeviceId = "x" }},
		{name: "no_connectivity", mutate: func(ev *eventv1.DeviceEvent) { ev.Payload = nil }},
		{name: "no_event_time", mutate: func(ev *eventv1.DeviceEvent) { ev.EventTime = nil }},
		{name: "unknown_state", mutate: func(ev *eventv1.DeviceEvent) {
			ev.GetConnectivity().State = eventv1.ConnectivityState_CONNECTIVITY_STATE_UNSPECIFIED
		}},
		{name: "unknown_protocol", mutate: func(ev *eventv1.DeviceEvent) { ev.GetConnectivity().Protocol = 99 }},
		{name: "negative_epoch", mutate: func(ev *eventv1.DeviceEvent) { ev.GetConnectivity().Epoch = -1 }},
		{name: "undecodable_body", raw: []byte{0xff, 0xff}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _, m := newStatusConsumer(t)
			ev := statusEvent()
			if tt.mutate != nil {
				tt.mutate(ev)
			}
			subject, tenant := tt.subject, convTenant
			if subject == "" {
				subject = statusSubject(convTenant)
			}
			if tt.name == "missing_ce_tenant" {
				tenant = uuid.Nil
			}
			d := delivery(t, subject, StatusEventType, tenant, ev)
			if tt.raw != nil {
				d.Data = tt.raw
			}
			err := handle(t.Context(), c, d)
			require.True(t, mq.IsPermanent(err), "%v", err)
			require.ErrorIs(t, err, biz.ErrStatusInvalid)
			assert.Equal(t, map[string]int{biz.StatusInvalid: 1}, m.counts)
		})
	}
}

func TestStatusConsumerTransientError(t *testing.T) {
	c, repo, m := newStatusConsumer(t)
	errDB := errors.New("db")
	repo.EXPECT().LockDevices(gomock.Any(), convTenant, []uuid.UUID{convID}, map[uuid.UUID]time.Time{convID: statusTime}).Return(nil, errDB)
	err := handle(t.Context(), c, delivery(t, statusSubject(convTenant), StatusEventType, convTenant, statusEvent()))
	require.ErrorIs(t, err, errDB)
	assert.False(t, mq.IsPermanent(err), "数据库错误由 pkg/mq 退避重投")
	assert.Empty(t, m.counts)
}
