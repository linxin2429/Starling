package data

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// encoderFunc 把函数适配为 Encoder。
type encoderFunc func(v any) (proto.Message, error)

func (f encoderFunc) Encode(v any) (proto.Message, error) { return f(v) }

// outboxRow 是写入 mq_outbox 的一行（从假驱动的调用参数解码）。
type outboxRow struct {
	subject, ceType string
	event           *eventv1.DomainEvent
}

// callArgs 是一次 INSERT INTO mq_outbox 的参数。
type callArgs struct{ args []any }

func outboxRows(t *testing.T, calls []callArgs) []outboxRow {
	t.Helper()
	rows := make([]outboxRow, 0, len(calls))
	for _, c := range calls {
		de := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(c.args[5].([]byte), de))
		rows = append(rows, outboxRow{subject: c.args[2].(string), ceType: c.args[3].(string), event: de})
	}
	return rows
}

func newPublisher(t *testing.T, payloads Encoder) (*Data, *EventPublisher, func() []callArgs) {
	t.Helper()
	d, fake := newFakeData(t)
	w := outbox.NewWriter(outbox.WriterOptions{Service: ServiceName, Clock: clock.NewFake(testStart), IDs: &seqIDs{}})
	return d, NewEventPublisher(d, w, payloads), func() []callArgs {
		var out []callArgs
		for _, c := range fake.Calls() {
			if len(c.Args) == 7 && c.Tx > 0 {
				out = append(out, callArgs{args: c.Args})
			}
		}
		return out
	}
}

func TestEventPublisher(t *testing.T) {
	t.Parallel()
	d, pub, calls := newPublisher(t, nil)
	deviceID, productID := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	user := &principal.Principal{Type: principal.TypeUser, ID: "u1", Name: "Alice", TenantID: testTenant.String()}
	ctx := principal.WithPrincipal(context.Background(), user)
	require.NoError(t, NewTransactor(d).InTx(ctx, testTenant, func(ctx context.Context) error {
		return pub.Publish(ctx,
			biz.Event{
				TenantID: testTenant, AggregateID: deviceID, AggregateVersion: 3,
				Payload: biz.DeviceChanged{
					ProductID: productID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001", Revision: 3,
					Change: biz.ChangeSecretReset, CredentialRevision: 2,
				},
			},
			biz.Event{
				TenantID: testTenant, AggregateID: deviceID, AggregateVersion: 3,
				Payload: biz.DeviceAccessRevoked{
					ProductID: productID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
					Reason: biz.RevokeCredentialReset, Revision: 3, CredentialRevision: 2,
				},
			},
			biz.Event{
				TenantID: testTenant, AggregateID: deviceID, AggregateVersion: 4, Actor: biz.SystemActor(ServiceName),
				Payload: biz.DeviceDeleted{
					ProductID: productID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001", DeleteTime: testStart,
					Cause: biz.CauseProductDeleted,
				},
			},
		)
	}))
	rows := outboxRows(t, calls())
	require.Len(t, rows, 3)

	changed := rows[0]
	assert.Equal(t, "dom.device.device.changed", changed.subject)
	assert.Equal(t, "iot.device.device.changed.v1", changed.ceType)
	de := changed.event
	assert.Equal(t, "device.device.changed", de.GetType())
	assert.Equal(t, "device", de.GetSource())
	assert.Equal(t, testTenant.String(), de.GetTenantId())
	assert.Equal(t, "device", de.GetAggregateType())
	assert.Equal(t, deviceID.String(), de.GetAggregateId())
	assert.Equal(t, int64(3), de.GetAggregateVersion())
	assert.Equal(t, testStart, de.GetOccurTime().AsTime())
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, de.GetActor().GetType())
	assert.Equal(t, "u1", de.GetActor().GetId())
	assert.Equal(t, "Alice", de.GetActor().GetDisplayName())
	cp := &devicev1.DeviceChangedPayload{}
	require.NoError(t, de.GetPayload().UnmarshalTo(cp))
	assert.True(t, proto.Equal(&devicev1.DeviceChangedPayload{
		DeviceId: deviceID.String(), ProductId: productID.String(), ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
		Revision: 3, Change: devicev1.DeviceChangedPayload_CHANGE_SECRET_RESET, CredentialRevision: 2,
	}, cp), cp.String())

	revoked := rows[1]
	assert.Equal(t, "dom.device.device.access_revoked", revoked.subject)
	assert.Equal(t, "iot.device.device.access_revoked.v1", revoked.ceType)
	rp := &devicev1.DeviceAccessRevokedPayload{}
	require.NoError(t, revoked.event.GetPayload().UnmarshalTo(rp))
	assert.True(t, proto.Equal(&devicev1.DeviceAccessRevokedPayload{
		DeviceId: deviceID.String(), ProductId: productID.String(), ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
		Reason: devicev1.DeviceAccessRevokedPayload_REASON_CREDENTIAL_RESET, Revision: 3, CredentialRevision: 2,
	}, rp), rp.String())

	deleted := rows[2]
	assert.Equal(t, "dom.device.device.deleted", deleted.subject)
	assert.Equal(t, "iot.device.device.deleted.v1", deleted.ceType)
	assert.Equal(t, "device", deleted.event.GetActor().GetId(), "显式指定的系统操作者")
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, deleted.event.GetActor().GetType())
	dp := &devicev1.DeviceDeletedPayload{}
	require.NoError(t, deleted.event.GetPayload().UnmarshalTo(dp))
	assert.Equal(t, testStart, dp.GetDeleteTime().AsTime())
	assert.Equal(t, devicev1.DeviceDeletedPayload_CAUSE_PRODUCT_DELETED, dp.GetCause())
	assert.Equal(t, deviceID.String(), dp.GetDeviceId())
}

func TestEventPublisherSystemActorAndCodec(t *testing.T) {
	t.Parallel()
	payloads := encoderFunc(func(v any) (proto.Message, error) {
		_, ok := v.(unknownPayload)
		require.True(t, ok)
		return wrapperspb.String("x"), nil
	})
	d, pub, calls := newPublisher(t, payloads)
	require.NoError(t, NewTransactor(d).InTx(context.Background(), testTenant, func(ctx context.Context) error {
		return pub.Publish(ctx, biz.Event{
			TenantID: testTenant, AggregateID: uuid.Must(uuid.NewV7()),
			Payload: unknownPayload{},
		})
	}))
	rows := outboxRows(t, calls())
	require.Len(t, rows, 1)
	a := rows[0].event.GetActor()
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, a.GetType())
	assert.Equal(t, "device", a.GetId(), "没有调用主体时为 system:device")
	assert.Equal(t, "dom.device.x.y", rows[0].subject, "其他载荷交给编码注册表")
}

// unknownPayload 是本层不直接编码的载荷。
type unknownPayload struct{}

func (unknownPayload) EventName() (string, string) { return "x", "y" }
func (unknownPayload) AggregateType() string       { return "x" }

func TestEventPublisherErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	failing := encoderFunc(func(any) (proto.Message, error) { return nil, boom })
	_, pub, _ := newPublisher(t, failing)
	agg := uuid.Must(uuid.NewV7())
	ok := biz.Event{TenantID: testTenant, AggregateID: agg, Payload: biz.DeviceChanged{ProductKey: "k"}}

	require.ErrorIs(t, pub.Publish(context.Background(), ok), errNotInTx, "必须在事务内调用")
	tests := []struct {
		name string
		ev   biz.Event
		want error
	}{
		{"missing_tenant", biz.Event{AggregateID: agg, Payload: ok.Payload}, mq.ErrInvalidEvent},
		{"missing_aggregate_id", biz.Event{TenantID: testTenant, Payload: ok.Payload}, mq.ErrInvalidEvent},
		{"missing_payload", biz.Event{TenantID: testTenant, AggregateID: agg}, mq.ErrInvalidEvent},
		{"encode_failed", biz.Event{TenantID: testTenant, AggregateID: agg, Payload: unknownPayload{}}, boom},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			d, pub, _ := newPublisher(t, failing)
			err := NewTransactor(d).InTx(context.Background(), testTenant, func(ctx context.Context) error {
				return pub.Publish(ctx, tt.ev)
			})
			require.ErrorIs(t, err, tt.want)
		})
	}

	// 没有注入编码器时，非本层编码的载荷报错
	d2, pub2, _ := newPublisher(t, nil)
	err := NewTransactor(d2).InTx(context.Background(), testTenant, func(ctx context.Context) error {
		return pub2.Publish(ctx, biz.Event{TenantID: testTenant, AggregateID: agg, Payload: unknownPayload{}})
	})
	require.ErrorIs(t, err, mq.ErrInvalidEvent)

	// outbox 写入失败
	d3, fake := newFakeData(t)
	fake.On(`INSERT INTO mq_outbox`).Fail(boom)
	w := outbox.NewWriter(outbox.WriterOptions{Service: ServiceName, Clock: clock.NewFake(testStart), IDs: &seqIDs{}})
	pub3 := NewEventPublisher(d3, w, nil)
	err = NewTransactor(d3).InTx(context.Background(), testTenant, func(ctx context.Context) error {
		return pub3.Publish(ctx, ok)
	})
	require.ErrorIs(t, err, boom)
	assert.Equal(t, "iot.device.device.changed.v1", EventType("device", "changed"))
}
