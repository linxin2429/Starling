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
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// encoderFunc 把函数适配为 Encoder。
type encoderFunc func(v any) (proto.Message, error)

func (f encoderFunc) Encode(v any) (proto.Message, error) { return f(v) }

// outboxRow 是写入 mq_outbox 的一行（从假驱动的调用参数解码）。
type outboxRow struct {
	subject, ceType string
	event           *eventv1.DomainEvent
}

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

// callArgs 是一次 INSERT INTO mq_outbox 的参数。
type callArgs struct{ args []any }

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
	ledger := &tsl.Ledger{}
	payloads := encoderFunc(func(v any) (proto.Message, error) {
		e, ok := v.(biz.TslPublished)
		require.True(t, ok)
		assert.Same(t, ledger, e.Ledger)
		return &productv1.TslPublishedPayload{ProductKey: e.ProductKey, Version: e.Version}, nil
	})
	d, pub, calls := newPublisher(t, payloads)
	productID := uuid.Must(uuid.NewV7()).String()
	user := &principal.Principal{Type: principal.TypeUser, ID: "u1", Name: "Alice", TenantID: testTenant.String()}
	ctx := principal.WithPrincipal(context.Background(), user)
	require.NoError(t, NewTransactor(d).InTx(ctx, testTenant, func(ctx context.Context) error {
		return pub.Publish(ctx,
			biz.Event{
				TenantID: testTenant, AggregateID: productID, AggregateVersion: 3,
				Payload: biz.ProductChanged{
					ProductKey: "a1B2c3D4e5F", Revision: 3, Change: biz.ChangeThingModelPublished, ThingModelVersion: 2,
				},
			},
			biz.Event{
				TenantID: testTenant, AggregateID: productID, AggregateVersion: 4, Actor: biz.SystemActor("product"),
				Payload: biz.ProductDeleted{ProductKey: "a1B2c3D4e5F", DeleteTime: testStart},
			},
			biz.Event{
				TenantID: testTenant, AggregateID: productID, AggregateVersion: 2,
				Payload: biz.TslPublished{ProductKey: "a1B2c3D4e5F", Version: 2, Ledger: ledger},
			},
		)
	}))
	rows := outboxRows(t, calls())
	require.Len(t, rows, 3)

	changed := rows[0]
	assert.Equal(t, "dom.product.product.changed", changed.subject)
	assert.Equal(t, "iot.product.product.changed.v1", changed.ceType)
	de := changed.event
	assert.Equal(t, "product.product.changed", de.GetType())
	assert.Equal(t, "product", de.GetSource())
	assert.Equal(t, testTenant.String(), de.GetTenantId())
	assert.Equal(t, "product", de.GetAggregateType())
	assert.Equal(t, productID, de.GetAggregateId())
	assert.Equal(t, int64(3), de.GetAggregateVersion())
	assert.Equal(t, testStart, de.GetOccurTime().AsTime())
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, de.GetActor().GetType())
	assert.Equal(t, "u1", de.GetActor().GetId())
	assert.Equal(t, "Alice", de.GetActor().GetDisplayName())
	cp := &productv1.ProductChangedPayload{}
	require.NoError(t, de.GetPayload().UnmarshalTo(cp))
	assert.Equal(t, "a1B2c3D4e5F", cp.GetProductKey())
	assert.Equal(t, int64(3), cp.GetRevision())
	assert.Equal(t, productv1.ProductChangedPayload_CHANGE_THING_MODEL_PUBLISHED, cp.GetChange())
	assert.Equal(t, int64(2), cp.GetThingModelVersion())

	deleted := rows[1]
	assert.Equal(t, "dom.product.product.deleted", deleted.subject)
	assert.Equal(t, "iot.product.product.deleted.v1", deleted.ceType)
	assert.Equal(t, "product", deleted.event.GetActor().GetId(), "显式指定的系统操作者")
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, deleted.event.GetActor().GetType())
	dp := &productv1.ProductDeletedPayload{}
	require.NoError(t, deleted.event.GetPayload().UnmarshalTo(dp))
	assert.Equal(t, testStart, dp.GetDeleteTime().AsTime())

	published := rows[2]
	assert.Equal(t, "dom.product.tsl.published", published.subject)
	assert.Equal(t, "iot.product.tsl.published.v1", published.ceType)
	assert.Equal(t, "product_tsl", published.event.GetAggregateType())
	tp := &productv1.TslPublishedPayload{}
	require.NoError(t, published.event.GetPayload().UnmarshalTo(tp))
	assert.Equal(t, int64(2), tp.GetVersion())
}

func TestEventPublisherSystemActor(t *testing.T) {
	t.Parallel()
	d, pub, calls := newPublisher(t, nil)
	require.NoError(t, NewTransactor(d).InTx(context.Background(), testTenant, func(ctx context.Context) error {
		return pub.Publish(ctx, biz.Event{
			TenantID: testTenant, AggregateID: "p", Payload: biz.ProductChanged{ProductKey: "k", Change: biz.ChangeCreated},
		})
	}))
	rows := outboxRows(t, calls())
	require.Len(t, rows, 1)
	a := rows[0].event.GetActor()
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, a.GetType())
	assert.Equal(t, "product", a.GetId(), "没有调用主体时为 system:product")
}

// unknownPayload 是未登记编码的载荷。
type unknownPayload struct{}

func (unknownPayload) EventName() (string, string) { return "x", "y" }
func (unknownPayload) AggregateType() string       { return "x" }

func TestEventPublisherErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	failing := encoderFunc(func(any) (proto.Message, error) { return nil, boom })
	_, pub, _ := newPublisher(t, failing)
	ok := biz.Event{TenantID: testTenant, AggregateID: "p", Payload: biz.ProductChanged{ProductKey: "k"}}

	require.ErrorIs(t, pub.Publish(context.Background(), ok), errNotInTx, "必须在事务内调用")
	tests := []struct {
		name string
		ev   biz.Event
		want error
	}{
		{"missing_tenant", biz.Event{AggregateID: "p", Payload: ok.Payload}, mq.ErrInvalidEvent},
		{"missing_aggregate_id", biz.Event{TenantID: testTenant, Payload: ok.Payload}, mq.ErrInvalidEvent},
		{"missing_payload", biz.Event{TenantID: testTenant, AggregateID: "p"}, mq.ErrInvalidEvent},
		{"encode_failed", biz.Event{TenantID: testTenant, AggregateID: "p", Payload: unknownPayload{}}, boom},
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
		return pub2.Publish(ctx, biz.Event{TenantID: testTenant, AggregateID: "p", Payload: unknownPayload{}})
	})
	require.ErrorIs(t, err, mq.ErrInvalidEvent)

	// outbox 写入失败
	d3, fake := newFakeData(t)
	fake.On(`INSERT INTO mq_outbox`).Fail(boom)
	w := outbox.NewWriter(outbox.WriterOptions{Service: ServiceName, Clock: clock.NewFake(testStart), IDs: &seqIDs{}})
	pub3 := NewEventPublisher(d3, w, encoderFunc(func(any) (proto.Message, error) { return wrapperspb.String("x"), nil }))
	err = NewTransactor(d3).InTx(context.Background(), testTenant, func(ctx context.Context) error {
		return pub3.Publish(ctx, ok)
	})
	require.ErrorIs(t, err, boom)
	assert.Equal(t, "iot.product.product.changed.v1", EventType("product", "changed"))
}
