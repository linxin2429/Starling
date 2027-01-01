//go:build integration

package server

import (
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// checkReplays 对写入与领域事件的六个 durable 注入重复消息，随后从死信 RPC 再投递。
func (r *writerRig) checkReplays(t *testing.T, api *runningUnit) {
	t.Helper()
	original := r.device
	defer func() { r.device = original }()
	r.device = idgen.New()
	conn, err := grpc.NewClient("passthrough:///"+api.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() { assert.NoError(t, conn.Close()) }()
	client := datav1.NewDlqMessageServiceClient(conn)
	r.replay(t, client, r.tenantEvent(t), service.DomainTenant)
	r.replay(t, client, r.modelEvent(t, 2, 2), service.DomainTSL)
	at := time.Now().UTC().Truncate(time.Millisecond)
	r.replay(t, client, r.property(at, rpm(18)), service.WriterTD, service.WriterLatest)
	r.replay(t, client, r.property(at, rpm(18)), service.WriterLatest, service.WriterTD)
	r.latest(t, 18, true)
	require.Equal(t, 1, r.rows(t, "iot_d30", r.stable()))

	mid := idgen.New()
	r.replay(t, client, r.commandEvent(mid, at, 3), service.WriterCommand)
	r.command(t, mid, at, 2, 2, 3)
	trace := &eventv1.MessageTrace{
		Mid: mid.String(), TenantId: r.tenant.String(), ProductId: r.product.String(), DeviceId: r.device.String(),
		ReceiveTime: timestamppb.New(at), Topic: "/replay", Node: "n1", Protocol: eventv1.Protocol_PROTOCOL_MQTT, Code: 200,
		ProcessLatency: durationpb.New(time.Millisecond),
	}
	r.replay(t, client, mq.Event{
		ID: mid, Subject: mq.TraceSubject(0), Type: mq.CETypeMessageTraced, Tenant: r.tenant,
		Payload: &eventv1.MessageTraceBatch{Traces: []*eventv1.MessageTrace{trace}},
	}, service.WriterTrace)
	require.Equal(t, 1, r.rows(t, schema.TraceDatabase, schema.Messages))
	require.Empty(t, r.deadLetters(t))
}

func (r *writerRig) tenantEvent(t *testing.T) mq.Event {
	t.Helper()
	payload, err := anypb.New(&iamv1.TenantCreatedPayload{StorageTier: iamv1.StorageTier_STORAGE_TIER_D30})
	require.NoError(t, err)
	id := idgen.New()
	const typ = "iot.iam.tenant.created.v1"
	return mq.Event{
		Subject: mq.DomainSubject("iam", "tenant", "created"), Type: typ, Tenant: r.tenant, ID: id, Source: mq.SourceOf("iam"),
		Payload: &eventv1.DomainEvent{
			Id: id.String(), TenantId: r.tenant.String(), AggregateId: r.tenant.String(), AggregateType: "tenant",
			AggregateVersion: 1, Type: typ, Payload: payload,
		},
	}
}

func (r *writerRig) replay(t *testing.T, client datav1.DlqMessageServiceClient, event mq.Event, durable ...string) {
	t.Helper()
	ack := r.send(t, event)
	r.acked(t, ack, durable...)
	event.MsgID = idgen.NewString()
	second := r.send(t, event)
	r.acked(t, second, durable...)
	event.Header = nats.Header{
		mq.HeaderDLQStream: {ack.Stream}, mq.HeaderDLQSequence: {strconv.FormatUint(ack.Sequence, 10)}, mq.HeaderDLQDelivered: {"8"},
		mq.HeaderDLQConsumer: {durable[0]}, mq.HeaderDLQSubject: {event.Subject}, mq.HeaderDLQReason: {"permanent:INVALID"},
	}
	event.Subject = mq.DLQSubject("data", durable[0])
	event.MsgID = "dlq-" + ack.Stream + "-" + strconv.FormatUint(ack.Sequence, 10) + "-" + durable[0]
	name := "dlqMessages/" + strconv.FormatUint(r.send(t, event).Sequence, 10)
	ctx := r.caller(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: audit.PlatformTenantID, PlatformAdmin: true, DataScope: principal.ScopeAll,
	})
	out, err := client.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
	if durable[0] == service.WriterTrace {
		// TRACE 只允许重复消费。按发布白名单，死信入口必须拒绝向 TRACE 写入。
		require.Equal(t, "subject_denied", dlqReason(t, err, "DLQ_MESSAGE_NOT_REPLAYABLE")["rule"])
		_, err = client.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name, Reason: "核实重复报文"})
		require.NoError(t, err)
		return
	}
	require.NoError(t, err)
	require.Equal(t, int32(1), out.GetReplayCount())
	require.False(t, out.GetDuplicate())
	second.Sequence++
	r.acked(t, second, durable...)
}
