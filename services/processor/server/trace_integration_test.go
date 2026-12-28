//go:build integration

package server

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
)

// TestEnvelopeTrace 检查批量上行的事件、实时推送、追踪和设备应答是否分别沿用对应的采样链路。
func TestEnvelopeTrace(t *testing.T) {
	f := newFlow(t)
	part := mq.Partition(f.device, 2)
	byID := make(map[string]string)
	byMID := make(map[string]string)
	for _, id := range []string{"trace1", "trace2"} {
		traceID := idgen.Compact(idgen.New())
		h := nats.Header{mq.HeaderTraceparent: {"00-" + traceID + "-4ba0f067aa0ba902-01"}}
		ctx := mq.ExtractTrace(t.Context(), h)
		e := f.debugMessage("property/post", fmt.Sprintf(`{"id":%q,"params":{"power":1}}`, id))
		byID[id], byMID[e.Mid] = traceID, traceID
		_, err := f.pub.Publish(ctx, mq.Event{
			ID: uuid.MustParse(e.Mid), Tenant: f.tenant, Time: e.ReceiveTime.AsTime(),
			Type: mq.CETypeUplinkReceived, Subject: mq.UplinkSubject(part), Payload: e,
		})
		require.NoError(t, err)
	}
	check := func(want string, m *mq.Message) {
		t.Helper()
		sc := trace.SpanContextFromContext(mq.ExtractTrace(t.Context(), m.Header))
		require.True(t, sc.IsSampled())
		require.Equal(t, want, sc.TraceID().String())
	}
	for mid, traceID := range byMID {
		check(traceID, f.wait(t, mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product), mid, 1))
		check(traceID, f.wait(t, mq.RealtimeSubject(f.tenant, mq.EventTypeProp), mid, 1))
		// 同批合并的追踪使用批次的链路，只有单独成为一条时才沿用信封的链路。
		if m := f.wait(t, mq.TraceSubject(part), mid, 1); m.ID() == mid {
			check(traceID, m)
		}
	}
	for n := range 2 {
		m := f.wait(t, mq.DownSubject("connector-1"), "", n+1)
		var down eventv1.DownlinkMessage
		require.NoError(t, m.Unmarshal(&down))
		reply, err := alink.ParseReply(down.Payload)
		require.NoError(t, err)
		check(byID[reply.ID], m)
		delete(byID, reply.ID)
	}
	require.Empty(t, byID)
}
