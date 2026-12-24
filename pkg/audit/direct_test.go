package audit_test

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestDirectRecorder(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(ctx, cfg, mq.WithRegisterer(prometheus.NewRegistry()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	require.NoError(t, mq.EnsureStreams(ctx, conn.JetStream(), mq.AuditStream(mq.StreamOptions{})))
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"})
	_, err = audit.NewDirectRecorder("connector", nil)
	require.Error(t, err)
	_, err = audit.NewDirectRecorder("bad.service", pub)
	require.Error(t, err)
	recorder, err := audit.NewDirectRecorder("connector", pub, audit.WithClock(clock.NewFake(now)))
	require.NoError(t, err)

	entry := audit.Entry{
		Actor: new(audit.SystemActor("test")), TenantID: tenantA, Entity: "session", Action: "kicked",
		ResourceType: "connector.iot/Session", ResourceName: "sessions/1",
		New:    &testingv1.SensitiveSample{Name: "after", Secret: "sensitive-sample"},
		Result: eventv1.AuditRecord_RESULT_FAILED,
	}
	require.ErrorContains(t, recorder.Publish(ctx, entry), "error_reason")
	entry.ErrorReason = "SESSION_UNAVAILABLE"
	require.NoError(t, recorder.Publish(ctx, entry))
	stream, err := conn.JetStream().Stream(ctx, "AUDIT")
	require.NoError(t, err)
	require.Equal(t, uint64(1), stream.CachedInfo().State.Msgs)
	msg, err := stream.GetMsg(ctx, 1)
	require.NoError(t, err)
	var rec eventv1.AuditRecord
	require.NoError(t, proto.Unmarshal(msg.Data, &rec))
	assert.Equal(t, "audit.connector.session.kicked", msg.Subject)
	assert.Equal(t, rec.GetId(), msg.Header.Get(mq.HeaderID))
	assert.Equal(t, rec.GetId(), msg.Header.Get(mq.HeaderMsgID))
	assert.Equal(t, "/iot/connector", msg.Header.Get(mq.HeaderSource))
	assert.Equal(t, tenantA, msg.Header.Get(mq.HeaderTenant))
	assert.Equal(t, audit.CEType, msg.Header.Get(mq.HeaderType))
	assert.Equal(t, now.Truncate(time.Millisecond), rec.GetOccurTime().AsTime())
	assert.Equal(t, entry.Result, rec.GetResult())
	assert.Equal(t, entry.ErrorReason, rec.GetErrorReason())
	assert.NotContains(t, string(msg.Data), "sensitive-sample")
	assert.Equal(t, audit.Mask, rec.GetNewValue().GetFields()["secret"].GetStringValue())

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, recorder.Publish(canceled, entry), context.Canceled)
}
