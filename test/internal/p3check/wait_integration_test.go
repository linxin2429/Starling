//go:build integration

package p3check

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// TestWaitReplayTransport 在独占容器里核对标准首发和两个传输副本。三个不同的物理序号对应同一逻辑到期。
func TestWaitReplayTransport(t *testing.T) {
	conn, err := nats.Connect(mqtest.RunServer(t))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const subject = "timer.rule.wait"
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "TIMERS", Subjects: []string{subject}})
	require.NoError(t, err)
	sub, err := conn.SubscribeSync(subject)
	require.NoError(t, err)
	require.NoError(t, conn.FlushWithContext(ctx))
	proof, event, _ := fixtureWait()
	fire, err := idgen.Parse(proof.Fire)
	require.NoError(t, err)
	tenant, err := idgen.Parse(proof.Tenant)
	require.NoError(t, err)
	source, err := mq.NewBuilder("scheduler", nil, nil).Build(ctx, &mq.Event{
		Subject: subject, Type: mq.CETypeTimerFired, ID: fire, Tenant: tenant, Time: proof.At, Payload: event,
	})
	require.NoError(t, err)
	first, err := js.PublishMsg(ctx, source)
	require.NoError(t, err)
	wire, err := sub.NextMsgWithContext(ctx)
	require.NoError(t, err)
	copies, err := proof.Duplicates(proof.WaitScope, wire)
	require.NoError(t, err)
	for i, copyMsg := range copies {
		ack, err := js.PublishMsg(ctx, copyMsg)
		require.NoError(t, err)
		require.False(t, ack.Duplicate)
		require.Equal(t, first.Sequence+uint64(i+1), ack.Sequence)
		stored, err := stream.GetMsg(ctx, ack.Sequence)
		require.NoError(t, err)
		require.Equal(t, proof.Fire, stored.Header.Get(mq.HeaderID))
		require.Equal(t, source.Data, stored.Data)
	}
	ack, err := js.PublishMsg(ctx, copies[1])
	require.NoError(t, err)
	require.True(t, ack.Duplicate)
	require.Equal(t, first.Sequence+2, ack.Sequence)
}
