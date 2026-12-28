//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func archiveTransport(t *testing.T) (*Remote, jetstream.Stream, wf.Replay) {
	t.Helper()
	ctx := t.Context()
	cfg := mq.DefaultConfig()
	cfg.Name = "rule-archive-proof"
	cfg.Servers = []string{mqtest.StartNATS(t)}
	bus, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	stream, err := bus.JetStream().CreateStream(ctx, mq.RuleExecStream(mq.StreamOptions{}))
	require.NoError(t, err)
	epoch, err := ArchiveEpoch(bus)(ctx)
	require.NoError(t, err)
	tenant := idgen.New()
	ev := mq.Event{
		Tenant: tenant, Subject: mq.RuleExecSubject(tenant), Type: mq.CETypeRuleExecutionRecorded,
		Source: mq.SourceOf("rule"), Data: []byte("record"),
	}
	msg, err := mq.NewBuilder("rule", nil, nil).Build(ctx, &ev)
	require.NoError(t, err)
	headers, err := encode(msg.Header)
	require.NoError(t, err)
	remote := &Remote{Bus: bus, Publisher: mq.NewPublisher(bus, mq.PublisherOptions{Service: "rule"})}
	ack, err := remote.Publisher.PublishMsg(ctx, msg)
	require.NoError(t, err)
	return remote, stream, wf.Replay{
		ArchiveRecord: wf.ArchiveRecord{
			TenantID: tenant.String(), ID: ev.ID.String(), Digest: wireDigest(ev.Data),
			StreamEpoch: epoch, StreamSequence: int64(ack.Sequence),
		},
		Number: 1, Headers: headers, Subject: ev.Subject, Data: ev.Data,
	}
}

func TestArchivePositionProof(t *testing.T) {
	ctx := t.Context()
	r, stream, p := archiveTransport(t)
	absent, err := r.Absent(ctx, p)
	require.NoError(t, err)
	require.False(t, absent)
	bad := p
	bad.Digest = wireDigest([]byte("other"))
	_, err = r.Absent(ctx, bad)
	require.Error(t, err)
	bad = p
	bad.StreamSequence++
	_, err = r.Absent(ctx, bad)
	require.Error(t, err)
	require.NoError(t, stream.DeleteMsg(ctx, uint64(p.StreamSequence)))
	absent, err = r.Absent(ctx, p)
	require.NoError(t, err)
	require.True(t, absent)
	require.NoError(t, r.Send(ctx, &p))
	sent := p.ReplaySequence
	require.Greater(t, sent, p.StreamSequence)
	require.NoError(t, r.Send(ctx, &p), "上次 PubAck 丢失，必须使用同一补发编号")
	require.Equal(t, sent, p.ReplaySequence)
	repaired, err := stream.GetMsg(ctx, uint64(sent))
	require.NoError(t, err)
	require.Equal(t, p.ID+"-r1", repaired.Header.Get(mq.HeaderMsgID))
	require.Equal(t, "1", repaired.Header.Get(mq.HeaderReplay))
	require.Equal(t, p.ID, repaired.Header.Get(mq.HeaderID))
	require.Equal(t, p.Data, repaired.Data)
	absent, err = r.Absent(ctx, p)
	require.NoError(t, err)
	require.False(t, absent)
	require.NoError(t, stream.DeleteMsg(ctx, uint64(sent)))
	absent, err = r.Absent(ctx, p)
	require.NoError(t, err)
	require.True(t, absent)
	archiveConsumer(t, r, stream)
	js := r.Bus.JetStream()
	require.NoError(t, js.DeleteStream(ctx, mq.StreamRuleExec))
	_, err = js.CreateStream(ctx, mq.RuleExecStream(mq.StreamOptions{}))
	require.NoError(t, err)
	_, err = r.Absent(ctx, p)
	require.Error(t, err)
}

func archiveConsumer(t *testing.T, r *Remote, stream jetstream.Stream) {
	t.Helper()
	ctx := t.Context()
	_, err := r.Ready(ctx)
	require.Error(t, err)
	c, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "data-rule-exec", FilterSubject: mq.RuleExecFilter(), AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	ok, err := r.Ready(ctx)
	require.NoError(t, err)
	require.False(t, ok)
	consume, err := c.Consume(func(_ jetstream.Msg) { t.Error("已清空的流不应再有消息") })
	require.NoError(t, err)
	defer consume.Stop()
	require.Eventually(t, func() bool {
		ok, err = r.Ready(ctx)
		return ok && err == nil
	}, 3*time.Second, 10*time.Millisecond)
}
