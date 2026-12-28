//go:build integration

package dlq

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func replayStreams(t *testing.T, f *replayFixture, d *testutil.DB) (*ingest.Store, ingest.Guard) {
	t.Helper()
	ctx := t.Context()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	cfg.Partitions = 1
	conn, err := mq.Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	f.s.conn = conn
	f.s.pub = mq.NewPublisher(conn, mq.PublisherOptions{Service: "data"})
	f.s.rules.Partitions = cfg.Partitions
	pos := func(cfg jetstream.StreamConfig) ingest.Position {
		t.Helper()
		st, err := conn.JetStream().CreateStream(ctx, cfg)
		require.NoError(t, err)
		return ingest.Position{Name: cfg.Name, CreatedAt: st.CachedInfo().Created}
	}
	opts := mq.StreamOptions{Replicas: 1}
	b := ingest.Baseline{
		Epoch: f.epoch.String(), BlockSize: 1,
		Uplink:      []ingest.Position{pos(mq.UplinkStream(0, opts))},
		Events:      []ingest.Position{pos(mq.EventsStream(0, opts))},
		Plans:       []ingest.Position{pos(mq.ProcPlanStream(f.epoch, 0, opts))},
		GuardStream: pos(mq.ProcGuardStream(f.epoch, opts)), ScriptRetry: pos(mq.ScriptRetryStream(opts)),
		Receipts: pos(mq.IngestReceiptsStream(opts)),
	}
	store := ingest.NewStore(conn)
	g, err := store.InitGuard(ctx, ingest.Guard{Epoch: b.Epoch, BlockSize: b.BlockSize})
	require.NoError(t, err)
	b.Guards = []ingest.Guard{g}
	b.GuardStream.LastSeq = g.GuardSeq
	b.CapturedAt = clock.Real().Now().UTC()
	j := pg.Journal{DB: d.Writer, Clock: clock.Real(), Owner: idgen.New(), Epoch: f.epoch, Partitions: 1}
	require.NoError(t, j.Activate(ctx, &b, []string{"fast"}))
	gate := ReplayGuard{Evidence: pg.Evidence{DB: d.App, Clock: j.Clock}, Conn: conn}
	f.s.rules.Fence = gate
	f.s.rules.Activation = gate.Activation
	f.at = b.CapturedAt.Add(time.Second).Truncate(time.Millisecond)
	return store, g
}

func checkProtection(t *testing.T, d *testutil.DB, n int) {
	t.Helper()
	err := d.Writer.InTx(db.WithTenant(t.Context(), audit.PlatformTenantID), func(ctx context.Context) error {
		var count int
		const query = "SELECT count(id) FROM data_dlq_replay_fence WHERE tenant_id=?"
		res := d.Writer.Conn(ctx).Raw(query, audit.PlatformTenantID).Scan(&count)
		require.Equal(t, n, count)
		return res.Error
	})
	require.NoError(t, err)
}

// 新位置在物理写入前持久化。提交结果不明仍保护该位置，冲突与去重不得误删另一尝试的保护。
func TestReplayFence(t *testing.T) {
	ctx := t.Context()
	server, err := pkgtest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate()) })
	d := testutil.NewDB(t, server, clock.Real())
	f := newReplayFixture()
	store, g := replayStreams(t, f, d)
	js := f.s.conn.JetStream()
	raw := f.uplink(t, false, false)
	for range 6 {
		_, err = js.Publish(ctx, mq.UplinkSubject(0), []byte{1})
		require.NoError(t, err)
	}
	ack, err := js.PublishMsg(ctx, replayInput(raw))
	require.NoError(t, err)
	require.EqualValues(t, 7, ack.Sequence)
	f.deny(t, raw)
	_, err = store.Select(ctx, g, 7, "ingress", []byte{42})
	require.NoError(t, err)
	m := f.inspect(t, raw)
	require.True(t, m.Replayable)
	pub, err := f.s.prepare(ctx, m, 1)
	require.NoError(t, err)
	id, err := f.s.rules.Fence.ReserveReplay(ctx, pub.slot)
	require.NoError(t, err)
	_, _, err = f.s.completeReplay(ctx, pub, id, mq.PubAck{}, nats.ErrTimeout)
	require.ErrorIs(t, err, biz.ErrTimeout)
	checkProtection(t, d, 1)

	// 原发布者收到超时后，另一个写入者已经占用第 8 条。迟到的请求不得再写入第 9 条。
	_, err = js.Publish(ctx, mq.UplinkSubject(0), []byte{2})
	require.NoError(t, err)
	pub.Header.Set(jetstream.ExpectedLastSeqHeader, "7")
	_, err = f.s.pub.PublishMsg(ctx, pub.Msg)
	require.Error(t, err)
	_, retry, err := f.s.attempt(ctx, pub)
	require.NoError(t, err)
	require.True(t, retry)
	checkProtection(t, d, 1)

	dup, err := f.s.Publish(ctx, m, 1)
	require.NoError(t, err)
	require.False(t, dup)
	checkProtection(t, d, 2)
	dup, err = f.s.Publish(ctx, m, 1)
	require.NoError(t, err)
	require.True(t, dup)
	checkProtection(t, d, 2)
	st, err := js.Stream(ctx, mq.PartitionStreamName(mq.StreamUplink, 0))
	require.NoError(t, err)
	require.EqualValues(t, 9, st.CachedInfo().State.LastSeq)
	t.Run("physical", f.checkEventProof)
}

func (f *replayFixture) checkEventProof(t *testing.T) {
	ctx := t.Context()
	js := f.s.conn.JetStream()
	ev := &eventv1.DeviceEvent{
		TenantId: f.tenant.String(), ProductId: f.product.String(), DeviceId: f.device.String(),
		Mid: f.mid.String(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			SourceEpoch: f.epoch.String(), SourcePartition: new(uint32(0)), SourceSeq: 7,
		}},
	}
	frame := func(seq int64) *mq.Message {
		t.Helper()
		ev.GetProperty().SourceSeq = seq
		body, err := proto.Marshal(ev)
		require.NoError(t, err)
		return &mq.Message{Data: body}
	}
	subject := mq.EventSubject(0, mq.EventTypeProp, f.tenant, f.product)
	cfg := mq.EventsStream(0, mq.StreamOptions{Replicas: 1})
	input := frame(7)
	ack, err := js.Publish(ctx, subject, input.Data)
	require.NoError(t, err)
	require.EqualValues(t, 1, ack.Sequence)
	check := func(seq int64, m *mq.Message) error {
		return f.s.rules.Fence.CheckEvent(ctx, f.epoch, cfg.Name, seq, m)
	}
	require.NoError(t, check(1, input))
	for _, seq := range []int64{0, 2} {
		require.ErrorIs(t, check(seq, input), biz.ErrDLQMessageNotReplayable)
	}
	for _, seq := range []int64{0, 10} {
		require.ErrorIs(t, check(1, frame(seq)), biz.ErrDLQMessageNotReplayable)
	}

	// 同名重建后即使尾序号和原文再次一致，历史死信仍不可重放。
	require.NoError(t, js.DeleteStream(ctx, cfg.Name))
	_, err = js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	ack, err = js.Publish(ctx, subject, input.Data)
	require.NoError(t, err)
	require.EqualValues(t, 1, ack.Sequence)
	require.ErrorIs(t, check(1, input), biz.ErrDLQMessageNotReplayable)
}
