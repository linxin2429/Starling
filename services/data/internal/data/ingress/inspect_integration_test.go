//go:build integration

package ingress

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func realInspector(t *testing.T) *Inspector {
	t.Helper()
	ctx := t.Context()
	n, err := tcnats.Run(ctx, pkgtest.NATSImage, testcontainers.WithCmd("-js"), pkgtest.NATSReady())
	testcontainers.CleanupContainer(t, n)
	require.NoError(t, err)
	addr, err := n.ConnectionString(ctx)
	require.NoError(t, err)
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{addr}
	cfg.Partitions = 1
	conn, err := mq.Connect(ctx, cfg, mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	js := conn.JetStream()
	epoch := idgen.New()
	opts := mq.StreamOptions{Replicas: 1}
	position := func(cfg jetstream.StreamConfig) proof.Position {
		t.Helper()
		st, err := js.CreateStream(ctx, cfg)
		require.NoError(t, err)
		return proof.Position{Name: cfg.Name, CreatedAt: st.CachedInfo().Created}
	}
	baseline := &proof.Baseline{
		Epoch: epoch.String(), BlockSize: 4096, CapturedAt: time.Now(),
		Uplink:      []proof.Position{position(mq.UplinkStream(0, opts))},
		Receipts:    position(mq.IngestReceiptsStream(opts)),
		ScriptRetry: position(mq.ScriptRetryStream(opts)),
		Events:      []proof.Position{position(mq.EventsStream(0, opts))},
		Plans:       []proof.Position{position(mq.ProcPlanStream(epoch, 0, opts))},
		GuardStream: position(mq.ProcGuardStream(epoch, opts)),
	}
	guard, err := proof.NewStore(conn).InitGuard(ctx, proof.Guard{Epoch: epoch.String(), BlockSize: baseline.BlockSize})
	require.NoError(t, err)
	baseline.GuardStream.LastSeq = guard.GuardSeq
	baseline.Guards = []proof.Guard{guard}
	in := &Inspector{
		Conn: conn, Maintainer: conn, Clock: clock.Real(), Baseline: baseline,
		Pools: []string{"p1", "p0"}, Replicas: 1,
	}
	sources := in.sources()
	for i := range sources {
		s := &sources[i]
		for _, c := range s.Consumers {
			_, err := js.CreateConsumer(ctx, s.Position.Name, jetstream.ConsumerConfig{
				Durable: c.Name, FilterSubjects: c.Filters, AckWait: time.Duration(c.AckWait), MaxDeliver: mq.ServerMaxDeliver,
				MaxAckPending: c.MaxPending, AckPolicy: jetstream.AckExplicitPolicy,
			})
			require.NoError(t, err)
		}
	}
	return in
}

func TestInspectJetStream(t *testing.T) {
	i := realInspector(t)
	ctx := t.Context()
	checkLeader(t, i)
	sample, err := i.Sample(ctx, false)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, sample.Uplink)
	_, err = i.Conn.JetStream().Publish(ctx, mq.UplinkSimSubject(0), []byte{1})
	require.NoError(t, err)
	next, err := i.Sample(ctx, false)
	require.NoError(t, err)
	require.Equal(t, []int64{1}, next.Uplink)
	require.Equal(t, sample.Digest, next.Digest)
	i.Baseline.GuardStream.CreatedAt = i.Baseline.GuardStream.CreatedAt.Add(time.Second)
	_, err = i.Sample(ctx, false)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	i.Baseline.GuardStream.CreatedAt = i.Baseline.GuardStream.CreatedAt.Add(-time.Second)
	i.Baseline.Events[0].CreatedAt = i.Baseline.Events[0].CreatedAt.Add(time.Second)
	_, err = i.Sample(ctx, false)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	i.Baseline.Events[0].CreatedAt = i.Baseline.Events[0].CreatedAt.Add(-time.Second)
	require.NoError(t, i.Conn.JetStream().DeleteConsumer(ctx, mq.StreamScriptRetry, "processor-script-p1"))
	_, err = i.Sample(ctx, false)
	require.Error(t, err)
}

func checkLeader(t *testing.T, i *Inspector) {
	t.Helper()
	r := *i
	r.Replicas = 3
	at := i.Clock.Now()
	_, err := r.leader(at, nil)
	require.Error(t, err)
	cluster := &jetstream.ClusterInfo{Name: i.Conn.NATS().ConnectedClusterName(), Leader: "node"}
	_, err = r.leader(at, cluster)
	require.Error(t, err)
	cluster.Replicas = []*jetstream.PeerInfo{{Name: "r1", Current: true}, {Name: "r2", Current: true}}
	_, err = r.leader(at, cluster)
	require.NoError(t, err)
	cluster.Replicas[1].Pending = true
	_, err = r.leader(at, cluster)
	require.Error(t, err)
	_, err = r.leader(at.Add(-time.Minute), cluster)
	require.Error(t, err)
	r.Maintainer = nil
	require.ErrorIs(t, r.VerifyMaintenance(t.Context()), coverage.ErrIdentity)
	r.Baseline = nil
	_, err = r.Sample(t.Context(), false)
	require.ErrorIs(t, err, coverage.ErrEvidence)
}

func TestWriterIdentity(t *testing.T) {
	i := realInspector(t)
	js, ctx := i.Conn.JetStream(), t.Context()
	name := i.Baseline.Events[0].Name
	_, err := i.WriterIdentity(ctx)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	c := latestConsumer()
	create := func() {
		t.Helper()
		_, err := js.CreateConsumer(ctx, name, jetstream.ConsumerConfig{
			Durable: c.Name, FilterSubjects: c.Filters, AckWait: time.Duration(c.AckWait),
			MaxDeliver: mq.ServerMaxDeliver, MaxAckPending: c.MaxPending, AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
	}
	create()
	before, err := i.WriterIdentity(ctx)
	require.NoError(t, err)
	// processor 的启动次序不能阻止 writer 核实已有物理来源。
	require.NoError(t, js.DeleteConsumer(ctx, mq.StreamScriptRetry, "processor-script-p0"))
	after, err := i.WriterIdentity(ctx)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, js.DeleteConsumer(ctx, name, c.Name))
	create()
	after, err = i.WriterIdentity(ctx)
	require.NoError(t, err)
	require.NotEqual(t, before, after)
	require.NoError(t, js.DeleteStream(ctx, name))
	_, err = js.CreateStream(ctx, mq.EventsStream(0, mq.StreamOptions{Replicas: 1}))
	require.NoError(t, err)
	_, err = i.WriterIdentity(ctx)
	require.ErrorIs(t, err, coverage.ErrIdentity)
}

func TestInspectTelemetryLogs(t *testing.T) {
	i := realInspector(t)
	js, ctx := i.Conn.JetStream(), t.Context()
	epoch, err := uuid.Parse(i.Baseline.Epoch)
	require.NoError(t, err)
	_, err = i.Sample(ctx, true)
	require.ErrorIs(t, err, coverage.ErrEvidence) // 没有来源位置就不能取日志截点。
	i.State = telemetry.NewState(i.Conn, epoch)
	_, err = i.Sample(ctx, true)
	require.ErrorIs(t, err, telemetry.ErrUnregistered)

	opts := mq.StreamOptions{Replicas: 1}
	for _, cfg := range mq.TelemetryStreams(1, opts, opts, opts, opts) {
		_, err := js.CreateStream(ctx, cfg)
		require.NoError(t, err)
	}
	first, err := i.Sample(ctx, true)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 0}, first.Uplink)
	require.Equal(t, []int64{0, 0}, first.Events)
	require.Equal(t, []int64{0}, first.Processed)
	require.Len(t, first.Tracks, 5)

	raw := mq.TelemetryRawStream(0, opts)
	for range 3 {
		_, err = js.Publish(ctx, mq.TelemetryRawSubject(0), []byte{1})
		require.NoError(t, err)
	}
	_, err = js.Publish(ctx, mq.TelemetrySubject(0), []byte{1})
	require.NoError(t, err)
	// 来源位置停在第 3 帧中间，只有前两帧处理完成。
	marked, err := i.State.SaveSourcePosition(ctx, 0, telemetry.Source{Sequence: 3, Index: 4}, 0)
	require.NoError(t, err)
	raw.MaxBytes = 64 << 20
	_, err = js.UpdateStream(ctx, raw)
	require.NoError(t, err)
	next, err := i.Sample(ctx, true)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 3}, next.Uplink)
	require.Equal(t, []int64{0, 1}, next.Events)
	require.Equal(t, []int64{2}, next.Processed)
	require.Equal(t, first.Digest, next.Digest) // 在线调整容量不改变日志身份。
	plain, err := i.Sample(ctx, false)
	require.NoError(t, err)
	require.Len(t, plain.Tracks, 3)
	require.Equal(t, []int64{0}, plain.Uplink)

	// 重建的日志比来源位置短，创建时间也已改变。
	require.NoError(t, js.DeleteStream(ctx, raw.Name))
	_, err = js.CreateStream(ctx, raw)
	require.NoError(t, err)
	_, err = i.Sample(ctx, true)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	_, err = i.State.SaveSourcePosition(ctx, 0, telemetry.Source{}, marked.Revision)
	require.NoError(t, err)
	rebuilt, err := i.Sample(ctx, true)
	require.NoError(t, err)
	require.NotEqual(t, first.Digest, rebuilt.Digest)

	i.State = telemetry.NewState(i.Conn, idgen.New())
	_, err = i.Sample(ctx, true)
	require.ErrorIs(t, err, coverage.ErrIdentity)
}
