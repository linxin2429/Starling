package server

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/conf"
	"github.com/linxin2429/Starling/services/processor/internal/data"
)

func activateProofs(t *testing.T, c *conf.Config, conn *mq.Conn, receiptBytes, planBytes int64) ingest.Baseline {
	t.Helper()
	id := idgen.New()
	c.Ingest.SourceEpoch, c.Ingest.VerifySlot = id.String(), 0
	o := mq.StreamOptions{MaxBytes: 16 << 20}
	streams := make([]jetstream.StreamConfig, 0, 2+c.NATS.Partitions)
	streams = append(streams, mq.ProcGuardStream(id, o), mq.IngestReceiptsStream(mq.StreamOptions{MaxBytes: receiptBytes}))
	for p := range c.NATS.Partitions {
		streams = append(streams, mq.ProcPlanStream(id, p, mq.StreamOptions{MaxBytes: planBytes}))
	}
	js := conn.JetStream()
	require.NoError(t, mq.EnsureStreams(t.Context(), js, streams...))
	position := func(name string) ingest.Position {
		s, err := js.Stream(t.Context(), name)
		require.NoError(t, err)
		info := s.CachedInfo()
		return ingest.Position{Name: name, CreatedAt: info.Created, LastSeq: int64(info.State.LastSeq)}
	}
	b := ingest.Baseline{Epoch: id.String(), BlockSize: c.Ingest.BlockSize}
	store := ingest.NewStore(conn)
	for p := range c.NATS.Partitions {
		b.Uplink = append(b.Uplink, position(mq.PartitionStreamName(mq.StreamUplink, p)))
		b.Events = append(b.Events, position(mq.PartitionStreamName(mq.StreamEvents, p)))
		b.Plans = append(b.Plans, position(mq.PartitionStreamName(mq.StreamProcPlan, p)))
		g, err := store.InitGuard(t.Context(), ingest.Guard{
			Epoch: id.String(), Partition: p, BlockSize: b.BlockSize, RetiredThrough: b.Uplink[p].LastSeq,
		})
		require.NoError(t, err)
		b.Guards = append(b.Guards, g)
	}
	b.ScriptRetry = position(mq.StreamScriptRetry)
	b.Receipts = position(mq.StreamIngestReceipts)
	b.GuardStream = position(mq.StreamProcGuard)
	b.CapturedAt = time.Now().UTC()
	require.NoError(t, b.Validate())
	raw, err := json.Marshal(b)
	require.NoError(t, err)
	c.Ingest.BaselinePath = filepath.Join(t.TempDir(), "baseline.json")
	require.NoError(t, os.WriteFile(c.Ingest.BaselinePath, raw, 0o600))
	return b
}

func TestIngestBootGuard(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := nodeConfig(t, mqtest.RunServer(t), "127.0.0.1:1")
	c.Cache.Addrs = []string{"127.0.0.1:1"}
	conn := prepareBus(t, c)
	b := activateProofs(t, c, conn, 16<<20, 16<<20)
	loaded, err := ingest.ReadBaseline(c.Ingest.BaselinePath)
	require.NoError(t, err)
	js := conn.JetStream()
	require.NoError(t, verifyBaseline(ctx, js, c.Ingest, c.NATS.Partitions, loaded))
	wrong := c.Ingest
	wrong.Replicas = 3
	require.ErrorContains(t, verifyBaseline(ctx, js, wrong, 2, b), "副本数")
	wrong = c.Ingest
	wrong.BlockSize = 262144
	require.ErrorIs(t, verifyBaseline(ctx, js, wrong, 2, b), mq.ErrStreamMismatch)
	wrong.SourceEpoch = idgen.NewString()
	require.ErrorIs(t, verifyBaseline(ctx, js, wrong, 2, b), mq.ErrStreamMismatch)
	missing := b
	missing.Guards = nil
	require.ErrorIs(t, verifyBaseline(ctx, js, c.Ingest, 2, missing), ingest.ErrInvalid)
	wrongSource := b
	wrongSource.ScriptRetry.LastSeq++
	require.ErrorIs(t, verifyBaseline(ctx, js, c.Ingest, 2, wrongSource), mq.ErrStreamMismatch)
	wrongSource = b
	wrongSource.ScriptRetry.CreatedAt = b.ScriptRetry.CreatedAt.Add(time.Millisecond)
	require.ErrorIs(t, verifyBaseline(ctx, js, c.Ingest, 2, wrongSource), mq.ErrStreamMismatch)
	bad := *c
	bad.Ingest.BaselinePath = filepath.Join(t.TempDir(), "missing.json")
	_, err = New(ctx, &bad)
	require.ErrorContains(t, err, "读取来源激活清单")
	bad.Ingest = wrong
	_, err = New(ctx, &bad)
	require.ErrorIs(t, err, mq.ErrStreamMismatch)
	require.NoError(t, js.DeleteStream(ctx, mq.StreamIngestReceipts))
	require.ErrorIs(t, verifyBaseline(ctx, js, c.Ingest, 2, b), mq.ErrStreamMismatch)
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.IngestReceiptsStream(mq.StreamOptions{MaxBytes: 16 << 20})))
	require.ErrorIs(t, verifyBaseline(ctx, js, c.Ingest, 2, b), mq.ErrStreamMismatch)
}

func verifyBaseline(ctx context.Context, js jetstream.JetStream, cfg conf.IngestConfig, n int, b ingest.Baseline) error {
	return data.IngestOptions{
		Sources:   ingest.ReceiptConfig{Epoch: cfg.SourceEpoch, Partitions: n},
		BlockSize: cfg.BlockSize, Replicas: cfg.Replicas, Baseline: b,
	}.Verify(ctx, js)
}
