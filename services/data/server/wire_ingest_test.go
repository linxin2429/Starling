package server

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

func TestIngestRequiresExactBaseline(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := conf.DefaultConfig()
	w := &wiring{cfg: &c}
	worker, err := w.openIngest(ctx, nil)
	require.NoError(t, err)
	require.Nil(t, worker)
	c.Writer.Ingest.SourceEpoch = idgen.NewString()
	c.Writer.Ingest.BaselinePath = filepath.Join(t.TempDir(), "baseline.json")
	_, err = w.openIngest(ctx, nil)
	require.ErrorIs(t, err, os.ErrNotExist)
	at := time.Unix(1643702400, 0).UTC()
	pos := func(name string) proof.Position { return proof.Position{Name: name, CreatedAt: at} }
	b := proof.Baseline{
		Epoch: idgen.NewString(), BlockSize: 4096, CapturedAt: at.Add(time.Hour),
		Uplink: []proof.Position{pos("UPLINK_0")}, Events: []proof.Position{pos("EVENTS_0")},
		Plans: []proof.Position{pos("PROC_PLAN_0")}, GuardStream: pos("PROC_GUARD"),
		ScriptRetry: pos("SCRIPT_RETRY"), Receipts: pos("INGEST_RECEIPTS"),
	}
	b.GuardStream.LastSeq = 1
	b.Guards = []proof.Guard{{Epoch: b.Epoch, BlockSize: b.BlockSize, GuardSeq: 1}}
	require.NoError(t, b.Validate())
	data, err := json.Marshal(b)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(c.Writer.Ingest.BaselinePath, data, 0o600))
	c.NATS.Partitions = 1
	c.Writer.Ingest.BlockSize = b.BlockSize
	_, err = w.openIngest(ctx, nil)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	c.Writer.Ingest.SourceEpoch = b.Epoch
	c.Writer.Ingest.BlockSize--
	_, err = w.openIngest(ctx, nil)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	c.Writer.Ingest.BlockSize = b.BlockSize
	c.NATS.Partitions = 2
	_, err = w.openIngest(ctx, nil)
	require.ErrorIs(t, err, coverage.ErrIdentity)
	c.NATS.Partitions = 1
	c.Latest.ProofEpoch = ""
	_, err = w.openIngest(ctx, nil)
	require.Error(t, err)
}
