//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

func (r *writerRig) checkLostIdentity(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	signing, err := idgen.Parse(r.cfg.Latest.ProofEpoch)
	require.NoError(t, err)
	replica := func() *checkpointLoop {
		t.Helper()
		b, err := proof.ReadBaseline(r.cfg.Writer.Ingest.BaselinePath)
		require.NoError(t, err)
		epoch, err := idgen.Parse(b.Epoch)
		require.NoError(t, err)
		j := &pg.Journal{DB: r.pg.Writer, Clock: clock.Real(), Epoch: epoch, Partitions: 1, Owner: idgen.New()}
		in := &ingress.Inspector{Conn: r.conn, Clock: j.Clock, Baseline: &b, Pools: []string{"p0"}, Replicas: 1}
		l := &checkpointLoop{journal: j, inspector: in, unit: &writerUnit{metrics: &writerMetrics{}}}
		w, err := latest.NewProofWriter(r.kv, signing, j.Clock)
		require.NoError(t, err)
		require.NoError(t, l.bind(ctx, w))
		require.NoError(t, l.probe(ctx))
		return l
	}
	a, b := replica(), replica()
	// 短暂不可算时，原流和发证代仍可独立核实。
	require.NoError(t, a.journal.Block(ctx, false))
	require.NoError(t, b.probe(ctx))
	require.False(t, b.unit.live.Paused())
	// 只有 A 观察到创建时刻不一致，B 随后的主库探测也须停止签发。
	pos := &a.inspector.Baseline.Events[0]
	pos.CreatedAt = pos.CreatedAt.Add(-time.Second)
	require.ErrorIs(t, a.probe(ctx), coverage.ErrIdentity)
	require.ErrorIs(t, b.probe(ctx), biz.ErrCoverageIncomplete)
	for _, worker := range []*checkpointLoop{a, b} {
		require.True(t, worker.unit.live.Paused())
		require.True(t, worker.unit.device.Paused())
		require.True(t, worker.unit.receipt.Paused())
		u := latest.Update{TenantID: r.tenant, DeviceID: r.device}
		require.ErrorIs(t, worker.writer.Apply(ctx, []latest.Update{u})[0].Err, latest.ErrUnavailable)
	}
}
