//go:build integration

package data

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func checkAudits(t *testing.T, d *pgFixture) {
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "scheduler", Clock: d.clk})
	recorder, err := audit.NewRecorder("scheduler", writer, audit.WithClock(d.clk))
	require.NoError(t, err)
	a := &Auditor{App: d.app, Clock: d.clk, Recorder: recorder}
	ctx := t.Context()
	term := biz.ShardTerm{Instance: "a", Shard: 4, Revision: 11, StartedAt: d.clk.Now()}
	require.NoError(t, a.Acquired(ctx, term))
	stats := biz.ShardStats{Fired: 7, Failed: 2, Purged: 10, RequestsPurged: 5}
	d.clk.Advance(time.Second)
	require.NoError(t, a.Released(ctx, term, biz.Shutdown, stats))
	var data []byte
	require.NoError(t, d.admin.QueryRow(ctx, `SELECT payload FROM mq_outbox WHERE subject='audit.scheduler.shard.released'`).
		Scan(&data))
	var entry eventv1.AuditRecord
	require.NoError(t, proto.Unmarshal(data, &entry))
	require.Equal(t, audit.PlatformTenantID, entry.GetTenantId())
	require.Equal(t, audit.SystemActor("scheduler").ID, entry.GetActor().GetId())
	require.Equal(t, "scheduler.iot/Shard", entry.GetResourceType())
	require.Equal(t, "shards/4", entry.GetResourceName())
	fields := entry.GetNewValue().AsMap()
	for k, v := range map[string]string{
		"instance": "a", "lease_revision": "11", "fired_count": "7", "failed_count": "2",
		"purged_count": "10", "request_purged_count": "5", "release_reason": "RELEASE_REASON_SHUTDOWN",
	} {
		require.Equal(t, v, fields[k], k)
	}
	for _, reason := range []biz.ReleaseReason{biz.DispatchUnavailable, biz.LeaseLost, biz.Rebalanced} {
		term.Revision++
		require.NoError(t, a.Acquired(ctx, term))
		require.NoError(t, a.Released(ctx, term, reason, biz.ShardStats{}))
	}
	require.Error(t, a.Released(ctx, term, "", stats))
	term.Revision = math.MaxUint64
	require.Error(t, a.Acquired(ctx, term))
}
