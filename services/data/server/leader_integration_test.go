//go:build integration

package server

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/cmdlog"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
)

// lostLease 在预读之后让旧任期失效。新 leader 先写入更高版本，旧 worker 醒来时必须在 STMT2 前放弃写入。
func (r *writerRig) lostLease(t *testing.T, mid uuid.UUID, at time.Time) {
	t.Helper()
	ctx := t.Context()
	old, err := leader.New(ctx, r.conn.JetStream(), r.cfg.Leader, "cmdlog.data", "suspended",
		leader.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	life, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	guards := make(chan func(context.Context) error, 1)
	go func() {
		done <- old.Run(life, func(lease context.Context) error {
			guards <- leaseGuard(lease, old)
			<-lease.Done()
			return nil
		})
	}()
	var guard func(context.Context) error
	select {
	case guard = <-guards:
	case err := <-done:
		t.Fatalf("竞选提前结束 %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("获取指令租约超时")
	}
	require.NoError(t, guard(ctx))
	reads := tdengine.Reads{Client: r.admin}
	pre := cmdlog.Query{
		Database: "iot_d30", TenantID: r.tenant, Devices: []uuid.UUID{r.device}, MIDs: []uuid.UUID{mid},
		Start: at, End: at.Add(time.Millisecond),
	}
	revisions, err := reads.Revisions(ctx, pre)
	require.NoError(t, err)
	require.Equal(t, int64(4), revisions[mid])
	cancel()
	require.NoError(t, <-done)
	next := r.run(t, "successor", conf.UnitWriter)
	r.command(t, mid, at, 6, 6)
	sink := tdengine.Writer{Client: r.admin, Clock: clock.Real(), Guard: guard}
	_, err = sink.Write(ctx, ingest.Batch{
		Target: schema.Target{Database: "iot_d30", Stable: schema.Commands}, Columns: []string{"ts", "mid", "revision"},
		Rows: []ingest.Row{{
			Device: ingest.Device{TenantID: r.tenant, ProductID: r.product, DeviceID: r.device},
			At:     at, Values: map[string]any{"mid": idgen.Compact(mid), "revision": int64(5)},
		}},
	})
	require.ErrorIs(t, err, leader.ErrNotLeader)
	revisions, err = reads.Revisions(ctx, pre)
	require.NoError(t, err)
	require.Equal(t, int64(6), revisions[mid])
	next.stop()
}
