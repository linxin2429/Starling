//go:build integration

package server

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/cmdlog"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// lostLease 区分只完成预读和已通过写前复核的旧批。上一任已排空的修订 4 是对照。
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
	batch := r.oldCommandBatch(t, mid, at)
	pending := &pendingCommand{}
	sink := tdengine.Writer{Client: pending, Clock: clock.Real(), Guard: guard}
	_, err = sink.Write(ctx, batch)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotNil(t, pending.batch)
	cancel()
	require.NoError(t, <-done)
	next := r.run(t, "successor", conf.UnitWriter)
	latest := r.commandEvent(mid, at, 6)
	r.acked(t, r.send(t, latest), service.WriterCommand)
	require.Equal(t, 1, r.rows(t, "iot_d30", schema.Commands))
	sink.Client = r.admin
	_, err = sink.Write(ctx, batch)
	require.ErrorIs(t, err, leader.ErrNotLeader)
	revisions, err = reads.Revisions(ctx, pre)
	require.NoError(t, err)
	require.Equal(t, int64(6), revisions[mid])
	r.checkCommandLog(t, mid, at, 6, "match")
	// 在驱动边界注入迟到，实际覆盖与重放走真实 TDengine。此处不假定断连后一定有迟写。
	res, err := r.admin.WriteBatch(ctx, pending.batch)
	require.NoError(t, err)
	require.Equal(t, 1, res.Affected)
	r.checkCommandLog(t, mid, at, 5, "behind")
	latest.MsgID = idgen.NewString()
	r.acked(t, r.send(t, latest), service.WriterCommand)
	r.checkCommandLog(t, mid, at, 6, "match")
	r.command(t, mid, at, 5, 6)
	next.stop()
	r.checkProjectionErrors(t)
}

type pendingCommand struct{ batch *tdx.Batch }

func (p *pendingCommand) WriteBatch(ctx context.Context, b *tdx.Batch) (tdx.WriteResult, error) {
	if err := ctx.Err(); err != nil {
		return tdx.WriteResult{}, err
	}
	p.batch = b
	return tdx.WriteResult{}, context.DeadlineExceeded
}

func (r *writerRig) oldCommandBatch(t *testing.T, mid uuid.UUID, at time.Time) ingest.Batch {
	t.Helper()
	ev := r.commandEvent(mid, at, 5)
	wire, err := mq.NewBuilder("command", nil, nil).Build(t.Context(), &ev)
	require.NoError(t, err)
	v, err := protovalidate.New()
	require.NoError(t, err)
	decode := service.Decoder{Partitions: 1, Validator: v}
	m, err := decode.Decode(&mq.Message{Subject: wire.Subject, Header: wire.Header, Data: wire.Data}, service.WriterCommand)
	require.NoError(t, err)
	m.Values["mid"] = idgen.Compact(m.Mid)
	batches := ingest.Group([]ingest.Row{{
		Device: m.Device, Target: schema.Target{Database: "iot_d30", Stable: schema.Commands},
		At: m.At, Mid: m.Mid, Revision: m.Revision, Values: m.Values,
	}})
	require.Len(t, batches, 1)
	require.Len(t, batches[0].Columns, len(schema.Fixed(schema.Commands)))
	return batches[0]
}
