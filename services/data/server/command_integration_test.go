//go:build integration

package server

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/tdengine"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// command 发送一个修订并等待确认，随后核对归档中该指令的全部修订。
func (r *writerRig) command(t *testing.T, mid uuid.UUID, at time.Time, version int64, want ...int64) {
	t.Helper()
	r.acked(t, r.sendCommand(t, mid, at, version), service.WriterCommand)
	r.revisions(t, mid, at, want...)
}

func (r *writerRig) revisions(t *testing.T, mid uuid.UUID, at time.Time, want ...int64) {
	t.Helper()
	q := r.query("iot_d30", schema.Commands, tdx.Col("revision")).
		TimeRange(at, at.Add(time.Millisecond)).WhereIn("command_mid", idgen.Compact(mid))
	rows, _, err := tdx.QueryRows(t.Context(), r.admin, q, func(row *sql.Rows) (int64, error) {
		var revision int64
		err := row.Scan(&revision)
		return revision, err
	})
	require.NoError(t, err)
	require.ElementsMatch(t, want, rows)
}

// lateCommand 让一次写入在客户端超时后才落盘，期间另一副本已写入更新的修订。实际写入走真实 TDengine。
// 两个修订必须同时保留，查询仍返回最新的一个。
func (r *writerRig) lateCommand(t *testing.T, mid uuid.UUID, at time.Time) {
	t.Helper()
	ctx := t.Context()
	pending := &pendingCommand{}
	sink := tdengine.Writer{Client: pending, Clock: clock.Real()}
	_, err := sink.Write(ctx, r.commandBatch(t, mid, at, 5))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotNil(t, pending.batch)
	r.command(t, mid, at, 6, 1, 2, 3, 4, 6)
	res, err := r.admin.WriteBatch(ctx, pending.batch)
	require.NoError(t, err)
	require.Equal(t, 1, res.Affected)
	r.revisions(t, mid, at, 1, 2, 3, 4, 5, 6)
	// 超时的消息未确认，重投只重写同一行。
	r.command(t, mid, at, 5, 1, 2, 3, 4, 5, 6)
}

type pendingCommand struct{ batch *tdx.Batch }

func (p *pendingCommand) WriteBatch(ctx context.Context, b *tdx.Batch) (tdx.WriteResult, error) {
	if err := ctx.Err(); err != nil {
		return tdx.WriteResult{}, err
	}
	p.batch = b
	return tdx.WriteResult{}, context.DeadlineExceeded
}

func (r *writerRig) commandBatch(t *testing.T, mid uuid.UUID, at time.Time, revision int64) ingest.Batch {
	t.Helper()
	ev := r.commandEvent(mid, at, revision)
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
		At: m.At, Mid: m.Mid, Values: m.Values,
	}})
	require.Len(t, batches, 1)
	require.Len(t, batches[0].Columns, len(schema.Fixed(schema.Commands)))
	return batches[0]
}
