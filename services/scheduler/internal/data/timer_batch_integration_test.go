//go:build integration

package data

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestEnqueueFiredBatch(t *testing.T) {
	d := openDatabase(t, deps.Postgres)
	ctx := t.Context()
	// 在 PG 内按语句计数，批量插入 500 行也只触发一次。
	_, err := d.admin.Exec(ctx, `
CREATE FUNCTION count_supplements() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM set_config('test.supplements',
      (COALESCE(NULLIF(current_setting('test.supplements',true),''),'0')::int + 1)::text, true);
  RETURN NULL;
END $$;
CREATE TRIGGER count_supplements AFTER INSERT ON mq_outbox
  FOR EACH STATEMENT EXECUTE FUNCTION count_supplements()`)
	require.NoError(t, err)
	tenant := idgen.New()
	ts := make([]*biz.Timer, 500)
	expected := make(map[uuid.UUID]*nats.Msg, len(ts))
	builder := mq.NewBuilder("scheduler", d.clk, nil)
	for i := range ts {
		row := &biz.Timer{
			ID: idgen.New(), TenantID: tenant, Owner: "command", State: biz.Pending,
			Key: biz.Key{Kind: "retry", Name: fmt.Sprint(i)}, Version: int64(i),
			FireID: idgen.New(), FireAt: d.clk.Now().Add(-time.Duration(i) * time.Second),
			ScheduledAt: d.clk.Now().Add(-time.Hour), UpdatedAt: d.clk.Now(),
			Payload: bytes.Repeat([]byte{0xff, 0, byte(i % 256), 1}, 1024),
		}
		if i != 0 {
			row.TraceParent = fmt.Sprintf("00-%032x-%016x-01", i, i)
		}
		ts[i] = row
		ev := timerEvent(row)
		msg, err := builder.Build(eventContext(ctx, row.TraceParent), &ev)
		require.NoError(t, err)
		expected[row.FireID] = msg
	}
	var statements int
	require.NoError(t, d.store.InTx(ctx, tenant, func(ctx context.Context) error {
		if err := d.store.EnqueueFired(ctx, ts); err != nil {
			return err
		}
		return d.app.Conn(ctx).Raw("SELECT current_setting('test.supplements')::int").Row().Scan(&statements)
	}))
	require.Equal(t, 1, statements, "单批补投必须使用一条 INSERT")
	rows, err := d.admin.Query(ctx, "SELECT id, tenant_id, subject, ce_type, headers, payload, created_at FROM mq_outbox")
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var id, tid uuid.UUID
		var subject, typ string
		var h nats.Header
		var data []byte
		var at time.Time
		require.NoError(t, rows.Scan(&id, &tid, &subject, &typ, &h, &data, &at))
		require.Contains(t, expected, id)
		require.Equal(t, tenant, tid)
		require.Equal(t, mq.CETypeTimerFired, typ)
		require.Equal(t, expected[id].Subject, subject)
		require.Equal(t, expected[id].Header, h)
		require.Equal(t, expected[id].Data, data)
		require.True(t, d.clk.Now().Equal(at))
		delete(expected, id)
	}
	require.NoError(t, rows.Err())
	require.Empty(t, expected)
	checkSupplementRollback(t, d, ts[0])
	checkChunkRollback(t, d, ts)
}

func checkChunkRollback(t *testing.T, d *pgFixture, ts []*biz.Timer) {
	t.Helper()
	// baggage 中的 & 在 JSON 转义后膨胀为 6 字节。末条编码失败时第一块已经写入。
	bag, err := baggage.Parse("x=" + strings.Repeat("&", 4000))
	require.NoError(t, err)
	ctx := baggage.ContextWithBaggage(t.Context(), bag)
	for _, row := range ts {
		row.FireID = idgen.New()
	}
	ts[len(ts)-1].Key.Kind = "*"
	var partial int
	err = d.store.InTx(ctx, ts[0].TenantID, func(ctx context.Context) error {
		writeErr := d.store.EnqueueFired(ctx, ts)
		if err := d.app.Conn(ctx).Raw("SELECT count(*) FROM mq_outbox").Row().Scan(&partial); err != nil {
			return err
		}
		return writeErr
	})
	require.ErrorIs(t, err, mq.ErrInvalidEvent)
	require.Greater(t, partial, len(ts))
	require.Less(t, partial, 2*len(ts))
	var committed int
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT count(*) FROM mq_outbox").Scan(&committed))
	require.Equal(t, len(ts), committed)
}

func checkSupplementRollback(t *testing.T, d *pgFixture, original *biz.Timer) {
	t.Helper()
	for _, invalid := range []bool{true, false} {
		a, b := *original, *original
		a.FireID = idgen.New()
		if invalid {
			b.Key.Kind = "*"
		}
		err := d.store.InTx(t.Context(), a.TenantID, func(ctx context.Context) error {
			if _, err := d.store.Insert(ctx, []*biz.Timer{&a}); err != nil {
				return err
			}
			return d.store.EnqueueFired(ctx, []*biz.Timer{&a, &b})
		})
		if invalid {
			require.ErrorIs(t, err, mq.ErrInvalidEvent)
		} else {
			require.Equal(t, db.SQLStateUniqueViolation, db.SQLState(err))
		}
		var timers, events int
		require.NoError(t, d.admin.QueryRow(t.Context(), `
SELECT (SELECT count(*) FROM timer), (SELECT count(*) FROM mq_outbox)`).Scan(&timers, &events))
		require.Zero(t, timers)
		require.Equal(t, 500, events)
	}
}
