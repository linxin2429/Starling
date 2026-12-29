package tdengine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type batchClient struct {
	batch  *tdx.Batch
	result tdx.WriteResult
	err    error
}

func (c *batchClient) WriteBatch(_ context.Context, b *tdx.Batch) (tdx.WriteResult, error) {
	c.batch = b
	return c.result, c.err
}

func TestWriteBatchRows(t *testing.T) {
	t.Parallel()
	now := time.Unix(1800000000, 0)
	c := &batchClient{}
	w := Writer{Client: c, Clock: clock.NewFake(now)}
	a := ingest.Device{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	b := a
	b.DeviceID = idgen.New()
	key := schema.Key{TenantID: a.TenantID, ProductID: a.ProductID}
	target := schema.ProductTable("iot_d30", key)
	batch := ingest.Batch{Target: target, Columns: []string{"ts", "c_x"}, Rows: []ingest.Row{
		{At: now, Device: a, Values: map[string]any{"c_x": int32(3)}},
		{At: now, Device: b, Values: map[string]any{"c_x": int32(7)}},
		{At: now.Add(time.Second), Device: a, Values: map[string]any{"c_x": "abc"}},
		{At: now.Add(-30 * 24 * time.Hour), Device: a},
	}}
	an, bn := "p_"+idgen.Compact(a.DeviceID), "p_"+idgen.Compact(b.DeviceID)
	c.result = tdx.WriteResult{Rows: 1, Affected: 1, Expired: 1, Invalid: []tdx.InvalidRow{
		{Table: an, Row: 1, Err: tdx.ErrValueTooLong}, {Table: bn, Row: -1, Err: tdx.ErrInvalidData},
	}}
	got, err := w.Write(t.Context(), batch)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.ErrorIs(t, got[1], ingest.ErrInvalid)
	require.ErrorIs(t, got[2], ingest.ErrMismatch)
	require.ErrorIs(t, got[3], ingest.ErrExpired)
	require.Len(t, c.batch.Tables, 2)
	assert.Equal(t, []string{idgen.Compact(a.TenantID), idgen.Compact(a.ProductID), idgen.Compact(a.DeviceID)}, c.batch.Tables[0].Tags)
	assert.Equal(t, []any{now, int32(3)}, c.batch.Tables[0].Rows[0])
	assert.Equal(t, []any{now, int32(7)}, c.batch.Tables[1].Rows[0])
	assert.Equal(t, now.Add(-29*24*time.Hour), c.batch.NotBefore)
	subms := w
	subms.Clock = clock.NewFake(now.Add(time.Millisecond - time.Nanosecond))
	same, err := subms.bind(batch)
	require.NoError(t, err)
	assert.Equal(t, c.batch.NotBefore, same.NotBefore, "同一毫秒的 24 小时积压边界不能提前过期")
	c.result.Invalid[0].Row = -2
	_, err = w.Write(t.Context(), batch)
	require.Error(t, err)
	c.result = tdx.WriteResult{Rows: 3, Affected: 3, Expired: 1}
	got, err = w.Write(t.Context(), batch)
	require.NoError(t, err)
	require.Equal(t, ingest.Rejected{3: ingest.ErrExpired}, got)
	c.result = tdx.WriteResult{Rows: 4, Affected: 4}
	got, err = w.Write(t.Context(), batch)
	require.NoError(t, err)
	require.Empty(t, got)
	c.err = tdx.ErrUnavailable
	_, err = w.Write(t.Context(), batch)
	require.ErrorIs(t, err, ingest.ErrUnavailable)
	c.batch = nil
	w.Guard = func(context.Context) error { return context.Canceled }
	_, err = w.Write(t.Context(), batch)
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, c.batch)
	batch.Rows[0].TenantID = idgen.New()
	_, err = w.Write(t.Context(), batch)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	batch.Rows = nil
	_, err = w.Write(t.Context(), batch)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	batch.Target.Database = "unknown"
	_, err = w.Write(t.Context(), batch)
	require.ErrorIs(t, err, schema.ErrDatabaseMissing)
}

func TestOrdinaryWriteCounts(t *testing.T) {
	t.Parallel()
	at := time.Unix(1800000000, 0)
	a, b := ingest.Device{DeviceID: idgen.New()}, ingest.Device{DeviceID: idgen.New()}
	batch := ingest.Batch{Rows: []ingest.Row{
		{Device: a, At: at},
		{Device: a, At: at},
		{Device: b, At: at},
		{Device: a, At: at.Add(-time.Millisecond)},
	}}
	for _, tc := range []struct {
		name                  string
		rows, affected        int
		secondMID, incomplete bool
	}{
		{"duplicate", 3, 2, false, false},
		{"missing", 3, 1, false, true},
		{"unknown", 3, 0, false, true},
		{"distinct", 3, 2, true, true},
		{"invalid_count", 2, 2, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch.Rows[1].Mid = batch.Rows[0].Mid
			if tc.secondMID {
				batch.Rows[1].Mid = idgen.New()
			}
			got, err := writeResult(batch, at, tdx.WriteResult{Rows: tc.rows, Affected: tc.affected, Expired: 1})
			if tc.incomplete {
				require.ErrorIs(t, err, ingest.ErrUnavailable)
				return
			}
			require.NoError(t, err)
			require.Equal(t, ingest.Rejected{3: ingest.ErrExpired}, got)
		})
	}
}

func TestErrorMapping(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ src, dst error }{
		{tdx.ErrSchemaMismatch, ingest.ErrMismatch},
		{tdx.ErrValueTooLong, ingest.ErrMismatch},
		{tdx.ErrExpired, ingest.ErrExpired},
		{tdx.ErrInvalidData, ingest.ErrInvalid},
		{tdx.ErrUnavailable, ingest.ErrUnavailable},
		{context.DeadlineExceeded, ingest.ErrUnavailable},
		{context.Canceled, context.Canceled},
	} {
		err := classifyWrite(tc.src)
		require.ErrorIs(t, err, tc.src)
		require.ErrorIs(t, err, tc.dst)
	}
	for _, tc := range []struct{ src, dst error }{
		{tdx.ErrDatabaseNotFound, schema.ErrDatabaseMissing},
		{tdx.ErrTableNotFound, schema.ErrTableMissing},
		{tdx.ErrRowBudgetExceeded, schema.ErrBudget},
		{tdx.ErrInvalidIdentifier, schema.ErrConflict},
		{tdx.ErrSchemaConflict, schema.ErrConflict},
		{tdx.ErrUnavailable, schema.ErrTDUnavailable},
		{context.Canceled, context.Canceled},
	} {
		err := ddlError(tc.src)
		require.ErrorIs(t, err, tc.src)
		require.ErrorIs(t, err, tc.dst)
	}
	cols, err := columns(schema.Tags())
	require.NoError(t, err)
	assert.Equal(t, schema.Tags(), definitions(cols))
	_, err = columns([]schema.Column{{Kind: "NCHAR", Width: 20}})
	require.ErrorIs(t, err, schema.ErrConflict)
	raw := rawColumns([]tdx.RawColumn{{Name: "x", Type: "NCHAR", Length: 10}})
	assert.Equal(t, []schema.Column{{Name: "x", Kind: "NCHAR", Width: 10}}, raw)
}

func TestBindMixedTenants(t *testing.T) {
	t.Parallel()
	now := time.Unix(1800000000, 0)
	w := Writer{Clock: clock.NewFake(now)}
	a := ingest.Device{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	b := a
	b.DeviceID = idgen.New()
	c := ingest.Device{TenantID: idgen.New(), ProductID: idgen.New(), DeviceID: idgen.New()}
	batch := ingest.Batch{
		Target:  schema.Target{Database: schema.TraceDatabase, Stable: schema.Messages},
		Columns: []string{"ts", "mid", "code"},
		Rows: []ingest.Row{
			{Device: a, At: now, Values: map[string]any{"code": int32(200), "mid": "one"}},
			{Device: b, At: now, Values: map[string]any{"mid": "two"}},
			{Device: c, At: now, Values: map[string]any{"mid": "three"}},
			{Device: a, At: now, Values: map[string]any{"mid": "four"}},
		},
	}
	var wg sync.WaitGroup
	var bound [8]*tdx.Batch
	var errs [8]error
	for i := range bound {
		wg.Go(func() { bound[i], errs[i] = w.bind(batch) })
	}
	wg.Wait()
	for i, got := range bound {
		require.NoError(t, errs[i])
		require.Len(t, got.Tables, 3)
		for j, d := range []ingest.Device{a, b, c} {
			assert.Equal(t, "msg_"+idgen.Compact(d.DeviceID), got.Tables[j].Name)
			assert.Equal(t, []string{idgen.Compact(d.TenantID), idgen.Compact(d.ProductID), idgen.Compact(d.DeviceID)}, got.Tables[j].Tags)
			assert.Equal(t, 3, cap(got.Tables[j].Tags))
			assert.Equal(t, 3, cap(got.Tables[j].Rows[0]))
		}
		assert.Equal(t, [][]any{{now, "one", int32(200)}, {now, "four", nil}}, got.Tables[0].Rows)
		assert.Equal(t, [][]any{{now, "two", nil}}, got.Tables[1].Rows)
		assert.Equal(t, [][]any{{now, "three", nil}}, got.Tables[2].Rows)
		// 修改当前批次不应影响下一次独立绑定的结果。
		got.Tables[0].Rows[0][1] = nil
		got.Tables[0].Tags[0] = ""
	}
	batch.Rows[3].TenantID = c.TenantID
	_, err := w.bind(batch)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	batch.Rows[3].TenantID = a.TenantID
	batch.Rows[3].ProductID = c.ProductID
	_, err = w.bind(batch)
	require.ErrorIs(t, err, ingest.ErrInvalid)
}
