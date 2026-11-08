package db

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func newRecordingTracer(t *testing.T) (*tracer, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	cc, err := pgx.ParseConfig(testDSN)
	require.NoError(t, err)
	return newTracer(tp, "device", cc), rec
}

func attrsOf(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	m := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		m[kv.Key] = kv.Value
	}
	return m
}

func TestTracerQuery(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		err        error
		wantName   string
		wantStatus codes.Code
		wantCode   string
	}{
		{name: "sqlc ok", sql: "-- name: GetDevice :one\nSELECT id FROM device WHERE id = $1", wantName: "GetDevice"},
		{name: "plain ok", sql: "update device set name = $1", wantName: "UPDATE"},
		{name: "no rows not error", sql: "SELECT 1", err: pgx.ErrNoRows, wantName: "SELECT"},
		{
			name: "unique not error", sql: "INSERT INTO device VALUES ($1)", err: pgErr(SQLStateUniqueViolation),
			wantName: "INSERT", wantCode: SQLStateUniqueViolation,
		},
		{
			name: "deadlock is error", sql: "DELETE FROM device", err: pgErr(SQLStateDeadlockDetected),
			wantName: "DELETE", wantStatus: codes.Error, wantCode: SQLStateDeadlockDetected,
		},
		{name: "unknown verb", sql: "frobnicate", wantName: "postgresql"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tr, rec := newRecordingTracer(t)
			ctx := tr.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: tt.sql})
			tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{CommandTag: pgconn.NewCommandTag("UPDATE 3"), Err: tt.err})
			spans := rec.Ended()
			require.Len(t, spans, 1)
			s := spans[0]
			assert.Equal(t, tt.wantName, s.Name())
			assert.Equal(t, tt.wantStatus, s.Status().Code)
			a := attrsOf(s)
			assert.Equal(t, "postgresql", a["db.system.name"].AsString())
			assert.Equal(t, "iot_device", a["db.namespace"].AsString())
			assert.Equal(t, "127.0.0.1", a["server.address"].AsString())
			assert.Equal(t, int64(5432), a["server.port"].AsInt64())
			assert.Equal(t, tt.sql, a["db.query.text"].AsString())
			if tt.wantCode != "" {
				assert.Equal(t, tt.wantCode, a["db.response.status_code"].AsString())
			}
			if tt.err == nil {
				assert.Equal(t, int64(3), a["db.response.returned_rows"].AsInt64())
			}
		})
	}
}

func TestTracerTruncatesQueryText(t *testing.T) {
	t.Parallel()
	tr, rec := newRecordingTracer(t)
	sql := "SELECT " + strings.Repeat("x", 3000)
	ctx := tr.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: sql})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	a := attrsOf(rec.Ended()[0])
	assert.Len(t, a["db.query.text"].AsString(), maxQueryTextLen)
}

func TestTracerBatchCopyConnect(t *testing.T) {
	t.Parallel()
	tr, rec := newRecordingTracer(t)
	b := &pgx.Batch{}
	b.Queue("SELECT 1")
	b.Queue("SELECT 2")
	ctx := tr.TraceBatchStart(t.Context(), nil, pgx.TraceBatchStartData{Batch: b})
	tr.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "SELECT 1"})
	tr.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "SELECT 2", Err: pgErr("XX000")})
	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{Err: errors.New("batch failed")})

	ctx = tr.TraceCopyFromStart(t.Context(), nil, pgx.TraceCopyFromStartData{TableName: pgx.Identifier{"audit_log"}})
	tr.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{CommandTag: pgconn.NewCommandTag("COPY 5")})

	ctx = tr.TraceConnectStart(t.Context(), pgx.TraceConnectStartData{})
	tr.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})

	ctx = tr.TraceBatchStart(t.Context(), nil, pgx.TraceBatchStartData{})
	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{})

	spans := rec.Ended()
	require.Len(t, spans, 4)
	assert.Equal(t, "BATCH", spans[0].Name())
	assert.Equal(t, codes.Error, spans[0].Status().Code)
	assert.Equal(t, int64(2), attrsOf(spans[0])["db.operation.batch.size"].AsInt64())
	require.Len(t, spans[0].Events(), 3, "2 条语句事件 + 1 个异常事件")
	assert.Equal(t, `COPY "audit_log"`, spans[1].Name())
	assert.Equal(t, int64(5), attrsOf(spans[1])["db.response.returned_rows"].AsInt64())
	assert.Equal(t, "CONNECT", spans[2].Name())
	assert.Equal(t, int64(0), attrsOf(spans[3])["db.operation.batch.size"].AsInt64())
}

func TestNewTracerWithoutConnConfig(t *testing.T) {
	t.Parallel()
	tr := newTracer(sdktrace.NewTracerProvider(), "p", nil)
	assert.Len(t, tr.attrs, 2)
}

func TestSpanNameHelpers(t *testing.T) {
	tests := []struct {
		sql, op, name string
	}{
		{"SELECT 1", "SELECT", "SELECT"},
		{"  with x as (select 1) select * from x", "WITH", "WITH"},
		{"-- 注释\n-- 第二行\ninsert into t values (1)", "INSERT", "INSERT"},
		{"-- name: ListDevices :many\nSELECT id FROM device", "SELECT", "ListDevices"},
		{"-- name:", "", "postgresql"},
		{"-- only comment", "", "postgresql"},
		{"SELECT(1)", "SELECT", "SELECT"},
		{"COMMIT;", "COMMIT", "COMMIT"},
		{"", "", "postgresql"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.op, operation(tt.sql))
			assert.Equal(t, tt.name, spanName(tt.sql))
		})
	}
}
