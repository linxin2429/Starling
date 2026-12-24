package tdengine

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestQueryDropped(t *testing.T) {
	m := &query.Message{}
	require.NoError(t, decodeDropped(`["A","M:X","属性@12"]`, m))
	require.EqualValues(t, 3, m.DroppedCount)
	require.Equal(t, []string{"A", "M:X", "属性@12"}, m.Dropped)
	require.NoError(t, decodeDropped(`{"count":20,"truncated":true,"items":["B"]}`, m))
	require.EqualValues(t, 20, m.DroppedCount)
	require.Equal(t, []string{"B"}, m.Dropped)
	for _, raw := range []string{
		"[", "?", "{}", `{"count":1,"truncated":true,"items":["B"]}`,
		`{"count":501,"truncated":true,"items":[]}`, `["A"` + strings.Repeat(`,"A"`, 500) + "]",
	} {
		require.Error(t, decodeDropped(raw, m))
	}
}

func TestQueryFailureTypes(t *testing.T) {
	q := Queries{Logger: slog.New(slog.DiscardHandler)}
	ctx := t.Context()
	for _, err := range []error{context.Canceled, context.DeadlineExceeded} {
		require.ErrorIs(t, q.failure(ctx, err), err)
	}
	require.ErrorIs(t, q.failure(ctx, tdx.ErrUnavailable), query.ErrDisconnected)
	require.ErrorIs(t, q.failure(ctx, tdx.ErrDatabaseNotFound), biz.ErrUnavailable)
	for _, f := range []query.Filter{{}, {Kind: query.MessageLog}, {Kind: query.CommandLog, KeysOnly: true}} {
		_, err := q.Logs(ctx, query.LogRead{TenantID: idgen.New(), Filter: f}, nil)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
	done := make(chan struct{})
	n := 0
	p := func(ch <-chan struct{}) { require.True(t, ch == done); n++ }
	pending(done, p)
	close(done)
	pending(done, p)
	pending(nil, p)
	require.Equal(t, 1, n)
}

func TestQueryNormalize(t *testing.T) {
	id := idgen.New()
	column := schema.Field{Type: tsl.TypeInt}
	for _, table := range []string{"foreign", "p_" + idgen.Compact(idgen.New())} {
		err := normalizeBucket(&query.Bucket{}, table, []uuid.UUID{id}, column)
		require.ErrorIs(t, err, schema.ErrInvalidSchema)
	}
	err := normalizeBucket(&query.Bucket{First: "broken"}, "p_"+idgen.Compact(id), []uuid.UUID{id}, column)
	require.Error(t, err)
	var ts time.Time
	scan := optionalTime{&ts}
	require.NoError(t, scan.Scan(nil))
	require.Error(t, scan.Scan("invalid"))
	require.NoError(t, scan.Scan(time.Unix(2, 0)))
	require.Equal(t, time.Unix(2, 0).UTC(), ts)
}
