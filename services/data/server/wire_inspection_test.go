package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

func TestInspectionLoop(t *testing.T) {
	w, clk := rollupWiring(t)
	require.ErrorIs(t, w.addInspection(), biz.ErrUnavailable)
	rec, err := audit.NewRecorder("data", outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk}))
	require.NoError(t, err)
	w.identity = "data-test"
	w.control = &pg.Control{Evidence: pg.Evidence{DB: &db.DB{}}, Audit: rec}
	w.analytics = &analytics.Service{Query: &query.Service{Executor: query.NewExecutor(8, 4, nil, nil)}}
	t.Cleanup(w.analytics.Query.Executor.Close)
	require.NoError(t, w.addInspection())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rounds := 0
	component := w.inspectionLoop("test", time.Second, func(context.Context) error {
		rounds++
		if rounds == 1 {
			clk.Advance(time.Second)
			return biz.ErrUnavailable
		}
		cancel()
		return nil
	})
	require.NoError(t, component.Run(ctx))
	require.Equal(t, 2, rounds)
	require.Zero(t, clk.Waiters())
	require.NoError(t, component.Run(ctx))
	require.Equal(t, 2, rounds)
}

func TestInspectionTenantRound(t *testing.T) {
	ids := make([]uuid.UUID, 0, 101)
	for range 101 {
		ids = append(ids, idgen.New())
	}
	scan := func(_ context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
		if after == uuid.Nil {
			return ids[:limit], nil
		}
		require.Equal(t, ids[99], after)
		return ids[100:], nil
	}
	visited := 0
	work := func(_ context.Context, id uuid.UUID) error {
		visited++
		if id == ids[0] {
			return biz.ErrUnavailable
		}
		return nil
	}
	var pages []int64
	page := func(n int64, _ error) { pages = append(pages, n) }
	stats, err := maintenanceRound(t.Context(), scan, work, page)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Equal(t, audit.RoundStats{Processed: 100, Failed: 1}, stats)
	require.Equal(t, []int64{100, 1}, pages)
	require.Equal(t, 101, visited)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = maintenanceRound(canceled, scan, work, page)
	require.ErrorIs(t, err, context.Canceled)
	_, err = maintenanceRound(t.Context(),
		func(context.Context, uuid.UUID, int) ([]uuid.UUID, error) { return nil, context.DeadlineExceeded },
		work, page)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 101, visited)
}
