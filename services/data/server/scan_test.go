package server

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

func TestRotationOutcome(t *testing.T) {
	w, _ := rollupWiring(t)
	ids := []uuid.UUID{idgen.New(), idgen.New(), idgen.New(), idgen.New(), idgen.New()}
	result := map[uuid.UUID]error{
		ids[1]: errors.Join(biz.ErrIngestPending, errors.Join(biz.ErrIngestPending)),
		ids[2]: errors.Join(biz.ErrIngestPending, biz.ErrUnavailable),
		ids[3]: biz.ErrIngestPending.WithCause(pg.ErrScanLeaseLost),
		ids[4]: biz.ErrUnavailable,
	}
	stats, err := w.rotate(t.Context(), "test", 4, ids, func(_ context.Context, id uuid.UUID) error {
		return result[id]
	})
	require.Error(t, err)
	require.Equal(t, audit.RoundStats{Processed: 1, Failed: 3, Skipped: 1, Lost: 1}, stats)
}
