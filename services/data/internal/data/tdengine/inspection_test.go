package tdengine

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

func TestInspectionPublicationCount(t *testing.T) {
	for _, grain := range []string{"hour", "day"} {
		win := inspection.Published{
			TenantID: idgen.New(), ProductID: idgen.New(), GenerationID: idgen.New(),
			WindowStart: time.Unix(1800000000, 0).UTC(), Revision: 1, Granularity: grain,
		}
		q, err := publicationCount(win)
		require.NoError(t, err)
		stmt, err := q.Build()
		require.NoError(t, err)
		for _, want := range []string{
			"COUNT(*)", rollupStable(grain), "LIMIT 1", idgen.Compact(win.TenantID),
			idgen.Compact(win.ProductID), idgen.Compact(win.GenerationID),
		} {
			require.Contains(t, stmt, want)
		}
		win.GenerationID = uuid.Nil
		_, err = (Queries{}).PublishedCount(t.Context(), win, nil)
		require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	}
}
