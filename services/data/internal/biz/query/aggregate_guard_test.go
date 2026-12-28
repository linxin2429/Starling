package query

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

type modelCheck func(uuid.UUID, uuid.UUID, []string, Range) error

func (f modelCheck) CheckAggregate(_ context.Context, t, p uuid.UUID, paths []string, window Range) error {
	return f(t, p, paths, window)
}

func TestAggregateModelIsolation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		reject, calls int
		want          error
	}{
		{"intact", 0, 2, nil},
		{"initially_frozen", 1, 1, biz.ErrCoverageIncomplete},
		{"changed_in_flight", 2, 2, biz.ErrCoverageIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := sampleData(t)
			r := AggregateRequest{
				Actor: f.actor, ProductID: f.pid, DeviceIDs: []uuid.UUID{f.device}, Paths: []string{"Temp"},
				Functions: []Function{First}, Range: Range{Start: f.now.Add(-5 * time.Second), End: f.now}, Interval: time.Second,
			}
			count := 0
			f.svc.AggregateModels = modelCheck(func(tenant, product uuid.UUID, paths []string, window Range) error {
				require.Equal(t, r.Actor.TenantID, tenant)
				require.Equal(t, r.ProductID, product)
				require.Equal(t, r.Paths, paths)
				require.Equal(t, r.Range, window)
				count++
				if count == tc.reject {
					return biz.ErrCoverageIncomplete
				}
				return nil
			})
			out, err := f.svc.Aggregate(t.Context(), r)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.calls, count)
			if err != nil {
				require.Empty(t, out)
			}
			if tc.reject == 1 {
				require.Zero(t, f.queries.Load())
			}
		})
	}
}
