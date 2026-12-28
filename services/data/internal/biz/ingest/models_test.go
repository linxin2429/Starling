package ingest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type checkModels func(uuid.UUID, []ModelPath) (ModelLimits, error)

func (c checkModels) Limits(_ context.Context, tenant uuid.UUID, paths []ModelPath) (ModelLimits, error) {
	return c(tenant, paths)
}

func TestModelCheckBeforeMerge(t *testing.T) {
	t.Parallel()
	p, m, _ := fixture()
	m.Source = &Source{Epoch: idgen.New(), Sequence: 1}
	temp := Point{ID: "Temp", Time: m.At, Eligible: new(true), Value: 1.25}
	count := Point{ID: "count", Time: m.At, Eligible: new(true), Value: int64(7)}
	m.Points = []Point{temp, temp, count}
	valid := m
	valid.Points, valid.Mid = []Point{count}, idgen.New()
	other := m
	other.TenantID, other.DeviceID, other.Mid = idgen.New(), idgen.New(), idgen.New()
	calls := map[uuid.UUID]int{}
	p.Models = checkModels(func(tenant uuid.UUID, paths []ModelPath) (ModelLimits, error) {
		calls[tenant]++
		require.Len(t, paths, 2)
		if tenant == other.TenantID {
			return nil, errors.New("另一租户的主库读取失败")
		}
		for _, path := range paths {
			if path.Field.Path == "Temp" {
				require.True(t, path.Mirror)
				return ModelLimits{path: {}}, nil
			}
		}
		t.Fatal("没有复核普通列")
		return nil, nil
	})
	rows, results := p.Prepare(t.Context(), []Message{m, valid, other})
	require.Equal(t, map[uuid.UUID]int{m.TenantID: 1, other.TenantID: 1}, calls)
	require.Equal(t, []Outcome{Invalid, Skipped, Retry}, dispositions(results))
	require.Len(t, rows, 2)
	for _, r := range rows {
		require.Equal(t, 1, r.Parts[0].Index)
		require.NotContains(t, r.Values, "c_temp")
	}
}

func TestModelChangeWhileWriting(t *testing.T) {
	t.Parallel()
	w, ms := writeFixture(1)
	ms[0].Source = &Source{Epoch: idgen.New(), Sequence: 1}
	ms[0].Points[0].Eligible = new(true)
	var wrote atomic.Bool
	w.Sink = sinkFn(func(Batch) (Rejected, error) {
		wrote.Store(true)
		return nil, nil
	})
	w.Planner.Models = checkModels(func(_ uuid.UUID, paths []ModelPath) (ModelLimits, error) {
		if wrote.Load() {
			return ModelLimits{paths[0]: {}}, nil
		}
		return nil, nil
	})
	got := w.Write(t.Context(), ms)[0]
	require.True(t, wrote.Load())
	require.Equal(t, Invalid, got.Outcome)
	require.True(t, got.MirrorFailed)
	require.True(t, got.RawFailed)
}

func TestFrozenUnprovenPath(t *testing.T) {
	t.Parallel()
	p, m, catalog := fixture()
	m.Unproven, m.Version = true, 0
	m.Points = []Point{{ID: "Temp", Time: m.At, Value: 1.75}}
	prop := catalog.dir["Temp"]
	prop.Frozen = true
	catalog.dir["Temp"] = prop
	rows, results := p.Prepare(t.Context(), []Message{m})
	require.Empty(t, rows)
	require.ErrorIs(t, results[0].Err, ErrInvalid)
}

func TestModelChangeDuringRepair(t *testing.T) {
	t.Parallel()
	for _, changed := range []bool{true, false} {
		w, ms := writeFixture(1)
		var attempts int
		frozen := false
		w.Planner.Models = checkModels(func(_ uuid.UUID, paths []ModelPath) (ModelLimits, error) {
			if frozen {
				return ModelLimits{paths[0]: {}}, nil
			}
			return nil, nil
		})
		w.Repair = repairFn(func(schema.Target) error {
			frozen = changed
			return nil
		})
		w.Sink = sinkFn(func(Batch) (Rejected, error) {
			attempts++
			if attempts == 1 {
				return nil, ErrMismatch
			}
			return nil, nil
		})
		got := w.Write(t.Context(), ms)[0]
		if changed {
			require.Equal(t, 1, attempts)
			require.Equal(t, Retry, got.Outcome)
			require.ErrorIs(t, got.Err, schema.ErrStale)
			require.Equal(t, Invalid, w.Write(t.Context(), ms)[0].Outcome)
			require.Equal(t, 1, attempts)
		} else {
			require.Equal(t, 2, attempts)
			require.Equal(t, Written, got.Outcome)
		}
	}
}

func TestModelBoundaryChecksEachReport(t *testing.T) {
	t.Parallel()
	p, m, _ := fixture()
	fresh := Point{ID: "Temp", Time: m.At, Value: 1.25}
	old := fresh
	old.Time = m.At.Add(-time.Millisecond)
	m.Points = []Point{fresh}
	mixed := m
	mixed.Mid = idgen.New()
	mixed.Points = []Point{fresh, old}
	p.Models = checkModels(func(_ uuid.UUID, paths []ModelPath) (ModelLimits, error) {
		require.Len(t, paths, 1)
		return ModelLimits{paths[0]: m.At}, nil
	})
	rows, results := p.Prepare(t.Context(), []Message{m, mixed})
	require.Equal(t, []Outcome{Skipped, Invalid}, dispositions(results))
	require.Len(t, rows, 1)
	require.Equal(t, 0, rows[0].Parts[0].Index)
}
