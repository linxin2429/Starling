package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

type rollupRPC struct {
	*policyRPC
	generation uuid.UUID
	verified   bool
}

func (f *rollupRPC) CurrentTargets(_ context.Context, actor query.Actor, _ query.Selection) (query.TargetPage, error) {
	if actor.TenantID != f.tenant || !actor.Scope.RequireCurrent {
		return query.TargetPage{}, biz.ErrPermissionDenied
	}
	return query.TargetPage{Items: []query.Device{{Target: query.Target{DeviceID: f.device, ProductID: f.product}}}}, nil
}

func (f *rollupRPC) Capture(_ context.Context, r rollup.Request) (rollup.CatalogSnapshot, error) {
	frame := rollup.Frame{
		PolicyID: f.policy.ID, Revision: f.policy.Revision, Paths: f.policy.Paths,
		Start: r.Start, ComputeTime: r.End, State: "published", GenerationID: f.generation,
		Members: map[uuid.UUID]bool{f.device: true},
	}
	return rollup.CatalogSnapshot{Frames: []rollup.Frame{frame}}, nil
}

func (f *rollupRPC) Verify(context.Context, rollup.Request, rollup.CatalogSnapshot) error {
	f.verified = true
	return nil
}

func (f *rollupRPC) Published(_ context.Context, r rollup.PublishedRead, _ query.Pending) ([]rollup.Row, error) {
	if r.TenantID != f.tenant || r.ProductID != f.product || len(r.Generations) != 1 || r.Generations[0] != f.generation {
		return nil, biz.ErrPermissionDenied
	}
	var m analytics.Metric
	if err := m.Add(r.Start.UnixMilli(), 6.25); err != nil {
		return nil, err
	}
	if err := m.Add(r.Start.Add(time.Second).UnixMilli(), 3.75); err != nil {
		return nil, err
	}
	return []rollup.Row{{
		Cell:  rollup.Cell{GenerationID: f.generation, DeviceID: f.device, Path: "Temp"},
		Start: r.Start, Type: tsl.TypeDouble, Metric: m,
	}}, nil
}

func TestRollupRPCReadAfterRevert(t *testing.T) {
	t.Parallel()
	base, ctx := newPolicyRPC(t)
	f := &rollupRPC{policyRPC: base, generation: idgen.New()}
	f.svc.Policies.Internal = nil
	q := f.s.data
	q.Visibility = query.NewVisibility(f, time.Second, q.Clock)
	t.Cleanup(q.Visibility.Close)
	svc := &AnalysisService{
		Base: f.s, Access: f.svc.Policies.Access,
		Rollups: rollup.Reader{Query: q, Pointers: f, Store: f},
	}
	start := f.policy.HourStart
	r := &datav1.QueryPropertyRollupsRequest{
		Parent: "products/" + f.product.String(), Devices: []string{"devices/" + f.device.String()},
		Granularity: datav1.RollupGranularity_ROLLUP_GRANULARITY_HOUR, PropertyPaths: []string{"Temp"},
		StartTime: timestamppb.New(start), EndTime: timestamppb.New(start.Add(time.Hour)),
	}
	res, err := svc.QueryPropertyRollups(ctx, r)
	require.NoError(t, err)
	require.True(t, f.verified)
	require.Len(t, res.Series, 1)
	series := res.Series[0]
	require.Equal(t, r.Devices[0], series.Device)
	require.Equal(t, "Temp", series.PropertyPath)
	require.Len(t, series.Windows, 1)
	w := series.Windows[0]
	require.Equal(t, datav1.RollupQuality_ROLLUP_QUALITY_OK, w.Quality)
	require.EqualValues(t, 2, w.SampleCount)
	require.Equal(t, 5.0, w.GetAverage())
	require.Equal(t, 10.0, w.GetValueSum())
	require.Equal(t, 6.25, w.GetFirstValue().GetDoubleValue())
	require.Equal(t, 3.75, w.GetLastValue().GetDoubleValue())
	require.Equal(t, start.UnixMilli(), w.GetFirstTs())
	require.Equal(t, start.Add(time.Second).UnixMilli(), w.GetLastTs())
	f.verified = false
	_, err = svc.QueryPropertyRollups(policyPrincipal(ctx, idgen.New()), r)
	require.Error(t, err)
	r.Granularity = 0
	_, err = svc.QueryPropertyRollups(ctx, r)
	require.Error(t, err)
	r.Devices = []string{r.Parent}
	_, err = svc.QueryPropertyRollups(ctx, r)
	require.Error(t, err)
	r.Parent = "other"
	_, err = svc.QueryPropertyRollups(ctx, r)
	require.Error(t, err)
	require.False(t, f.verified)
	gap := rollupProto(&rollup.Point{Quality: rollup.Gap, Metric: analytics.Metric{Count: 3, Sum: 10}})
	require.Nil(t, gap.Average)
	require.Nil(t, gap.ValueSum)
	require.Zero(t, gap.SampleCount)
}
