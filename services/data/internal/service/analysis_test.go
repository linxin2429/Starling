package service

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

type analyticsRPC struct {
	*rollupRPC
	api      *AnalysisService
	verified bool
}

func newAnalysisTest(t *testing.T) (*analyticsRPC, context.Context) {
	t.Helper()
	base, ctx := newPolicyRPC(t)
	f := &analyticsRPC{rollupRPC: &rollupRPC{policyRPC: base, generation: idgen.New()}}
	q := f.s.data
	q.Visibility = query.NewVisibility(f, time.Second, q.Clock)
	t.Cleanup(q.Visibility.Close)
	f.api = &AnalysisService{
		Base: f.s, Access: f.svc.Policies.Access,
		Analytics: &analytics.Service{Query: q, Proofs: f, Store: f},
	}
	return f, ctx
}

func (f *analyticsRPC) Coverage(context.Context, coverage.Request) (coverage.Snapshot, error) {
	return coverage.Snapshot{
		Epoch: f.generation, Revision: 7, RouteRevision: 3, ModelVersion: 1,
		Databases:    []route.Database{{Name: "old", KeepDays: 30}},
		CompleteFrom: f.ts, Prefix: coverage.Prefix{Verified: f.verified, CutAt: f.ts},
	}, nil
}

func (f *analyticsRPC) Samples(_ context.Context, r analytics.SampleRead, _ query.Pending) ([]analytics.Sample, error) {
	var rows []analytics.Sample
	for i := range 2 {
		at := f.ts.Add(time.Duration(i) * 10 * time.Second)
		if at.Before(r.Start) || !at.Before(r.End) {
			continue
		}
		p := analytics.Sample{Cursor: query.Cursor{TS: at}, Value: float64(i) * 100}
		if r.Source == coverage.Status {
			p.MID, p.Epoch, p.Rank = f.mid, 1, int64(i+1)
			p.Value = []string{"ONLINE", "SLEEP"}[i]
		}
		rows = append(rows, p)
	}
	if !r.Ascending {
		slices.Reverse(rows)
	}
	return rows, nil
}

func TestAnalyzeStatesRPC(t *testing.T) {
	f, ctx := newAnalysisTest(t)
	req := &datav1.AnalyzeDeviceStatesRequest{
		Parent: "devices/" + f.device.String(), StartTime: timestamppb.New(f.ts), EndTime: timestamppb.New(f.ts.Add(30 * time.Second)),
		MaxGap: durationpb.New(15 * time.Second), CountWindow: &datav1.CountWindow{Size: 2, Step: new(int32(1))},
		Source: &datav1.AnalyzeDeviceStatesRequest_Connectivity{Connectivity: true},
	}
	out, err := f.api.AnalyzeDeviceStates(ctx, req)
	require.NoError(t, err)
	require.False(t, out.GetPrefixVerified())
	require.Equal(t, 30*time.Second, out.UnknownDuration.AsDuration())
	f.verified = true
	out, err = f.api.AnalyzeDeviceStates(ctx, req)
	require.NoError(t, err)
	require.True(t, out.GetPrefixVerified())
	require.Equal(t, f.ts, out.PrefixTime.AsTime())
	require.Len(t, out.Segments, 3)
	require.Len(t, out.Transitions, 1)
	require.Len(t, out.CountWindows, 1)
	require.Len(t, out.CountWindows[0].Frequencies, 2)
	require.True(t, out.Segments[2].Unknown)
	require.Equal(t, 5*time.Second, out.UnknownDuration.AsDuration())
	req.Source = &datav1.AnalyzeDeviceStatesRequest_EventPair{EventPair: &datav1.EventPair{StartEventId: "open", StopEventId: "close"}}
	_, codes := stateParams(req)
	require.Equal(t, []string{grant.State, grant.Events}, codes)
	out = stateResponse(analytics.States{HasRunning: true, Running: 1, Stopped: 2})
	require.Equal(t, time.Millisecond, out.RunningDuration.AsDuration())
	require.Equal(t, 2*time.Millisecond, out.StoppedDuration.AsDuration())
}

func TestInterpolationRPC(t *testing.T) {
	f, ctx := newAnalysisTest(t)
	req := &datav1.InterpolatePropertyRecordsRequest{
		Parent: "products/" + f.product.String(), Devices: []string{"devices/" + f.device.String()}, PropertyPaths: []string{"Temp"},
		StartTime: timestamppb.New(f.ts), EndTime: timestamppb.New(f.ts.Add(20 * time.Second)),
		MaxGap: durationpb.New(15 * time.Second), Step: durationpb.New(5 * time.Second),
		Mode: datav1.InterpolationMode_INTERPOLATION_MODE_LINEAR,
	}
	out, err := f.api.InterpolatePropertyRecords(ctx, req)
	require.NoError(t, err)
	require.Len(t, out.Series, 1)
	points := out.Series[0].Points
	require.Len(t, points, 4)
	require.Equal(t, 50.0, points[1].GetValue().GetDoubleValue())
	require.Equal(t, f.ts.UnixMilli(), points[1].GetLeftTs())
	require.Equal(t, f.ts.Add(10*time.Second).UnixMilli(), points[1].GetRightTs())
	require.Nil(t, points[3].LeftTs)
	require.Nil(t, points[3].Value)
	f.deny = true
	_, err = f.api.InterpolatePropertyRecords(ctx, req)
	require.ErrorIs(t, err, biz.ErrPermissionDenied)
	f.deny = false
	f.s.data.MaxBytes = 1
	_, err = f.api.InterpolatePropertyRecords(ctx, req)
	require.ErrorIs(t, err, biz.ErrResponseSizeExceeded)
	req.PropertyPaths = []string{"unknown"}
	_, err = f.api.InterpolatePropertyRecords(ctx, req)
	require.ErrorIs(t, err, biz.ErrPropertyNotFound)
	req.Devices = []string{"bad"}
	_, err = f.api.InterpolatePropertyRecords(ctx, req)
	require.Error(t, err)
	req.Parent = "bad"
	_, err = f.api.InterpolatePropertyRecords(ctx, req)
	require.Error(t, err)
	_, err = f.api.AnalyzeDeviceStates(ctx, &datav1.AnalyzeDeviceStatesRequest{Parent: "bad"})
	require.Error(t, err)
}
