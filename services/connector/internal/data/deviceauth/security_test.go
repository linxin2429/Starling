package deviceauth

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz/security"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type reportingRPC struct {
	devicev1.InternalServiceClient
	calls []*devicev1.ReportSecurityWindowRequest
}

func (r *reportingRPC) ReportSecurityWindow(_ context.Context, req *devicev1.ReportSecurityWindowRequest,
	_ ...grpc.CallOption,
) (*devicev1.ReportSecurityWindowResponse, error) {
	r.calls = append(r.calls, req)
	if len(r.calls) == 1 {
		return nil, errors.New("回执丢失")
	}
	return &devicev1.ReportSecurityWindowResponse{Duplicate: true}, nil
}

func TestReportRetry(t *testing.T) {
	t.Parallel()
	rpc := &reportingRPC{}
	end := time.Unix(1800000000, 0).UTC()
	w := security.Window{
		TenantID: idgen.New(), BootID: idgen.New(), RequestID: uuid.New(), Start: end.Add(-time.Minute),
		End: end, AuthFailures: 99, ShortSessions: 20, Complete: true,
	}
	adapter := SecurityReporter{Client: rpc, Log: telemetry.NewLogger(slog.New(slog.DiscardHandler), clock.NewFake(end))}
	require.Error(t, adapter.Report(t.Context(), w))
	require.NoError(t, adapter.Report(t.Context(), w))
	require.True(t, proto.Equal(rpc.calls[0], rpc.calls[1]))
	req := rpc.calls[0]
	require.Equal(t, w.RequestID.String(), req.GetRequestId())
	require.Equal(t, w.TenantID.String(), req.GetTenantId())
	require.Equal(t, w.BootID.String(), req.GetBootId())
	require.Equal(t, end, req.GetWindowEnd().AsTime())
	require.Equal(t, w.AuthFailures, req.GetAuthFailures())
	require.Equal(t, w.ShortSessions, req.GetShortSessions())
	require.True(t, req.GetComplete())
	require.False(t, req.GetRetired())
	w.AuthFailures, w.ShortSessions, w.Retired = 0, 0, true
	w.RequestID = uuid.New()
	require.NoError(t, adapter.Report(t.Context(), w))
	require.True(t, rpc.calls[2].GetRetired())
}
