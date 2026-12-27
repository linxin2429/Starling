//go:build integration

package pipeline

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type calibrationServer struct {
	scriptv1.UnimplementedInternalServiceServer
	product Product
	calls   atomic.Int64
}

func (s *calibrationServer) RunDraftScript(ctx context.Context, req *scriptv1.RunDraftScriptRequest,
) (*scriptv1.RunDraftScriptResponse, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
	if len(tokens) != 1 || strings.Count(tokens[0], ".") != 2 {
		return nil, status.Error(codes.Unauthenticated, "缺少内部服务身份")
	}
	if req.GetTenantId() != s.product.TenantID || req.GetProductId() != s.product.ID ||
		req.GetSource() != assets.RawScript() || !bytes.Equal(req.GetInput().GetData(), assets.BusyFrame(100000)) {
		return nil, status.Error(codes.InvalidArgument, "校准对象或帧不符")
	}
	d := 5 * time.Millisecond
	if s.calls.Add(1) == 1 {
		d = 30 * time.Millisecond
	}
	return &scriptv1.RunDraftScriptResponse{
		Output: &scriptv1.ScriptOutput{Status: scriptv1.ScriptOutput_STATUS_OK}, Duration: durationpb.New(d),
	}, nil
}

func TestCalibrationBoundary(t *testing.T) {
	ctx := t.Context()
	e, _ := virtualFault(t, scriptAlloc)
	_, err := e.calibrate(ctx)
	require.Error(t, err)
	p := Product{Tenant: "e", TenantID: idgen.NewString(), ID: idgen.NewString()}
	e.cat.Products = []Product{p}
	e.users["e"] = &account{Pool: "p0"}
	_, err = e.calibrate(ctx)
	require.Error(t, err, "没有产品服务开发密钥，不能发起校准")
	localTestKey(t, e.l, "productdev1")

	listener, err := new(net.ListenConfig).Listen(ctx, "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	handler := &calibrationServer{product: p}
	server := grpc.NewServer()
	scriptv1.RegisterInternalServiceServer(server, handler)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
	rate, err := e.calibrateAt(ctx, p, listener.Addr().String())
	require.NoError(t, err)
	require.Equal(t, 20000, rate)
	require.EqualValues(t, 20, handler.calls.Load())
}
