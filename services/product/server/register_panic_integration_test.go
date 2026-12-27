//go:build integration

package server

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/log"
)

type panickingReader struct {
	productv1.UnimplementedInternalServiceServer
}

func (panickingReader) ResolveProductConfig(context.Context, *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	panic("注入服务内部异常")
}

// TestProductPanicClassification 在隔离的进程内连接上注入 panic。即使请求中能取到产品信息，
// recovery 返回的 INTERNAL 也不能被下游识别为可隔离的单产品损坏。
func TestProductPanicClassification(t *testing.T) {
	logger, _, err := log.New(log.Config{}, io.Discard)
	require.NoError(t, err)
	trace, _ := newTestTracing()
	method := productv1.InternalService_ResolveProductConfig_FullMethodName
	server, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: logger, Domain: "product.iot", PublicMethods: []string{method},
	}, grpc.ChainUnaryInterceptor(trace.unary))
	require.NoError(t, err)
	productv1.RegisterInternalServiceServer(server.GRPC(), panickingReader{})
	ln := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx, ln) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig("passthrough:///test-product"), nil,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	_, err = productv1.NewInternalServiceClient(conn).ResolveProductConfig(ctx, &productv1.ResolveProductConfigRequest{
		Key: &productv1.ResolveProductConfigRequest_ProductKey{ProductKey: "a1B2c3D4e5F"},
	})
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, codeOf(err))
	assert.NotContains(t, metaOf(err), "cause")
}
