//go:build integration

package certificates

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type testService struct {
	pkiv1.UnimplementedInternalServiceServer
	cert   biz.Certificate
	record *bindingResponse
	crl    *listResponse
}

func (s *testService) ResolveCertificateBinding(_ context.Context, req *pkiv1.ResolveCertificateBindingRequest,
) (*bindingResponse, error) {
	if req.GetFingerprintSha256() != s.cert.Fingerprint || req.GetTenantId() != s.cert.Device.TenantID.String() {
		return nil, errorx.FromReason(pkiv1.PkiErrorReason_PKI_ERROR_REASON_PKI_CERTIFICATE_NOT_FOUND, "未找到证书")
	}
	return s.record, nil
}

func (s *testService) ResolveCertificateRevocationList(_ context.Context,
	req *pkiv1.ResolveCertificateRevocationListRequest,
) (*listResponse, error) {
	if req.GetIssuerId() != s.crl.GetIssuerId() {
		return nil, errorx.InvalidField("issuer_id", "签发者不匹配")
	}
	return s.crl, nil
}

// TestPKITransport 使用生成的真实 gRPC 客户端，验证证书字段、签名 DER 和 ErrorInfo 原因码跨边界保持一致。
func TestPKITransport(t *testing.T) {
	f := setup(t)
	logger, _, err := log.New(log.Config{}, io.Discard)
	require.NoError(t, err)
	server, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{
		Logger: logger, Domain: "pki.iot",
		PublicMethods: []string{
			pkiv1.InternalService_ResolveCertificateBinding_FullMethodName,
			pkiv1.InternalService_ResolveCertificateRevocationList_FullMethodName,
		},
	})
	require.NoError(t, err)
	pkiv1.RegisterInternalServiceServer(server.GRPC(), &testService{
		cert: f.cert, record: f.bound(f.cert), crl: f.signed(t, 1, 1),
	})
	listener := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.Serve(ctx, listener) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	conn, err := grpcx.Dial(grpcx.DefaultClientConfig("passthrough:///test-pki"), nil,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	f.cache.client = pkiv1.NewInternalServiceClient(conn)
	a := f.seed(t)
	other := f.cert
	other.Device.TenantID = idgen.New()
	assert.Equal(t, biz.AuthFailed, f.cache.Verify(ctx, other))
	list, err := f.cache.fetchCRL(ctx, a)
	require.NoError(t, err)
	require.Equal(t, healthy, f.cache.install(a, list))
	assert.Equal(t, biz.NotAuthorized, f.cache.Verify(ctx, f.cert))
}
