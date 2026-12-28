//go:build integration

package dispatch

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/test/bufconn"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type (
	baseInternal struct {
		v1.UnimplementedInternalServiceServer
	}
	internalServer struct {
		baseInternal
		*Server
	}
)

// mutualIdentity 在内存中生成限于单一角色和名称的证书，不写出私钥。
func mutualIdentity(t *testing.T, name string, usage x509.ExtKeyUsage) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	now := clock.Real().Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{usage}, KeyUsage: x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(raw)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: key}, pool
}

func TestMutualTLS(t *testing.T) {
	api, roots := mutualIdentity(t, "notify-api", x509.ExtKeyUsageServerAuth)
	outlet, peers := mutualIdentity(t, "notify-egress", x509.ExtKeyUsageClientAuth)
	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{api}, ClientCAs: peers, MinVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
	}
	peerIdentity := func(ctx context.Context, r any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return nil, invalid()
		}
		info, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || len(info.State.VerifiedChains) != 1 ||
			info.State.VerifiedChains[0][0].VerifyHostname("notify-egress") != nil {
			return nil, invalid()
		}
		return next(identity(ctx), r)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)), grpc.UnaryInterceptor(peerIdentity))
	m := newMock()
	v1.RegisterInternalServiceServer(server, &internalServer{Server: NewServer(m)})
	ln := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-done)
	})
	dial := func(credentialsList []tls.Certificate) v1.InternalServiceClient {
		t.Helper()
		cfg := grpcx.DefaultClientConfig("passthrough:///notify-api")
		cfg.MaxAttempts = 1
		conn, err := grpcx.Dial(cfg, nil,
			grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
				MinVersion: tls.VersionTLS13, ServerName: "notify-api", RootCAs: roots, Certificates: credentialsList,
			})), grpc.WithDisableRetry(),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		return v1.NewInternalServiceClient(conn)
	}
	_, err := dial(nil).GetDispatchOffer(t.Context(), &v1.GetDispatchOfferRequest{})
	require.Error(t, err)
	x := &submit{clk: m.clk}
	w, err := NewWorker(enabled(), dial([]tls.Certificate{outlet}), x, m.clk, testGate(t))
	require.NoError(t, err)
	o, err := w.next(t.Context())
	require.NoError(t, err)
	require.Equal(t, biz.Send, o.Operation)
	require.NoError(t, w.runOne(t.Context(), o))
	require.Equal(t, 1, x.observations)
	require.Equal(t, biz.Accepted, (<-m.reported).Result)
}
