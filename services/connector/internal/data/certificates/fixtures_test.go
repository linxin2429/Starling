package certificates

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"log/slog"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type (
	bindingResponse = pkiv1.ResolveCertificateBindingResponse
	listResponse    = pkiv1.ResolveCertificateRevocationListResponse
)

type testPKI struct {
	pkiv1.InternalServiceClient
	t               *testing.T
	bindings, lists atomic.Int64
	binding         func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error)
	list            func(context.Context, string) (*listResponse, error)
}

func (p *testPKI) ResolveCertificateBinding(ctx context.Context, r *pkiv1.ResolveCertificateBindingRequest,
	_ ...grpc.CallOption,
) (*bindingResponse, error) {
	p.bindings.Add(1)
	deadline, ok := ctx.Deadline()
	assert.True(p.t, ok && clock.Real().Until(deadline) <= time.Second)
	return p.binding(ctx, r)
}

func (p *testPKI) ResolveCertificateRevocationList(ctx context.Context, r *pkiv1.ResolveCertificateRevocationListRequest,
	_ ...grpc.CallOption,
) (*listResponse, error) {
	p.lists.Add(1)
	deadline, ok := ctx.Deadline()
	assert.True(p.t, ok && clock.Real().Until(deadline) <= 10*time.Second)
	return p.list(ctx, r.GetIssuerId())
}

type authority struct {
	id  string
	ca  *x509.Certificate
	key *ecdsa.PrivateKey
	clk *clock.Fake
}

func newAuthority(t testing.TB, clk *clock.Fake) authority {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(8), Subject: pkix.Name{CommonName: "Starling test CA"},
		NotBefore: clk.Now().Add(-24 * time.Hour), NotAfter: clk.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCRLSign | x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return authority{id: idgen.NewString(), ca: cert, key: key, clk: clk}
}

func (a authority) leaf(t *testing.T, serial int64, lifetime time.Duration) biz.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "product.device"},
		NotBefore: a.clk.Now().Add(-time.Hour), NotAfter: a.clk.Now().Add(lifetime),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, a.ca, &key.PublicKey, a.key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(a.ca)
	chains, err := leaf.Verify(x509.VerifyOptions{
		CurrentTime: a.clk.Now(), Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	require.NoError(t, err)
	sum := sha256.Sum256(der)
	return biz.Certificate{
		Device: biz.Device{TenantID: idgen.New(), DeviceID: idgen.New(), ProductID: idgen.New()},
		Chain:  chains[0], Fingerprint: hex.EncodeToString(sum[:]), Epoch: serial,
	}
}

func (a authority) signed(t testing.TB, number int64, serials ...int64) *listResponse {
	t.Helper()
	now := a.clk.Now().UTC().Truncate(time.Second)
	tpl := &x509.RevocationList{Number: big.NewInt(number), ThisUpdate: now, NextUpdate: now.Add(time.Hour)}
	for _, serial := range serials {
		tpl.RevokedCertificateEntries = append(tpl.RevokedCertificateEntries,
			x509.RevocationListEntry{SerialNumber: big.NewInt(serial), RevocationTime: now})
	}
	der, err := x509.CreateRevocationList(rand.Reader, tpl, a.ca, a.key)
	require.NoError(t, err)
	return &listResponse{
		IssuerId: a.id, CrlDer: der, Number: number,
		ThisUpdateTime: timestamppb.New(now), NextUpdateTime: timestamppb.New(tpl.NextUpdate),
	}
}

func notFound() error {
	err := errorx.FromReason(pkiv1.PkiErrorReason_PKI_ERROR_REASON_PKI_CERTIFICATE_NOT_FOUND, "未找到证书")
	return grpcx.ToStatus(err, "pki.iot", nil, nil).Err()
}

type fixture struct {
	authority
	cache *Cache
	pki   *testPKI
	reg   *prometheus.Registry
	cert  biz.Certificate
}

func setup(t *testing.T) *fixture {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := newAuthority(t, clk)
	reg := prometheus.NewRegistry()
	log := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	pki := &testPKI{t: t}
	c := New(pki, conf.DefaultConfig().X509, 2, clk, log, telemetry.New(reg))
	f := &fixture{authority: a, cache: c, pki: pki, reg: reg, cert: a.leaf(t, 1, 3*time.Hour)}
	pki.binding = func(_ context.Context, req *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
		if req.GetTenantId() != f.cert.Device.TenantID.String() || req.GetFingerprintSha256() != f.cert.Fingerprint {
			return nil, notFound()
		}
		return a.bound(f.cert), nil
	}
	return f
}

func (a authority) bound(cert biz.Certificate) *bindingResponse {
	return &bindingResponse{
		IssuerId: a.id, CertificateId: idgen.NewString(), DeviceId: cert.Device.DeviceID.String(),
		ExpireTime: timestamppb.New(cert.Chain[0].NotAfter),
	}
}

func (f *fixture) seed(t *testing.T) *issuer {
	t.Helper()
	require.Equal(t, biz.Accepted, f.cache.Verify(t.Context(), f.cert))
	return f.cache.byID[f.id]
}

func (f *fixture) install(t *testing.T, a *issuer, list *listResponse) state {
	t.Helper()
	signed, err := parseCRL(a, list, f.clk.Now())
	require.NoError(t, err)
	return f.cache.install(a, signed)
}
