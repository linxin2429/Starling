//go:build integration

package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

func TestPKIIntegration(t *testing.T) {
	e := startServer(t)
	c := e.generated(t)
	assert.Contains(t, e.iam.seenCallers(), "service:pki")
	assert.Equal(t, e.tenant, e.device.request.Load().GetTenantId())
	assert.Equal(t, "user:"+e.actor, e.device.request.Load().GetScope().GetCreator())
	e.authorization(t, c)
	e.csr(t)
	e.pages(t)
	e.revoke(t, c)
	e.delivery(t, c)
	e.privileges(t, c)
	e.atomicWrites(t)
	e.startFailures(t)
	e.rotate(t, c)
}

func reason(t *testing.T, err error, want string) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, want, errorx.ReasonOf(grpcx.FromError(err)), err)
}

func (e *testEnv) generated(t *testing.T) *pkiv1.DeviceCertificate {
	t.Helper()
	ctx := e.clientContext(t, principal.ScopeAll)
	req := &pkiv1.GenerateDeviceCertificateRequest{
		ProductKey: productKey, DeviceName: deviceName, RequestId: uuid.NewString(),
	}
	response, err := e.api.GenerateDeviceCertificate(ctx, req)
	require.NoError(t, err)
	c := response.GetDeviceCertificate()
	require.Equal(t, deviceName, c.GetDeviceName())
	require.Equal(t, pkiv1.DeviceCertificate_STATE_ACTIVE, c.GetState())
	require.Equal(t, `"1"`, c.GetEtag())
	keyBytes, _ := pem.Decode([]byte(response.GetPrivateKeyPem()))
	require.NotNil(t, keyBytes)
	key, err := x509.ParsePKCS8PrivateKey(keyBytes.Bytes)
	require.NoError(t, err)
	ec, ok := key.(*ecdsa.PrivateKey)
	require.True(t, ok)
	require.True(t, ec.PublicKey.Equal(leaf(t, c).PublicKey))
	replay, err := e.api.GenerateDeviceCertificate(ctx, req)
	reason(t, err, errorx.ReasonConflict)
	require.True(t, replay == nil)
	req.Validity = durationpb.New(2 * time.Hour)
	_, err = e.api.GenerateDeviceCertificate(ctx, req)
	reason(t, err, errorx.ReasonInvalidArgument)
	b, err := e.binding(t, c, e.tenant)
	require.NoError(t, err)
	assert.Equal(t, c.GetDevice(), "devices/"+b.GetDeviceId())
	assert.Equal(t, c.GetName(), "deviceCertificates/"+b.GetCertificateId())
	assert.Equal(t, c.GetIssuerId(), b.GetIssuerId())
	assert.True(t, b.GetExpireTime().AsTime().Equal(c.GetExpireTime().AsTime()))
	return c
}

func leaf(t *testing.T, c *pkiv1.DeviceCertificate) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode([]byte(c.GetCertificatePem()))
	require.NotNil(t, block)
	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	assert.False(t, cert.IsCA)
	assert.Empty(t, cert.DNSNames)
	assert.Equal(t, productKey+"."+deviceName, cert.Subject.CommonName)
	assert.Equal(t, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, cert.ExtKeyUsage)
	assert.Equal(t, x509.KeyUsageDigitalSignature, cert.KeyUsage)
	assert.Equal(t, c.GetSerialNumber(), cert.SerialNumber.Text(16))
	assert.True(t, c.GetStartTime().AsTime().Equal(cert.NotBefore))
	assert.True(t, c.GetExpireTime().AsTime().Equal(cert.NotAfter))
	inter, rest := pem.Decode([]byte(c.GetCaChainPem()))
	require.NotNil(t, inter)
	roots, intermediates := x509.NewCertPool(), x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(rest))
	require.True(t, intermediates.AppendCertsFromPEM(pem.EncodeToMemory(inter)))
	_, err = cert.Verify(x509.VerifyOptions{
		Roots: roots, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	require.NoError(t, err)
	return cert
}

func (e *testEnv) binding(t *testing.T, c *pkiv1.DeviceCertificate, tenant string) (
	*pkiv1.ResolveCertificateBindingResponse, error,
) {
	t.Helper()
	return e.internal.ResolveCertificateBinding(e.backend(t), &pkiv1.ResolveCertificateBindingRequest{
		TenantId: tenant, FingerprintSha256: c.GetFingerprintSha256(),
	})
}

func (e *testEnv) authorization(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	req := &pkiv1.GetDeviceCertificateRequest{Name: c.GetName()}
	other := idgen.NewString()
	cross := e.signed(t, e.gw, &principal.Principal{
		Type: principal.TypeUser, ID: e.actor, TenantID: other,
		Roles: []string{"pki_admin"}, DataScope: principal.ScopeAll,
	})
	_, err := e.api.GetDeviceCertificate(cross, req)
	reason(t, err, biz.ErrNotFound.Reason())
	_, err = e.binding(t, c, other)
	reason(t, err, biz.ErrNotFound.Reason())
	scoped := e.clientContext(t, principal.ScopeSelf)
	_, err = e.api.GetDeviceCertificate(scoped, req)
	require.NoError(t, err)
	prev := e.device.id.Swap(idgen.NewString())
	_, err = e.api.GetDeviceCertificate(scoped, req)
	reason(t, err, biz.ErrNotFound.Reason())
	_, err = e.api.RevokeDeviceCertificate(scoped, &pkiv1.RevokeDeviceCertificateRequest{Name: c.GetName()})
	reason(t, err, biz.ErrNotFound.Reason())
	e.device.id.Store(prev)
	_, err = e.api.ListDeviceCertificates(scoped, &pkiv1.ListDeviceCertificatesRequest{})
	reason(t, err, errorx.ReasonPermissionDenied)
	r := &pkiv1.GenerateDeviceCertificateRequest{ProductKey: productKey, DeviceName: deviceName}
	for _, p := range []*principal.Principal{
		{Type: principal.TypeUser, ID: e.actor, TenantID: e.tenant, Roles: []string{"viewer"}},
		{
			Type: principal.TypeUser, ID: e.actor, TenantID: e.tenant, Roles: []string{"pki_admin"},
			HomeTenantID: other, PlatformAdmin: true,
		},
		{Type: principal.TypeApp, ID: e.actor, TenantID: e.tenant, Scopes: []string{"pki:deviceCertificate:generate"}},
	} {
		_, err = e.api.GenerateDeviceCertificate(e.signed(t, e.gw, p), r)
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
	}
	e.device.disabled.Store(true)
	_, err = e.api.GenerateDeviceCertificate(scoped, r)
	reason(t, err, biz.ErrDisabled.Reason())
	e.device.disabled.Store(false)
	r.DeviceName = "missing"
	_, err = e.api.GenerateDeviceCertificate(scoped, r)
	reason(t, err, biz.ErrDeviceNotFound.Reason())
	r.DeviceName = "broken"
	_, err = e.api.GenerateDeviceCertificate(scoped, r)
	reason(t, err, errorx.ReasonUnavailable)
	gw := e.signed(t, e.gw, &principal.Principal{Type: principal.TypeService, ID: "apigw"})
	_, err = e.internal.ResolveCertificateBinding(gw, &pkiv1.ResolveCertificateBindingRequest{
		TenantId: e.tenant, FingerprintSha256: c.GetFingerprintSha256(),
	})
	require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
}

func (e *testEnv) csr(t *testing.T) {
	t.Helper()
	ctx := e.clientContext(t, principal.ScopeAll)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: productKey + "." + deviceName}, DNSNames: []string{"untrusted.example"},
	}, key)
	require.NoError(t, err)
	r := &pkiv1.IssueDeviceCertificateRequest{
		ProductKey: productKey, DeviceName: deviceName, RequestId: uuid.NewString(), Validity: durationpb.New(time.Hour),
		CsrPem: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})),
	}
	c, err := e.api.IssueDeviceCertificate(ctx, r)
	require.NoError(t, err)
	require.True(t, key.PublicKey.Equal(leaf(t, c).PublicKey))
	replay, err := e.api.IssueDeviceCertificate(ctx, r)
	require.NoError(t, err)
	require.True(t, proto.Equal(c, replay))
	r.RequestId = ""
	r.CsrPem = "invalid"
	_, err = e.api.IssueDeviceCertificate(ctx, r)
	reason(t, err, biz.ErrCSR.Reason())
}

func (e *testEnv) pages(t *testing.T) {
	t.Helper()
	ctx := e.clientContext(t, principal.ScopeAll)
	req := &pkiv1.ListDeviceCertificatesRequest{PageSize: 1, OrderBy: "create_time desc"}
	first, err := e.api.ListDeviceCertificates(ctx, req)
	require.NoError(t, err)
	require.EqualValues(t, 2, first.GetTotalSize())
	require.Len(t, first.GetDeviceCertificates(), 1)
	require.NotEmpty(t, first.GetNextPageToken())
	req.PageToken = first.GetNextPageToken()
	last, err := e.api.ListDeviceCertificates(ctx, req)
	require.NoError(t, err)
	require.Len(t, last.GetDeviceCertificates(), 1)
	require.Empty(t, last.GetNextPageToken())
	require.NotEqual(t, first.GetDeviceCertificates()[0].GetName(), last.GetDeviceCertificates()[0].GetName())
	req.OrderBy = "create_time"
	_, err = e.api.ListDeviceCertificates(ctx, req)
	reason(t, err, errorx.ReasonInvalidArgument)
	req.PageToken = ""
	req.Filter = `device_name="pump-001" AND product_key="a1B2c3D4e5F"`
	req.Skip = 1
	page, err := e.api.ListDeviceCertificates(e.clientContext(t, principal.ScopeOrg), req)
	require.NoError(t, err)
	require.True(t, proto.Equal(page.GetDeviceCertificates()[0], first.GetDeviceCertificates()[0]))
	req.Filter = strings.Replace(req.Filter, deviceName, "missing", 1)
	empty, err := e.api.ListDeviceCertificates(ctx, req)
	require.NoError(t, err)
	require.Empty(t, empty.GetDeviceCertificates())
}

func (e *testEnv) revoke(t *testing.T, c *pkiv1.DeviceCertificate) {
	t.Helper()
	ctx := e.clientContext(t, principal.ScopeAll)
	req := &pkiv1.RevokeDeviceCertificateRequest{Name: c.GetName(), Etag: `"9"`}
	_, err := e.api.RevokeDeviceCertificate(ctx, req)
	reason(t, err, errorx.ReasonConflict)
	req.Etag = ""
	var group errgroup.Group
	for range 8 {
		group.Go(func() error {
			v, err := e.api.RevokeDeviceCertificate(ctx, req)
			if err != nil {
				return err
			}
			assert.Equal(t, pkiv1.DeviceCertificate_STATE_REVOKED, v.GetState())
			assert.Equal(t, `"2"`, v.GetEtag())
			return nil
		})
	}
	require.NoError(t, group.Wait())
	_, err = e.binding(t, c, e.tenant)
	reason(t, err, biz.ErrNotFound.Reason())
	for i := range 2 {
		list, err := e.internal.ResolveCertificateRevocationList(e.backend(t),
			&pkiv1.ResolveCertificateRevocationListRequest{IssuerId: c.GetIssuerId()})
		require.NoError(t, err)
		verifyCRL(t, c, list, int64(i+1))
		if i == 0 {
			require.NoError(t, ImportCA(t.Context(), e.config, e.dir))
		}
	}
}

func verifyCRL(t *testing.T, c *pkiv1.DeviceCertificate, list *pkiv1.ResolveCertificateRevocationListResponse, n int64) {
	t.Helper()
	require.Equal(t, n, list.GetNumber())
	crl, err := x509.ParseRevocationList(list.GetCrlDer())
	require.NoError(t, err)
	inter, _ := pem.Decode([]byte(c.GetCaChainPem()))
	require.NotNil(t, inter)
	ca, err := x509.ParseCertificate(inter.Bytes)
	require.NoError(t, err)
	require.NoError(t, crl.CheckSignatureFrom(ca))
	require.Equal(t, n, crl.Number.Int64())
	require.True(t, crl.NextUpdate.After(crl.ThisUpdate))
	require.Len(t, crl.RevokedCertificateEntries, 1)
	require.Equal(t, c.GetSerialNumber(), crl.RevokedCertificateEntries[0].SerialNumber.Text(16))
}
