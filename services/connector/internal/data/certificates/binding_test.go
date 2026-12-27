package certificates

import (
	"context"
	"crypto/x509"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestBindingRequiresFreshCRL(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	c := f.cache
	a := f.seed(t)
	require.Equal(t, biz.Accepted, c.Verify(ctx, f.cert))
	require.EqualValues(t, 2, f.pki.bindings.Load())
	require.Equal(t, healthy, f.install(t, a, f.signed(t, 1)))
	assert.Equal(t, biz.Accepted, c.Verify(ctx, f.cert))

	recreated := f.cert
	recreated.Device.DeviceID = idgen.New()
	assert.Equal(t, biz.AuthFailed, c.Verify(ctx, recreated))
	assert.EqualValues(t, 2, f.pki.bindings.Load())
	otherTenant := f.cert
	otherTenant.Device.TenantID = idgen.New()
	for range 2 {
		assert.Equal(t, biz.AuthFailed, c.Verify(ctx, otherTenant))
	}
	assert.EqualValues(t, 3, f.pki.bindings.Load())
	f.clk.Advance(negativeTTL)
	assert.Equal(t, biz.AuthFailed, c.Verify(ctx, otherTenant))
	assert.Equal(t, biz.Accepted, c.Verify(ctx, f.cert))
	assert.EqualValues(t, 4, f.pki.bindings.Load())

	f.clk.Advance(6 * time.Minute)
	assert.Equal(t, biz.Accepted, c.Verify(ctx, f.cert))
	assert.EqualValues(t, 5, f.pki.bindings.Load())
	f.clk.Advance(54*time.Minute - negativeTTL)
	f.pki.binding = func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
		return nil, errors.New("主库不可用")
	}
	assert.Equal(t, biz.DependencyUnavailable, c.Verify(ctx, f.cert))
	assert.EqualValues(t, 6, f.pki.bindings.Load())
	assert.Equal(t, missing, c.install(a, nil))
	assert.Empty(t, c.positive.items)
	assert.Empty(t, c.negative.items)
}

func TestBindingValidation(t *testing.T) {
	f := setup(t)
	cert := f.cert
	cert.Chain = []*x509.Certificate{cert.Chain[0]}
	require.Equal(t, biz.AuthFailed, f.cache.Verify(t.Context(), cert))
	cert = f.cert
	cert.Fingerprint = "invalid"
	require.Equal(t, biz.AuthFailed, f.cache.Verify(t.Context(), cert))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(ctx, f.cert))
	assert.Zero(t, f.pki.bindings.Load())

	for name, mutate := range map[string]func(*bindingResponse){
		"device":      func(b *bindingResponse) { b.DeviceId = "invalid" },
		"issuer":      func(b *bindingResponse) { b.IssuerId = "invalid" },
		"certificate": func(b *bindingResponse) { b.CertificateId = "invalid" },
		"expiry":      func(b *bindingResponse) { b.ExpireTime = nil },
		"expired":     func(b *bindingResponse) { b.ExpireTime = timestamppb.New(f.clk.Now()) },
	} {
		t.Run(name, func(t *testing.T) {
			f.pki.binding = func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
				b := f.bound(f.cert)
				mutate(b)
				return b, nil
			}
			assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(t.Context(), f.cert))
		})
	}
	f.pki.binding = func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
		return nil, status.Error(codes.NotFound, "缺少业务原因")
	}
	assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(t.Context(), f.cert))
	assert.Empty(t, f.cache.byID)
	f.clk.Advance(3 * time.Hour)
	assert.Equal(t, biz.AuthFailed, f.cache.Verify(t.Context(), f.cert))
}

func TestIssuerMappingImmutable(t *testing.T) {
	f := setup(t)
	f.seed(t)
	client := f.cert
	issuerID := idgen.NewString()
	f.pki.binding = func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
		b := f.bound(client)
		b.IssuerId = issuerID
		return b, nil
	}
	assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(t.Context(), client))
	issuerID = f.id
	client = newAuthority(t, f.clk).leaf(t, 1, time.Hour)
	assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(t.Context(), client))
	assert.Len(t, f.cache.byCert, 1)
	assert.Len(t, f.cache.byID, 1)
}

func TestBindingLRUAndLifetime(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	c := f.cache
	a := f.seed(t)
	require.Equal(t, healthy, f.install(t, a, f.signed(t, 1)))
	two := f.leaf(t, 2, time.Minute)
	three := f.leaf(t, 3, time.Hour)
	f.pki.binding = func(_ context.Context, r *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
		if r.GetFingerprintSha256() == two.Fingerprint {
			return f.bound(two), nil
		}
		b := f.bound(three)
		b.ExpireTime = timestamppb.New(f.clk.Now().Add(10 * time.Second))
		return b, nil
	}
	require.Equal(t, biz.Accepted, c.Verify(ctx, two))
	assert.True(t, c.positive.items[two.Fingerprint].expiry.Equal(two.Chain[0].NotAfter))
	require.Equal(t, biz.Accepted, c.Verify(ctx, f.cert))
	require.Equal(t, biz.Accepted, c.Verify(ctx, three))
	assert.Len(t, c.positive.items, 2)
	assert.NotContains(t, c.positive.items, two.Fingerprint)
	assert.True(t, c.positive.items[three.Fingerprint].expiry.Equal(f.clk.Now().Add(10*time.Second)))
	f.clk.Advance(10 * time.Second)
	assert.Equal(t, biz.Accepted, c.Verify(ctx, three))
	assert.EqualValues(t, 4, f.pki.bindings.Load())
	c.Invalidate(f.cert.Fingerprint)
	assert.NotContains(t, c.positive.items, f.cert.Fingerprint)
	f.clk.Advance(tombstoneTTL)
	_, hit := c.tombstones.get(f.cert.Fingerprint, f.clk.Now())
	assert.False(t, hit)
}

func TestInvalidateDuringLoad(t *testing.T) {
	for _, evict := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			f := setup(t)
			c := f.cache
			c.tombstones.limit = 1
			release := make(chan struct{})
			f.pki.binding = func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
				if f.pki.bindings.Load() == 1 {
					<-release
					return f.bound(f.cert), nil
				}
				return nil, notFound()
			}
			done := make(chan biz.Result, 1)
			go func() { done <- c.Verify(t.Context(), f.cert) }()
			synctest.Wait()
			c.Invalidate(f.cert.Fingerprint)
			if evict {
				c.Invalidate("other")
			}
			close(release)
			require.Equal(t, biz.AuthFailed, <-done)
			assert.EqualValues(t, 2, f.pki.bindings.Load())
			assert.Empty(t, c.positive.items)
			assert.Empty(t, c.byCert)
		})
	}
}
