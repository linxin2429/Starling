package certificates

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// observer 的快照只在 synctest.Wait 同步后更新。
type observer struct {
	sessions []biz.Certificate
	revoked  chan biz.Certificate
}

func (f *fixture) watch(t *testing.T, sessions ...biz.Certificate) *observer {
	t.Helper()
	o := &observer{sessions: sessions, revoked: make(chan biz.Certificate, 16)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- f.cache.Run(ctx, func() []biz.Certificate { return o.sessions },
			func(c biz.Certificate) { o.revoked <- c })
	}()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	synctest.Wait()
	return o
}

func (f *fixture) advance(d time.Duration) {
	f.clk.Advance(d)
	synctest.Wait()
}

func (f *fixture) respond(t *testing.T, list *listResponse) {
	t.Helper()
	f.pki.list = func(_ context.Context, issuerID string) (*listResponse, error) {
		assert.Equal(t, f.id, issuerID)
		if list == nil {
			return nil, errors.New("无法签名")
		}
		return list, nil
	}
}

func TestPeriodicRecoveryWithoutEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		age := f.cache.metrics.CRLAge
		o := f.watch(t, f.cert, biz.Certificate{})
		f.advance(10 * time.Second)
		assert.Zero(t, promtest.CollectAndCount(age))
		f.respond(t, f.signed(t, 1))
		f.seed(t)
		synctest.Wait()
		assert.EqualValues(t, 1, f.pki.lists.Load())
		f.advance(10 * time.Second)
		assert.Equal(t, 10.0, promtest.ToFloat64(age.WithLabelValues()))

		f.respond(t, f.signed(t, 2, 1))
		f.advance(5*time.Minute + 20*time.Second)
		assert.EqualValues(t, 2, f.pki.lists.Load())
		require.Len(t, o.revoked, 1)
		assert.Equal(t, f.cert.Epoch, (<-o.revoked).Epoch)
		assert.Equal(t, biz.NotAuthorized, f.cache.Verify(t.Context(), f.cert))
		assert.Contains(t, f.cache.tombstones.items, f.cert.Fingerprint)

		o.sessions = nil
		f.advance(10 * time.Second)
		assert.Zero(t, promtest.CollectAndCount(age))
		f.advance(6 * time.Minute)
		assert.EqualValues(t, 2, f.pki.lists.Load())
		assert.True(t, f.cache.byID[f.id].idle)
	})
}

func TestRefreshSerialAndCoalesced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		release := make(chan struct{})
		first, second := f.signed(t, 1), f.signed(t, 2)
		f.pki.list = func(context.Context, string) (*listResponse, error) {
			if f.pki.lists.Load() == 1 {
				<-release
				return first, nil
			}
			return second, nil
		}
		f.watch(t, f.cert)
		for range 100 {
			f.cache.Refresh(f.id)
		}
		synctest.Wait()
		require.EqualValues(t, 1, f.pki.lists.Load())
		close(release)
		synctest.Wait()
		f.advance(999 * time.Millisecond)
		assert.EqualValues(t, 1, f.pki.lists.Load())
		for range 100 {
			f.cache.Refresh(f.id)
		}
		f.advance(time.Millisecond)
		assert.EqualValues(t, 2, f.pki.lists.Load())
		f.cache.Refresh(idgen.NewString())
		f.advance(2 * time.Second)
		assert.EqualValues(t, 2, f.pki.lists.Load())
		f.cache.Refresh(f.id)
		synctest.Wait()
		assert.EqualValues(t, 3, f.pki.lists.Load())
	})
}

func TestRegressionAlarmAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		f.respond(t, f.signed(t, 3, 9))
		o := f.watch(t, f.cert)
		f.respond(t, f.signed(t, 2, 1))
		f.cache.Refresh(f.id)
		f.advance(time.Second)
		m := f.cache.metrics
		assert.Equal(t, 1.0, promtest.ToFloat64(m.RegressedIssuers))
		assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(t.Context(), f.cert))
		assert.Empty(t, o.revoked)

		f.respond(t, nil)
		f.advance(time.Second)
		assert.Equal(t, 1.0, promtest.ToFloat64(m.RegressedIssuers))
		assert.EqualValues(t, 1, f.pki.bindings.Load())
		assert.Empty(t, o.revoked)
		f.respond(t, f.signed(t, 4, 9, 1))
		f.advance(2 * time.Second)
		assert.Zero(t, promtest.ToFloat64(m.RegressedIssuers))
		require.Len(t, o.revoked, 1)
		assert.Equal(t, biz.NotAuthorized, f.cache.Verify(t.Context(), f.cert))
	})
}

func TestFallbackRechecksRateAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		c := f.cache
		expired := f.leaf(t, 2, time.Second)
		missingCert := f.leaf(t, 3, time.Hour)
		retain := f.leaf(t, 4, time.Hour)
		foreign := newAuthority(t, f.clk).leaf(t, 5, time.Hour)
		f.clk.Advance(time.Second)
		f.respond(t, nil)
		f.pki.binding = func(_ context.Context, r *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
			switch r.GetFingerprintSha256() {
			case f.cert.Fingerprint:
				return f.bound(f.cert), nil
			case missingCert.Fingerprint:
				return nil, notFound()
			case retain.Fingerprint:
				return nil, errors.New("主库不可用")
			default:
				t.Errorf("不该复核其他签发者或过期证书")
				return nil, notFound()
			}
		}
		o := f.watch(t, f.cert, expired, missingCert, foreign, retain)
		require.EqualValues(t, 2, f.pki.bindings.Load())
		assert.Empty(t, c.positive.items)
		assert.Empty(t, o.revoked)
		f.advance(time.Millisecond)
		assert.EqualValues(t, 2, f.pki.bindings.Load())
		f.advance(time.Millisecond)
		require.Len(t, o.revoked, 1)
		assert.Equal(t, missingCert.Epoch, (<-o.revoked).Epoch)
		assert.Contains(t, c.tombstones.items, missingCert.Fingerprint)
		f.advance(2 * time.Millisecond)
		assert.EqualValues(t, 4, f.pki.bindings.Load())
		assert.Empty(t, o.revoked)
		for _, result := range []string{"revoked", "unchanged", "unavailable"} {
			assert.Equal(t, 1.0, promtest.ToFloat64(c.metrics.Rechecks.WithLabelValues("certificate", result)))
		}
		for range 2 {
			assert.Equal(t, biz.Accepted, c.Verify(t.Context(), f.cert))
		}
		assert.EqualValues(t, 6, f.pki.bindings.Load())
		f.advance(time.Second)
		assert.EqualValues(t, 2, f.pki.lists.Load())
		assert.EqualValues(t, 6, f.pki.bindings.Load())
		f.respond(t, f.signed(t, 1, 2, 3))
		o.sessions = []biz.Certificate{expired}
		f.advance(2 * time.Second)
		require.Len(t, o.revoked, 1)
		assert.Equal(t, expired.Epoch, (<-o.revoked).Epoch)
	})
}

func TestFallbackCanceledOnRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		f.respond(t, nil)
		f.pki.binding = func(ctx context.Context, _ *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
			<-ctx.Done()
			return nil, notFound()
		}
		o := f.watch(t, f.cert)
		f.respond(t, f.signed(t, 1))
		f.advance(time.Second)
		assert.Empty(t, o.revoked)
		assert.True(t, f.cache.byID[f.id].ok)
		assert.Zero(t, promtest.CollectAndCount(f.cache.metrics.Rechecks))
	})
}

func TestFallbackDoesNotDriftWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		f.respond(t, nil)
		o := f.watch(t, f.cert)
		require.EqualValues(t, 2, f.pki.bindings.Load())
		for range 269 {
			f.advance(time.Second)
		}
		assert.EqualValues(t, 2, f.pki.bindings.Load())
		for range 61 {
			f.advance(time.Second)
		}
		assert.EqualValues(t, 3, f.pki.bindings.Load())
		assert.Empty(t, o.revoked)
		assert.Equal(t, 330.0, promtest.ToFloat64(f.cache.metrics.CRLAge.WithLabelValues()))
	})
}

func TestRetryAfterInFlightInvalidationAlsoRateLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		f.respond(t, nil)
		release := make(chan struct{})
		f.pki.binding = func(context.Context, *pkiv1.ResolveCertificateBindingRequest) (*bindingResponse, error) {
			if f.pki.bindings.Load() == 2 {
				<-release
				return f.bound(f.cert), nil
			}
			return nil, notFound()
		}
		o := f.watch(t, f.cert)
		f.cache.Invalidate(f.cert.Fingerprint)
		close(release)
		synctest.Wait()
		f.advance(time.Millisecond)
		require.Empty(t, o.revoked)
		assert.EqualValues(t, 2, f.pki.bindings.Load())
		f.advance(time.Millisecond)
		require.Len(t, o.revoked, 1)
		assert.EqualValues(t, 3, f.pki.bindings.Load())
	})
}

func TestIdleIssuerWakesOnBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		a := f.seed(t)
		f.respond(t, f.signed(t, 1))
		f.watch(t)
		f.cache.Invalidate(f.cert.Fingerprint)
		f.advance(6 * time.Minute)
		assert.True(t, a.idle)
		f.respond(t, f.signed(t, 2))
		f.advance(2 * time.Second)
		require.Equal(t, biz.Accepted, f.cache.Verify(t.Context(), f.cert))
		synctest.Wait()
		assert.False(t, a.idle)
		assert.EqualValues(t, 2, f.pki.lists.Load())
	})
}

func TestRunStopsWithPendingCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.seed(t)
		f.pki.list = func(ctx context.Context, _ string) (*listResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		f.watch(t, f.cert)
		assert.EqualValues(t, 1, f.pki.lists.Load())
	})
}
