package auth

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/devicesign"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type scenario struct {
	svc                                              *Service
	spec                                             biz.SessionSpec
	cached, granted, accepted, allowed               bool
	pre, credential, tenant, cert, reserve           biz.Result
	records                                          []Record
	loads                                            []Read
	pending                                          []biz.Session
	claims                                           []biz.Claim
	failures, quotas, origin, registrations, lowered int
	lowerOK                                          bool
	claimErr, lowerErr                               error
}

func arrange(t *testing.T) *scenario {
	t.Helper()
	clk := clock.NewFake(time.Unix(1893455990, 0))
	key, err := biz.ParseKey("a1B2c3D4e5F.dev-0001")
	require.NoError(t, err)
	d := biz.Device{Key: key, DeviceID: idgen.New(), TenantID: idgen.New(), ProductID: idgen.New(), Revision: 2}
	// 设备协议 TV-1，验证完整登录流程，含 et 边界检查和设备状态顺序。
	credential, err := devicesign.Parse("v=1&et=1893456000&m=hmacsha256&s=" +
		"4f8128cec62cfcc67da5c1053b763d83776d3520bb30c08744b5c861a8747275")
	require.NoError(t, err)
	r := Record{
		Device: d, Direct: true, AllowSecret: true, AllowCertificate: true,
		PasswordTTL: devicesign.DefaultMaxTTL, Secret: []byte("DocsOnlyDeviceSecretNotReal00001"),
	}
	s := &scenario{
		spec:    biz.SessionSpec{Identity: biz.ClientIdentity{Key: key, Password: credential}},
		granted: true, accepted: true, allowed: true, lowerOK: true,
		pre: biz.Accepted, credential: biz.Accepted, tenant: biz.Accepted, cert: biz.Accepted, reserve: biz.Accepted,
		records: []Record{r}, claims: []biz.Claim{{Status: biz.Registered, Epoch: 123}},
	}
	s.svc = &Service{
		Node: "test", Wait: time.Second, Clock: clk, Metrics: telemetry.New(prometheus.NewRegistry()),
		Log: telemetry.NewLogger(slog.New(slog.DiscardHandler), clk), Source: sourceStub{s},
		Admission: s, Tenants: s, Certificates: s, Registry: s,
	}
	return s
}

type sourceStub struct{ *scenario }

func (s sourceStub) Cached(biz.Key, Read) bool { return s.cached }
func (s sourceStub) Resolve(_ context.Context, _ biz.Key, read Read) (Record, biz.Result) {
	r := s.records[min(len(s.loads), len(s.records)-1)]
	s.loads = append(s.loads, read)
	if read.WithoutSecret {
		r.Secret = nil
	} else {
		r.Secret = append([]byte(nil), r.Secret...)
	}
	return r, s.credential
}
func (s sourceStub) Allowed(context.Context, biz.Device, string, bool) bool { return s.allowed }
func (s *scenario) Preflight(context.Context, biz.Key, string) biz.Result   { return s.pre }
func (s *scenario) Failure(biz.Key, string)                                 { s.failures++ }
func (s *scenario) Resolve(context.Context, string) bool                    { s.origin++; return s.granted }

func (s *scenario) Device(context.Context, biz.Device) biz.Result      { s.quotas++; return biz.Accepted }
func (s *scenario) Verify(context.Context, biz.Certificate) biz.Result { return s.cert }
func (s *scenario) Check(context.Context, uuid.UUID) biz.Result        { return s.tenant }
func (s *scenario) Generation(biz.Key) biz.Generation {
	return biz.Generation{Token: "gen", Since: s.svc.Clock.Now().Add(-time.Minute)}
}

func (s *scenario) LowerWatermark(context.Context, biz.Device, int64) (bool, error) {
	s.lowered++
	return s.lowerOK, s.lowerErr
}

func (s *scenario) Update(session biz.Session) bool {
	s.pending = append(s.pending, session)
	return s.accepted
}
func (s *scenario) Reserve(context.Context, biz.Device) biz.Result { return s.reserve }
func (s *scenario) Claim(context.Context, biz.Generation) (biz.Claim, error) {
	s.registrations++
	return s.claims[min(s.registrations, len(s.claims))-1], s.claimErr
}

func TestAdmissionOrder(t *testing.T) {
	for _, tc := range []struct {
		name          string
		setup         func(s *scenario)
		want          biz.Result
		quota, failed int
	}{
		{"TV-1", func(*scenario) {}, biz.Accepted, 1, 0},
		{"blacklist", func(s *scenario) { s.pre = biz.Banned }, biz.Banned, 0, 0},
		{"quota", func(s *scenario) { s.granted = false }, biz.Overloaded, 0, 0},
		{"device", func(s *scenario) { s.credential = biz.DependencyUnavailable }, biz.DependencyUnavailable, 0, 0},
		{"taken", func(s *scenario) { s.accepted = false }, biz.TakenOver, 0, 0},
		{"bad signature masks disabled", func(s *scenario) {
			s.records[0].Disabled = true
			s.records[0].Secret = nil
		}, biz.AuthFailed, 0, 1},
		{"ttl", func(s *scenario) { s.records[0].PasswordTTL = 9 * time.Second }, biz.AuthFailed, 0, 1},
		{"disabled", func(s *scenario) { s.records[0].Disabled = true }, biz.NotAuthorized, 0, 0},
		{"subdevice", func(s *scenario) { s.records[0].Direct = false }, biz.NotAuthorized, 0, 0},
		{"method", func(s *scenario) { s.records[0].AllowSecret = false }, biz.NotAuthorized, 0, 0},
		{"tenant", func(s *scenario) { s.tenant = biz.TenantSuspended }, biz.TenantSuspended, 0, 0},
		{"will", func(s *scenario) { s.spec.Will = &biz.Message{}; s.allowed = false }, biz.NotAuthorized, 0, 0},
		{"x509", func(s *scenario) { s.spec.Identity.Fingerprint = "leaf" }, biz.Accepted, 1, 0},
		{"x509 unavailable", func(s *scenario) {
			s.spec.Identity.Fingerprint = "leaf"
			s.cert = biz.DependencyUnavailable
		}, biz.DependencyUnavailable, 0, 0},
		{"x509 disabled", func(s *scenario) {
			s.spec.Identity.Fingerprint = "leaf"
			s.records[0].AllowCertificate = false
		}, biz.NotAuthorized, 0, 0},
		{"partition", func(s *scenario) { s.reserve = biz.UplinkUnavailable }, biz.UplinkUnavailable, 1, 0},
		{"claim", func(s *scenario) { s.claimErr = errors.New("lost") }, biz.RegistryUnavailable, 1, 0},
		{"superseded", func(s *scenario) { s.claims[0].Status = biz.Superseded }, biz.TakenOver, 1, 0},
		{"stale", func(s *scenario) { s.claims[0].Status = biz.Stale }, biz.RegistryUnavailable, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := arrange(t)
			tc.setup(s)
			sess, _, result := s.svc.Authenticate(t.Context(), &s.spec, s)
			require.Equal(t, tc.want, result)
			require.Equal(t, tc.quota, s.quotas)
			require.Equal(t, tc.failed, s.failures)
			if result == biz.Accepted {
				require.Equal(t, int64(123), sess.Epoch)
			}
			if s.spec.Identity.Fingerprint != "" {
				require.True(t, s.loads[0].WithoutSecret)
			}
			if tc.name == "stale" {
				require.Equal(t, 3, s.registrations)
			}
		})
	}
}

func TestRecheckAndCorrection(t *testing.T) {
	t.Run("wrong cached credential", func(t *testing.T) {
		s := arrange(t)
		s.cached = true
		s.records = append(s.records, s.records[0])
		s.records[0].Secret = nil
		_, _, result := s.svc.Authenticate(t.Context(), &s.spec, s)
		require.Equal(t, biz.Accepted, result)
		require.True(t, s.loads[1].Recheck)
		require.Equal(t, 1, s.origin)
		require.Len(t, s.pending, 2)
	})
	for _, tc := range []struct {
		name                  string
		setup                 func(*scenario)
		loads, lowers, quotas int
		want                  biz.Result
	}{
		{"high watermark", func(*scenario) {}, 3, 1, 1, biz.Accepted},
		{"concurrent raise", func(s *scenario) { s.lowerOK = false; s.records[2].Disabled = true }, 3, 1, 1, biz.NotAuthorized},
		{"error", func(s *scenario) { s.lowerErr = errors.New("valkey") }, 2, 1, 1, biz.RegistryUnavailable},
		{"same name", func(s *scenario) { s.records[1].Device.DeviceID = idgen.New() }, 2, 0, 2, biz.Accepted},
		{"fresh version", func(s *scenario) { s.records[1].Device.Revision = 55 }, 2, 0, 1, biz.Accepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := arrange(t)
			s.cached = true
			s.claims = append([]biz.Claim{{Status: biz.Revoked, Watermark: 55}}, s.claims...)
			s.records = append(s.records, s.records[0], s.records[0])
			tc.setup(s)
			_, _, result := s.svc.Authenticate(t.Context(), &s.spec, s)
			require.Equal(t, tc.want, result)
			require.Equal(t, tc.lowers, s.lowered)
			require.Equal(t, tc.quotas, s.quotas)
			require.Len(t, s.pending, tc.loads)
			for _, query := range s.loads[1:] {
				require.Equal(t, s.svc.Clock.Now(), query.After)
			}
		})
	}
}

type failedTenants []uuid.UUID

func (f *failedTenants) Reject(id uuid.UUID) { *f = append(*f, id) }

func TestOnlyTrustedCredentialFailuresCount(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		mutate func(*scenario)
		want   bool
	}{
		{"success", func(*scenario) {}, false},
		{"unknown_device", func(s *scenario) { s.credential = biz.AuthFailed }, false},
		{"dependency", func(s *scenario) { s.credential = biz.DependencyUnavailable }, false},
		{"overload", func(s *scenario) { s.pre = biz.Overloaded }, false},
		{"wrong_secret", func(s *scenario) { s.cached = true; s.records[0].Secret = nil }, true},
		{"certificate", func(s *scenario) { s.spec.Identity.Fingerprint = "known"; s.cert = biz.AuthFailed }, true},
		{"authorization", func(s *scenario) { s.records[0].Disabled = true }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := arrange(t)
			tc.mutate(s)
			var got failedTenants
			s.svc.Security = &got
			s.svc.Authenticate(t.Context(), &s.spec, s)
			if tc.want {
				require.Equal(t, failedTenants{s.records[0].Device.TenantID}, got)
			} else {
				require.Empty(t, got)
			}
		})
	}
}
