package biz

import (
	"context"
	"errors"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type registrationProbe struct {
	calls                []string
	refuse               string
	ip                   netip.Addr
	productKey, claimKey string
	ttl                  time.Duration
	proof                RegistrationProof
	identity             RegistrationIdentity
}

func (p *registrationProbe) AllowAddress(_ context.Context, address netip.Addr) error {
	p.calls = append(p.calls, "ip")
	p.ip = address
	if p.refuse == "ip" {
		return errorx.ResourceExhausted(errorx.ReasonRateLimited, "IP 限速")
	}
	return nil
}

func (p *registrationProbe) AllowProduct(_ context.Context, pk string) error {
	p.calls = append(p.calls, "pk")
	p.productKey = pk
	if p.refuse == "pk" {
		return errorx.ResourceExhausted(errorx.ReasonRateLimited, "产品限速")
	}
	if p.refuse == "store" {
		return ErrUnavailable
	}
	return nil
}

func (p *registrationProbe) Claim(_ context.Context, pk, dn, nonce string, ttl time.Duration) (bool, error) {
	p.calls = append(p.calls, "claim")
	p.claimKey, p.ttl = pk+":"+dn+":"+nonce, ttl
	switch p.refuse {
	case "unknown":
		return true, errors.New("占用结果未知")
	case "replay":
		return false, nil
	default:
		return true, nil
	}
}

func (p *registrationProbe) VerifyRegistration(_ context.Context, proof RegistrationProof) (RegistrationIdentity, error) {
	p.calls = append(p.calls, "verify")
	p.proof = proof
	if p.refuse == "disabled" {
		return RegistrationIdentity{}, ErrDeviceRegistrationNotAllowed
	}
	return p.identity, nil
}

func TestRegistrationCheck(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, source           string
		delta                  int64
		reason, calls, address string
	}{
		{"source", "invalid", 0, "INVALID_ARGUMENT", "", ""},
		{"zone", "fe80::1%eth0", 0, "INVALID_ARGUMENT", "", ""},
		{"et", "192.0.2.1", 0, "INVALID_ARGUMENT", "", ""},
		{"ip", "192.0.2.1", 0, "RATE_LIMITED", "ip", "192.0.2.1"},
		{"pk", "::ffff:192.0.2.1", 0, "RATE_LIMITED", "ip pk", "192.0.2.1"},
		{"store", "192.0.2.1", 0, "UNAVAILABLE", "ip pk", "192.0.2.1"},
		{"too_old", "192.0.2.1", -300, "DEVICE_REGISTRATION_SIGNATURE_INVALID", "ip pk", "192.0.2.1"},
		{"too_new", "192.0.2.1", 601, "DEVICE_REGISTRATION_SIGNATURE_INVALID", "ip pk", "192.0.2.1"},
		{"unknown", "2001:db8::2", 0, "UNAVAILABLE", "ip pk claim", "2001:db8::"},
		{"replay", "2001:db8::3", 0, "DEVICE_REGISTRATION_SIGNATURE_INVALID", "ip pk claim", "2001:db8::"},
		{"disabled", "2001:db8::4", 0, "DEVICE_REGISTRATION_NOT_ALLOWED", "ip pk claim verify", "2001:db8::"},
		{"earliest", "2001:db8:2:3:4::5", -299, "", "ip pk claim verify", "2001:db8:2:3::"},
		{"latest", "192.0.2.1", 600, "", "ip pk claim verify", "192.0.2.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := &registrationProbe{refuse: tc.name, identity: RegistrationIdentity{TenantID: idgen.New(), ProductID: idgen.New()}}
			uc := NewRegistrationUsecase(clock.NewFake(now), probe, probe)
			proof := RegistrationProof{
				ProductKey: "a1B2c3D4e5F", DeviceName: "dev:0001",
				Nonce: "012345_-", ExpireTime: "00" + strconv.FormatInt(now.Unix()+tc.delta, 10), Signature: strings.Repeat("a", 64),
			}
			if tc.name == "et" {
				proof.ExpireTime = "bad"
			}
			got, err := uc.Authorize(t.Context(), tc.source, proof)
			require.Equal(t, tc.calls, strings.Join(probe.calls, " "))
			if tc.reason != "" {
				require.Equal(t, tc.reason, errorx.ReasonOf(err))
				require.Zero(t, got)
			} else {
				require.NoError(t, err)
				require.Equal(t, probe.identity, got)
			}
			if tc.address != "" {
				require.Equal(t, tc.address, probe.ip.String())
			}
			if len(probe.calls) >= 2 {
				require.Equal(t, proof.ProductKey, probe.productKey)
			}
			if len(probe.calls) >= 3 {
				require.Equal(t, "a1B2c3D4e5F:dev:0001:012345_-", probe.claimKey)
				require.Equal(t, 15*time.Minute, probe.ttl)
			}
			if len(probe.calls) >= 4 {
				require.Equal(t, proof, probe.proof)
			}
		})
	}
}
