package certificates

import (
	"crypto/x509"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestSignedListVerification(t *testing.T) {
	f := setup(t)
	a := f.seed(t)
	now := f.clk.Now()
	valid := f.signed(t, 1, 1, 2)
	list, err := parseCRL(a, valid, now)
	require.NoError(t, err)
	assert.True(t, list.revoked("1"))
	assert.False(t, list.revoked("3"))

	for name, mutate := range map[string]func(*listResponse){
		"DER":               func(r *listResponse) { r.CrlDer = nil },
		"invalid signature": func(r *listResponse) { r.CrlDer[len(r.CrlDer)-1] ^= 1 },
		"trailing":          func(r *listResponse) { r.CrlDer = append(r.CrlDer, 0) },
		"issuer":            func(r *listResponse) { r.IssuerId = idgen.NewString() },
		"number":            func(r *listResponse) { r.Number++ },
		"this":              func(r *listResponse) { r.ThisUpdateTime = nil },
		"next":              func(r *listResponse) { r.NextUpdateTime = timestamppb.New(now) },
	} {
		t.Run(name, func(t *testing.T) {
			r := proto.CloneOf(valid)
			mutate(r)
			_, err := parseCRL(a, r, now)
			require.Error(t, err)
		})
	}
	wrong := newAuthority(t, f.clk).signed(t, 2)
	wrong.IssuerId = a.id
	_, err = parseCRL(a, wrong, now)
	require.Error(t, err)
	_, err = parseCRL(a, valid, now.Add(-time.Second))
	require.Error(t, err)
	_, err = parseCRL(a, f.signed(t, 2, 1, 1), now)
	require.Error(t, err)
	_, err = parseCRL(a, f.signed(t, 2, 0), now)
	require.Error(t, err)
	crl, err := x509.ParseRevocationList(valid.GetCrlDer())
	require.NoError(t, err)
	crl.Number = nil
	require.Error(t, checkMetadata(crl, valid, a.cert, now))
}

func TestRegressionRequiresCompleteHistory(t *testing.T) {
	for _, tc := range []struct {
		name    string
		number  int64
		serials []int64
	}{
		{"lower", 4, []int64{2}},
		{"same number changed", 5, []int64{2, 3}},
		{"missing old serial", 6, []int64{3}},
		{"truncated", 7, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t)
			a := f.seed(t)
			high := f.signed(t, 5, 2)
			bad := f.signed(t, tc.number, tc.serials...)
			require.Equal(t, healthy, f.install(t, a, high))
			require.Equal(t, healthy, f.install(t, a, high))
			require.Equal(t, regressed, f.install(t, a, bad))
			assert.Equal(t, biz.DependencyUnavailable, f.cache.Verify(t.Context(), f.cert))
			require.Equal(t, regressed, f.cache.install(a, nil))
			require.Equal(t, regressed, f.install(t, a, high))
			assert.EqualValues(t, 5, a.highest.number)
			assert.EqualValues(t, 1, f.pki.bindings.Load())
			empty := f.signed(t, 8)
			assert.Equal(t, regressed, f.install(t, a, empty))
			full := f.signed(t, 9, 2, 3)
			f.clk.Advance(time.Hour)
			assert.Equal(t, regressed, f.install(t, a, full))
			assert.Equal(t, healthy, f.install(t, a, f.signed(t, 10, 2, 3)))
			assert.Equal(t, biz.Accepted, f.cache.Verify(t.Context(), f.cert))
			assert.EqualValues(t, 2, f.pki.bindings.Load())
		})
	}
}

func TestRevokedSerialPrecedesBinding(t *testing.T) {
	f := setup(t)
	a := f.seed(t)
	require.Equal(t, healthy, f.install(t, a, f.signed(t, 1, 1)))
	assert.Empty(t, f.cache.positive.items)
	assert.Contains(t, f.cache.tombstones.items, f.cert.Fingerprint)
	assert.Equal(t, biz.NotAuthorized, f.cache.Verify(t.Context(), f.cert))
	assert.Equal(t, missing, f.cache.install(a, nil))
	assert.Equal(t, biz.NotAuthorized, f.cache.Verify(t.Context(), f.cert))
	assert.EqualValues(t, 1, f.pki.bindings.Load())
}

func TestExpiredListNeverReplacesHistory(t *testing.T) {
	f := setup(t)
	a := f.seed(t)
	expired := f.signed(t, 2, 2)
	require.Equal(t, healthy, f.install(t, a, f.signed(t, 1)))
	f.clk.Advance(time.Hour)
	require.Equal(t, missing, f.install(t, a, expired))
	assert.EqualValues(t, 1, a.highest.number)
	assert.False(t, a.ok)
	assert.Empty(t, f.cache.positive.items)
}

// FuzzSignedList 变异 PKI 返回的 DER，验证解析失败时不返回任何可安装的半成品。
func FuzzSignedList(f *testing.F) {
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	a := newAuthority(f, clk)
	issuer := &issuer{id: a.id, cert: a.ca}
	signed := a.signed(f, 1, 1, 2, 3)
	f.Add(signed.GetCrlDer())
	f.Add([]byte{})
	f.Add(signed.GetCrlDer()[:10])
	f.Fuzz(func(t *testing.T, raw []byte) {
		res := proto.CloneOf(signed)
		res.CrlDer = raw
		list, err := parseCRL(issuer, res, clk.Now())
		if err != nil {
			require.Nil(t, list)
			return
		}
		require.Equal(t, signed.GetNumber(), list.number)
		require.Equal(t, signed.GetNextUpdateTime().AsTime(), list.next.UTC())
	})
}
