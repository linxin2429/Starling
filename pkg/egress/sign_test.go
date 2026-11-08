package egress

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSignVerify(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC)
	secret := []byte("s3cr3t-for-test")
	oldSecret := []byte("old-secret-for-test")
	body := []byte(`{"a":1}`)
	sig := Sign(secret, now, body)
	require.Equal(t, sig, Sign(secret, now, body), "签名是确定性的")
	_, oldPart, _ := strings.Cut(Sign(oldSecret, now, body), ",")

	tests := []struct {
		name   string
		header string
		secret []byte
		body   []byte
		now    time.Time
		tol    time.Duration
		want   error
	}{
		{name: "ok", header: sig, secret: secret, body: body, now: now},
		{name: "within_tolerance", header: sig, secret: secret, body: body, now: now.Add(5 * time.Minute)},
		{
			name: "expired", header: sig, secret: secret, body: body, now: now.Add(5*time.Minute + time.Second),
			want: ErrSignatureExpired,
		},
		{
			name: "future", header: sig, secret: secret, body: body, now: now.Add(-6 * time.Minute),
			want: ErrSignatureExpired,
		},
		{
			name: "custom_tolerance", header: sig, secret: secret, body: body, now: now.Add(time.Minute),
			tol: 30 * time.Second, want: ErrSignatureExpired,
		},
		{
			name: "tampered_body", header: sig, secret: secret, body: []byte(`{"a":2}`), now: now,
			want: ErrInvalidSignature,
		},
		{name: "wrong_secret", header: sig, secret: oldSecret, body: body, now: now, want: ErrInvalidSignature},
		{name: "rotation_multi_v1", header: sig + "," + oldPart, secret: oldSecret, body: body, now: now},
		{name: "unknown_version_ignored", header: sig + ",v2=abcd", secret: secret, body: body, now: now},
		{name: "spaces", header: strings.ReplaceAll(sig, ",", ", "), secret: secret, body: body, now: now},
		{
			name: "missing_t", header: "v1=" + strings.Repeat("0", 64), secret: secret, body: body, now: now,
			want: ErrInvalidSignature,
		},
		{name: "missing_v1", header: "t=1", secret: secret, body: body, now: now, want: ErrInvalidSignature},
		{name: "bad_hex", header: "t=1,v1=zz", secret: secret, body: body, now: now, want: ErrInvalidSignature},
		{name: "no_equals", header: "garbage", secret: secret, body: body, now: now, want: ErrInvalidSignature},
		{name: "empty", header: "", secret: secret, body: body, now: now, want: ErrInvalidSignature},
		{name: "empty_secret", header: sig, body: body, now: now, want: ErrInvalidSignature},
		{
			name: "too_long", header: strings.Repeat("a", 5000), secret: secret, body: body, now: now,
			want: ErrInvalidSignature,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := VerifySignature(tt.header, tt.secret, tt.body, tt.now, tt.tol)
			if tt.want == nil {
				require.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, tt.want)
		})
	}
}
