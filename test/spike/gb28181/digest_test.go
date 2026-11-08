package gb28181

import (
	"strings"
	"testing"
	"time"

	"github.com/icholy/digest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

const (
	testDeviceID   = "34020000001320000001"
	testRealm      = "3402000000"
	testPassword   = "spike-device-pass"
	testSource     = "192.0.2.10:5060"
	testRequestURI = "sip:34020000002000000001@3402000000"
)

func newTestAuthenticator(clk clock.Clock, qop bool) *Authenticator {
	return &Authenticator{
		Realm: testRealm, Key: []byte("0123456789abcdef"), TTL: time.Minute, Clock: clk, QOP: qop,
		Passwords: func(id string) (string, bool) {
			if id == testDeviceID || id == "34020000001320000009" {
				return testPassword, true
			}
			return "", false
		},
	}
}

func clientCredentials(t *testing.T, challenge, user, password string) string {
	t.Helper()
	chal, err := digest.ParseChallenge(challenge)
	require.NoError(t, err)
	cred, err := digest.Digest(chal, digest.Options{
		Method: "REGISTER", URI: testRequestURI, Username: user, Password: password,
	})
	require.NoError(t, err)
	return cred.String()
}

func TestAuthenticatorVerify(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC)
	tests := []struct {
		name     string
		qop      bool
		user     string
		password string
		expected string
		advance  time.Duration
		ahead    time.Duration
		mutate   func(string) string
		// source、uri 为空时取 testSource、testRequestURI。
		source  string
		uri     string
		wantErr error
	}{
		{name: "ok without qop", user: testDeviceID, password: testPassword, expected: testDeviceID},
		{name: "ok with qop", qop: true, user: testDeviceID, password: testPassword, expected: testDeviceID},
		{name: "wrong password", user: testDeviceID, password: "x", expected: testDeviceID, wantErr: ErrBadCredentials},
		{
			name: "credential of another device", user: "34020000001320000009", password: testPassword,
			expected: testDeviceID, wantErr: ErrBadCredentials,
		},
		{
			name: "unknown user", user: "34020000001320000002", password: "x", expected: "34020000001320000002",
			wantErr: ErrBadCredentials,
		},
		{
			name: "stale nonce", user: testDeviceID, password: testPassword, expected: testDeviceID,
			advance: 2 * time.Minute, wantErr: ErrStaleNonce,
		},
		{
			name: "nonce from future", user: testDeviceID, password: testPassword, expected: testDeviceID,
			ahead: time.Second, wantErr: ErrStaleNonce,
		},
		{
			name: "forged nonce", user: testDeviceID, password: testPassword, expected: testDeviceID,
			mutate:  func(s string) string { return replaceParam(s, "nonce", strings.Repeat("A", 43)) },
			wantErr: ErrNonceMismatch,
		},
		{
			// 截获的 Authorization 从攻击者地址重放：nonce 绑定了签发时的源地址，校验失败。
			name: "replay from another source", user: testDeviceID, password: testPassword, expected: testDeviceID,
			source: "198.51.100.7:5060", wantErr: ErrNonceMismatch,
		},
		{
			name: "same host different port", user: testDeviceID, password: testPassword, expected: testDeviceID,
			source: "192.0.2.10:5061", wantErr: ErrNonceMismatch,
		},
		{
			name: "uri differs from request-uri", user: testDeviceID, password: testPassword, expected: testDeviceID,
			uri: "sip:34020000002000000002@3402000000", wantErr: ErrBadCredentials,
		},
		{
			name: "request-uri with params and case", user: testDeviceID, password: testPassword,
			expected: testDeviceID, uri: "<SIP:34020000002000000001@3402000000;transport=udp>",
		},
		{
			name: "malformed nonce", user: testDeviceID, password: testPassword, expected: testDeviceID,
			mutate: func(s string) string { return replaceParam(s, "nonce", "!!") }, wantErr: ErrBadCredentials,
		},
		{
			name: "wrong realm", user: testDeviceID, password: testPassword, expected: testDeviceID,
			mutate: func(s string) string { return replaceParam(s, "realm", "4401000000") }, wantErr: ErrBadCredentials,
		},
		{
			name: "unsupported algorithm", user: testDeviceID, password: testPassword, expected: testDeviceID,
			mutate: func(s string) string { return replaceParam(s, "algorithm", "SHA-1") }, wantErr: ErrBadCredentials,
		},
		{
			name: "garbage header", user: testDeviceID, password: testPassword, expected: testDeviceID,
			mutate: func(string) string { return "Basic abc" }, wantErr: ErrBadCredentials,
		},
		{
			name: "empty header", user: testDeviceID, password: testPassword, expected: testDeviceID,
			mutate: func(string) string { return " " }, wantErr: ErrNoCredentials,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			clk := clock.NewFake(start)
			auth := newTestAuthenticator(clk, tt.qop)
			issuer := newTestAuthenticator(clock.NewFake(start.Add(tt.ahead)), tt.qop)
			challenge := issuer.Challenge(testSource, false)
			assert.Contains(t, challenge, `realm="3402000000"`)
			assert.Equal(t, tt.qop, strings.Contains(challenge, "qop="))
			header := clientCredentials(t, challenge, tt.user, tt.password)
			if tt.mutate != nil {
				header = tt.mutate(header)
			}
			clk.Advance(tt.advance)
			source, uri := testSource, testRequestURI
			if tt.source != "" {
				source = tt.source
			}
			if tt.uri != "" {
				uri = tt.uri
			}
			err := auth.Verify(DigestRequest{
				Method: "REGISTER", RequestURI: uri, Authorization: header, ExpectedUser: tt.expected, Source: source,
			})
			if tt.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestAuthenticatorStaleChallenge(t *testing.T) {
	t.Parallel()
	auth := newTestAuthenticator(clock.NewFake(time.Unix(0, 0).UTC()), false)
	assert.Contains(t, auth.Challenge(testSource, true), "stale=true")
	// 不同签发时间的 nonce 不同。
	clk := clock.NewFake(time.Unix(100, 0).UTC())
	a2 := newTestAuthenticator(clk, false)
	n1 := a2.Challenge(testSource, false)
	clk.Advance(time.Millisecond)
	assert.NotEqual(t, n1, a2.Challenge(testSource, false))
}

// TestAuthenticatorSingleUseNonce 验证同一来源重放同一 Authorization（如把 Expires 改成 0 注销设备）会被拒绝。
func TestAuthenticatorSingleUseNonce(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC))
	auth := newTestAuthenticator(clk, false)
	store := &MemoryNonceStore{Clock: clk}
	auth.Used = store
	header := clientCredentials(t, auth.Challenge(testSource, false), testDeviceID, testPassword)
	req := DigestRequest{
		Method: "REGISTER", RequestURI: testRequestURI, Authorization: header, ExpectedUser: testDeviceID,
		Source: testSource,
	}
	require.NoError(t, auth.Verify(req))
	require.ErrorIs(t, auth.Verify(req), ErrStaleNonce, "重放必须失败")

	// 口令错误的请求不消耗 nonce。
	header2 := clientCredentials(t, auth.Challenge(testSource, false), testDeviceID, testPassword)
	bad := clientCredentials(t, auth.Challenge(testSource, false), testDeviceID, "wrong")
	require.ErrorIs(t, auth.Verify(DigestRequest{
		Method: "REGISTER", RequestURI: testRequestURI, Authorization: bad, ExpectedUser: testDeviceID, Source: testSource,
	}), ErrBadCredentials)
	req.Authorization = header2
	require.NoError(t, auth.Verify(req))
	assert.Equal(t, 2, store.Len())

	// 过了 nonce 有效期后记录被清理。
	clk.Advance(2 * time.Minute)
	header3 := clientCredentials(t, auth.Challenge(testSource, false), testDeviceID, testPassword)
	req.Authorization = header3
	require.NoError(t, auth.Verify(req))
	assert.Equal(t, 1, store.Len())
}

func TestMemoryNonceStore(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC))
	s := &MemoryNonceStore{Clock: clk}
	until := clk.Now().Add(30 * time.Second)
	assert.True(t, s.Use("n1", until))
	assert.False(t, s.Use("n1", until))
	assert.True(t, s.Use("n2", until))
	// 记录过期但尚未到清理时间：视为未使用（nonce 本身也已过期，会被有效期校验拒绝）。
	clk.Advance(40 * time.Second)
	assert.True(t, s.Use("n1", clk.Now().Add(time.Minute)))
	assert.Equal(t, 2, s.Len())
	clk.Advance(nonceSweepInterval)
	assert.True(t, s.Use("n3", clk.Now().Add(time.Minute)))
	assert.Equal(t, 1, s.Len(), "过期记录在清理后被删除")
}

func TestSameSIPURI(t *testing.T) {
	t.Parallel()
	tests := []struct {
		a, b string
		want bool
	}{
		{a: "sip:1@3402000000", b: "sip:1@3402000000", want: true},
		{a: "SIP:1@3402000000:5060", b: "sip:1@3402000000:5060;transport=udp", want: true},
		{a: "<sip:1@Example.COM>", b: "sip:1@example.com?x=1", want: true},
		{a: "sip:example.com", b: "sip:example.com", want: true},
		{a: "sip:A@example.com", b: "sip:a@example.com"},
		{a: "sip:1@3402000000", b: "sip:1@3402000000:5060"},
		{a: "sip:1@3402000000", b: "sips:1@3402000000"},
		{a: "", b: ""},
		{a: "sip:", b: "sip:"},
		{a: "sip:1@", b: "sip:1@"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, sameSIPURI(tt.a, tt.b), "%q vs %q", tt.a, tt.b)
	}
}

func replaceParam(header, key, value string) string {
	cred, err := digest.ParseCredentials(header)
	if err != nil {
		return header
	}
	switch key {
	case "nonce":
		cred.Nonce = value
	case "realm":
		cred.Realm = value
	case "algorithm":
		cred.Algorithm = value
	}
	return cred.String()
}
