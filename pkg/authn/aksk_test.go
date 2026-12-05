package authn

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

const (
	testAK = "AKTEST0001"
	testSK = "sk-0123456789abcdef"
)

type staticSecrets map[string]string

func (s staticSecrets) SecretKey(_ context.Context, ak string) ([]byte, error) {
	if ak == "AKBROKEN01" {
		return nil, errors.New("iam 不可用")
	}
	sk, ok := s[ak]
	if !ok {
		return nil, errorx.NotFound(errorx.ReasonNotFound, "AccessKey 不存在")
	}
	return []byte(sk), nil
}

type akskEnv struct {
	clk      *clock.Fake
	signer   *AKSKSigner
	verifier *AKSKVerifier
	nonces   *MemoryNonceStore
}

func newAKSKEnv(t *testing.T) akskEnv {
	t.Helper()
	clk := clock.NewFake(testStart)
	signer, err := NewAKSKSigner(testAK, []byte(testSK), clk)
	require.NoError(t, err)
	nonces, err := NewMemoryNonceStore(clk, 1000)
	require.NoError(t, err)
	verifier, err := NewAKSKVerifier(DefaultAKSKConfig(), staticSecrets{testAK: testSK}, nonces, clk)
	require.NoError(t, err)
	return akskEnv{clk: clk, signer: signer, verifier: verifier, nonces: nonces}
}

// signedRequest 在客户端侧签名，并转换为服务端看到的请求。
func (e akskEnv) signedRequest(t *testing.T, method, target, body string) *http.Request {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	out, err := http.NewRequestWithContext(t.Context(), method, target, rd)
	require.NoError(t, err)
	if body != "" {
		out.Header.Set("Content-Type", "application/json")
	}
	require.NoError(t, e.signer.Sign(out))
	// 签名后请求体仍可读取
	if body != "" {
		b, err := io.ReadAll(out.Body)
		require.NoError(t, err)
		assert.Equal(t, body, string(b))
	}
	in := httptest.NewRequestWithContext(t.Context(), method, target, strings.NewReader(body))
	in.Header = out.Header.Clone()
	return in
}

func TestAKSKRoundTrip(t *testing.T) {
	t.Parallel()
	e := newAKSKEnv(t)
	tests := []struct {
		name, method, target, body string
	}{
		{name: "get", method: http.MethodGet, target: "https://api.iot.example.com/api/v1/devices?page_size=10&filter=a%20b"},
		{name: "post", method: http.MethodPost, target: "https://api.iot.example.com/api/v1/devices", body: `{"name":"d"}`},
		{
			name: "custom_verb", method: http.MethodPost,
			target: "https://api.iot.example.com:8443/api/v1/devices/%E8%AE%BE%E5%A4%87:invoke?b=2&a=1&a=0", body: "{}",
		},
		{name: "root", method: http.MethodGet, target: "https://api.iot.example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := e.signedRequest(t, tt.method, tt.target, tt.body)
			assert.Equal(t, SignatureVersion1, r.Header.Get(HeaderSignatureVersion))
			ak, err := e.verifier.Verify(t.Context(), r)
			require.NoError(t, err)
			assert.Equal(t, testAK, ak)
			b, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			assert.Equal(t, tt.body, string(b), "校验后请求体可继续读取")
		})
	}
}

func TestAKSKReplayAndWindow(t *testing.T) {
	t.Parallel()
	e := newAKSKEnv(t)
	r := e.signedRequest(t, http.MethodGet, "https://api.iot/api/v1/devices", "")
	replay := r.Clone(t.Context())
	_, err := e.verifier.Verify(t.Context(), r)
	require.NoError(t, err)
	_, err = e.verifier.Verify(t.Context(), replay)
	require.ErrorIs(t, err, ErrNonceReplayed)

	// 时间窗：签名后 5 分钟内有效，超过则过期
	late := e.signedRequest(t, http.MethodGet, "https://api.iot/api/v1/devices", "")
	e.clk.Advance(5*time.Minute + time.Second)
	_, err = e.verifier.Verify(t.Context(), late)
	require.ErrorIs(t, err, ErrSignatureExpired)

	// 客户端时钟超前
	ahead := e.signedRequest(t, http.MethodGet, "https://api.iot/api/v1/devices", "")
	e2 := newAKSKEnv(t)
	e2.clk.Set(e.clk.Now().Add(-6 * time.Minute))
	_, err = e2.verifier.Verify(t.Context(), ahead)
	require.ErrorIs(t, err, ErrSignatureExpired)
}

func TestAKSKPostSignatureCheck(t *testing.T) {
	t.Parallel()
	e := newAKSKEnv(t)
	denied := errorx.PermissionDenied("APP_IP_DENIED", "来源 IP 不在白名单内")
	var calls []string
	deny := true
	v, err := NewAKSKVerifier(DefaultAKSKConfig(), staticSecrets{testAK: testSK}, e.nonces, e.clk,
		WithPostSignatureCheck(func(_ context.Context, r *http.Request, ak string) error {
			b, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			calls = append(calls, ak+":"+string(b))
			if deny {
				return denied
			}
			return nil
		}))
	require.NoError(t, err)

	r := e.signedRequest(t, http.MethodPost, "https://api.iot/api/v1/devices", `{"a":1}`)
	retry := r.Clone(t.Context())
	retry.Body = io.NopCloser(strings.NewReader(`{"a":1}`))
	_, err = v.Verify(t.Context(), r)
	require.ErrorIs(t, err, denied, "检查失败的错误原样返回")
	assert.Equal(t, []string{testAK + `:{"a":1}`}, calls, "签名通过后调用，请求体可读")

	// 检查失败不占用 nonce：同一请求在检查通过后仍可使用。
	deny = false
	ak, err := v.Verify(t.Context(), retry)
	require.NoError(t, err)
	assert.Equal(t, testAK, ak)

	// 签名不匹配时不调用检查。
	bad := e.signedRequest(t, http.MethodGet, "https://api.iot/api/v1/devices", "")
	bad.Header.Set(HeaderSignature, strings.Repeat("0", 64))
	_, err = v.Verify(t.Context(), bad)
	require.ErrorIs(t, err, ErrSignatureInvalid)
	assert.Len(t, calls, 2)
}

func TestAKSKTamper(t *testing.T) {
	t.Parallel()
	e := newAKSKEnv(t)
	const target = "https://api.iot/api/v1/devices?a=1"
	tests := []struct {
		name   string
		mutate func(r *http.Request)
		want   error
	}{
		{name: "method", mutate: func(r *http.Request) { r.Method = http.MethodPut }, want: ErrSignatureInvalid},
		{name: "path", mutate: func(r *http.Request) { r.URL.Path = "/api/v1/products" }, want: ErrSignatureInvalid},
		{name: "query", mutate: func(r *http.Request) { r.URL.RawQuery = "a=2" }, want: ErrSignatureInvalid},
		{name: "host", mutate: func(r *http.Request) { r.Host = "evil" }, want: ErrSignatureInvalid},
		{
			name: "content_type", mutate: func(r *http.Request) { r.Header.Set("Content-Type", "text/plain") },
			want: ErrSignatureInvalid,
		},
		{
			name: "body", mutate: func(r *http.Request) { r.Body = io.NopCloser(strings.NewReader(`{"x":2}`)) },
			want: ErrSignatureInvalid,
		},
		{
			name: "nonce", mutate: func(r *http.Request) { r.Header.Set(HeaderNonce, "abcdefghijklmnopqrst") },
			want: ErrSignatureInvalid,
		},
		{name: "timestamp", mutate: func(r *http.Request) {
			ts, _ := strconv.ParseInt(r.Header.Get(HeaderTimestamp), 10, 64)
			r.Header.Set(HeaderTimestamp, strconv.FormatInt(ts-1, 10)) // 仍在时间窗内，但时间戳参与签名
		}, want: ErrSignatureInvalid},
		{
			name: "timestamp_far", mutate: func(r *http.Request) { r.Header.Set(HeaderTimestamp, "1000") },
			want: ErrSignatureExpired,
		},
		{
			name: "signature", mutate: func(r *http.Request) { r.Header.Set(HeaderSignature, strings.Repeat("0", 64)) },
			want: ErrSignatureInvalid,
		},
		{
			name: "unknown_ak", mutate: func(r *http.Request) { r.Header.Set(HeaderAccessKey, "AKOTHER001") },
			want: ErrSignatureInvalid,
		},
		{
			name: "version", mutate: func(r *http.Request) { r.Header.Set(HeaderSignatureVersion, "v2") },
			want: ErrSignatureInvalid,
		},
		{
			name: "missing_signature", mutate: func(r *http.Request) { r.Header.Del(HeaderSignature) },
			want: ErrSignatureInvalid,
		},
		{
			name: "short_nonce", mutate: func(r *http.Request) { r.Header.Set(HeaderNonce, "short") },
			want: ErrSignatureInvalid,
		},
		{
			name: "bad_ak", mutate: func(r *http.Request) { r.Header.Set(HeaderAccessKey, "a:b") },
			want: ErrSignatureInvalid,
		},
		{
			name: "bad_timestamp", mutate: func(r *http.Request) { r.Header.Set(HeaderTimestamp, "abc") },
			want: ErrSignatureInvalid,
		},
		{
			name: "bad_query_escape", mutate: func(r *http.Request) { r.URL.RawQuery = "a=%zz" },
			want: ErrSignatureInvalid,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := e.signedRequest(t, http.MethodPost, target, `{"x":1}`)
			tt.mutate(r)
			_, err := e.verifier.Verify(t.Context(), r)
			assert.ErrorIs(t, err, tt.want)
			assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
		})
	}
}

func TestAKSKVerifierInfraErrors(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	nonces, err := NewMemoryNonceStore(clk, 1)
	require.NoError(t, err)
	cfg := DefaultAKSKConfig()
	cfg.MaxBodyBytes = 8
	v, err := NewAKSKVerifier(cfg, staticSecrets{testAK: testSK, "AKBROKEN01": ""}, nonces, clk)
	require.NoError(t, err)
	e := akskEnv{clk: clk}
	e.signer, err = NewAKSKSigner(testAK, []byte(testSK), clk)
	require.NoError(t, err)

	_, err = v.Verify(t.Context(), e.signedRequest(t, http.MethodPost, "https://api/x", "0123456789"))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "请求体超限")

	broken, err := NewAKSKSigner("AKBROKEN01", []byte("x"), clk)
	require.NoError(t, err)
	e.signer = broken
	_, err = v.Verify(t.Context(), e.signedRequest(t, http.MethodGet, "https://api/x", ""))
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrSignatureInvalid, "基础设施错误不伪装成签名错误")

	e.signer, err = NewAKSKSigner(testAK, []byte(testSK), clk)
	require.NoError(t, err)
	_, err = v.Verify(t.Context(), e.signedRequest(t, http.MethodGet, "https://api/x", ""))
	require.NoError(t, err)
	_, err = v.Verify(t.Context(), e.signedRequest(t, http.MethodGet, "https://api/x", ""))
	require.ErrorIs(t, err, ErrNonceStoreFull, "nonce 存储已满时拒绝")
}

func TestAKSKConstructorValidation(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	nonces, err := NewMemoryNonceStore(clk, 1)
	require.NoError(t, err)
	_, err = NewAKSKSigner("bad key", []byte("x"), clk)
	require.Error(t, err)
	_, err = NewAKSKSigner(testAK, nil, clk)
	require.Error(t, err)
	_, err = NewAKSKVerifier(AKSKConfig{}, staticSecrets{}, nonces, clk)
	require.Error(t, err)
	_, err = NewAKSKVerifier(DefaultAKSKConfig(), nil, nonces, clk)
	require.Error(t, err)
}

func TestCanonicalRequestGolden(t *testing.T) {
	t.Parallel()
	in := SigningInput{
		Method: "post", Path: "/api/v1/devices/设备 1:invoke", RawQuery: "b=2&a=x+y&a=%2F&empty=&&c",
		Host: "API.iot.example.com:8443", ContentType: "application/json", Timestamp: "1794124800",
		Nonce: "abcdefghijklmnop", BodySHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	}
	cr, err := in.CanonicalRequest()
	require.NoError(t, err)
	want := "POST\n" +
		"/api/v1/devices/%E8%AE%BE%E5%A4%87%201%3Ainvoke\n" +
		"a=%2F&a=x%20y&b=2&c=&empty=\n" +
		"content-type:application/json\n" +
		"host:api.iot.example.com:8443\n" +
		"x-iot-nonce:abcdefghijklmnop\n" +
		"x-iot-timestamp:1794124800\n" +
		"\n" +
		"content-type;host;x-iot-nonce;x-iot-timestamp\n" +
		"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	assert.Equal(t, want, cr)

	sts, err := in.StringToSign()
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(sts, "IOT-HMAC-SHA256\n1794124800\nabcdefghijklmnop\n"))
	sig, err := in.Sign([]byte(testSK))
	require.NoError(t, err)
	assert.Regexp(t, `^[0-9a-f]{64}$`, sig)

	in.RawQuery = "%zz"
	_, err = in.Sign([]byte(testSK))
	require.Error(t, err)
	_, err = SigningInput{RawQuery: "a=%zz"}.StringToSign()
	require.Error(t, err)
	assert.Equal(t, "/", canonicalPath(""))
}
