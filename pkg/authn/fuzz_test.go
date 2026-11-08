package authn

import (
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// canonicalQueryRe 是规范查询串允许的字符集：非保留字符、百分号编码、= 与 &。
var canonicalQueryRe = regexp.MustCompile(`^([A-Za-z0-9._~-]|%[0-9A-F]{2}|=|&)*$`)

// FuzzCanonicalQuery：非法编码返回错误；规范化结果是不动点，且与参数顺序无关。
func FuzzCanonicalQuery(f *testing.F) {
	for _, seed := range []string{
		"", "a=1&b=2", "b=2&a=1", "a=1&a=0", "k", "k=", "=v", "a=%20&b=+", "a=%zz", "%", "a=1&&b=2",
		"x=%E4%B8%AD%E6%96%87&y=~._-", "a=b=c", "a;b=1",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		out, err := canonicalQuery(raw)
		if err != nil {
			_, cerr := SigningInput{RawQuery: raw}.CanonicalRequest()
			require.Error(t, cerr, "规范请求与查询串校验结果一致")
			return
		}
		require.Regexp(t, canonicalQueryRe, out)
		again, err := canonicalQuery(out)
		require.NoError(t, err)
		require.Equal(t, out, again, "规范查询串是不动点")

		parts := strings.Split(raw, "&")
		slices.Reverse(parts)
		reordered, err := canonicalQuery(strings.Join(parts, "&"))
		require.NoError(t, err)
		require.Equal(t, out, reordered, "与参数顺序无关")
	})
}

// FuzzAKSKSignVerify：任意可构造的请求，签名后都能通过校验，重放被拒绝；查询串非法时签名失败。
func FuzzAKSKSignVerify(f *testing.F) {
	f.Add("GET", "/api/v1/devices", "page_size=10&filter=a%20b", "", "")
	f.Add("POST", "/api/v1/devices:batchCreate", "", "application/json", `{"a":1}`)
	f.Add("PUT", "/中文/路径 空格", "a=%zz", "text/plain", "x")
	f.Add("DELETE", "", "k&k=&=v", " application/json ", "")
	f.Fuzz(func(t *testing.T, method, path, rawQuery, contentType, body string) {
		e := newAKSKEnv(t)
		u := &url.URL{Scheme: "http", Host: "api.example.com", Path: path, RawQuery: rawQuery}
		build := func() *http.Request {
			r, err := http.NewRequestWithContext(t.Context(), method, u.String(), strings.NewReader(body))
			if err != nil {
				return nil
			}
			r.URL.Path, r.URL.RawQuery = path, rawQuery // 绕开 String/Parse 的转换，直接使用模糊输入
			if contentType != "" {
				r.Header.Set("Content-Type", contentType)
			}
			return r
		}
		out := build()
		if out == nil {
			return // 方法或 URL 无法构造请求
		}
		if err := e.signer.Sign(out); err != nil {
			_, qerr := canonicalQuery(rawQuery)
			require.Error(t, qerr, "只有查询串非法时签名才会失败: %v", err)
			return
		}
		in := build()
		in.Header = out.Header.Clone()
		ak, err := e.verifier.Verify(t.Context(), in)
		require.NoError(t, err)
		require.Equal(t, testAK, ak)

		replay := build()
		replay.Header = out.Header.Clone()
		_, err = e.verifier.Verify(t.Context(), replay)
		require.ErrorIs(t, err, ErrNonceReplayed)
	})
}

// FuzzAKSKVerifyHeaders：攻击者控制的签名头与查询串不得导致 panic，且必须被拒绝。
func FuzzAKSKVerifyHeaders(f *testing.F) {
	f.Add(testAK, "1794124800", "nonce-0123456789ab", strings.Repeat("a", 64), "1", "a=1")
	f.Add("", "", "", "", "", "")
	f.Add("AKBROKEN01", "1794124800", "nonce-0123456789ab", strings.Repeat("0", 64), "1", "%zz")
	f.Add(testAK, "-9223372036854775808", "n", "G", "2", "")
	f.Fuzz(func(t *testing.T, ak, ts, nonce, sig, version, rawQuery string) {
		e := newAKSKEnv(t)
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://api.example.com/x", http.NoBody)
		require.NoError(t, err)
		r.URL.RawQuery = rawQuery
		r.Header.Set(HeaderAccessKey, ak)
		r.Header.Set(HeaderTimestamp, ts)
		r.Header.Set(HeaderNonce, nonce)
		r.Header.Set(HeaderSignature, sig)
		r.Header.Set(HeaderSignatureVersion, version)
		_, err = e.verifier.Verify(t.Context(), r)
		require.Error(t, err, "伪造签名必须被拒绝")
		assert.Zero(t, e.nonces.Len(), "签名未通过时不占用 nonce")
	})
}

// FuzzJWKSPublicKeys：任意 JWKS 文档不得 panic；解析出的公钥长度正确、kid 非空且唯一，并能往返。
func FuzzJWKSPublicKeys(f *testing.F) {
	k, err := GenerateSigningKey()
	require.NoError(f, err)
	ks, err := NewKeySet(&k)
	require.NoError(f, err)
	good, err := json.Marshal(ks.JWKS())
	require.NoError(f, err)
	for _, seed := range []string{
		string(good),
		`{"keys":[]}`,
		`{"keys":[{"kty":"OKP","crv":"Ed25519","x":"AA","kid":"a"}]}`,
		`{"keys":[{"kty":"RSA","kid":"r"}]}`,
		`{"keys":null}`,
		`[]`,
		`{`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var set JWKS
		if json.Unmarshal(data, &set) != nil {
			return
		}
		pubs, err := set.PublicKeys()
		if err != nil {
			return
		}
		seen := map[string]bool{}
		for _, p := range pubs {
			require.NotEmpty(t, p.ID)
			require.Len(t, p.Key, 32)
			require.False(t, seen[p.ID], "kid 唯一")
			seen[p.ID] = true
		}
		if len(pubs) == 0 {
			return
		}
		rt, err := NewKeySet(nil, pubs...)
		require.NoError(t, err)
		again, err := rt.JWKS().PublicKeys()
		require.NoError(t, err)
		require.Equal(t, pubs, again, "JWKS 往返一致")
	})
}
