package data

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestAccessTokenSigner(t *testing.T) {
	t.Parallel()
	sk, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	keys, err := authn.NewKeySet(&sk)
	require.NoError(t, err)
	now := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	cfg := authn.DefaultUserTokenConfig()
	signer, err := NewAccessTokenSigner(cfg, keys, clk, idgen.V7{})
	require.NoError(t, err)
	verifier, err := authn.NewUserTokenVerifier(cfg, keys, clk)
	require.NoError(t, err)

	org1, org2 := idgen.New(), idgen.New()
	c := biz.AccessClaims{
		TenantID: biz.PlatformTenantID, UserID: idgen.New(), SessionID: idgen.New(), Roles: []string{"a", "b"},
		Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{org1, org2}, PermVersion: 7, UserVersion: 3,
		PlatformAdmin: true,
	}
	tok, exp, err := signer.Sign(c)
	require.NoError(t, err)
	assert.True(t, exp.Equal(now.Add(cfg.TTL)), "expiresAt = now + ttl")
	got, err := verifier.Verify(t.Context(), tok)
	require.NoError(t, err)
	assert.Equal(t, c.UserID.String(), got.Subject)
	assert.Equal(t, c.TenantID.String(), got.TenantID)
	assert.Equal(t, c.SessionID.String(), got.SessionID)
	assert.Equal(t, []string{"a", "b"}, got.Roles)
	assert.Equal(t, principal.ScopeOrgAndBelow, got.DataScope)
	assert.Equal(t, []string{org1.String(), org2.String()}, got.OrgIDs)
	assert.Equal(t, int64(7), got.PermVersion)
	assert.Equal(t, int64(3), got.UserVersion)
	assert.Equal(t, []string{"pwd"}, got.AMR)
	assert.True(t, got.PlatformAdmin)
	assert.True(t, got.ExpiresAt.Equal(exp))

	c.PlatformAdmin, c.Orgs = false, nil
	tok, _, err = signer.Sign(c)
	require.NoError(t, err)
	got, err = verifier.Verify(t.Context(), tok)
	require.NoError(t, err)
	assert.False(t, got.PlatformAdmin)
	assert.Empty(t, got.OrgIDs)

	for scope, want := range map[biz.DataScope]principal.DataScope{
		biz.DataScopeAll: principal.ScopeAll, biz.DataScopeDepartment: principal.ScopeOrg,
		biz.DataScopeSelf: principal.ScopeSelf, biz.DataScopeCustom: principal.ScopeCustom,
	} {
		c.Scope = scope
		tok, _, err = signer.Sign(c)
		require.NoError(t, err)
		got, err = verifier.Verify(t.Context(), tok)
		require.NoError(t, err)
		assert.Equal(t, want, got.DataScope)
	}
	c.Scope = biz.DataScopeUnspecified
	_, _, err = signer.Sign(c)
	require.ErrorContains(t, err, "数据范围", "未指定的数据范围拒绝签发")

	c.Scope = biz.DataScopeAll
	c.Orgs = make([]uuid.UUID, authn.MaxOrgIDs+1)
	_, _, err = signer.Sign(c)
	require.Error(t, err, "orgs 超过上限拒绝签发")

	_, err = NewAccessTokenSigner(authn.UserTokenConfig{}, keys, clk, idgen.V7{})
	require.Error(t, err, "配置非法")
}

var (
	refreshKey1 = []byte(strings.Repeat("k", 32))
	refreshKey2 = []byte(strings.Repeat("q", 40))
	refreshSalt = bytes.Repeat([]byte{0xab}, 32)
	refreshTID  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0123456789ab")
	refreshSID  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-abcdef012345")
)

func newRefreshCodec(t testing.TB, active string) *RefreshCodec {
	t.Helper()
	c, err := NewRefreshCodec(active, map[string][]byte{"r1": refreshKey1, "r2": refreshKey2})
	require.NoError(t, err)
	return c
}

func TestRefreshCodecRoundTrip(t *testing.T) {
	t.Parallel()
	c := newRefreshCodec(t, "r1")
	raw, err := c.Encode(refreshTID, refreshSID, 3, refreshSalt)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(raw, "rt1.r1."+idgen.Compact(refreshTID)+"."+idgen.Compact(refreshSID)+".3."), raw)
	assert.Less(t, len(raw), 200)
	again, err := c.Encode(refreshTID, refreshSID, 3, refreshSalt)
	require.NoError(t, err)
	assert.Equal(t, raw, again, "MAC 确定")

	tok, err := c.Decode(raw)
	require.NoError(t, err)
	assert.Equal(t, "r1", tok.KeyID)
	assert.Equal(t, refreshTID, tok.TenantID)
	assert.Equal(t, refreshSID, tok.SessionID)
	assert.Equal(t, int64(3), tok.Generation)
	assert.Len(t, tok.MAC, 32)
	assert.True(t, c.Verify(tok, refreshSalt))
	assert.Equal(t, raw, refreshFormat(tok))

	otherSalt := bytes.Repeat([]byte{0xcd}, 32)
	for name, mutate := range map[string]func(*biz.RefreshToken){
		"租户":     func(x *biz.RefreshToken) { x.TenantID = idgen.New() },
		"会话":     func(x *biz.RefreshToken) { x.SessionID = idgen.New() },
		"代数":     func(x *biz.RefreshToken) { x.Generation++ },
		"kid":    func(x *biz.RefreshToken) { x.KeyID = "r2" },
		"未知 kid": func(x *biz.RefreshToken) { x.KeyID = "zz" },
		"MAC": func(x *biz.RefreshToken) {
			x.MAC = bytes.Clone(x.MAC)
			x.MAC[0] ^= 1
		},
	} {
		x := tok
		mutate(&x)
		assert.False(t, c.Verify(x, refreshSalt), name)
	}
	assert.False(t, c.Verify(tok, otherSalt), "盐")

	_, err = c.Encode(refreshTID, refreshSID, 0, refreshSalt)
	require.Error(t, err, "代数 0")
	_, err = c.Encode(refreshTID, refreshSID, 1, refreshSalt[:31])
	require.Error(t, err, "盐长度")

	salt, err := c.NewSalt()
	require.NoError(t, err)
	assert.Len(t, salt, 32)
	salt2, _ := c.NewSalt()
	assert.NotEqual(t, salt, salt2)
}

// 轮换：旧 kid 签发的令牌在新 active 下仍可校验，新签发一律用 active。
func TestRefreshCodecKeyRotation(t *testing.T) {
	t.Parallel()
	old := newRefreshCodec(t, "r1")
	next := newRefreshCodec(t, "r2")
	raw, err := old.Encode(refreshTID, refreshSID, 1, refreshSalt)
	require.NoError(t, err)
	tok, err := next.Decode(raw)
	require.NoError(t, err)
	assert.True(t, next.Verify(tok, refreshSalt), "旧 kid 可校验")
	fresh, err := next.Encode(refreshTID, refreshSID, 1, refreshSalt)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(fresh, "rt1.r2."), fresh)

	removed, err := NewRefreshCodec("r2", map[string][]byte{"r2": refreshKey2})
	require.NoError(t, err)
	_, err = removed.Decode(raw)
	require.ErrorIs(t, err, biz.ErrRefreshTokenInvalid, "移除后的 kid 不再接受")
}

func TestNewRefreshCodecValidation(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		active string
		keys   map[string][]byte
	}{
		"active 缺失":   {"r9", map[string][]byte{"r1": refreshKey1}},
		"active 为空":   {"", map[string][]byte{"r1": refreshKey1}},
		"kid 含点":      {"r.1", map[string][]byte{"r.1": refreshKey1}},
		"kid 过长":      {strings.Repeat("a", 33), map[string][]byte{strings.Repeat("a", 33): refreshKey1}},
		"kid 非法字符":    {"r1", map[string][]byte{"r1": refreshKey1, "r/2": refreshKey2}},
		"密钥过短":        {"r1", map[string][]byte{"r1": refreshKey1[:31]}},
		"旧 kid 的密钥过短": {"r1", map[string][]byte{"r1": refreshKey1, "r2": []byte("x")}},
	} {
		_, err := NewRefreshCodec(c.active, c.keys)
		require.Error(t, err, name)
	}
	_, err := NewRefreshCodec("A_z-9", map[string][]byte{"A_z-9": refreshKey1})
	require.NoError(t, err)
}

func TestRefreshCodecDecodeRejects(t *testing.T) {
	t.Parallel()
	c := newRefreshCodec(t, "r1")
	raw, err := c.Encode(refreshTID, refreshSID, 12, refreshSalt)
	require.NoError(t, err)
	parts := strings.Split(raw, ".")
	join := func(mutate func(p []string)) string {
		p := append([]string(nil), parts...)
		mutate(p)
		return strings.Join(p, ".")
	}
	// 尾位非零的 base64url：最后一个字符换成同一 6 位组高位相同、低 2 位不同的字符（32 字节 → 43 字符，末字符只用 4 位）。
	mac := parts[5]
	last := strings.IndexByte(refreshBase64URLAlphabet, mac[len(mac)-1])
	require.Equal(t, 0, last&0x3, "规范编码的尾位为零")
	nonCanonical := mac[:len(mac)-1] + string(refreshBase64URLAlphabet[last|1])
	decoded, err := base64.RawURLEncoding.DecodeString(nonCanonical)
	require.NoError(t, err, "标准库默认接受非零尾位，证明需要规范形式校验")
	require.Len(t, decoded, 32)

	cases := map[string]string{
		"空":         "",
		"段数不足":      raw[:strings.LastIndexByte(raw, '.')],
		"段数过多":      raw + ".x",
		"前缀":        join(func(p []string) { p[0] = "rt2" }),
		"kid 未配置":   join(func(p []string) { p[1] = "r9" }),
		"租户段大写":     join(func(p []string) { p[2] = strings.ToUpper(p[2]) }),
		"会话段大写":     join(func(p []string) { p[3] = strings.ToUpper(p[3]) }),
		"租户段非十六进制":  join(func(p []string) { p[2] = "zz" + p[2][2:] }),
		"会话段长度":     join(func(p []string) { p[3] = p[3][1:] }),
		"代数 0":      join(func(p []string) { p[4] = "0" }),
		"代数负数":      join(func(p []string) { p[4] = "-1" }),
		"代数前导零":     join(func(p []string) { p[4] = "012" }),
		"代数正号":      join(func(p []string) { p[4] = "+12" }),
		"代数非数字":     join(func(p []string) { p[4] = "1a" }),
		"代数溢出":      join(func(p []string) { p[4] = "99999999999999999999" }),
		"MAC 非法字符":  join(func(p []string) { p[5] = "!" + p[5][1:] }),
		"MAC 带填充":   join(func(p []string) { p[5] += "=" }),
		"MAC 尾位非零":  join(func(p []string) { p[5] = nonCanonical }),
		"MAC 31 字节": join(func(p []string) { p[5] = base64.RawURLEncoding.EncodeToString(make([]byte, 31)) }),
		"MAC 33 字节": join(func(p []string) { p[5] = base64.RawURLEncoding.EncodeToString(make([]byte, 33)) }),
		"超长":        raw + strings.Repeat("a", 600),
	}
	for name, in := range cases {
		_, err := c.Decode(in)
		require.ErrorIs(t, err, biz.ErrRefreshTokenInvalid, name)
	}
}

const refreshBase64URLAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

// FuzzRefreshDecode：任意输入不 panic；可解码的输入经 refreshFormat 重建后与输入逐字节相同。
func FuzzRefreshDecode(f *testing.F) {
	c := newRefreshCodec(f, "r1")
	raw, err := c.Encode(refreshTID, refreshSID, 1, refreshSalt)
	require.NoError(f, err)
	for _, seed := range []string{raw, strings.ToUpper(raw), "rt1.r2.....", "rt1..", "", "rt1.r1.x.y.+1.z"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		tok, err := c.Decode(in)
		if err != nil {
			require.ErrorIs(t, err, biz.ErrRefreshTokenInvalid)
			return
		}
		assert.Equal(t, in, refreshFormat(tok))
		assert.GreaterOrEqual(t, tok.Generation, int64(1))
		assert.Len(t, tok.MAC, 32)
	})
}
