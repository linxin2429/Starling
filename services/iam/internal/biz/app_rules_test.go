package biz

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

// 应用规则的纯函数测试（同包测试：normalizeAppScopes 等未导出）。

var akTenant = uuid.MustParse("0192f3a4-5b6c-7d8e-9f01-23456789abcd")

func TestAccessKeyIDFormat(t *testing.T) {
	t.Parallel()
	var rnd [16]byte
	for i := range rnd {
		rnd[i] = byte(i)
	}
	ak := FormatAccessKeyID(akTenant, rnd)
	assert.Equal(t, "ak1-0192f3a45b6c7d8e9f0123456789abcd-aaaqeayeaudaocajbifqydiob4", ak)
	assert.Len(t, ak, 63)
	got, ok := ParseAccessKeyID(ak)
	require.True(t, ok)
	assert.Equal(t, akTenant, got)

	var ff [16]byte
	for i := range ff {
		ff[i] = 0xff
	}
	got, ok = ParseAccessKeyID(FormatAccessKeyID(akTenant, ff))
	require.True(t, ok, "随机段全部为 1 位时同样合法")
	assert.Equal(t, akTenant, got)
}

func TestParseAccessKeyIDRejects(t *testing.T) {
	t.Parallel()
	const tenant = "0192f3a45b6c7d8e9f0123456789abcd"
	const random = "aaaqeayeaudaocajbifqydiob4"
	withRandomChar := func(c string) string { return "ak1-" + tenant + "-" + random[:25] + c }
	cases := []struct{ name, s string }{
		{"前缀 ak2-", "ak2-" + tenant + "-" + random},
		{"租户段大写", "ak1-" + strings.ToUpper(tenant) + "-" + random},
		{"租户段 31 位", "ak1-" + tenant[:31] + "-" + random},
		{"租户段 31 位且总长不变", "ak1-" + tenant[:31] + "-" + random + "a"},
		{"租户段非十六进制", "ak1-" + tenant[:31] + "g-" + random},
		{"随机段 25 位", "ak1-" + tenant + "-" + random[:25]},
		{"随机段 27 位", "ak1-" + tenant + "-" + random + "a"},
		{"随机段含 0", withRandomChar("0")},
		{"随机段含 1", withRandomChar("1")},
		{"随机段含 8", withRandomChar("8")},
		{"随机段含 9", withRandomChar("9")},
		{"随机段含大写", withRandomChar("A")},
		{"多余分隔符", "ak1-" + tenant + "--" + random[:25]},
		{"缺少分隔符", "ak1-" + tenant + random + "a"},
		{"空串", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			id, ok := ParseAccessKeyID(c.s)
			assert.False(t, ok, c.s)
			assert.Equal(t, uuid.Nil, id)
		})
	}
}

// 解析成功的 AK 必须是规范格式：总长 63，租户段是解析出的租户 ID 的小写紧凑形式，随机段只含小写 base32 字母表。
func FuzzParseAccessKeyID(f *testing.F) {
	for _, seed := range []string{
		"ak1-0192f3a45b6c7d8e9f0123456789abcd-aaaqeayeaudaocajbifqydiob4", "ak1-", "", "ak1--",
		"ak1-0192F3A45B6C7D8E9F0123456789ABCD-aaaqeayeaudaocajbifqydiob4",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		tid, ok := ParseAccessKeyID(s)
		if !ok {
			require.Equal(t, uuid.Nil, tid)
			return
		}
		require.Len(t, s, accessKeyLen)
		require.Equal(t, accessKeyPrefix+idgen.Compact(tid)+"-", s[:len(s)-accessKeyRandomLen])
		require.Regexp(t, `^[a-z2-7]{26}$`, s[len(s)-accessKeyRandomLen:])
	})
}

func TestParseAppAllowlist(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   []string
		want []string
	}{
		{"IPv4 单个 IP", []string{"192.0.2.1"}, []string{"192.0.2.1/32"}},
		{"IPv6 单个 IP", []string{"2001:db8::1"}, []string{"2001:db8::1/128"}},
		{"IPv4 映射地址", []string{"::ffff:192.0.2.1"}, []string{"192.0.2.1/32"}},
		{"清零主机位", []string{"10.1.2.3/8", "2001:db8::1/32"}, []string{"10.0.0.0/8", "2001:db8::/32"}},
		{
			"去重与排序（地址族 → 前缀长度 → 地址）",
			[]string{"2001:db8::/32", "10.0.0.0/8", "192.0.2.0/24", "10.9.9.9/8", "172.16.0.0/12"},
			[]string{"10.0.0.0/8", "172.16.0.0/12", "192.0.2.0/24", "2001:db8::/32"},
		},
		{"空", nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseAppAllowlist(c.in)
			require.NoError(t, err)
			strs := make([]string, 0, len(got))
			for _, p := range got {
				strs = append(strs, p.String())
			}
			if c.want == nil {
				assert.Empty(t, strs)
				return
			}
			assert.Equal(t, c.want, strs)
		})
	}

	_, err := ParseAppAllowlist([]string{"10.0.0.0/8", "nope"})
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	assert.Equal(t, map[string]string{"field.app.ip_allowlist[1]": "须为 CIDR 或 IP 地址"}, errorx.From(err).Metadata())
}

func TestNormalizeAppScopes(t *testing.T) {
	t.Parallel()
	got, err := normalizeAppScopes([]string{"device:*:read", "a:b:c", "device:*:read", "a:b:*"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a:b:*", "a:b:c", "device:*:read"}, got)

	got, err = normalizeAppScopes(nil)
	require.NoError(t, err)
	assert.Empty(t, got)

	_, err = normalizeAppScopes([]string{"a:b:c", "bad"})
	require.ErrorIs(t, err, ErrPermissionInvalid)
	assert.Equal(t, "PERMISSION_PATTERN_INVALID", errorx.ReasonOf(err))
	assert.Equal(t, "bad", errorx.From(err).Metadata()["permission"])
}

func TestValidateAppRateLimit(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		in    *AppRateLimit
		field string
	}{
		{"nil 合法", nil, ""},
		{"最小值", &AppRateLimit{RPS: 1}, ""},
		{"最大值", &AppRateLimit{RPS: 10000, Burst: 20000}, ""},
		{"rps 为 0", &AppRateLimit{RPS: 0, Burst: 5}, "field.app.rate_limit.requests_per_second"},
		{"rps 为负", &AppRateLimit{RPS: -1}, "field.app.rate_limit.requests_per_second"},
		{"rps 超上限", &AppRateLimit{RPS: 10001}, "field.app.rate_limit.requests_per_second"},
		{"burst 超上限", &AppRateLimit{RPS: 1, Burst: 20001}, "field.app.rate_limit.burst"},
		{"burst 为负", &AppRateLimit{RPS: 1, Burst: -1}, "field.app.rate_limit.burst"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := validateAppRateLimit(c.in)
			if c.field == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			assert.Contains(t, errorx.From(err).Metadata(), c.field)
		})
	}
	assert.Equal(t, "必填",
		errorx.From(validateAppRateLimit(&AppRateLimit{})).Metadata()["field.app.rate_limit.requests_per_second"])
}

func TestValidateAppDisplayName(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateAppDisplayName(" 应用 A "), "非空白即合法，原样存储")
	for _, s := range []string{"", "   ", "\t\n"} {
		err := validateAppDisplayName(s)
		require.Error(t, err, "%q", s)
		assert.Equal(t, "不能为空", errorx.From(err).Metadata()["field.app.display_name"])
	}
}

func TestAccessKeyValid(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *time.Time {
		v := now.Add(d)
		return &v
	}
	cases := []struct {
		name   string
		expire *time.Time
		valid  bool
	}{
		{"长期有效", nil, true},
		{"未来过期", at(time.Second), true},
		{"已过期", at(-time.Second), false},
		{"恰好等于 now 视为已过期", at(0), false},
	}
	for _, c := range cases {
		assert.Equal(t, c.valid, (&AccessKey{ExpireAt: c.expire}).Valid(now), c.name)
	}
}

func TestAppClone(t *testing.T) {
	t.Parallel()
	a := &App{
		ID: uuid.New(), DisplayName: "a", State: AppStateActive, Scopes: []string{"a:b:c"},
		IPAllowlist: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}, RateLimit: &AppRateLimit{RPS: 5, Burst: 10},
		OwnerUserID: uuid.New(), Revision: 3,
	}
	c := a.Clone()
	require.Equal(t, a, c)
	c.Scopes[0] = "x:y:z"
	c.IPAllowlist[0] = netip.MustParsePrefix("192.0.2.0/24")
	c.RateLimit.RPS = 99
	c.DisplayName = "b"
	assert.Equal(t, "a:b:c", a.Scopes[0])
	assert.Equal(t, "10.0.0.0/8", a.IPAllowlist[0].String())
	assert.Equal(t, int32(5), a.RateLimit.RPS)
	assert.Equal(t, "a", a.DisplayName)

	bare := (&App{ID: uuid.New()}).Clone()
	assert.Nil(t, bare.RateLimit)
	assert.Nil(t, bare.Scopes)
	assert.Nil(t, bare.IPAllowlist)
}
