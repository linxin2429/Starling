package authz

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/principal"
)

func TestObserveVersionBounded(t *testing.T) {
	t.Parallel()
	fp := newFakeProvider()
	fp.setVersion(5)
	a := New(fp)
	ctx := t.Context()
	p := user("t1", "viewer")
	p.PermVersion = 5

	// 无基准：只清缓存、不提升版本，旧令牌不会因广播直接被判陈旧。
	assert.False(t, a.ObserveVersionBounded("t1", 6, 10))
	require.NoError(t, a.Authorize(ctx, p, "device:device:read"), "基准由加载建立（版本 5）")
	assert.Equal(t, int64(1), fp.calls.Load())

	// 非法输入与不更大的版本：无操作。
	assert.False(t, a.ObserveVersionBounded("", 9, 10))
	assert.False(t, a.ObserveVersionBounded("t1", 0, 10))
	assert.False(t, a.ObserveVersionBounded("t1", 5, 10))
	require.NoError(t, a.Authorize(ctx, p, "device:device:read"))
	assert.Equal(t, int64(1), fp.calls.Load(), "无操作时缓存仍有效")

	// 跳变超过上限：只清缓存，版本不变，旧令牌仍可用（重新加载一次）。
	assert.False(t, a.ObserveVersionBounded("t1", 5+11, 10))
	require.NoError(t, a.Authorize(ctx, p, "device:device:read"))
	assert.Equal(t, int64(2), fp.calls.Load())

	// 上限内：提升并清缓存，旧令牌被判陈旧。
	assert.True(t, a.ObserveVersionBounded("t1", 5+10, 10))
	require.ErrorIs(t, a.Authorize(ctx, p, "device:device:read"), ErrStalePermission)

	// maxJump ≤ 0 表示不限。
	assert.True(t, a.ObserveVersionBounded("t1", 1_000_000, 0))
}

func TestPatternCovers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		p, q string
		want bool
	}{
		{"*", "*", true},
		{"*", "device:*:read", true},
		{"device:*:*", "device:device:read", true},
		{"device:*:read", "device:*:read", true},
		{"device:*:read", "device:device:read", true},
		{"device:*:read", "device:*:*", false},
		{"device:device:read", "device:*:read", false},
		{"device:device:read", "device:device:read", true},
		{"device:device:read", "device:device:update", false},
		{"iam:user:*", "iam:*:*", false},
		{"*:*:read", "device:*:read", true},
		{"device:*:read", "*:*:read", false},
	}
	for _, tt := range tests {
		p, err := ParsePattern(tt.p)
		require.NoError(t, err)
		q, err := ParsePattern(tt.q)
		require.NoError(t, err)
		assert.Equal(t, tt.want, p.Covers(q), "%s covers %s", tt.p, tt.q)
	}
}

func TestSetCoversPattern(t *testing.T) {
	t.Parallel()
	s := MustNewSet("iam:user:read", "iam:user:create", "device:*:read", "product:*:*")
	tests := []struct {
		q    string
		want bool
	}{
		{"iam:user:read", true},
		{"iam:user:*", false}, // 两个精确模式的并集不覆盖通配
		{"device:device:read", true},
		{"device:*:read", true},
		{"device:*:*", false},
		{"product:product:update", true},
		{"product:*:read", true},
		{"*", false},
	}
	for _, tt := range tests {
		q, err := ParsePattern(tt.q)
		require.NoError(t, err)
		assert.Equal(t, tt.want, s.CoversPattern(q), tt.q)
	}
	var nilSet *Set
	q, _ := ParsePattern("a:b:c")
	assert.False(t, nilSet.CoversPattern(q))
	assert.Nil(t, nilSet.Patterns())

	assert.True(t, s.CoversSet(MustNewSet("iam:user:read", "device:device:read", "product:*:read")))
	assert.False(t, s.CoversSet(MustNewSet("iam:user:read", "iam:role:read")))
	assert.True(t, s.CoversSet(nil))
	assert.True(t, MustNewSet("*").CoversSet(s))

	got := make([]string, 0, s.Len())
	for _, p := range s.Patterns() {
		got = append(got, p.String())
	}
	assert.Equal(t, []string{"iam:user:create", "iam:user:read", "device:*:read", "product:*:*"}, got)
}

func TestCreatedBy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		p    *principal.Principal
		want string
	}{
		{nil, ""},
		{&principal.Principal{Type: principal.TypeUser}, ""},
		{&principal.Principal{Type: principal.TypeUser, ID: "u1"}, "user:u1"},
		{&principal.Principal{Type: principal.TypeApp, ID: "a1"}, "app:a1"},
		{&principal.Principal{Type: principal.TypeService, ID: "device"}, "system:device"},
		{&principal.Principal{Type: principal.TypeDevice, ID: "d1"}, "device:d1"},
		{&principal.Principal{Type: principal.TypeUnspecified, ID: "x"}, ""},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, CreatedBy(tt.p))
	}
	f, err := NewScopeFilter(&principal.Principal{
		Type: principal.TypeApp, ID: "a1", TenantID: "t1", DataScope: principal.ScopeSelf,
	})
	require.NoError(t, err)
	assert.True(t, f.Allows(Resource{TenantID: "t1", CreatorID: "app:a1"}))
	assert.False(t, f.Allows(Resource{TenantID: "t1", CreatorID: "user:a1"}), "不同主体类型的同名 ID 不可见")
}
