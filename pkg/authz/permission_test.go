package authz

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		code    string
		want    Permission
		wantErr bool
	}{
		{name: "basic", code: "device:device:read", want: Permission{"device", "device", "read"}},
		{name: "camel", code: "device:deviceGroup:resetSecret", want: Permission{"device", "deviceGroup", "resetSecret"}},
		{name: "dash_underscore", code: "a-b:c_d:e1", want: Permission{"a-b", "c_d", "e1"}},
		{name: "empty", code: "", wantErr: true},
		{name: "two_segments", code: "device:read", wantErr: true},
		{name: "four_segments", code: "a:b:c:d", wantErr: true},
		{name: "empty_segment", code: "device::read", wantErr: true},
		{name: "wildcard", code: "device:*:read", wantErr: true},
		{name: "star_only", code: "*", wantErr: true},
		{name: "bad_char", code: "device:dev ice:read", wantErr: true},
		{name: "unicode", code: "设备:device:read", wantErr: true},
		{name: "partial_wildcard", code: "device:dev*:read", wantErr: true},
		{name: "too_long", code: strings.Repeat("a", 200) + ":b:" + strings.Repeat("c", 60), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := Parse(tt.code)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrInvalidPermission)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.code, got.String())
		})
	}
}

func TestPatternMatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		pattern string
		code    string
		want    bool
	}{
		{"*", "device:device:read", true},
		{"*:*:*", "iam:user:delete", true},
		{"device:*:read", "device:deviceGroup:read", true},
		{"device:*:read", "device:device:update", false},
		{"device:*:read", "product:product:read", false},
		{"device:device:*", "device:device:resetSecret", true},
		{"*:*:read", "ota:job:read", true},
		{"*:*:read", "ota:job:create", false},
		{"device:device:read", "device:device:read", true},
		{"device:device:read", "device:device:reads", false},
		{"device:device:read", "Device:device:read", false},
	}
	for _, tt := range tests {
		t.Run(tt.pattern+"_"+tt.code, func(t *testing.T) {
			t.Parallel()
			p, err := ParsePattern(tt.pattern)
			require.NoError(t, err)
			perm, err := Parse(tt.code)
			require.NoError(t, err)
			assert.Equal(t, tt.want, p.Match(perm))
			s := MustNewSet(tt.pattern)
			assert.Equal(t, tt.want, s.Allows(perm))
			assert.Equal(t, tt.want, s.AllowsCode(tt.code))
		})
	}
}

func TestParsePatternErrors(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"", "**", "device", "device:*", "device:*:read:x", "dev*:a:b", ":a:b"} {
		_, err := ParsePattern(s)
		assert.ErrorIs(t, err, ErrInvalidPermission, s)
	}
	p, err := ParsePattern("*")
	require.NoError(t, err)
	assert.Equal(t, "*", p.String())
	p, err = ParsePattern("device:*:read")
	require.NoError(t, err)
	assert.Equal(t, "device:*:read", p.String())
}

func TestSet(t *testing.T) {
	t.Parallel()
	s, err := NewSet("device:device:read", " device:device:read ", "ota:*:read", "ota:*:read", "iam:*:*")
	require.NoError(t, err)
	assert.Equal(t, 3, s.Len(), "重复模式去重、首尾空白忽略")
	assert.True(t, s.AllowsCode("device:device:read"))
	assert.False(t, s.AllowsCode("device:device:update"))
	assert.True(t, s.AllowsCode("ota:job:read"))
	assert.True(t, s.AllowsCode("iam:role:delete"))
	assert.False(t, s.AllowsCode("not-a-code"), "非法权限码一律不授予")

	_, err = NewSet("device:device:read", "bad")
	assert.ErrorIs(t, err, ErrInvalidPermission, "任一模式非法即失败")

	var nilSet *Set
	assert.False(t, nilSet.AllowsCode("device:device:read"))
	assert.Equal(t, 0, nilSet.Len())
	assert.False(t, (&Set{}).AllowsCode("device:device:read"), "零值不授予任何权限")

	assert.Panics(t, func() { MustNewSet("bad") })
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{"device:device:read", "*", "device:*:read", "", ":", "::", "a:b:c:d", "a:b:*"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		perm, err := Parse(s)
		if err != nil {
			if !errors.Is(err, ErrInvalidPermission) {
				t.Fatalf("Parse(%q) 返回了非 ErrInvalidPermission 错误: %v", s, err)
			}
		} else {
			// 合法输入往返一致，且被自身模式与 * 匹配。
			if perm.String() != s {
				t.Fatalf("往返不一致: %q -> %q", s, perm.String())
			}
			if !MustNewSet(s, "*").Allows(perm) || !MustNewSet(s).Allows(perm) {
				t.Fatalf("权限码 %q 未被自身模式匹配", s)
			}
		}
		if len(s) > maxCodeLen {
			if _, err := ParsePattern(s); err == nil {
				t.Fatalf("超长模式应被拒绝: %d", len(s))
			}
		}
		if p, err := ParsePattern(s); err == nil {
			again, err := ParsePattern(p.String())
			if err != nil || again != p {
				t.Fatalf("模式往返不一致: %q", s)
			}
		}
	})
}
