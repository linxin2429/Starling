package pagination

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

var (
	key1 = bytes.Repeat([]byte{0x11}, 32)
	key2 = bytes.Repeat([]byte{0x22}, 32)
)

func newCodec(t *testing.T, opts ...Option) *Codec {
	t.Helper()
	c, err := NewCodec(key1, opts...)
	require.NoError(t, err)
	return c
}

func TestNormalizePageSize(t *testing.T) {
	tests := []struct {
		in, want int32
		wantErr  bool
	}{
		{0, 20, false}, {1, 1, false}, {500, 500, false}, {501, 500, false}, {-1, 0, true},
	}
	for _, tt := range tests {
		got, err := NormalizePageSize(tt.in)
		if tt.wantErr {
			require.Error(t, err)
			assert.Contains(t, errorx.From(err).Metadata(), fieldPageSize)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, tt.want, got)
	}
}

func TestValidateSkip(t *testing.T) {
	t.Parallel()
	require.NoError(t, ValidateSkip(0))
	require.NoError(t, ValidateSkip(10000))
	for _, bad := range []int32{-1, 10001} {
		err := ValidateSkip(bad)
		require.Error(t, err)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		assert.Contains(t, errorx.From(err).Metadata(), fieldSkip)
	}
}

func TestFilterHash(t *testing.T) {
	t.Parallel()
	a := FilterHash("devices", "t1", "status=online")
	assert.Equal(t, a, FilterHash("devices", "t1", "status=online"))
	assert.NotEqual(t, a, FilterHash("devices", "t2", "status=online"))
	// 长度前缀避免拼接歧义："ab"+"c" 与 "a"+"bc" 不同。
	assert.NotEqual(t, FilterHash("ab", "c"), FilterHash("a", "bc"))
	assert.Len(t, a, 22)
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	t.Parallel()
	c := newCodec(t)
	fh := FilterHash("devices")
	tok, err := c.Encode(Token{Offset: 40, Keyset: []string{"2026-11-08T00:00:00Z", "0190f5a0"}}, fh)
	require.NoError(t, err)
	assert.NotContains(t, tok, "=", "base64url 无填充")
	got, err := c.Decode(tok, fh)
	require.NoError(t, err)
	assert.Equal(t, Token{Offset: 40, Keyset: []string{"2026-11-08T00:00:00Z", "0190f5a0"}, Filter: fh}, got)
}

func TestDecodeRejects(t *testing.T) {
	c := newCodec(t)
	fh := FilterHash("devices")
	valid, err := c.Encode(Token{Offset: 20}, fh)
	require.NoError(t, err)
	raw, err := base64.RawURLEncoding.DecodeString(valid)
	require.NoError(t, err)

	tampered := bytes.Clone(raw)
	tampered[5] ^= 0x01
	other, err := NewCodec(key2)
	require.NoError(t, err)
	foreign, err := other.Encode(Token{Offset: 20}, fh)
	require.NoError(t, err)

	// 用正确密钥签名，但版本号未知 / 载荷不是 JSON / offset 为负。
	resign := func(msg []byte) string {
		return base64.RawURLEncoding.EncodeToString(append(bytes.Clone(msg), sign(key1, msg)...))
	}
	badVersion := bytes.Clone(raw[:len(raw)-32])
	badVersion[0] = 9

	tests := []struct {
		name, token, filter string
	}{
		{"not base64", "%%%", fh},
		{"too short", base64.RawURLEncoding.EncodeToString([]byte("short")), fh},
		{"tampered", base64.RawURLEncoding.EncodeToString(tampered), fh},
		{"foreign key", foreign, fh},
		{"filter changed", valid, FilterHash("devices", "status=online")},
		{"bad version", resign(badVersion), fh},
		{"bad json", resign(append([]byte{tokenVersion}, "{"...)), fh},
		{"negative offset", resign(append([]byte{tokenVersion}, `{"o":-1,"f":"`+fh+`"}`...)), fh},
		{"too long", strings.Repeat("A", maxTokenLen+1), fh},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := c.Decode(tt.token, tt.filter)
			require.ErrorIs(t, err, ErrInvalidPageToken)
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			assert.Contains(t, errorx.From(err).Metadata(), fieldPageToken)
		})
	}
}

func TestKeyRotation(t *testing.T) {
	t.Parallel()
	oldCodec, err := NewCodec(key1)
	require.NoError(t, err)
	tok, err := oldCodec.Encode(Token{Offset: 10}, "f")
	require.NoError(t, err)
	rotated, err := NewCodec(key2, WithPreviousKeys(key1))
	require.NoError(t, err)
	got, err := rotated.Decode(tok, "f")
	require.NoError(t, err, "轮换后旧令牌仍可校验")
	assert.Equal(t, int64(10), got.Offset)
	newTok, err := rotated.Encode(Token{Offset: 10}, "f")
	require.NoError(t, err)
	_, err = oldCodec.Decode(newTok, "f")
	require.ErrorIs(t, err, ErrInvalidPageToken, "新令牌使用新密钥签名")
}

func TestNewCodecValidation(t *testing.T) {
	t.Parallel()
	_, err := NewCodec([]byte("short"))
	require.ErrorContains(t, err, "长度不足")
	_, err = NewCodec(key1, WithPreviousKeys([]byte("short")))
	require.ErrorContains(t, err, "第 1 个签名密钥")
	_, err = NewCodec(key1, WithMaxOffset(0))
	require.ErrorContains(t, err, "max_offset")
	for _, limits := range [][2]int32{{0, 10}, {-1, 10}, {20, 10}} {
		_, err = NewCodec(key1, WithPageSizeLimits(limits[0], limits[1]))
		require.ErrorContains(t, err, "页大小", "%v", limits)
	}
}

func TestResolvePageSizeLimits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		def, max int32
		in, want int32
	}{
		{"default_codec_zero", 0, 0, 0, 20},
		{"default_codec_cap", 0, 0, 1000, 500},
		{"targets_zero", 1000, 1000, 0, 1000},
		{"targets_max_not_truncated", 1000, 1000, 1000, 1000},
		{"targets_over_max", 1000, 1000, 1001, 1000},
		{"targets_small", 1000, 1000, 7, 7},
		{"custom", 50, 200, 0, 50},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var opts []Option
			if tt.def > 0 {
				opts = append(opts, WithPageSizeLimits(tt.def, tt.max))
			}
			pos, err := newCodec(t, opts...).Resolve(Request{PageSize: tt.in}, "f")
			require.NoError(t, err)
			assert.Equal(t, tt.want, pos.PageSize)
		})
	}

	_, err := newCodec(t, WithPageSizeLimits(1000, 1000)).Resolve(Request{PageSize: -1}, "f")
	assert.Contains(t, errorx.From(err).Metadata(), fieldPageSize)
}

func TestEncodeNegativeOffset(t *testing.T) {
	t.Parallel()
	_, err := newCodec(t).Encode(Token{Offset: -1}, "f")
	require.Error(t, err)
}

func TestResolveAndNextOffset(t *testing.T) {
	t.Parallel()
	c := newCodec(t)
	fh := FilterHash("devices", "t1")
	pos, err := c.Resolve(Request{}, fh)
	require.NoError(t, err)
	assert.Equal(t, Position{PageSize: 20}, pos)
	assert.Equal(t, int32(21), pos.FetchSize())

	// 第一页取回 21 条：还有下一页。
	next, err := c.NextOffset(pos, 21, fh)
	require.NoError(t, err)
	require.NotEmpty(t, next)
	assert.Len(t, Trim(pos, make([]int, 21)), 20)
	assert.Len(t, Trim(pos, make([]int, 3)), 3)

	pos, err = c.Resolve(Request{PageSize: 1000, PageToken: next, Skip: 5}, fh)
	require.NoError(t, err)
	assert.Equal(t, Position{PageSize: 500, Offset: 25}, pos, "skip 在令牌位置之后继续跳过")

	last, err := c.NextOffset(pos, 10, fh)
	require.NoError(t, err)
	assert.Empty(t, last, "没有更多数据时令牌为空")
}

func TestResolveErrors(t *testing.T) {
	t.Parallel()
	c := newCodec(t, WithMaxOffset(100))
	_, err := c.Resolve(Request{PageSize: -1}, "f")
	require.Error(t, err)
	_, err = c.Resolve(Request{Skip: -1}, "f")
	require.Error(t, err)
	_, err = c.Resolve(Request{PageToken: "garbage"}, "f")
	require.ErrorIs(t, err, ErrInvalidPageToken)

	deep, err := c.Encode(Token{Offset: 100}, "f")
	require.NoError(t, err)
	_, err = c.Resolve(Request{PageToken: deep}, "f")
	require.NoError(t, err)
	tooDeep, err := c.Encode(Token{Offset: 101}, "f")
	require.NoError(t, err)

	// 偏移超限时 metadata 指向导致超限的字段。
	tests := []struct {
		name      string
		req       Request
		wantField string
	}{
		{name: "skip only", req: Request{Skip: 101}, wantField: fieldSkip},
		{name: "token plus skip", req: Request{PageToken: deep, Skip: 1}, wantField: fieldSkip},
		{name: "token itself", req: Request{PageToken: tooDeep}, wantField: fieldPageToken},
		{name: "token itself with skip", req: Request{PageToken: tooDeep, Skip: 1}, wantField: fieldPageToken},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := c.Resolve(tt.req, "f")
			require.ErrorContains(t, err, "分页偏移过深")
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			md := errorx.From(err).Metadata()
			assert.Contains(t, md, tt.wantField)
			assert.Len(t, md, 1)
		})
	}
}

func TestNextOffsetMaxOffset(t *testing.T) {
	t.Parallel()
	c := newCodec(t, WithMaxOffset(100))
	// 下一页偏移恰好等于上限：仍签发令牌，且能被 Resolve 接受。
	next, err := c.NextOffset(Position{PageSize: 20, Offset: 80}, 21, "f")
	require.NoError(t, err)
	pos, err := c.Resolve(Request{PageSize: 20, PageToken: next}, "f")
	require.NoError(t, err)
	assert.Equal(t, int64(100), pos.Offset)

	// 下一页偏移超过上限：不签发必然被拒绝的令牌。
	_, err = c.NextOffset(pos, 21, "f")
	require.ErrorContains(t, err, "分页偏移过深")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	assert.Contains(t, errorx.From(err).Metadata(), fieldPageToken)

	// 没有更多数据时不受上限影响。
	last, err := c.NextOffset(pos, 5, "f")
	require.NoError(t, err)
	assert.Empty(t, last)
}

func TestNextKeyset(t *testing.T) {
	t.Parallel()
	c := newCodec(t)
	tok, err := c.NextKeyset(false, []string{"x"}, "f")
	require.NoError(t, err)
	assert.Empty(t, tok)
	_, err = c.NextKeyset(true, nil, "f")
	require.Error(t, err)
	tok, err = c.NextKeyset(true, []string{"2026-11-08T00:00:00Z", "id-1"}, "f")
	require.NoError(t, err)
	pos, err := c.Resolve(Request{PageToken: tok, PageSize: 50}, "f")
	require.NoError(t, err)
	assert.Equal(t, Position{PageSize: 50, Keyset: []string{"2026-11-08T00:00:00Z", "id-1"}}, pos)
	assert.True(t, pos.HasMore(51))
	assert.False(t, pos.HasMore(50))
}
