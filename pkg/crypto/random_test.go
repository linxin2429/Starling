package crypto

import (
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRandomBytes(t *testing.T) {
	t.Parallel()
	a, b := RandomBytes(32), RandomBytes(32)
	assert.Len(t, a, 32)
	assert.NotEqual(t, a, b, "两次随机结果不应相同")
	assert.Panics(t, func() { RandomBytes(0) })

	tok := RandomToken(24)
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	require.NoError(t, err)
	assert.Len(t, raw, 24)
}

func TestRandomBase62(t *testing.T) {
	t.Parallel()
	const n, rounds = 11, 2000
	seen := map[string]bool{}
	counts := map[rune]int{}
	for range rounds {
		s := RandomBase62(n)
		require.Len(t, s, n)
		assert.False(t, seen[s], "随机串重复")
		seen[s] = true
		for _, r := range s {
			counts[r]++
		}
	}
	assert.Len(t, counts, 62, "字母表中的每个字符都会出现")
	for r, c := range counts {
		assert.True(t, strings.ContainsRune(Base62Alphabet, r))
		assert.InDelta(t, rounds*n/62, c, 200, "分布近似均匀：%c", r)
	}
	assert.Empty(t, RandomBase62(0))
	assert.Len(t, RandomBase62(1000), 1000, "长串需要多轮采样时仍凑足长度")
	assert.Panics(t, func() { RandomBase62(-1) })
}

func TestAppendBase62(t *testing.T) {
	t.Parallel()
	all := make([]byte, 256)
	for i := range all {
		all[i] = byte(i)
	}
	got := appendBase62(nil, all, 1000)
	require.Len(t, got, base62Limit, "≥ 248 的字节全部丢弃")
	assert.Equal(t, strings.Repeat(Base62Alphabet, 4), string(got), "保留的字节按 62 取模，每个字符恰好 4 次")
	assert.Equal(t, "AB", string(appendBase62(nil, []byte{0, 248, 255, 1, 2}, 2)), "达到长度后停止")
	assert.Equal(t, "xA", string(appendBase62([]byte("x"), []byte{62}, 5)), "追加到已有内容之后")
}

func TestEqual(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		a, b string
		want bool
	}{
		{name: "same", a: "secret", b: "secret", want: true},
		{name: "different", a: "secret", b: "secreT", want: false},
		{name: "length", a: "secret", b: "secret1", want: false},
		{name: "empty", a: "", b: "", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, Equal([]byte(tt.a), []byte(tt.b)))
			assert.Equal(t, tt.want, EqualString(tt.a, tt.b))
		})
	}
}

func TestDigests(t *testing.T) {
	t.Parallel()
	// RFC 4231 测试用例 2
	key, data := []byte("Jefe"), []byte("what do ya want for nothing?")
	const want = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
	assert.Equal(t, want, HMACSHA256Hex(key, data))
	assert.Equal(t, want, HMACSHA256Hex(key, data[:4], data[4:]), "分段输入等价于拼接")
	mac, err := hex.DecodeString(want)
	require.NoError(t, err)
	assert.True(t, VerifyHMACSHA256(key, mac, data))
	assert.False(t, VerifyHMACSHA256([]byte("other"), mac, data))
	assert.True(t, VerifyHMACSHA256Hex(key, want, data))
	assert.False(t, VerifyHMACSHA256Hex(key, "zz", data), "非法十六进制")

	assert.Equal(t, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", SHA256Hex(nil))
}
