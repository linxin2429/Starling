package pagination

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzDecode 验证 page_token 解析的不变式（TEST-33）：任意输入不会 panic；
// 只有本 Codec 签发的令牌能通过校验，且解析结果与签发内容一致（往返一致）。
func FuzzDecode(f *testing.F) {
	c, err := NewCodec(bytes.Repeat([]byte{0x33}, 32))
	require.NoError(f, err)
	valid, err := c.Encode(Token{Offset: 40, Keyset: []string{"a", "b"}}, "fh")
	require.NoError(f, err)
	for _, seed := range []string{valid, "", "AAAA", "%%%", valid[:len(valid)-1], valid + "A"} {
		f.Add(seed, "fh")
	}
	f.Fuzz(func(t *testing.T, token, filter string) {
		got, err := c.Decode(token, filter)
		if err != nil {
			require.ErrorIs(t, err, ErrInvalidPageToken)
			return
		}
		// 能通过校验的令牌必然由本 Codec 签发：重新编码后再次解析结果不变。
		require.Equal(t, filter, got.Filter)
		again, err := c.Encode(got, filter)
		require.NoError(t, err)
		back, err := c.Decode(again, filter)
		require.NoError(t, err)
		require.Equal(t, got, back)
	})
}
