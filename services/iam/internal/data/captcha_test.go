package data

import (
	"bytes"
	"encoding/hex"
	"image/png"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCaptchaFactory(t *testing.T) {
	t.Parallel()
	f := NewCaptchaFactory()
	a, err := f.New()
	require.NoError(t, err)
	b, err := f.New()
	require.NoError(t, err)

	for _, c := range []struct {
		id, answer, contentType string
		image                   []byte
	}{{a.ID, a.Answer, a.ContentType, a.Image}, {b.ID, b.Answer, b.ContentType, b.Image}} {
		assert.Equal(t, "image/png", c.contentType)
		img, err := png.Decode(bytes.NewReader(c.image))
		require.NoError(t, err)
		assert.Equal(t, 160, img.Bounds().Dx())
		assert.Equal(t, 60, img.Bounds().Dy())
		assert.Len(t, c.answer, 5)
		for _, r := range c.answer {
			assert.True(t, strings.ContainsRune(captchaAlphabet, r), "字符 %q 在字母表内", r)
		}
		assert.Len(t, c.id, 32)
		_, err = hex.DecodeString(c.id)
		require.NoError(t, err, "ID 为十六进制")
		assert.Equal(t, strings.ToLower(c.id), c.id)
	}
	assert.NotEqual(t, a.ID, b.ID)
	assert.NotEqual(t, a.Image, b.Image)
	// 答案空间为 31^5，两次相同的概率约 3.5e-8；为避免偶发失败，相同时再生成一次。
	if a.Answer == b.Answer {
		c, err := f.New()
		require.NoError(t, err)
		assert.NotEqual(t, a.Answer, c.Answer)
	}
	assert.NotContains(t, captchaAlphabet, "I")
	assert.NotContains(t, captchaAlphabet, "L")
	assert.NotContains(t, captchaAlphabet, "O")
	assert.NotContains(t, captchaAlphabet, "0")
	assert.NotContains(t, captchaAlphabet, "1")
}

func TestCaptchaIntnUniformRange(t *testing.T) {
	t.Parallel()
	seen := map[int]bool{}
	for range 2000 {
		v := captchaIntn(7)
		require.GreaterOrEqual(t, v, 0)
		require.Less(t, v, 7)
		seen[v] = true
	}
	assert.Len(t, seen, 7, "每个取值都会出现")
	assert.Equal(t, 0, captchaIntn(1))
}
