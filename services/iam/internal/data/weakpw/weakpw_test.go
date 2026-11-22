package weakpw

import (
	"bytes"
	"compress/gzip"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad(t *testing.T) {
	t.Parallel()
	l, err := Load()
	require.NoError(t, err)
	assert.Equal(t, 38451, l.Len(), "条目数与 SOURCE.md 登记一致")
	for _, pw := range []string{"password", "12345678", "qwertyuiop", "PassWord", "IloveYou1"} {
		assert.True(t, l.IsWeak(pw), pw)
	}
	for _, pw := range []string{"Correct-Horse-42-Battery", "123456", " password", ""} {
		assert.False(t, l.IsWeak(pw), pw)
	}
	for w := range l.set {
		n := utf8.RuneCountInString(w)
		require.True(t, n >= 8 && n <= 128, "只保留策略允许的长度：%q", w)
	}
}

func gz(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write([]byte(s))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestParse(t *testing.T) {
	t.Parallel()
	l, err := parse(gz(t, "Alpha123\n\n  beta4567  \nalpha123\n"))
	require.NoError(t, err)
	assert.Equal(t, 2, l.Len(), "去空行、去首尾空白、按小写去重")
	assert.True(t, l.IsWeak("ALPHA123"))
	assert.True(t, l.IsWeak("beta4567"))

	_, err = parse([]byte("not gzip"))
	require.Error(t, err)
	_, err = parse(gz(t, "\n\n"))
	require.Error(t, err, "空表视为数据损坏")
	_, err = parse(gz(t, string(bytes.Repeat([]byte("x"), 70*1024))))
	require.Error(t, err, "超长行读取失败")
}
