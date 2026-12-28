package crypto

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGenerateRecoveryCodes(t *testing.T) {
	t.Parallel()
	codes, hashes := GenerateRecoveryCodes()
	require.Len(t, codes, 10)
	require.Len(t, hashes, 10)
	_, replacement := GenerateRecoveryCodes()
	left := hashes
	for i, code := range codes {
		require.Regexp(t, "^[A-Z2-7]{16}$", code)
		raw, err := base32.StdEncoding.DecodeString(code)
		require.NoError(t, err)
		require.Len(t, raw, 10)
		want := sha256.Sum256([]byte("starling:iam:mfa:recovery:v1\x00" + code))
		require.Equal(t, want[:], hashes[i])
		_, ok := ConsumeRecoveryCode(replacement, code)
		require.False(t, ok, "重新生成后旧码无效")
		left, ok = ConsumeRecoveryCode(left, code)
		require.True(t, ok)
		require.Len(t, left, len(codes)-i-1)
		_, ok = ConsumeRecoveryCode(left, code)
		require.False(t, ok, "同一恢复码只能消费一次")
	}
	require.NotNil(t, left, "全部用完时保存空数组")
}

func TestConsumeRecoveryCode(t *testing.T) {
	t.Parallel()
	const code = "ABCDEFGH234567IJ"
	// 固定用途前缀和编码，防止升级破坏库内已有摘要。
	digest, err := hex.DecodeString("c8862418ca9b300ff532024db4af6b32fa49e31cb41b6ddeb7382577cf641d63")
	require.NoError(t, err)
	other := recoveryCodeHash("IJKLMNOP234567AB")
	hashes := [][]byte{other, digest, digest}
	left, ok := ConsumeRecoveryCode(hashes, code)
	require.True(t, ok)
	assert.Equal(t, [][]byte{other}, left, "移除所有重复摘要，保留未使用的恢复码")
	assert.Equal(t, [][]byte{other, digest, digest}, hashes, "事务提交前不改变输入")
	left[0] = nil
	assert.Equal(t, other, hashes[0], "结果切片独立")
	unprefixed := sha256.Sum256([]byte(code))
	for _, tt := range []struct {
		name string
		rows [][]byte
	}{
		{"未生成", nil},
		{"已用完", [][]byte{}},
		{"其他恢复码", [][]byte{other}},
		{"缺失用途前缀", [][]byte{unprefixed[:]}},
		{"截断摘要", [][]byte{digest[:31]}},
		{"超出数量", slices.Repeat([][]byte{digest}, 11)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			remaining, matched := ConsumeRecoveryCode(tt.rows, code)
			assert.False(t, matched)
			assert.Equal(t, tt.rows, remaining)
		})
	}
}

func TestConsumeRecoveryCodeRejectsInvalidEncoding(t *testing.T) {
	t.Parallel()
	for _, code := range []string{
		"", "ABC", "ABCDEFGH234567IJK", "abcdefgh234567ij", "ABCDEFGH234567I=",
		"ABCDEFGH234567I\n", " ABCDEFG234567IJ", "ABCDEFGH234567I0", "ABCDEFGH234567I8",
		strings.Repeat("A", 1024),
	} {
		// 即便保存过错误格式的摘要，也不能让该格式通过核对。
		hashes := [][]byte{recoveryCodeHash(code)}
		left, ok := ConsumeRecoveryCode(hashes, code)
		assert.False(t, ok)
		assert.Equal(t, hashes, left)
	}
}

// FuzzConsumeRecoveryCode 用标准库往返校验可接受的编码，核对消费后同一码失效。
func FuzzConsumeRecoveryCode(f *testing.F) {
	for _, seed := range []string{"", "ABCDEFGH234567IJ", "abcdefgh234567ij", "ABCDEFGH234567I=", "ABCDEFGH234567I\n"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, code string) {
		if len(code) > 64 {
			return
		}
		raw, err := base32.StdEncoding.DecodeString(code)
		valid := err == nil && len(raw) == 10 && base32.StdEncoding.EncodeToString(raw) == code
		hashes := [][]byte{recoveryCodeHash(code)}
		left, ok := ConsumeRecoveryCode(hashes, code)
		require.Equal(t, valid, ok)
		if !ok {
			require.Equal(t, hashes, left)
			return
		}
		require.Empty(t, left)
		_, ok = ConsumeRecoveryCode(left, code)
		require.False(t, ok)
	})
}
