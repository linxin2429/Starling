package crypto

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FuzzDecodePHC：非法哈希串返回 ErrPasswordHashMalformed；合法哈希串「编码 → 解码」往返一致。
func FuzzDecodePHC(f *testing.F) {
	salt, key := bytes.Repeat([]byte{1}, 16), bytes.Repeat([]byte{2}, 32)
	for _, seed := range []string{
		encodePHC(DefaultPasswordParams(), salt, key),
		"$argon2id$v=19$m=19456,t=2,p=1$AQEBAQEBAQEBAQEBAQEBAQ$AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI",
		"$argon2id$v=19$m=19456,t=2,p=1$AQEBAQEBAQEBAQEBAQEBAQ==$AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI",
		"$argon2id$v=19$m=1048577,t=2,p=1$AQEBAQEBAQEBAQEBAQEBAQ$AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI",
		"$argon2i$v=19$m=19456,t=2,p=1$c2FsdA$a2V5",
		"$argon2id$v=19$t=2,m=19456,p=1$c2FsdA$a2V5",
		"$argon2id$v=19$m=,t=,p=$$",
		"",
		"$",
		strings.Repeat("$", 1000),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, encoded string) {
		p, s, k, err := decodePHC(encoded)
		if err != nil {
			require.ErrorIs(t, err, ErrPasswordHashMalformed)
			return
		}
		require.LessOrEqual(t, len(encoded), maxPHCBytes, "超长输入必须被拒绝")
		require.NoError(t, p.Validate())
		p2, s2, k2, err := decodePHC(encodePHC(p, s, k))
		require.NoError(t, err)
		assert.Equal(t, p, p2)
		assert.Equal(t, s, s2)
		assert.Equal(t, k, k2)
	})
}

// FuzzKeyringDecrypt：任意密文不得 panic，未经本密钥环加密的输入一律返回错误；任意明文与 AAD「加密 → 解密」往返一致。
func FuzzKeyringDecrypt(f *testing.F) {
	kr, err := NewKeyring(2, map[uint32][]byte{1: testKey(1), 2: testKey(2)})
	require.NoError(f, err)
	f.Add([]byte{}, []byte{})
	f.Add([]byte("hello"), []byte("aad"))
	f.Add(kr.Encrypt([]byte("x"), nil), []byte{})
	f.Add(append([]byte{formatV1, 0, 0, 0, 9}, make([]byte, nonceSize+tagSize)...), []byte{})
	f.Fuzz(func(t *testing.T, data, aad []byte) {
		if _, verr := CiphertextVersion(data); verr != nil {
			_, err := kr.Decrypt(data, aad)
			require.Error(t, err, "格式非法的密文必须解密失败")
		} else if pt, err := kr.Decrypt(data, aad); err == nil {
			// 只有本密钥环加密的密文才能解密成功；此时重新加密后仍能解出相同明文
			got, err := kr.Decrypt(kr.Encrypt(pt, aad), aad)
			require.NoError(t, err)
			require.Equal(t, pt, got)
		} else {
			require.True(t, errors.Is(err, ErrDecrypt) || errors.Is(err, ErrKeyVersionNotFound) ||
				errors.Is(err, ErrCiphertextMalformed), "err=%v", err)
		}

		ct := kr.Encrypt(data, aad)
		v, err := CiphertextVersion(ct)
		require.NoError(t, err)
		require.Equal(t, uint32(2), v)
		got, err := kr.Decrypt(ct, aad)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, got))
		_, err = kr.Decrypt(ct, append(bytes.Clone(aad), 0))
		require.ErrorIs(t, err, ErrDecrypt, "AAD 不同必须失败")
	})
}

// FuzzParseKeyring：非法配置返回错误；合法配置得到的密钥环可正常加解密。
func FuzzParseKeyring(f *testing.F) {
	for _, seed := range []string{
		FormatKeyringEntry(1, testKey(1)),
		FormatKeyringEntry(1, testKey(1)) + "," + FormatKeyringEntry(2, testKey(2)),
		" 1 : " + FormatKeyringEntry(1, testKey(1))[2:] + " ,",
		"1:AAAA",
		"1:!!",
		"x:AAAA",
		"1",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, spec string) {
		kr, err := ParseKeyring(1, spec)
		if err != nil {
			return
		}
		require.Equal(t, uint32(1), kr.PrimaryVersion())
		require.Contains(t, kr.Versions(), uint32(1))
		got, err := kr.Decrypt(kr.Encrypt([]byte("p"), nil), nil)
		require.NoError(t, err)
		require.Equal(t, []byte("p"), got)
	})
}

// FuzzAppendBase62：任意字节输入只产生字母表字符；输出依次对应输入中 < 248 的字节对 62 取模，长度不超过 n。
func FuzzAppendBase62(f *testing.F) {
	f.Add([]byte{0, 61, 62, 247, 248, 255}, uint8(4))
	f.Add([]byte{}, uint8(0))
	f.Add(bytes.Repeat([]byte{255}, 64), uint8(32))
	f.Fuzz(func(t *testing.T, src []byte, n uint8) {
		got := appendBase62(nil, src, int(n))
		var want []byte
		for _, b := range src {
			if b < base62Limit && len(want) < int(n) {
				want = append(want, Base62Alphabet[b%62])
			}
		}
		require.Equal(t, string(want), string(got))
		for _, c := range got {
			require.True(t, strings.IndexByte(Base62Alphabet, c) >= 0)
		}
	})
}
