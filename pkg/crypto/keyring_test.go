package crypto

import (
	"bytes"
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testKey(b byte) []byte { return bytes.Repeat([]byte{b}, KeySize) }

func TestKeyringRoundTripAndRotation(t *testing.T) {
	t.Parallel()
	k1, err := NewKeyring(1, map[uint32][]byte{1: testKey(1)})
	require.NoError(t, err)
	ct := k1.Encrypt([]byte("hello"), []byte("aad"))
	v, err := CiphertextVersion(ct)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)

	pt, err := k1.Decrypt(ct, []byte("aad"))
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), pt)

	_, err = k1.Decrypt(ct, []byte("other"))
	require.ErrorIs(t, err, ErrDecrypt, "AAD 不匹配")

	// 轮换：新密钥环主版本为 2，仍能解密版本 1 的密文
	k2, err := NewKeyring(2, map[uint32][]byte{1: testKey(1), 2: testKey(2)})
	require.NoError(t, err)
	assert.Equal(t, []uint32{1, 2}, k2.Versions())
	assert.Equal(t, uint32(2), k2.PrimaryVersion())
	pt, err = k2.Decrypt(ct, []byte("aad"))
	require.NoError(t, err)
	assert.Equal(t, []byte("hello"), pt)
	ct2 := k2.Encrypt([]byte("hello"), nil)
	v, err = CiphertextVersion(ct2)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)

	_, err = k1.Decrypt(ct2, nil)
	require.ErrorIs(t, err, ErrKeyVersionNotFound, "旧密钥环没有版本 2")
}

func TestKeyringTamper(t *testing.T) {
	t.Parallel()
	k, err := NewKeyring(1, map[uint32][]byte{1: testKey(1), 2: testKey(2)})
	require.NoError(t, err)
	ct := k.Encrypt([]byte("payload"), nil)
	tests := []struct {
		name string
		idx  int
		want error
	}{
		{name: "format", idx: 0, want: ErrCiphertextMalformed},
		{name: "version", idx: 4, want: ErrKeyVersionNotFound}, // 版本 1 → 5，不存在
		{name: "nonce", idx: headerSize + 1, want: ErrDecrypt},
		{name: "body", idx: headerSize + nonceSize, want: ErrDecrypt},
		{name: "tag", idx: len(ct) - 1, want: ErrDecrypt},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			bad := bytes.Clone(ct)
			bad[tt.idx] ^= 0x04
			_, err := k.Decrypt(bad, nil)
			assert.ErrorIs(t, err, tt.want)
		})
	}
	// 把版本字段改成另一把存在的密钥：认证失败
	bad := bytes.Clone(ct)
	bad[4] = 2
	_, err = k.Decrypt(bad, nil)
	require.ErrorIs(t, err, ErrDecrypt)
	_, err = k.Decrypt(ct[:10], nil)
	require.ErrorIs(t, err, ErrCiphertextMalformed)
}

func TestNewKeyringErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		primary uint32
		keys    map[uint32][]byte
	}{
		{name: "empty", primary: 1, keys: nil},
		{name: "missing_primary", primary: 2, keys: map[uint32][]byte{1: testKey(1)}},
		{name: "zero_version", primary: 0, keys: map[uint32][]byte{0: testKey(1)}},
		{name: "short_key", primary: 1, keys: map[uint32][]byte{1: []byte("short")}},
		{name: "zero_key", primary: 1, keys: map[uint32][]byte{1: make([]byte, KeySize)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewKeyring(tt.primary, tt.keys)
			assert.Error(t, err)
		})
	}
}

func TestParseKeyring(t *testing.T) {
	t.Parallel()
	k1 := base64.StdEncoding.EncodeToString(testKey(1))
	spec := FormatKeyringEntry(1, testKey(1)) + ", " + FormatKeyringEntry(7, testKey(7)) + ","
	kr, err := ParseKeyring(7, spec)
	require.NoError(t, err)
	assert.Equal(t, []uint32{1, 7}, kr.Versions())

	tests := []struct {
		name string
		spec string
	}{
		{name: "empty", spec: ""},
		{name: "no_colon", spec: k1},
		{name: "bad_version", spec: "x:" + k1},
		{name: "bad_base64", spec: "1:!!!"},
		{name: "duplicate", spec: "1:" + k1 + ",1:" + k1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseKeyring(1, tt.spec)
			assert.Error(t, err)
		})
	}
	assert.Len(t, GenerateKey(), KeySize)
}
