package crypto

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPasswordHashAndVerify(t *testing.T) {
	t.Parallel()
	h, err := NewPasswordHasher(DefaultPasswordParams())
	require.NoError(t, err)
	assert.Equal(t, DefaultPasswordParams(), h.Params())

	enc, err := h.Hash("correct horse")
	require.NoError(t, err)
	assert.Regexp(t, regexp.MustCompile(`^\$argon2id\$v=19\$m=19456,t=2,p=1\$[A-Za-z0-9+/]{22}\$[A-Za-z0-9+/]{43}$`), enc)

	enc2, err := h.Hash("correct horse")
	require.NoError(t, err)
	assert.NotEqual(t, enc, enc2, "每次使用随机盐")

	ok, err := h.Verify("correct horse", enc)
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = h.Verify("wrong horse", enc)
	require.NoError(t, err)
	assert.False(t, ok)

	ok, err = h.Verify(strings.Repeat("x", MaxPasswordBytes+1), enc)
	require.NoError(t, err)
	assert.False(t, ok, "超长口令视为不匹配")

	_, err = h.Hash(strings.Repeat("x", MaxPasswordBytes+1))
	assert.ErrorIs(t, err, ErrPasswordTooLong)

	assert.False(t, h.NeedsRehash(enc))
	stronger := DefaultPasswordParams()
	stronger.Iterations = 3
	h2, err := NewPasswordHasher(stronger)
	require.NoError(t, err)
	assert.True(t, h2.NeedsRehash(enc), "参数变化后需要重新哈希")
	ok, err = h2.Verify("correct horse", enc)
	require.NoError(t, err)
	assert.True(t, ok, "旧参数的哈希仍可校验")
	assert.True(t, h.NeedsRehash("garbage"), "格式非法时需要重新哈希")
}

func TestPasswordHashMalformed(t *testing.T) {
	t.Parallel()
	h, err := NewPasswordHasher(DefaultPasswordParams())
	require.NoError(t, err)
	const salt = "c29tZXNhbHRzb21lc2FsdA"                     // 16 字节
	const key = "aGFzaGhhc2hoYXNoaGFzaGhhc2hoYXNoaGFzaGhhc2g" // 32 字节
	tests := []struct {
		name string
		enc  string
	}{
		{name: "empty", enc: ""},
		{name: "argon2i", enc: "$argon2i$v=19$m=19456,t=2,p=1$" + salt + "$" + key},
		{name: "version", enc: "$argon2id$v=16$m=19456,t=2,p=1$" + salt + "$" + key},
		{name: "param_order", enc: "$argon2id$v=19$t=2,m=19456,p=1$" + salt + "$" + key},
		{name: "param_count", enc: "$argon2id$v=19$m=19456,t=2$" + salt + "$" + key},
		{name: "param_number", enc: "$argon2id$v=19$m=x,t=2,p=1$" + salt + "$" + key},
		{name: "parallelism_overflow", enc: "$argon2id$v=19$m=19456,t=2,p=300$" + salt + "$" + key},
		{name: "memory_too_low", enc: "$argon2id$v=19$m=1024,t=2,p=1$" + salt + "$" + key},
		{name: "memory_too_high", enc: "$argon2id$v=19$m=4294967295,t=2,p=1$" + salt + "$" + key},
		{name: "salt_b64", enc: "$argon2id$v=19$m=19456,t=2,p=1$!!!$" + key},
		{name: "key_b64", enc: "$argon2id$v=19$m=19456,t=2,p=1$" + salt + "$!!!"},
		{name: "short_salt", enc: "$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$" + key},
		{name: "extra_field", enc: "$argon2id$v=19$m=19456,t=2,p=1$" + salt + "$" + key + "$x"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ok, err := h.Verify("pw", tt.enc)
			assert.False(t, ok)
			assert.True(t, errors.Is(err, ErrPasswordHashMalformed), "err=%v", err)
		})
	}
}

func TestPasswordParamsValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*PasswordParams)
	}{
		{name: "memory", mutate: func(p *PasswordParams) { p.MemoryKiB = 1024 }},
		{name: "iterations", mutate: func(p *PasswordParams) { p.Iterations = 1 }},
		{name: "parallelism", mutate: func(p *PasswordParams) { p.Parallelism = 0 }},
		{name: "salt", mutate: func(p *PasswordParams) { p.SaltBytes = 8 }},
		{name: "key", mutate: func(p *PasswordParams) { p.KeyBytes = 128 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := DefaultPasswordParams()
			tt.mutate(&p)
			_, err := NewPasswordHasher(p)
			assert.Error(t, err)
		})
	}
}
