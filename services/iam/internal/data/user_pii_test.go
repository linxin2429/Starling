package data

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

var testPIIKey = []byte("pii-hmac-key-0123456789abcdef0123")

func newTestEnvelope(t *testing.T) *crypto.Envelope {
	t.Helper()
	ring, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring), crypto.NewMemoryDEKStore(), clock.NewFake(testStart),
		crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	return env
}

func TestPIISealerRoundTrip(t *testing.T) {
	t.Parallel()
	env := newTestEnvelope(t)
	s, err := NewPIISealer(env, testPIIKey)
	require.NoError(t, err)
	ctx := t.Context()
	user, other := uuid.New(), uuid.New()
	pii := biz.UserPII{Email: "alice@example.com", Phone: "+8613800000000"}

	sealed, err := s.Seal(ctx, testTenant, user, pii)
	require.NoError(t, err)
	assert.EqualValues(t, 1, sealed.KeyVersion)
	assert.False(t, bytes.Contains(sealed.EmailCipher, []byte("alice")), "密文不含明文")
	assert.Len(t, sealed.EmailHMAC, 32)
	assert.NotEqual(t, sealed.EmailHMAC, sealed.PhoneHMAC)
	got, err := s.Open(ctx, testTenant, user, sealed)
	require.NoError(t, err)
	assert.Equal(t, pii, got)

	_, err = s.Open(ctx, testTenant, other, sealed)
	require.Error(t, err, "AAD 绑定行 ID：密文不能挪到其他用户")
	swapped := sealed
	swapped.EmailCipher, swapped.PhoneCipher = sealed.PhoneCipher, sealed.EmailCipher
	_, err = s.Open(ctx, testTenant, user, swapped)
	require.Error(t, err, "AAD 绑定列名：邮箱与手机号密文不能互换")

	again, err := s.Seal(ctx, testTenant, other, pii)
	require.NoError(t, err)
	assert.Equal(t, sealed.EmailHMAC, again.EmailHMAC, "同租户同值的盲索引相同")
	assert.NotEqual(t, sealed.EmailCipher, again.EmailCipher, "密文每次不同")
	otherTenant, err := s.Seal(ctx, uuid.New(), user, pii)
	require.NoError(t, err)
	assert.NotEqual(t, sealed.EmailHMAC, otherTenant.EmailHMAC, "跨租户盲索引不同")
}

func TestPIISealerPartial(t *testing.T) {
	t.Parallel()
	s, err := NewPIISealer(newTestEnvelope(t), testPIIKey)
	require.NoError(t, err)
	ctx := t.Context()
	user := uuid.New()

	empty, err := s.Seal(ctx, testTenant, user, biz.UserPII{})
	require.NoError(t, err)
	assert.True(t, empty.Empty())
	assert.Zero(t, empty.KeyVersion)
	assert.Nil(t, empty.EmailHMAC)
	got, err := s.Open(ctx, testTenant, user, empty)
	require.NoError(t, err)
	assert.Equal(t, biz.UserPII{}, got)

	phoneOnly, err := s.Seal(ctx, testTenant, user, biz.UserPII{Phone: "+8613800000000"})
	require.NoError(t, err)
	assert.Nil(t, phoneOnly.EmailCipher)
	assert.NotNil(t, phoneOnly.PhoneHMAC)
	got, err = s.Open(ctx, testTenant, user, phoneOnly)
	require.NoError(t, err)
	assert.Equal(t, biz.UserPII{Phone: "+8613800000000"}, got)
}

// versionedCipher 为每次加密返回递减的 DEK 版本，验证记录较旧的版本。
type versionedCipher struct {
	next uint32
	err  error
}

func (c *versionedCipher) Encrypt(_ context.Context, _ crypto.AAD, pt []byte) ([]byte, uint32, error) {
	if c.err != nil {
		return nil, 0, c.err
	}
	c.next--
	return append([]byte("ct:"), pt...), c.next + 1, nil
}

func (c *versionedCipher) Decrypt(context.Context, crypto.AAD, []byte) ([]byte, error) {
	return nil, c.err
}

func TestPIISealerKeyVersionAndErrors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, err := NewPIISealer(&versionedCipher{next: 5}, testPIIKey)
	require.NoError(t, err)
	sealed, err := s.Seal(ctx, testTenant, uuid.New(), biz.UserPII{Email: "a@b.c", Phone: "+8613800000000"})
	require.NoError(t, err)
	assert.EqualValues(t, 4, sealed.KeyVersion, "两列版本不同时记录较旧的版本")

	boom := errors.New("kms down")
	s, err = NewPIISealer(&versionedCipher{err: boom}, testPIIKey)
	require.NoError(t, err)
	_, err = s.Seal(ctx, testTenant, uuid.New(), biz.UserPII{Email: "a@b.c"})
	require.ErrorIs(t, err, boom)
	_, err = s.Open(ctx, testTenant, uuid.New(), biz.SealedPII{PhoneCipher: []byte("x")})
	require.ErrorIs(t, err, boom)

	_, err = NewPIISealer(nil, testPIIKey)
	require.Error(t, err)
	_, err = NewPIISealer(&versionedCipher{}, []byte("short"))
	require.Error(t, err)
}
