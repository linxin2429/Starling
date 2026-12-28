package crypto

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestPreparedEnvelope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := clock.NewFake(testStart)
	kms := &countingKMS{KMS: localKMS(t, 1)}
	e := newTestEnvelope(t, kms, NewMemoryDEKStore(), now)
	aad := aadFor("t1", "row1")
	data := []byte("subscription payload")
	require.ErrorIs(t, e.Prepare(ctx, ""), ErrInvalidAAD)
	_, _, err := e.EncryptCached(AAD{}, data)
	require.ErrorIs(t, err, ErrInvalidAAD)
	_, _, err = e.EncryptCached(aad, data)
	require.ErrorIs(t, err, ErrDEKNotCached)
	require.Zero(t, kms.generate.Load())
	require.NoError(t, e.Prepare(ctx, "t1"))
	require.Equal(t, int32(1), kms.generate.Load())
	_, _, err = e.EncryptCached(aadFor("t2", "row1"), data)
	require.ErrorIs(t, err, ErrDEKNotCached)
	ciphertext, ver, err := e.EncryptCached(aad, data)
	require.NoError(t, err)
	require.Equal(t, uint32(1), ver)
	pt, err := e.Decrypt(ctx, aad, ciphertext)
	require.NoError(t, err)
	require.Equal(t, data, pt)
	_, err = e.Decrypt(ctx, aadFor("t1", "row2"), ciphertext)
	require.ErrorIs(t, err, ErrDecrypt)
	rotated, err := e.RotateDEK(ctx, "t1")
	require.NoError(t, err)
	_, ver, err = e.EncryptCached(aad, data)
	require.NoError(t, err)
	require.Equal(t, rotated, ver)

	now.Advance(DefaultEnvelopeConfig().CacheTTL - time.Second)
	require.NoError(t, e.Prepare(ctx, "t1"))
	now.Advance(time.Second)
	// 缓存命中不续期，事务内不得隐式调 KMS。
	unwraps := kms.unwrap.Load()
	_, _, err = e.EncryptCached(aad, data)
	require.ErrorIs(t, err, ErrDEKNotCached)
	require.Equal(t, unwraps, kms.unwrap.Load())
	kms.failUnwrap = errors.New("kms unavailable")
	require.ErrorIs(t, e.Prepare(ctx, "t1"), kms.failUnwrap)
	_, _, err = e.EncryptCached(aad, data)
	require.ErrorIs(t, err, ErrDEKNotCached)
	kms.failUnwrap = nil
	require.NoError(t, e.Prepare(ctx, "t1"))
	_, ver, err = e.EncryptCached(aad, data)
	require.NoError(t, err)
	require.Equal(t, rotated, ver)
}

func TestPreparedVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := clock.NewFake(testStart)
	kms := &countingKMS{KMS: localKMS(t, 1)}
	e := newTestEnvelope(t, kms, NewMemoryDEKStore(), now)
	aad := aadFor("tenant", "row")
	require.ErrorIs(t, e.PrepareVersion(ctx, "", 1), ErrInvalidAAD)
	require.ErrorIs(t, e.PrepareVersion(ctx, "tenant", 0), ErrCiphertextMalformed)
	require.ErrorIs(t, e.PrepareVersion(ctx, "tenant", 1), ErrDEKNotFound)
	require.Zero(t, kms.generate.Load())
	data := []byte("sink payload")
	ct, ver, err := e.Encrypt(ctx, aad, data)
	require.NoError(t, err)
	_, err = e.RotateDEK(ctx, "tenant")
	require.NoError(t, err)
	now.Advance(DefaultEnvelopeConfig().CacheTTL)
	_, err = e.DecryptCached(aad, ct)
	require.ErrorIs(t, err, ErrDEKNotCached)
	require.Zero(t, kms.unwrap.Load())
	require.NoError(t, e.PrepareVersion(ctx, "tenant", ver))
	require.Equal(t, int32(1), kms.unwrap.Load())
	pt, err := e.DecryptCached(aad, ct)
	require.NoError(t, err)
	require.Equal(t, data, pt)
	_, err = e.DecryptCached(aadFor("tenant", "wrong"), ct)
	require.ErrorIs(t, err, ErrDecrypt)
	_, err = e.DecryptCached(AAD{}, ct)
	require.ErrorIs(t, err, ErrInvalidAAD)
	_, err = e.DecryptCached(aad, nil)
	require.ErrorIs(t, err, ErrCiphertextMalformed)
}
