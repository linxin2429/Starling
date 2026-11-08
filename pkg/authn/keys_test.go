package authn

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testStart = time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC)

func mustKey(t *testing.T) SigningKey {
	t.Helper()
	k, err := GenerateSigningKey()
	require.NoError(t, err)
	return k
}

func TestThumbprintRFC8037(t *testing.T) {
	t.Parallel()
	// RFC 8037 附录 A.3
	x, err := base64.RawURLEncoding.DecodeString("11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo")
	require.NoError(t, err)
	assert.Equal(t, "kPrK_qmxVWaYVA9wwBF6Iuo3vVzz7TxHCTwXBygrS4k", Thumbprint(x))
}

func TestSigningKeyPEM(t *testing.T) {
	t.Parallel()
	k := mustKey(t)
	assert.Equal(t, Thumbprint(k.Public().Key), k.ID)

	pemBytes, err := k.MarshalPEM()
	require.NoError(t, err)
	got, err := ParseSigningKeyPEM("", pemBytes)
	require.NoError(t, err)
	assert.Equal(t, k.ID, got.ID)
	assert.True(t, k.PrivateKey.Equal(got.PrivateKey))
	got, err = ParseSigningKeyPEM("custom", pemBytes)
	require.NoError(t, err)
	assert.Equal(t, "custom", got.ID)

	pubPEM, err := MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	pub, err := ParsePublicKeyPEM("", pubPEM)
	require.NoError(t, err)
	assert.Equal(t, k.ID, pub.ID)

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ecDER, err := x509.MarshalPKCS8PrivateKey(ecKey)
	require.NoError(t, err)
	ecPubDER, err := x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
	require.NoError(t, err)
	tests := []struct {
		name  string
		parse func() error
	}{
		{name: "priv_not_pem", parse: func() error { _, err := ParseSigningKeyPEM("", []byte("x")); return err }},
		{name: "priv_wrong_type", parse: func() error { _, err := ParseSigningKeyPEM("", pubPEM); return err }},
		{name: "priv_bad_der", parse: func() error {
			_, err := ParseSigningKeyPEM("", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("x")}))
			return err
		}},
		{name: "priv_ecdsa", parse: func() error {
			_, err := ParseSigningKeyPEM("", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: ecDER}))
			return err
		}},
		{name: "pub_not_pem", parse: func() error { _, err := ParsePublicKeyPEM("", pemBytes); return err }},
		{name: "pub_bad_der", parse: func() error {
			_, err := ParsePublicKeyPEM("", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("x")}))
			return err
		}},
		{name: "pub_ecdsa", parse: func() error {
			_, err := ParsePublicKeyPEM("", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: ecPubDER}))
			return err
		}},
		{name: "short_private", parse: func() error { _, err := NewSigningKey("", ed25519.PrivateKey("x")); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Error(t, tt.parse())
		})
	}
}

func TestKeySetRotatePrePublished(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	k1, k2 := mustKey(t), mustKey(t)
	ks, err := NewKeySet(&k1)
	require.NoError(t, err)

	// 先发布新公钥（校验方可提前拿到），再切换签名密钥
	require.NoError(t, ks.AddPublicKey(k2.Public()))
	assert.Equal(t, k1.ID, ks.SigningKeyID(), "发布公钥不改变签名密钥")
	require.NoError(t, ks.Rotate(k2))
	assert.Equal(t, k2.ID, ks.SigningKeyID())

	jwks := ks.JWKS()
	require.Len(t, jwks.Keys, 2, "预先发布的公钥不会重复加入")
	assert.Equal(t, []string{k1.ID, k2.ID}, []string{jwks.Keys[0].Kid, jwks.Keys[1].Kid})
	for _, kid := range []string{k1.ID, k2.ID} {
		_, err := ks.PublicKey(ctx, kid)
		require.NoError(t, err, kid)
	}
	sk, err := ks.signingKey()
	require.NoError(t, err)
	assert.True(t, k2.Public().Key.Equal(sk.Public().Key))
}

func TestKeySetRotation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	k1, k2, other := mustKey(t), mustKey(t), mustKey(t)
	ks, err := NewKeySet(&k1, other.Public())
	require.NoError(t, err)
	assert.Equal(t, k1.ID, ks.SigningKeyID())

	require.NoError(t, ks.Rotate(k2))
	assert.Equal(t, k2.ID, ks.SigningKeyID())
	for _, kid := range []string{k1.ID, k2.ID, other.ID} {
		_, err := ks.PublicKey(ctx, kid)
		require.NoError(t, err, kid)
	}
	require.NoError(t, ks.Rotate(k2), "同一密钥重复 Rotate 是幂等的")
	assert.Error(t, ks.Rotate(SigningKey{ID: other.ID, PrivateKey: k2.PrivateKey}), "kid 重复且公钥不一致")
	assert.Equal(t, k2.ID, ks.SigningKeyID())
	assert.Error(t, ks.Rotate(SigningKey{}), "非法签名密钥")
	assert.Error(t, ks.Retire(k2.ID), "不能移除当前签名密钥")
	require.NoError(t, ks.Retire(k1.ID))
	_, err = ks.PublicKey(ctx, k1.ID)
	require.ErrorIs(t, err, ErrKeyNotFound)
	require.ErrorIs(t, ks.Retire(k1.ID), ErrKeyNotFound)
	assert.Error(t, ks.AddPublicKey(other.Public()), "kid 重复")
	assert.Error(t, ks.AddPublicKey(PublicKey{ID: "x"}), "非法公钥")

	jwks := ks.JWKS()
	require.Len(t, jwks.Keys, 2)
	assert.Equal(t, other.ID, jwks.Keys[0].Kid, "按加入顺序")
	assert.Equal(t, k2.ID, jwks.Keys[1].Kid)

	verifyOnly, err := NewKeySet(nil, k1.Public())
	require.NoError(t, err)
	assert.Empty(t, verifyOnly.SigningKeyID())
	_, err = verifyOnly.signingKey()
	require.Error(t, err)

	_, err = NewKeySet(nil)
	require.Error(t, err, "空密钥集")
	_, err = NewKeySet(&SigningKey{ID: "x"})
	require.Error(t, err)
	_, err = NewKeySet(&k1, k1.Public())
	require.Error(t, err, "kid 重复")
}

func TestNewKeySetFromConfig(t *testing.T) {
	t.Parallel()
	k1, k2 := mustKey(t), mustKey(t)
	p1, err := k1.MarshalPEM()
	require.NoError(t, err)
	p2, err := k2.MarshalPEM()
	require.NoError(t, err)
	pub2, err := MarshalPublicKeyPEM(k2.Public().Key)
	require.NoError(t, err)

	ks, err := NewKeySetFromConfig(KeySetConfig{Active: "a", Keys: []KeyConfig{
		{ID: "a", PrivateKey: string(p1)}, {ID: "b", PrivateKey: string(p2)},
	}})
	require.NoError(t, err)
	assert.Equal(t, "a", ks.SigningKeyID())
	_, err = ks.PublicKey(t.Context(), "b")
	require.NoError(t, err, "非 active 的私钥只用于验签")

	ks, err = NewKeySetFromConfig(KeySetConfig{Keys: []KeyConfig{{PublicKey: string(pub2)}}})
	require.NoError(t, err)
	assert.Empty(t, ks.SigningKeyID())

	tests := []struct {
		name string
		cfg  KeySetConfig
	}{
		{name: "both", cfg: KeySetConfig{Keys: []KeyConfig{{PrivateKey: string(p1), PublicKey: string(pub2)}}}},
		{name: "none", cfg: KeySetConfig{Keys: []KeyConfig{{ID: "x"}}}},
		{name: "bad_private", cfg: KeySetConfig{Keys: []KeyConfig{{PrivateKey: "x"}}}},
		{name: "bad_public", cfg: KeySetConfig{Keys: []KeyConfig{{PublicKey: "x"}}}},
		{name: "active_missing", cfg: KeySetConfig{Active: "zz", Keys: []KeyConfig{{PublicKey: string(pub2)}}}},
		{name: "empty", cfg: KeySetConfig{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewKeySetFromConfig(tt.cfg)
			assert.Error(t, err)
		})
	}
}
