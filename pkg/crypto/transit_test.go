package crypto

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

func newTestTransit(t *testing.T) (*TransitKMS, *fakeTransit) {
	t.Helper()
	fake := newFakeTransit("root")
	cfg := DefaultTransitConfig()
	cfg.Address = "http://bao.test:8200/"
	cfg.Token = "root"
	cfg.Namespace = "iot"
	kms, err := NewTransitKMS(cfg, fake.client())
	require.NoError(t, err)
	require.NoError(t, kms.EnsureKey(t.Context()))
	return kms, fake
}

func TestTransitKMS(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	kms, fake := newTestTransit(t)
	require.NoError(t, kms.EnsureKey(ctx), "已存在时幂等")
	assert.Equal(t, "iot", fake.namespace())

	pt, wrapped, err := kms.GenerateDataKey(ctx, []byte("tenant-a"))
	require.NoError(t, err)
	assert.Len(t, pt, KeySize)
	v, err := kms.WrappedVersion(wrapped)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)

	got, err := kms.Unwrap(ctx, wrapped, []byte("tenant-a"))
	require.NoError(t, err)
	assert.Equal(t, pt, got)
	_, err = kms.Unwrap(ctx, wrapped, []byte("tenant-b"))
	require.ErrorIs(t, err, ErrDecrypt, "context 不同无法解密")

	w2, err := kms.Wrap(ctx, testKey(5), []byte("c"))
	require.NoError(t, err)
	got, err = kms.Unwrap(ctx, w2, []byte("c"))
	require.NoError(t, err)
	assert.Equal(t, testKey(5), got)

	require.NoError(t, kms.Rotate(ctx))
	cur, err := kms.CurrentVersion(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), cur)
	rw, err := kms.Rewrap(ctx, wrapped, []byte("tenant-a"))
	require.NoError(t, err)
	v, err = kms.WrappedVersion(rw)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)
	got, err = kms.Unwrap(ctx, rw, []byte("tenant-a"))
	require.NoError(t, err)
	assert.Equal(t, pt, got)
	_, err = kms.Rewrap(ctx, wrapped, []byte("tenant-b"))
	require.ErrorIs(t, err, ErrDecrypt)

	for _, f := range []func() error{
		func() error { _, _, err := kms.GenerateDataKey(ctx, nil); return err },
		func() error { _, err := kms.Wrap(ctx, pt, nil); return err },
		func() error { _, err := kms.Unwrap(ctx, wrapped, nil); return err },
		func() error { _, err := kms.Rewrap(ctx, wrapped, nil); return err },
	} {
		assert.ErrorIs(t, f(), errEmptyTransitContext)
	}
}

func TestTransitWrappedVersion(t *testing.T) {
	t.Parallel()
	kms, _ := newTestTransit(t)
	for _, s := range []string{"", "vault:", "vault:vx:abc", "vault:v0:abc", "vault:v1", "other:v1:abc"} {
		_, err := kms.WrappedVersion([]byte(s))
		assert.ErrorIs(t, err, ErrCiphertextMalformed, s)
	}
	v, err := kms.WrappedVersion([]byte("vault:v12:abc"))
	require.NoError(t, err)
	assert.Equal(t, uint32(12), v)
}

func TestTransitErrors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	kms, fake := newTestTransit(t)

	fake.setFailure(http.StatusServiceUnavailable, nil)
	_, err := kms.CurrentVersion(ctx)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "5xx 归为 UNAVAILABLE: %v", err)

	fake.setFailure(http.StatusTooManyRequests, nil)
	_, _, err = kms.GenerateDataKey(ctx, []byte("c"))
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable))

	fake.setFailure(0, errors.New("connection refused"))
	_, err = kms.Wrap(ctx, testKey(1), []byte("c"))
	assert.True(t, errorx.IsCode(err, errorx.CodeUnavailable), "传输错误归为 UNAVAILABLE")

	fake.setFailure(0, nil)
	_, err = kms.Unwrap(ctx, []byte("garbage"), []byte("c"))
	require.ErrorIs(t, err, ErrDecrypt)

	// 令牌错误：403
	cfg := kms.cfg
	cfg.Token = "wrong"
	bad, err := NewTransitKMS(cfg, fake.client())
	require.NoError(t, err)
	_, err = bad.CurrentVersion(ctx)
	require.Error(t, err)
	assert.False(t, errorx.IsCode(err, errorx.CodeUnavailable))

	// 密钥不存在：404
	cfg = kms.cfg
	cfg.KeyName = "missing"
	missing, err := NewTransitKMS(cfg, fake.client())
	require.NoError(t, err)
	_, err = missing.CurrentVersion(ctx)
	require.ErrorIs(t, err, ErrTransitKeyNotFound)
	_, _, err = missing.GenerateDataKey(ctx, []byte("c"))
	require.Error(t, err)
	require.Error(t, missing.Rotate(ctx), "不存在的密钥不能轮换")
}

func TestTransitEnsureKeyRejectsNonDerived(t *testing.T) {
	t.Parallel()
	fake := newFakeTransit("root")
	fake.keys["legacy"] = &fakeTransitKey{typ: transitKeyType, versions: [][]byte{RandomBytes(KeySize)}}
	cfg := DefaultTransitConfig()
	cfg.Address, cfg.Token, cfg.KeyName = "http://bao.test:8200", "root", "legacy"
	kms, err := NewTransitKMS(cfg, fake.client())
	require.NoError(t, err)
	require.Error(t, kms.EnsureKey(t.Context()))

	fake.setFailure(http.StatusInternalServerError, nil)
	require.Error(t, kms.EnsureKey(t.Context()))
}

func TestTransitTokenFile(t *testing.T) {
	t.Parallel()
	fake := newFakeTransit("file-token")
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(path, []byte("file-token\n"), 0o600))
	cfg := DefaultTransitConfig()
	cfg.Address, cfg.TokenFile = "https://bao.test", path
	kms, err := NewTransitKMS(cfg, fake.client())
	require.NoError(t, err)
	require.NoError(t, kms.EnsureKey(t.Context()))

	require.NoError(t, os.Remove(path))
	_, err = kms.CurrentVersion(t.Context())
	require.Error(t, err, "令牌文件不存在")
}

func TestTransitConfigValidate(t *testing.T) {
	t.Parallel()
	ok := DefaultTransitConfig()
	ok.Address, ok.Token = "https://bao:8200", "t"
	tests := []struct {
		name   string
		mutate func(*TransitConfig)
	}{
		{name: "address", mutate: func(c *TransitConfig) { c.Address = "bao:8200" }},
		{name: "scheme", mutate: func(c *TransitConfig) { c.Address = "ftp://bao" }},
		{name: "mount", mutate: func(c *TransitConfig) { c.Mount = "/" }},
		{name: "key", mutate: func(c *TransitConfig) { c.KeyName = "a/b" }},
		{name: "key_empty", mutate: func(c *TransitConfig) { c.KeyName = "" }},
		{name: "key_trailing_dash", mutate: func(c *TransitConfig) { c.KeyName = "kek-" }},
		{name: "key_leading_dot", mutate: func(c *TransitConfig) { c.KeyName = ".kek" }},
		{name: "no_token", mutate: func(c *TransitConfig) { c.Token = "" }},
		{name: "both_tokens", mutate: func(c *TransitConfig) { c.TokenFile = "/x" }},
		{name: "timeout", mutate: func(c *TransitConfig) { c.Timeout = 0 }},
	}
	require.NoError(t, ok.Validate())
	for _, name := range []string{"k", "iot-kek", "kek_v1.2", "_x"} {
		c := ok
		c.KeyName = name
		require.NoError(t, c.Validate(), name)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := ok
			tt.mutate(&c)
			require.Error(t, c.Validate())
			_, err := NewTransitKMS(c, nil)
			require.Error(t, err)
		})
	}
}

func TestTransitHTTPClientCA(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := DefaultTransitConfig()
	cfg.Address, cfg.Token = "https://bao:8200", "t"

	kms, err := NewTransitKMS(cfg, nil)
	require.NoError(t, err)
	assert.Equal(t, cfg.Timeout, kms.client.Timeout)

	cfg.CAFile = filepath.Join(dir, "missing.pem")
	_, err = NewTransitKMS(cfg, nil)
	require.Error(t, err)

	cfg.CAFile = filepath.Join(dir, "bad.pem")
	require.NoError(t, os.WriteFile(cfg.CAFile, []byte("not pem"), 0o600))
	_, err = NewTransitKMS(cfg, nil)
	require.Error(t, err)

	cfg.CAFile = filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(cfg.CAFile, selfSignedPEM(t), 0o600))
	_, err = NewTransitKMS(cfg, nil)
	require.NoError(t, err)
}

func selfSignedPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), NotAfter: time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
