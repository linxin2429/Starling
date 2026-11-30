package jwtkeys_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/fsutil"
	"github.com/linxin2429/Starling/apps/iotctl/internal/jwtkeys"
	"github.com/linxin2429/Starling/pkg/authn"
)

func TestValidateKID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		kid string
		ok  bool
	}{
		{kid: "iamdev1", ok: true},
		{kid: "a", ok: true},
		{kid: "0123456789abcdefghijklmnopqrstuv", ok: true},
		{kid: ""},
		{kid: "IamDev1"},
		{kid: "apigw-dev1"},
		{kid: "a_b"},
		{kid: "../x"},
		{kid: "0123456789abcdefghijklmnopqrstuvw"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.ok, jwtkeys.ValidateKID(tt.kid) == nil, "kid=%q", tt.kid)
	}
}

// readPair 解析密钥对的私钥与公钥文件。
func readPair(t *testing.T, kp jwtkeys.KeyPair, kid string) (authn.SigningKey, authn.PublicKey) {
	t.Helper()
	privPEM, err := os.ReadFile(kp.PrivateKeyFile)
	require.NoError(t, err)
	sk, err := authn.ParseSigningKeyPEM(kid, privPEM)
	require.NoError(t, err)
	pubPEM, err := os.ReadFile(kp.PublicKeyFile)
	require.NoError(t, err)
	pub, err := authn.ParsePublicKeyPEM(kid, pubPEM)
	require.NoError(t, err)
	return sk, pub
}

func TestWriteKeyPair(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "keys")
	kp, err := jwtkeys.WriteKeyPair(dir, "iamdev1", false)
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(dir, "iamdev1.key"), kp.PrivateKeyFile)
	assert.Equal(t, filepath.Join(dir, "iamdev1.pub"), kp.PublicKeyFile)

	sk, pub := readPair(t, kp, "iamdev1")
	assert.Equal(t, sk.Public().Key, pub.Key, "公钥与私钥配对")
	for path, perm := range map[string]os.FileMode{
		kp.PrivateKeyFile: fsutil.SecretPerm, kp.PublicKeyFile: fsutil.PublicPerm, dir: fsutil.DirPerm,
	} {
		st, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, perm, st.Mode().Perm(), path)
	}
	// 生成的密钥可直接组成 iam 的签名密钥集（kid 原样作为令牌 header 的 kid）。
	ks, err := authn.NewKeySetFromConfig(authn.KeySetConfig{Active: "iamdev1", Keys: []authn.KeyConfig{
		{ID: "iamdev1", PrivateKey: mustRead(t, kp.PrivateKeyFile)},
	}})
	require.NoError(t, err)
	assert.Equal(t, "iamdev1", ks.SigningKeyID())

	// 已存在且未指定 force：报错且不改动文件。
	_, err = jwtkeys.WriteKeyPair(dir, "iamdev1", false)
	require.ErrorIs(t, err, fsutil.ErrExists)
	sk2, _ := readPair(t, kp, "iamdev1")
	assert.Equal(t, sk.PrivateKey, sk2.PrivateKey)

	// force：两个文件一起替换为新密钥。
	kp, err = jwtkeys.WriteKeyPair(dir, "iamdev1", true)
	require.NoError(t, err)
	sk3, pub3 := readPair(t, kp, "iamdev1")
	assert.NotEqual(t, sk.PrivateKey, sk3.PrivateKey)
	assert.Equal(t, sk3.Public().Key, pub3.Key)
}

func TestWriteKeyPairErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// 只有公钥文件存在时同样拒绝，且不写出私钥。
	require.NoError(t, os.WriteFile(filepath.Join(dir, "apigwdev1.pub"), []byte("x"), 0o600))
	_, err := jwtkeys.WriteKeyPair(dir, "apigwdev1", false)
	require.ErrorIs(t, err, fsutil.ErrExists)
	_, err = os.Stat(filepath.Join(dir, "apigwdev1.key"))
	require.ErrorIs(t, err, os.ErrNotExist)

	_, err = jwtkeys.WriteKeyPair(dir, "Bad-Kid", false)
	require.ErrorContains(t, err, "kid")

	// 公钥路径被目录占用、force 时公钥替换失败：私钥不落盘，不留不配对的文件。
	require.NoError(t, os.Mkdir(filepath.Join(dir, "devicedev1.pub"), 0o700))
	_, err = jwtkeys.WriteKeyPair(dir, "devicedev1", true)
	require.Error(t, err)
	_, err = os.Stat(filepath.Join(dir, "devicedev1.key"))
	require.ErrorIs(t, err, os.ErrNotExist)

	// 未指定 force、检查之后公钥路径才被占用（以悬空符号链接模拟）：删除刚落盘的私钥。
	require.NoError(t, os.Symlink(filepath.Join(dir, "missing"), filepath.Join(dir, "datadev1.pub")))
	_, err = jwtkeys.WriteKeyPair(dir, "datadev1", false)
	require.ErrorIs(t, err, fsutil.ErrExists)
	_, err = os.Stat(filepath.Join(dir, "datadev1.key"))
	require.ErrorIs(t, err, os.ErrNotExist)

	// 目录无法创建。
	blocker := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	_, err = jwtkeys.WriteKeyPair(filepath.Join(blocker, "keys"), "pkidev1", false)
	require.Error(t, err)
}

// TestWriteKeyPairForceFailureKeepsOldPair 覆盖已有密钥对时 force 中途失败：已有的私钥不能丢失，也不残留临时文件。
func TestWriteKeyPairForceFailureKeepsOldPair(t *testing.T) {
	t.Parallel()

	t.Run("公钥路径被目录占用", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		kp, err := jwtkeys.WriteKeyPair(dir, "iamdev1", false)
		require.NoError(t, err)
		oldPriv := mustRead(t, kp.PrivateKeyFile)
		require.NoError(t, os.Remove(kp.PublicKeyFile))
		require.NoError(t, os.Mkdir(kp.PublicKeyFile, 0o700))

		_, err = jwtkeys.WriteKeyPair(dir, "iamdev1", true)
		require.ErrorContains(t, err, "已有密钥对未改动")
		assert.Equal(t, oldPriv, mustRead(t, kp.PrivateKeyFile), "旧私钥保留")
		assertNoTemp(t, dir)
	})

	t.Run("临时文件写入失败", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() == 0 {
			t.Skip("root 不受目录权限限制")
		}
		dir := filepath.Join(t.TempDir(), "keys")
		kp, err := jwtkeys.WriteKeyPair(dir, "iamdev1", false)
		require.NoError(t, err)
		oldPriv, oldPub := mustRead(t, kp.PrivateKeyFile), mustRead(t, kp.PublicKeyFile)
		// 目录不可写：临时文件无法创建，模拟写入失败
		require.NoError(t, os.Chmod(dir, 0o500))
		t.Cleanup(func() { _ = os.Chmod(dir, fsutil.DirPerm) })

		_, err = jwtkeys.WriteKeyPair(dir, "iamdev1", true)
		require.Error(t, err)
		assert.Equal(t, oldPriv, mustRead(t, kp.PrivateKeyFile))
		assert.Equal(t, oldPub, mustRead(t, kp.PublicKeyFile))
		assertNoTemp(t, dir)
	})

	t.Run("私钥路径被目录占用", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		kp, err := jwtkeys.WriteKeyPair(dir, "iamdev1", false)
		require.NoError(t, err)
		require.NoError(t, os.Remove(kp.PrivateKeyFile))
		require.NoError(t, os.Mkdir(kp.PrivateKeyFile, 0o700))

		_, err = jwtkeys.WriteKeyPair(dir, "iamdev1", true)
		require.ErrorContains(t, err, "不配对")
		assertNoTemp(t, dir)
	})
}

// assertNoTemp 断言目录中没有残留 fsutil 的临时文件。
func assertNoTemp(t *testing.T, dir string) {
	t.Helper()
	tmps, err := filepath.Glob(filepath.Join(dir, ".iotctl-*.tmp"))
	require.NoError(t, err)
	assert.Empty(t, tmps)
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(b)
}
