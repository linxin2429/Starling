package kek_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/kek"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
)

// keyringFromDir 按服务的加载方式（ParseKeyring）读取目录中的本地 KEK。
func keyringFromDir(t *testing.T, dir string) *crypto.Keyring {
	t.Helper()
	kr, err := kek.LoadLocal(dir)
	require.NoError(t, err)
	keys, err := os.ReadFile(filepath.Join(dir, kek.KeysFile))
	require.NoError(t, err)
	ring, err := crypto.ParseKeyring(kr.Primary, string(keys))
	require.NoError(t, err)
	return ring
}

func TestLocalLifecycle(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "kek")

	v, err := kek.InitLocal(dir, false)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)
	info, err := os.Stat(filepath.Join(dir, kek.KeysFile))
	require.NoError(t, err)
	assert.Equal(t, fsutil.SecretPerm, info.Mode().Perm())

	_, err = kek.InitLocal(dir, false)
	require.ErrorIs(t, err, fsutil.ErrExists, "默认拒绝覆盖")

	ring1 := keyringFromDir(t, dir)
	ct := ring1.Encrypt([]byte("dek"), []byte("aad"))

	v, err = kek.RotateLocal(dir)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)
	ring2 := keyringFromDir(t, dir)
	assert.Equal(t, uint32(2), ring2.PrimaryVersion())
	assert.Equal(t, []uint32{1, 2}, ring2.Versions())
	pt, err := ring2.Decrypt(ct, []byte("aad"))
	require.NoError(t, err, "轮换后旧版本仍可解密")
	assert.Equal(t, "dek", string(pt))

	require.Error(t, kek.RetireLocal(dir, 2), "不能移除主版本")
	require.Error(t, kek.RetireLocal(dir, 9), "版本不存在")
	require.NoError(t, kek.RetireLocal(dir, 1))
	kr, err := kek.LoadLocal(dir)
	require.NoError(t, err)
	assert.Equal(t, []uint32{2}, kr.Versions())

	v, err = kek.InitLocal(dir, true)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v, "--force 重新初始化")
}

func TestLoadLocalErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		primary string
		keys    string
	}{
		{"主版本非数字", "x", "1:AAAA"},
		{"缺少冒号", "1", "abc"},
		{"版本号为 0", "1", "0:" + validKey()},
		{"base64 非法", "1", "1:***"},
		{"密钥环为空", "1", " , "},
		{"主版本不在密钥环中", "2", "1:" + validKey()},
		{"密钥长度错误", "1", "1:AAAA"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, kek.PrimaryFile), []byte(tt.primary), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, kek.KeysFile), []byte(tt.keys), 0o600))
			_, err := kek.LoadLocal(dir)
			require.Error(t, err)
		})
	}

	_, err := kek.LoadLocal(t.TempDir())
	require.Error(t, err, "缺少主版本文件")
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, kek.PrimaryFile), []byte("1"), 0o600))
	_, err = kek.LoadLocal(dir)
	require.Error(t, err, "缺少密钥环文件")
	_, err = kek.RotateLocal(t.TempDir())
	require.Error(t, err)
	require.Error(t, kek.RetireLocal(t.TempDir(), 1))
}

func validKey() string {
	return crypto.FormatKeyringEntry(1, crypto.GenerateKey())[2:]
}

func TestInitLocalUnwritable(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	blocker := filepath.Join(base, "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	_, err := kek.InitLocal(filepath.Join(blocker, "kek"), false)
	require.Error(t, err)
}

type fakeTransit struct {
	version             uint32
	ensureErr, rotErr   error
	versionErr          error
	ensured, rotateCall int
}

func (f *fakeTransit) EnsureKey(context.Context) error { f.ensured++; return f.ensureErr }
func (f *fakeTransit) Rotate(context.Context) error {
	f.rotateCall++
	if f.rotErr == nil {
		f.version++
	}
	return f.rotErr
}

func (f *fakeTransit) CurrentVersion(context.Context) (uint32, error) { return f.version, f.versionErr }

func TestTransit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ft := &fakeTransit{version: 1}
	v, err := kek.InitTransit(ctx, ft)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)
	v, err = kek.RotateTransit(ctx, ft)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)

	boom := errors.New("boom")
	_, err = kek.InitTransit(ctx, &fakeTransit{ensureErr: boom})
	require.ErrorIs(t, err, boom)
	_, err = kek.RotateTransit(ctx, &fakeTransit{rotErr: boom})
	require.ErrorIs(t, err, boom)
	_, err = kek.InitTransit(ctx, &fakeTransit{versionErr: boom})
	require.ErrorIs(t, err, boom)
}
