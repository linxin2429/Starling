package jwtkeys_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/jwtkeys"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/clock"
)

func jwksKIDs(t *testing.T, dir string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, jwtkeys.JWKSFile))
	require.NoError(t, err)
	var set authn.JWKS
	require.NoError(t, json.Unmarshal(data, &set))
	keys, err := set.PublicKeys()
	require.NoError(t, err)
	ids := make([]string, 0, len(keys))
	for _, k := range keys {
		ids = append(ids, k.ID)
	}
	return ids
}

func TestLifecycle(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "jwt")
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	m := jwtkeys.NewManager(dir, clk)

	_, err := m.Load()
	require.ErrorIs(t, err, jwtkeys.ErrNotInitialized)
	_, err = m.Rotate(false)
	require.ErrorIs(t, err, jwtkeys.ErrNotInitialized)

	k1, err := m.Init(false)
	require.NoError(t, err)
	info, err := os.Stat(filepath.Join(dir, "jwt-"+k1+".key"))
	require.NoError(t, err)
	assert.Equal(t, fsutil.SecretPerm, info.Mode().Perm(), "私钥只允许属主读写")
	_, err = m.Init(false)
	require.ErrorIs(t, err, fsutil.ErrExists)

	clk.Advance(time.Hour)
	k2, err := m.Rotate(false)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{k1, k2}, jwksKIDs(t, dir), "pending 密钥先发布到 JWKS")
	man, err := m.Load()
	require.NoError(t, err)
	assert.Equal(t, k1, man.Active, "rotate 不切换签名密钥")
	_, err = m.Rotate(false)
	require.Error(t, err, "已有 pending 密钥")

	_, err = m.Activate("unknown")
	require.Error(t, err)
	got, err := m.Activate("")
	require.NoError(t, err)
	assert.Equal(t, k2, got)
	man, err = m.Load()
	require.NoError(t, err)
	assert.Equal(t, k2, man.Active)
	assert.Equal(t, []string{jwtkeys.StatusVerify, jwtkeys.StatusActive}, []string{man.Keys[0].Status, man.Keys[1].Status})
	ks, err := m.KeySet(man)
	require.NoError(t, err)
	assert.Equal(t, k2, ks.SigningKeyID())
	_, err = m.Activate("")
	require.Error(t, err, "没有 pending 密钥")

	require.Error(t, m.Retire(k2), "不能退役签名密钥")
	require.Error(t, m.Retire("unknown"))
	require.NoError(t, m.Retire(k1))
	assert.Equal(t, []string{k2}, jwksKIDs(t, dir))
	_, err = os.Stat(filepath.Join(dir, "jwt-"+k1+".key"))
	require.ErrorIs(t, err, os.ErrNotExist, "退役后删除私钥文件")

	k3, err := m.Rotate(true)
	require.NoError(t, err)
	man, err = m.Load()
	require.NoError(t, err)
	assert.Equal(t, k3, man.Active, "--activate 立即切换")

	// --force：旧密钥集（含损坏的清单与更早的残留文件）全部作废，目录中只剩新密钥的文件
	require.NoError(t, os.WriteFile(filepath.Join(dir, "jwt-orphan.key"), []byte("x"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, jwtkeys.ManifestFile), []byte("{"), 0o644))
	k4, err := m.Init(true)
	require.NoError(t, err)
	man, err = m.Load()
	require.NoError(t, err)
	assert.Equal(t, k4, man.Active)
	assert.Len(t, man.Keys, 1)
	for _, pattern := range []string{"jwt-*.key", "jwt-*.pub"} {
		files, err := filepath.Glob(filepath.Join(dir, pattern))
		require.NoError(t, err)
		assert.Len(t, files, 1, pattern)
	}
	assert.FileExists(t, filepath.Join(dir, "jwt-"+k4+".key"))
}

func TestLoadErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(t *testing.T, dir string, man *jwtkeys.Manifest)
	}{
		{"格式版本错误", func(t *testing.T, dir string, man *jwtkeys.Manifest) {
			man.Format = "v0"
			require.NoError(t, fsutil.WriteJSON(filepath.Join(dir, jwtkeys.ManifestFile), man, 0o644, true))
		}},
		{"私钥文件缺失", func(t *testing.T, dir string, man *jwtkeys.Manifest) {
			require.NoError(t, os.Remove(filepath.Join(dir, man.Keys[0].PrivateKeyFile)))
		}},
		{"私钥文件损坏", func(t *testing.T, dir string, man *jwtkeys.Manifest) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, man.Keys[0].PrivateKeyFile), []byte("x"), 0o600))
		}},
		{"清单不是 JSON", func(t *testing.T, dir string, _ *jwtkeys.Manifest) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, jwtkeys.ManifestFile), []byte("{"), 0o600))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			m := jwtkeys.NewManager(dir, nil)
			_, err := m.Init(false)
			require.NoError(t, err)
			man, err := m.Load()
			require.NoError(t, err)
			tt.mutate(t, dir, man)
			_, err = m.Load()
			require.Error(t, err)
			_, err = m.Rotate(false)
			require.Error(t, err)
			_, err = m.Activate("")
			require.Error(t, err)
			require.Error(t, m.Retire("x"))
		})
	}
}

func TestInitUnwritable(t *testing.T) {
	t.Parallel()
	blocker := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	_, err := jwtkeys.NewManager(filepath.Join(blocker, "jwt"), nil).Init(false)
	require.Error(t, err)
}
