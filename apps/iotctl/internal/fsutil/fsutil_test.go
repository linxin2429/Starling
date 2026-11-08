package fsutil_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
)

func TestWriteFile(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "a", "b")
	path := filepath.Join(dir, "secret")

	require.NoError(t, fsutil.WriteFile(path, []byte("v1"), fsutil.SecretPerm, false))
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, fsutil.SecretPerm, info.Mode().Perm())
	dirInfo, err := os.Stat(dir)
	require.NoError(t, err)
	assert.Equal(t, fsutil.DirPerm, dirInfo.Mode().Perm())

	err = fsutil.WriteFile(path, []byte("v2"), fsutil.SecretPerm, false)
	require.ErrorIs(t, err, fsutil.ErrExists)
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "v1", string(got), "拒绝覆盖时保留原内容")

	require.NoError(t, fsutil.WriteFile(path, []byte("v3"), fsutil.PublicPerm, true))
	got, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "v3", string(got))
	info, err = os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, fsutil.PublicPerm, info.Mode().Perm())

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "不残留临时文件")
}

func TestWriteFileErrors(t *testing.T) {
	t.Parallel()
	base := t.TempDir()
	blocker := filepath.Join(base, "file")
	require.NoError(t, os.WriteFile(blocker, []byte("x"), 0o600))
	// 父路径是普通文件：无法创建目录
	require.Error(t, fsutil.WriteFile(filepath.Join(blocker, "x"), nil, fsutil.SecretPerm, false))
	require.Error(t, fsutil.EnsureDir(filepath.Join(blocker, "d")))
	// 目标是目录：rename 与 link 都失败
	target := filepath.Join(base, "dir")
	require.NoError(t, os.Mkdir(target, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(target, "child"), nil, 0o600))
	require.Error(t, fsutil.WriteFile(target, nil, fsutil.SecretPerm, true))
	require.ErrorIs(t, fsutil.WriteFile(target, nil, fsutil.SecretPerm, false), fsutil.ErrExists)
}

func TestJSON(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "m.json")
	type doc struct {
		A string `json:"a"`
	}
	require.NoError(t, fsutil.WriteJSON(path, doc{A: "x"}, fsutil.PublicPerm, false))
	var got doc
	require.NoError(t, fsutil.ReadJSON(path, &got))
	assert.Equal(t, "x", got.A)

	require.Error(t, fsutil.WriteJSON(path, make(chan int), fsutil.PublicPerm, true), "无法编码")
	require.Error(t, fsutil.ReadJSON(filepath.Join(t.TempDir(), "missing"), &got))
	require.NoError(t, os.WriteFile(path, []byte("{"), 0o600))
	require.Error(t, fsutil.ReadJSON(path, &got))
}

func TestExists(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ok, err := fsutil.Exists(dir)
	require.NoError(t, err)
	assert.True(t, ok)
	ok, err = fsutil.Exists(filepath.Join(dir, "missing"))
	require.NoError(t, err)
	assert.False(t, ok)
	blocker := filepath.Join(dir, "f")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	_, err = fsutil.Exists(blocker + "/x\x00")
	require.Error(t, err)
}
