// Package fsutil 提供 iotctl 写出密钥材料与清单文件使用的文件操作：
// 原子写入（临时文件 + fsync + rename / link）、显式权限、默认拒绝覆盖。
//
// 秘密文件（私钥、keyring、wrapped DEK）一律使用 SecretPerm（0600），所在目录使用 DirPerm（0700）；
// 证书、公钥、JWKS 等公开文件使用 PublicPerm（0644）。
package fsutil

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// 文件与目录权限。
const (
	// SecretPerm 是秘密文件的权限：只有属主可读写。
	SecretPerm fs.FileMode = 0o600
	// PublicPerm 是公开文件（证书、公钥、清单）的权限。
	PublicPerm fs.FileMode = 0o644
	// DirPerm 是输出目录的权限：只有属主可访问。
	DirPerm fs.FileMode = 0o700
)

// ErrExists 表示目标文件已存在且未允许覆盖。
var ErrExists = errors.New("文件已存在")

// EnsureDir 创建目录（含上级目录），新建的目录权限为 DirPerm；目录已存在时不修改其权限。
func EnsureDir(dir string) error {
	if err := os.MkdirAll(dir, DirPerm); err != nil {
		return fmt.Errorf("创建目录 %s: %w", dir, err)
	}
	return nil
}

// WriteFile 原子地写入文件：先在同一目录写临时文件（权限 perm）并 fsync，再落到目标路径。
// overwrite 为 false 时用硬链接落盘，目标已存在则返回 ErrExists（不存在竞态窗口）；
// 为 true 时用 rename 原子替换。读者只会看到完整的旧文件或完整的新文件。
func WriteFile(path string, data []byte, perm fs.FileMode, overwrite bool) error {
	dir := filepath.Dir(path)
	if err := EnsureDir(dir); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".iotctl-*.tmp")
	if err != nil {
		return fmt.Errorf("创建临时文件: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := writeAndSync(tmp, data, perm); err != nil {
		return fmt.Errorf("写入 %s: %w", path, err)
	}
	if overwrite {
		if err := os.Rename(tmpName, path); err != nil {
			return fmt.Errorf("替换 %s: %w", path, err)
		}
		return nil
	}
	if err := os.Link(tmpName, path); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%w: %s", ErrExists, path)
		}
		return fmt.Errorf("落盘 %s: %w", path, err)
	}
	return nil
}

func writeAndSync(f *os.File, data []byte, perm fs.FileMode) error {
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// WriteJSON 以缩进 JSON 原子写入 v（末尾带换行）。
func WriteJSON(path string, v any, perm fs.FileMode, overwrite bool) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("编码 %s: %w", path, err)
	}
	return WriteFile(path, append(data, '\n'), perm, overwrite)
}

// ReadJSON 读取 JSON 文件到 v。
func ReadJSON(path string, v any) error {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return fmt.Errorf("读取 %s: %w", path, err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("解析 %s: %w", path, err)
	}
	return nil
}

// Exists 判断路径是否存在。
func Exists(path string) (bool, error) {
	_, err := os.Stat(path)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	default:
		return false, fmt.Errorf("检查 %s: %w", path, err)
	}
}
