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

// WriteFile 原子地写入文件：先在同一目录写临时文件（权限 perm）并 fsync，再落到目标路径（语义见 StagedFile.Commit）。
func WriteFile(path string, data []byte, perm fs.FileMode, overwrite bool) error {
	st, err := StageFile(path, data, perm)
	if err != nil {
		return err
	}
	defer st.Discard()
	return st.Commit(overwrite)
}

// StagedFile 是已写入并 fsync、尚未落到目标路径的临时文件（与目标同目录）。
// 需要多个文件一起替换时，先全部 StageFile 成功再依次 Commit，写入失败不会改动任何已有文件。
type StagedFile struct {
	tmp  string
	path string
}

// StageFile 在 path 所在目录（不存在时以 DirPerm 创建）写临时文件（权限 perm）并 fsync。
// 调用方须在结束时调用 Discard 清理未提交的临时文件。
func StageFile(path string, data []byte, perm fs.FileMode) (*StagedFile, error) {
	dir := filepath.Dir(path)
	if err := EnsureDir(dir); err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp(dir, ".iotctl-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("创建临时文件: %w", err)
	}
	st := &StagedFile{tmp: tmp.Name(), path: path}
	if err := writeAndSync(tmp, data, perm); err != nil {
		st.Discard()
		return nil, fmt.Errorf("写入 %s: %w", path, err)
	}
	return st, nil
}

// Commit 把临时文件落到目标路径。overwrite 为 false 时用硬链接落盘，目标已存在则返回 ErrExists（不存在竞态窗口）；
// 为 true 时用 rename 原子替换。读者只会看到完整的旧文件或完整的新文件。
func (s *StagedFile) Commit(overwrite bool) error {
	if overwrite {
		if err := os.Rename(s.tmp, s.path); err != nil {
			return fmt.Errorf("替换 %s: %w", s.path, err)
		}
		return nil
	}
	if err := os.Link(s.tmp, s.path); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%w: %s", ErrExists, s.path)
		}
		return fmt.Errorf("落盘 %s: %w", s.path, err)
	}
	return nil
}

// Discard 删除临时文件：rename 提交后临时文件已不存在，硬链接提交后只删除临时文件名，不影响目标文件。
func (s *StagedFile) Discard() { _ = os.Remove(s.tmp) }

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
