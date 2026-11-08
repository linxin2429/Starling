// Package kek 管理密钥加密密钥（KEK）的初始化与轮换（SEC-20）。
//
// 两种提供方与 pkg/crypto 的 KMS 配置一一对应：
//
//   - local（仅开发与测试）：KEK 保存在输出目录的两个文件中，供服务经 *_FILE 注入：
//     kek.keys（0600，ParseKeyring 格式 "1:<base64>,2:<base64>"）→ IOT_<SVC>_KMS__LOCAL__KEYS_FILE；
//     kek.primary（0644，主版本号）→ IOT_<SVC>_KMS__LOCAL__PRIMARY_FILE。
//     轮换时追加新版本并切换主版本，旧版本保留用于解密，直到全部 wrapped DEK 完成 Rewrap 后再 Retire。
//   - transit（生产）：KEK 由 OpenBao / Vault Transit 托管，明文永不离开 KMS；初始化即 EnsureKey，轮换即 Rotate。
package kek

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
)

// 本地 KEK 文件名。
const (
	// KeysFile 是本地 keyring 文件名（秘密）。
	KeysFile = "kek.keys"
	// PrimaryFile 是主版本号文件名（非秘密）。
	PrimaryFile = "kek.primary"
)

// LocalKeyring 是本地 KEK 密钥环的文件形态。
type LocalKeyring struct {
	// Primary 是加密使用的主版本号。
	Primary uint32
	// Keys 是版本号 → 32 字节密钥。
	Keys map[uint32][]byte
}

// Versions 返回全部版本号（升序）。
func (k *LocalKeyring) Versions() []uint32 {
	vs := slices.Collect(maps.Keys(k.Keys))
	slices.Sort(vs)
	return vs
}

// Clear 清除内存中的密钥字节。
func (k *LocalKeyring) Clear() {
	for _, key := range k.Keys {
		clear(key)
	}
}

// spec 返回 ParseKeyring 格式的配置串（按版本升序）。
func (k *LocalKeyring) spec() string {
	items := make([]string, 0, len(k.Keys))
	for _, v := range k.Versions() {
		items = append(items, crypto.FormatKeyringEntry(v, k.Keys[v]))
	}
	return strings.Join(items, ",")
}

// validate 用 pkg/crypto 的解析逻辑校验密钥环（长度、全零、主版本存在）。
func (k *LocalKeyring) validate() error {
	_, err := crypto.ParseKeyring(k.Primary, k.spec())
	return err
}

// InitLocal 在 dir 中生成版本 1 的本地 KEK，返回主版本号。文件已存在且 force 为 false 时返回 fsutil.ErrExists。
func InitLocal(dir string, force bool) (uint32, error) {
	kr := &LocalKeyring{Primary: 1, Keys: map[uint32][]byte{1: crypto.GenerateKey()}}
	defer kr.Clear()
	if err := writeLocal(dir, kr, force); err != nil {
		return 0, err
	}
	return kr.Primary, nil
}

// LoadLocal 读取并校验 dir 中的本地 KEK。
func LoadLocal(dir string) (*LocalKeyring, error) {
	primaryRaw, err := os.ReadFile(filepath.Join(filepath.Clean(dir), PrimaryFile))
	if err != nil {
		return nil, fmt.Errorf("kek: 读取主版本: %w", err)
	}
	primary, err := strconv.ParseUint(strings.TrimSpace(string(primaryRaw)), 10, 32)
	if err != nil {
		return nil, fmt.Errorf("kek: 主版本号非法: %w", err)
	}
	keysRaw, err := os.ReadFile(filepath.Join(filepath.Clean(dir), KeysFile))
	if err != nil {
		return nil, fmt.Errorf("kek: 读取密钥环: %w", err)
	}
	defer clear(keysRaw)
	keys, err := parseKeys(strings.TrimSpace(string(keysRaw)))
	if err != nil {
		return nil, err
	}
	kr := &LocalKeyring{Primary: uint32(primary), Keys: keys}
	if err := kr.validate(); err != nil {
		kr.Clear()
		return nil, fmt.Errorf("kek: 密钥环非法: %w", err)
	}
	return kr, nil
}

// parseKeys 解析 "1:<base64>,2:<base64>"；格式错误的细节由 validate 中的 ParseKeyring 报告。
func parseKeys(spec string) (map[uint32][]byte, error) {
	keys := make(map[uint32][]byte)
	for item := range strings.SplitSeq(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		ver, enc, ok := strings.Cut(item, ":")
		if !ok {
			return nil, errors.New("kek: 密钥环配置项应为 <版本>:<base64 密钥>")
		}
		v, err := strconv.ParseUint(strings.TrimSpace(ver), 10, 32)
		if err != nil || v == 0 {
			return nil, fmt.Errorf("kek: 密钥环版本号 %q 非法", ver)
		}
		k, err := decodeKey(enc)
		if err != nil {
			return nil, fmt.Errorf("kek: 密钥版本 %d: %w", v, err)
		}
		keys[uint32(v)] = k
	}
	if len(keys) == 0 {
		return nil, errors.New("kek: 密钥环为空")
	}
	return keys, nil
}

// RotateLocal 生成新版本（当前最大版本 + 1）并设为主版本，旧版本保留；返回新版本号。
func RotateLocal(dir string) (uint32, error) {
	kr, err := LoadLocal(dir)
	if err != nil {
		return 0, err
	}
	defer kr.Clear()
	vs := kr.Versions()
	next := vs[len(vs)-1] + 1
	kr.Keys[next] = crypto.GenerateKey()
	kr.Primary = next
	if err := writeLocal(dir, kr, true); err != nil {
		return 0, err
	}
	return next, nil
}

// RetireLocal 移除不再使用的旧版本。不能移除主版本；调用前必须确认全部 wrapped DEK 已 Rewrap 到新版本。
func RetireLocal(dir string, version uint32) error {
	kr, err := LoadLocal(dir)
	if err != nil {
		return err
	}
	defer kr.Clear()
	if version == kr.Primary {
		return fmt.Errorf("kek: 不能移除主版本 %d", version)
	}
	if _, ok := kr.Keys[version]; !ok {
		return fmt.Errorf("kek: 版本 %d 不存在", version)
	}
	delete(kr.Keys, version)
	return writeLocal(dir, kr, true)
}

// writeLocal 先写密钥环再写主版本号：中途失败时旧主版本仍在新密钥环中，服务可以继续解密。
func writeLocal(dir string, kr *LocalKeyring, overwrite bool) error {
	if err := kr.validate(); err != nil {
		return fmt.Errorf("kek: %w", err)
	}
	keysPath := filepath.Join(dir, KeysFile)
	primaryPath := filepath.Join(dir, PrimaryFile)
	if !overwrite {
		for _, p := range []string{keysPath, primaryPath} {
			exists, err := fsutil.Exists(p)
			if err != nil {
				return err
			}
			if exists {
				return fmt.Errorf("kek: %w: %s（确认需要覆盖时使用 --force）", fsutil.ErrExists, p)
			}
		}
	}
	spec := []byte(kr.spec() + "\n")
	defer clear(spec)
	if err := fsutil.WriteFile(keysPath, spec, fsutil.SecretPerm, true); err != nil {
		return fmt.Errorf("kek: %w", err)
	}
	primary := strconv.FormatUint(uint64(kr.Primary), 10) + "\n"
	if err := fsutil.WriteFile(primaryPath, []byte(primary), fsutil.PublicPerm, true); err != nil {
		return fmt.Errorf("kek: %w", err)
	}
	return nil
}

// TransitAdmin 是 Transit KEK 的管理操作，由 *crypto.TransitKMS 实现。
type TransitAdmin interface {
	// EnsureKey 确保 derived 的 aes256-gcm96 KEK 存在。
	EnsureKey(ctx context.Context) error
	// Rotate 生成新的 KEK 版本。
	Rotate(ctx context.Context) error
	// CurrentVersion 返回当前加密使用的 KEK 版本。
	CurrentVersion(ctx context.Context) (uint32, error)
}

var _ TransitAdmin = (*crypto.TransitKMS)(nil)

// InitTransit 确保 Transit KEK 存在，返回当前版本号。
func InitTransit(ctx context.Context, t TransitAdmin) (uint32, error) {
	if err := t.EnsureKey(ctx); err != nil {
		return 0, fmt.Errorf("kek: 创建 Transit KEK: %w", err)
	}
	return currentVersion(ctx, t)
}

// RotateTransit 轮换 Transit KEK，返回新的当前版本号。
func RotateTransit(ctx context.Context, t TransitAdmin) (uint32, error) {
	if err := t.Rotate(ctx); err != nil {
		return 0, fmt.Errorf("kek: 轮换 Transit KEK: %w", err)
	}
	return currentVersion(ctx, t)
}

func currentVersion(ctx context.Context, t TransitAdmin) (uint32, error) {
	v, err := t.CurrentVersion(ctx)
	if err != nil {
		return 0, fmt.Errorf("kek: 读取 Transit KEK 版本: %w", err)
	}
	return v, nil
}

// decodeKey 解码标准 base64 编码的密钥。
func decodeKey(enc string) ([]byte, error) {
	k, err := base64.StdEncoding.DecodeString(strings.TrimSpace(enc))
	if err != nil {
		return nil, errors.New("不是合法的 base64")
	}
	return k, nil
}
