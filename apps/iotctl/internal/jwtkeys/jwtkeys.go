// Package jwtkeys 管理 Ed25519 签名密钥（SEC-40）：
//
//   - 密钥集（Manager）：初始化、两阶段轮换与退役，kid 为 JWK 指纹，带清单与 JWKS；
//   - 独立密钥对（WriteKeyPair）：按显式的小写 kid 生成一对密钥文件，用于 iam 用户令牌签名密钥
//     （jwt.active + jwt.keys.<kid>）与各服务的内部令牌密钥（iam 只登记公钥）。
//
// 密钥集的输出目录布局（全部由清单 jwt-keyset.json 描述）：
//
//	jwt-keyset.json   清单（非秘密）：当前签名密钥 kid 与每把密钥的状态、创建时间、文件名
//	jwt-<kid>.key     PKCS#8 PEM 私钥（0600），供签发方经 secret 文件注入
//	jwt-<kid>.pub     PKIX PEM 公钥（0644），供只验签的一方配置
//	jwks.json         全部未退役密钥的 JWKS（0644），校验方经 JWKS 发布或远程拉取
//
// 轮换遵循 authn.KeySet 的发布顺序：Rotate 生成 pending 密钥并发布到 JWKS（尚不签名）；
// 待全部校验方拿到新公钥后 Activate 切换签名密钥，原签名密钥降为 verify；
// 旧令牌全部过期（访问令牌有效期 15 分钟）后 Retire 删除 verify 密钥的文件。
package jwtkeys

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/linxin2429/Starling/apps/iotctl/internal/fsutil"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
)

// 文件名与格式。
const (
	// ManifestFile 是清单文件名。
	ManifestFile = "jwt-keyset.json"
	// JWKSFile 是 JWKS 文件名。
	JWKSFile = "jwks.json"
	// ManifestFormat 是清单格式版本。
	ManifestFormat = "iot-jwt-keyset-v1"
)

// 密钥状态。
const (
	// StatusActive 表示当前签名密钥（有且只有一把）。
	StatusActive = "active"
	// StatusPending 表示已发布到 JWKS、尚未用于签名的新密钥（至多一把）。
	StatusPending = "pending"
	// StatusVerify 表示只用于验签的旧密钥。
	StatusVerify = "verify"
)

// ErrNotInitialized 表示目录中没有清单。
var ErrNotInitialized = errors.New("jwtkeys: 目录中没有 " + ManifestFile + "，请先执行 jwt init")

// Key 是清单中的一把密钥（不含私钥）。
type Key struct {
	// ID 为 kid（RFC 7638 JWK 指纹）。
	ID string `json:"id"`
	// Status 为 active / pending / verify。
	Status string `json:"status"`
	// CreatedAt 为生成时间（UTC）。
	CreatedAt time.Time `json:"createdAt"`
	// PrivateKeyFile 为私钥文件名（相对清单所在目录）。
	PrivateKeyFile string `json:"privateKeyFile"`
	// PublicKeyFile 为公钥文件名（相对清单所在目录）。
	PublicKeyFile string `json:"publicKeyFile"`
}

// Manifest 是密钥集清单。
type Manifest struct {
	// Format 为清单格式版本。
	Format string `json:"format"`
	// Active 为当前签名密钥的 kid。
	Active string `json:"active"`
	// Keys 为全部未退役的密钥，按创建顺序排列。
	Keys []Key `json:"keys"`
}

// find 返回 kid 对应密钥的下标，不存在时返回 -1。
func (m *Manifest) find(kid string) int {
	return slices.IndexFunc(m.Keys, func(k Key) bool { return k.ID == kid })
}

// byStatus 返回第一把指定状态的密钥下标，不存在时返回 -1。
func (m *Manifest) byStatus(status string) int {
	return slices.IndexFunc(m.Keys, func(k Key) bool { return k.Status == status })
}

// Manager 管理一个目录中的 JWT 密钥集。
type Manager struct {
	dir   string
	clock clock.Clock
}

// NewManager 创建管理器；clk 为 nil 时使用系统时钟。
func NewManager(dir string, clk clock.Clock) *Manager {
	if clk == nil {
		clk = clock.Real()
	}
	return &Manager{dir: dir, clock: clk}
}

// Init 生成第一把签名密钥并写入清单与 JWKS，返回其 kid。清单已存在且 force 为 false 时返回 fsutil.ErrExists；
// force 为 true 时新清单写出后删除目录中其余的 jwt-*.key / jwt-*.pub（旧密钥集作废，不留无人引用的私钥文件）。
func (m *Manager) Init(force bool) (string, error) {
	path := filepath.Join(m.dir, ManifestFile)
	exists, err := fsutil.Exists(path)
	if err != nil {
		return "", err
	}
	if exists && !force {
		return "", fmt.Errorf("jwtkeys: %w: %s（确认需要覆盖时使用 --force）", fsutil.ErrExists, path)
	}
	man := &Manifest{Format: ManifestFormat}
	key, err := m.generate(man, StatusActive)
	if err != nil {
		return "", err
	}
	man.Active = key.ID
	if err := m.save(man); err != nil {
		return "", err
	}
	if exists {
		if err := m.removeStale(man); err != nil {
			return key.ID, err
		}
	}
	return key.ID, nil
}

// removeStale 删除目录中不被 man 引用的密钥文件（jwt-*.key、jwt-*.pub）。
// 按文件名约定匹配而非读取旧清单：旧清单可能已损坏（这正是常见的 --force 场景），也可能遗漏更早中断操作的残留。
func (m *Manager) removeStale(man *Manifest) error {
	keep := make(map[string]bool, 2*len(man.Keys))
	for _, k := range man.Keys {
		keep[k.PrivateKeyFile], keep[k.PublicKeyFile] = true, true
	}
	for _, pattern := range []string{"jwt-*.key", "jwt-*.pub"} {
		matches, err := filepath.Glob(filepath.Join(m.dir, pattern))
		if err != nil {
			return fmt.Errorf("jwtkeys: 列出旧密钥文件: %w", err)
		}
		for _, path := range matches {
			if keep[filepath.Base(path)] {
				continue
			}
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("jwtkeys: 删除旧密钥文件 %s: %w", filepath.Base(path), err)
			}
		}
	}
	return nil
}

// Rotate 生成新的 pending 密钥并发布到 JWKS，返回其 kid；activate 为 true 时立即切换为签名密钥
// （只适用于开发环境或已确认全部校验方会立即刷新 JWKS 的场景）。已有 pending 密钥时返回错误。
func (m *Manager) Rotate(activate bool) (string, error) {
	man, err := m.Load()
	if err != nil {
		return "", err
	}
	if i := man.byStatus(StatusPending); i >= 0 {
		return "", fmt.Errorf("jwtkeys: 已有待启用的密钥 %s，请先执行 jwt activate", man.Keys[i].ID)
	}
	key, err := m.generate(man, StatusPending)
	if err != nil {
		return "", err
	}
	if activate {
		if err := promote(man, key.ID); err != nil {
			return "", err
		}
	}
	return key.ID, m.save(man)
}

// Activate 把 pending 密钥（kid 为空时取唯一的 pending 密钥）切换为签名密钥，原签名密钥降为 verify。
func (m *Manager) Activate(kid string) (string, error) {
	man, err := m.Load()
	if err != nil {
		return "", err
	}
	if kid == "" {
		i := man.byStatus(StatusPending)
		if i < 0 {
			return "", errors.New("jwtkeys: 没有待启用的密钥，请先执行 jwt rotate")
		}
		kid = man.Keys[i].ID
	}
	if err := promote(man, kid); err != nil {
		return "", err
	}
	return kid, m.save(man)
}

// promote 把 kid 设为签名密钥；kid 必须处于 pending 状态。
func promote(man *Manifest, kid string) error {
	i := man.find(kid)
	if i < 0 || man.Keys[i].Status != StatusPending {
		return fmt.Errorf("jwtkeys: 密钥 %s 不存在或不是待启用状态", kid)
	}
	if a := man.find(man.Active); a >= 0 {
		man.Keys[a].Status = StatusVerify
	}
	man.Keys[i].Status = StatusActive
	man.Active = kid
	return nil
}

// Retire 移除一把 verify 状态的密钥及其文件（旧令牌已全部过期后调用）。
func (m *Manager) Retire(kid string) error {
	man, err := m.Load()
	if err != nil {
		return err
	}
	i := man.find(kid)
	if i < 0 {
		return fmt.Errorf("jwtkeys: 密钥 %s 不存在", kid)
	}
	if man.Keys[i].Status != StatusVerify {
		return fmt.Errorf("jwtkeys: 只能退役 verify 状态的密钥，%s 当前为 %s", kid, man.Keys[i].Status)
	}
	key := man.Keys[i]
	man.Keys = slices.Delete(man.Keys, i, i+1)
	// 先更新清单与 JWKS，再删除文件：中途失败只会留下无人引用的文件
	if err := m.save(man); err != nil {
		return err
	}
	for _, f := range []string{key.PrivateKeyFile, key.PublicKeyFile} {
		if err := os.Remove(filepath.Join(m.dir, f)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("jwtkeys: 删除 %s: %w", f, err)
		}
	}
	return nil
}

// Load 读取清单，并用 authn 的解析逻辑校验全部密钥文件可用。
func (m *Manager) Load() (*Manifest, error) {
	path := filepath.Join(m.dir, ManifestFile)
	exists, err := fsutil.Exists(path)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotInitialized
	}
	var man Manifest
	if err := fsutil.ReadJSON(path, &man); err != nil {
		return nil, fmt.Errorf("jwtkeys: %w", err)
	}
	if man.Format != ManifestFormat {
		return nil, fmt.Errorf("jwtkeys: 不支持的清单格式 %q", man.Format)
	}
	if _, err := m.KeySet(&man); err != nil {
		return nil, err
	}
	return &man, nil
}

// KeySet 按清单加载密钥并构造 authn.KeySet（与 iam 服务的加载方式一致），用于校验清单与文件一致。
func (m *Manager) KeySet(man *Manifest) (*authn.KeySet, error) {
	cfg := authn.KeySetConfig{Active: man.Active}
	for _, k := range man.Keys {
		kc := authn.KeyConfig{ID: k.ID}
		file := k.PublicKeyFile
		if k.Status == StatusActive {
			file = k.PrivateKeyFile
		}
		data, err := os.ReadFile(filepath.Join(filepath.Clean(m.dir), filepath.Base(file)))
		if err != nil {
			return nil, fmt.Errorf("jwtkeys: 读取密钥 %s: %w", k.ID, err)
		}
		if k.Status == StatusActive {
			kc.PrivateKey = string(data)
			clear(data)
		} else {
			kc.PublicKey = string(data)
		}
		cfg.Keys = append(cfg.Keys, kc)
	}
	ks, err := authn.NewKeySetFromConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("jwtkeys: 密钥集非法: %w", err)
	}
	return ks, nil
}

// generate 生成一把新密钥，写出私钥与公钥文件，并追加到清单（尚未保存清单）。
func (m *Manager) generate(man *Manifest, status string) (Key, error) {
	sk, err := authn.GenerateSigningKey()
	if err != nil {
		return Key{}, err
	}
	priv, err := sk.MarshalPEM()
	if err != nil {
		return Key{}, err
	}
	defer clear(priv)
	pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
	if err != nil {
		return Key{}, err
	}
	key := Key{
		ID: sk.ID, Status: status, CreatedAt: m.clock.Now().UTC(),
		PrivateKeyFile: "jwt-" + sk.ID + ".key", PublicKeyFile: "jwt-" + sk.ID + ".pub",
	}
	if err := fsutil.WriteFile(filepath.Join(m.dir, key.PrivateKeyFile), priv, fsutil.SecretPerm, false); err != nil {
		return Key{}, fmt.Errorf("jwtkeys: %w", err)
	}
	if err := fsutil.WriteFile(filepath.Join(m.dir, key.PublicKeyFile), pub, fsutil.PublicPerm, false); err != nil {
		return Key{}, fmt.Errorf("jwtkeys: %w", err)
	}
	man.Keys = append(man.Keys, key)
	return key, nil
}

// save 校验并写出 JWKS 与清单（清单最后写，作为提交点）。
func (m *Manager) save(man *Manifest) error {
	ks, err := m.KeySet(man)
	if err != nil {
		return err
	}
	jwks, err := json.MarshalIndent(ks.JWKS(), "", "  ")
	if err != nil {
		return fmt.Errorf("jwtkeys: 编码 JWKS: %w", err)
	}
	jwksPath := filepath.Join(m.dir, JWKSFile)
	if err := fsutil.WriteFile(jwksPath, append(jwks, '\n'), fsutil.PublicPerm, true); err != nil {
		return fmt.Errorf("jwtkeys: %w", err)
	}
	if err := fsutil.WriteJSON(filepath.Join(m.dir, ManifestFile), man, fsutil.PublicPerm, true); err != nil {
		return fmt.Errorf("jwtkeys: %w", err)
	}
	return nil
}
