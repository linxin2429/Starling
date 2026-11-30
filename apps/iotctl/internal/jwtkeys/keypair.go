package jwtkeys

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"github.com/linxin2429/Starling/apps/iotctl/internal/fsutil"
	"github.com/linxin2429/Starling/pkg/authn"
)

// kidRe 是独立密钥对的 kid 格式：小写字母与数字。配置加载会把环境变量键转为小写，
// kid 作为 jwt.keys.<kid> 等 map 键时只有全小写才能与 jwt.active 等取值一致，也能直接用于环境变量名。
var kidRe = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

// KeyPair 是 WriteKeyPair 写出的文件路径。
type KeyPair struct {
	// PrivateKeyFile 为 PKCS#8 PEM 私钥文件（0600）。
	PrivateKeyFile string
	// PublicKeyFile 为 PKIX PEM 公钥文件（0644）。
	PublicKeyFile string
}

// ValidateKID 校验独立密钥对的 kid（^[a-z0-9]{1,32}$）。
func ValidateKID(kid string) error {
	if !kidRe.MatchString(kid) {
		return fmt.Errorf("jwtkeys: kid %q 非法（只允许 1～32 位小写字母与数字）", kid)
	}
	return nil
}

// WriteKeyPair 生成一对 Ed25519 密钥，写出 <dir>/<kid>.key（PKCS#8 PEM，0600）与 <dir>/<kid>.pub（PKIX PEM，0644）。
// 用于由部署方显式命名 kid 的签名密钥（iam 用户令牌签名密钥、各服务内部令牌密钥），不维护清单与 JWKS。
// 任一文件已存在且 force 为 false 时返回 fsutil.ErrExists，且不写出任何文件；force 为 true 时替换两个文件。
// 两个文件都先写成临时文件并 fsync，写入失败时不改动已有的密钥对。
func WriteKeyPair(dir, kid string, force bool) (KeyPair, error) {
	if err := ValidateKID(kid); err != nil {
		return KeyPair{}, err
	}
	kp := KeyPair{PrivateKeyFile: filepath.Join(dir, kid+".key"), PublicKeyFile: filepath.Join(dir, kid+".pub")}
	if !force {
		if err := checkAbsent(kp); err != nil {
			return KeyPair{}, err
		}
	}
	sk, err := authn.GenerateSigningKey()
	if err != nil {
		return KeyPair{}, err
	}
	priv, err := sk.MarshalPEM()
	if err != nil {
		return KeyPair{}, err
	}
	defer clear(priv)
	pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
	if err != nil {
		return KeyPair{}, err
	}
	// 先把两个文件都写成同目录的临时文件并 fsync，全部成功后再提交：写入失败（磁盘满、权限等）不改动已有文件。
	privTmp, err := fsutil.StageFile(kp.PrivateKeyFile, priv, fsutil.SecretPerm)
	if err != nil {
		return KeyPair{}, fmt.Errorf("jwtkeys: %w", err)
	}
	defer privTmp.Discard()
	pubTmp, err := fsutil.StageFile(kp.PublicKeyFile, pub, fsutil.PublicPerm)
	if err != nil {
		return KeyPair{}, fmt.Errorf("jwtkeys: %w", err)
	}
	defer pubTmp.Discard()
	if force {
		err = replacePair(privTmp, pubTmp)
	} else {
		err = createPair(kp, privTmp, pubTmp)
	}
	if err != nil {
		return KeyPair{}, err
	}
	return kp, nil
}

// checkAbsent 确认私钥与公钥文件都不存在，否则返回 fsutil.ErrExists。
func checkAbsent(kp KeyPair) error {
	for _, path := range []string{kp.PrivateKeyFile, kp.PublicKeyFile} {
		exists, err := fsutil.Exists(path)
		if err != nil {
			return err
		}
		if exists {
			return fmt.Errorf("jwtkeys: %w: %s（确认需要覆盖时使用 --force）", fsutil.ErrExists, path)
		}
	}
	return nil
}

// createPair 以硬链接依次落盘私钥与公钥（目标已存在即失败）。公钥落盘失败时删除刚落盘的私钥，
// 避免留下与公钥不配对的文件（未指定 force 时两个文件原本都不存在）。
func createPair(kp KeyPair, privTmp, pubTmp *fsutil.StagedFile) error {
	if err := privTmp.Commit(false); err != nil {
		return fmt.Errorf("jwtkeys: %w", err)
	}
	if err := pubTmp.Commit(false); err != nil {
		if rerr := os.Remove(kp.PrivateKeyFile); rerr != nil {
			err = errors.Join(err, fmt.Errorf("删除不完整的私钥文件: %w", rerr))
		}
		return fmt.Errorf("jwtkeys: %w", err)
	}
	return nil
}

// replacePair 依次以 rename 替换公钥与私钥。公钥替换失败时旧密钥对保持不变；
// 公钥已替换而私钥替换失败时，目录中是新公钥与旧私钥，须排除原因后重新执行。
func replacePair(privTmp, pubTmp *fsutil.StagedFile) error {
	if err := pubTmp.Commit(true); err != nil {
		return fmt.Errorf("jwtkeys: %w（已有密钥对未改动）", err)
	}
	if err := privTmp.Commit(true); err != nil {
		return fmt.Errorf("jwtkeys: %w（公钥已替换而私钥未替换，密钥对不配对，排除原因后用 --force 重新生成）", err)
	}
	return nil
}
