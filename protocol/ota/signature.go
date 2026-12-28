// Package ota 实现升级通知和升级查询结果的参数校验、固件签名输入与验签（设备协议 §8.2、§8.4）。
// 平台用 Params.SigningInput 生成待签名的字节。设备先用 ParseParams 读取通知，下载后用 Params.Verify
// 核对本机产品标识、实际文件大小、SHA-256 和平台签名。差分写入前还须比对当前运行版本与 BaseVersion。
package ota

import (
	"cmp"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	"github.com/linxin2429/Starling/protocol/identity"
)

const (
	// SignSHA256 表示升级包使用 SHA-256 摘要并携带平台签名。
	SignSHA256 = "SHA256"
	// SignMD5 是旧设备的兼容模式，仅含摘要，没有平台签名。
	SignMD5 = "MD5"
	// MaxKeyIDBytes 是平台签名公钥标识的字节上限。
	MaxKeyIDBytes = 32
)

var (
	// ErrUnsigned 表示 MD5 升级包不支持签名或验签。
	ErrUnsigned = errors.New("ota: MD5 升级包没有平台签名")
	// ErrContentMismatch 表示实际下载的大小或摘要与通知不符。
	ErrContentMismatch = errors.New("ota: 固件大小或摘要不符")
	// ErrUnknownKey 表示设备没有内置对应的 Ed25519 公钥或该公钥长度不正确。
	ErrUnknownKey = errors.New("ota: 平台签名公钥不可用")
	// ErrInvalidSignature 表示缺少平台签名、编码错误或验签失败。
	ErrInvalidSignature = errors.New("ota: 平台签名无效")
)

// SigningInput 返回 Ed25519 直接签名的七行文本，保留版本原文和整包的空行，末尾没有换行。
// 平台在核对上传内容后即可调用，无须先填写任务、下载地址和平台签名。MD5 包返回 ErrUnsigned。
func (p Params) SigningInput(productKey string) ([]byte, error) {
	if p.SignMethod == SignMD5 {
		return nil, ErrUnsigned
	}
	if identity.ValidateProductKey(productKey) != nil || p.SignMethod != SignSHA256 || !p.validPackage() {
		return nil, ErrInvalidParams
	}
	const prefix = "starling-ota-v1\n"
	return []byte(prefix + productKey + "\n" + cmp.Or(p.Module, DefaultModule) + "\n" +
		p.Version + "\n" + p.BaseVersion + "\n" + strconv.FormatInt(p.Size, 10) + "\n" + p.Sign), nil
}

// Verify 对下载后的文件验签。productKey 取自设备自身，size 与 digest 须由设备对实际收到的字节计算。
// keys 是设备内置的公钥表，按通知中的 platformSignKeyId 选取。验签范围不包含任务及下载方式。
func (p Params) Verify(
	productKey string, size int64, digest [sha256.Size]byte, keys map[string]ed25519.PublicKey,
) error {
	input, err := p.SigningInput(productKey)
	if err != nil {
		return err
	}
	if size != p.Size || hex.EncodeToString(digest[:]) != p.Sign {
		return ErrContentMismatch
	}
	sig, err := p.signature()
	if err != nil {
		return err
	}
	key := keys[p.PlatformSignKeyID]
	if len(key) != ed25519.PublicKeySize {
		return ErrUnknownKey
	}
	if !ed25519.Verify(key, input, sig) {
		return ErrInvalidSignature
	}
	return nil
}

// signature 固定编码和解码后的长度，拒绝换行、非规范的填充位及非标准字母表。
func (p Params) signature() ([]byte, error) {
	if !validKeyID(p.PlatformSignKeyID) ||
		len(p.PlatformSign) != base64.StdEncoding.EncodedLen(ed25519.SignatureSize) {
		return nil, ErrInvalidSignature
	}
	sig, err := base64.StdEncoding.Strict().DecodeString(p.PlatformSign)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil, ErrInvalidSignature
	}
	return sig, nil
}

func validKeyID(s string) bool {
	return s != "" && len(s) <= MaxKeyIDBytes && strings.Trim(s, "abcdefghijklmnopqrstuvwxyz0123456789") == ""
}
