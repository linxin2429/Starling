package device

import (
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"time"

	"github.com/linxin2429/Starling/protocol/devicesign"
)

// Credential 是设备凭证，输出时隐藏签名材料。证书与私钥在交给 SDK 后不可修改。
type Credential struct {
	secret string
	cert   *tls.Certificate
}

// DeviceSecret 用一机一密设备的原始密钥构造凭证。
//
//nolint:revive // 与设备协议和库接口中的 DeviceSecret 同名。
func DeviceSecret(secret string) Credential { return Credential{secret: secret} }

// Certificate 用设备证书和私钥构造双向 TLS 凭证。私钥可由硬件实现 crypto.Signer。
func Certificate(cert tls.Certificate) Credential { return Credential{cert: &cert} }

// String 隐藏设备的密钥材料。
func (Credential) String() string { return "******" }

// GoString 隐藏调试输出中的设备密钥材料。
func (Credential) GoString() string { return "******" }

// LogValue 避免结构化日志泄露密钥材料。
func (Credential) LogValue() slog.Value { return slog.StringValue("******") }

// MarshalJSON 隐藏序列化后的设备密钥材料。
func (Credential) MarshalJSON() ([]byte, error) { return []byte(`"******"`), nil }

func (c Credential) validate() error {
	if c.cert != nil {
		_, ok := c.cert.PrivateKey.(crypto.Signer)
		if len(c.cert.Certificate) == 0 || !ok {
			return errors.New("device: 证书或签名私钥缺失")
		}
		return nil
	}
	if len(c.secret) != 32 {
		return errSecret
	}
	for _, ch := range c.secret {
		if (ch < 'a' || ch > 'z') && (ch < 'A' || ch > 'Z') && (ch < '0' || ch > '9') {
			return errSecret
		}
	}
	return nil
}

func (c Credential) password(clientID string, now time.Time, ttl time.Duration) (string, error) {
	if c.cert == nil {
		return devicesign.NewPassword(clientID, clientID, now.Add(ttl).Unix(), []byte(c.secret)), nil
	}
	leaf, err := x509.ParseCertificate(c.cert.Certificate[0])
	if err != nil || leaf.Subject.CommonName != clientID || now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return "", errCertificate
	}
	return "", nil
}

var (
	errSecret      = errors.New("device: 密钥应为 32 位字母或数字")
	errCertificate = errors.New("device: 证书身份或有效期校验失败")
)
