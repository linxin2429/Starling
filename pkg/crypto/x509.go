package crypto

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
)

// AllowedKey 检查已解析的设备证书、租户 CA 或 CSR 的公钥算法和参数是否符合接入策略。
// 仅允许 ECDSA P-256 或 RSA 2048～4096 位且公钥指数为不小于 65537 的奇数。
// 调用方仍须完成证书链、用途、签名和设备身份核验。
func AllowedKey(key crypto.PublicKey) bool {
	switch k := key.(type) {
	case *ecdsa.PublicKey:
		return k != nil && k.Curve == elliptic.P256()
	case *rsa.PublicKey:
		if k == nil || k.N == nil || k.N.Sign() <= 0 {
			return false
		}
		n := k.N.BitLen()
		return n >= 2048 && n <= 4096 && k.E >= 65537 && k.E%2 == 1
	default:
		return false
	}
}

// AllowedSignature 检查证书和 CSR 的签名算法是否在平台允许范围内。调用方仍须验证签名。
func AllowedSignature(a x509.SignatureAlgorithm) bool {
	switch a {
	case x509.ECDSAWithSHA256, x509.ECDSAWithSHA384, x509.ECDSAWithSHA512,
		x509.SHA256WithRSA, x509.SHA384WithRSA, x509.SHA512WithRSA,
		x509.SHA256WithRSAPSS, x509.SHA384WithRSAPSS, x509.SHA512WithRSAPSS:
		return true
	default:
		return false
	}
}
