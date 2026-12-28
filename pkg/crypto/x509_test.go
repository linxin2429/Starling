package crypto

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"math/big"
	"testing"
)

func TestAllowedKey(t *testing.T) {
	t.Parallel()
	// 这里只构造参数边界。公钥的编码、点与签名由 X.509 解析器和验签流程检查。
	rsaKey := func(bits, e int) *rsa.PublicKey {
		return &rsa.PublicKey{N: new(big.Int).SetBit(big.NewInt(1), bits-1, 1), E: e}
	}
	for _, tc := range []struct {
		name string
		key  crypto.PublicKey
		want bool
	}{
		{"无公钥", nil, false},
		{"空 ECDSA", (*ecdsa.PublicKey)(nil), false},
		{"空 RSA", (*rsa.PublicKey)(nil), false},
		{"无模数", &rsa.PublicKey{}, false},
		{"负模数", &rsa.PublicKey{N: big.NewInt(-1), E: 65537}, false},
		{"P256", &ecdsa.PublicKey{Curve: elliptic.P256()}, true},
		{"P384", &ecdsa.PublicKey{Curve: elliptic.P384()}, false},
		{"RSA 位数不足", rsaKey(2047, 65537), false},
		{"RSA 下界", rsaKey(2048, 65537), true},
		{"RSA 上界", rsaKey(4096, 65537), true},
		{"RSA 位数过大", rsaKey(4097, 65537), false},
		{"RSA 指数过小", rsaKey(2048, 3), false},
		{"RSA 偶数指数", rsaKey(2048, 65538), false},
		{"RSA 其他奇数指数", rsaKey(3072, 65539), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := AllowedKey(tc.key); got != tc.want {
				t.Errorf("AllowedKey = %t，期望 %t", got, tc.want)
			}
		})
	}
}

func TestAllowedSignature(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		algorithm x509.SignatureAlgorithm
		want      bool
	}{
		{x509.ECDSAWithSHA256, true},
		{x509.ECDSAWithSHA384, true},
		{x509.ECDSAWithSHA512, true},
		{x509.SHA256WithRSA, true},
		{x509.SHA384WithRSA, true},
		{x509.SHA512WithRSA, true},
		{x509.SHA256WithRSAPSS, true},
		{x509.SHA384WithRSAPSS, true},
		{x509.SHA512WithRSAPSS, true},
		{x509.UnknownSignatureAlgorithm, false},
		{x509.SHA1WithRSA, false},
		{x509.ECDSAWithSHA1, false},
		{x509.MD5WithRSA, false},
		{x509.PureEd25519, false},
	} {
		t.Run(tc.algorithm.String(), func(t *testing.T) {
			t.Parallel()
			if got := AllowedSignature(tc.algorithm); got != tc.want {
				t.Errorf("AllowedSignature = %t，期望 %t", got, tc.want)
			}
		})
	}
}
