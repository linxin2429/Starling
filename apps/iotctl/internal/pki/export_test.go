package pki

import (
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"errors"
)

// UnsealForTest 解密证书 cert 对应 CA 的私钥，供测试用真实的 CA 私钥签发终端证书（只在测试中编译）。
func (m *Manager) UnsealForTest(ctx context.Context, cert *x509.Certificate) (*ecdsa.PrivateKey, error) {
	man, err := m.Load()
	if err != nil {
		return nil, err
	}
	s, err := m.begin(ctx, man)
	if err != nil {
		return nil, err
	}
	fp := fingerprint(cert.Raw)
	for i := range man.CAs {
		if man.CAs[i].FingerprintSHA256 == fp {
			return s.unsealKey(ctx, &man.CAs[i])
		}
	}
	return nil, errors.New("pki: 清单中没有该证书")
}
