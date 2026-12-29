package data

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"time"

	platformcrypto "github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

func fingerprint(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}

// singlePEM 拒绝前后杂质、多段拼接和 PEM 头部。pem.Decode 自身会跳过损坏的前缀块。
func singlePEM(raw []byte, kind string) []byte {
	b := bytes.TrimSpace(raw)
	if !bytes.HasPrefix(b, []byte("-----BEGIN "+kind+"-----")) || bytes.Count(b, []byte("-----BEGIN ")) != 1 {
		return nil
	}
	block, rest := pem.Decode(b)
	if block == nil || block.Type != kind || len(block.Headers) != 0 || len(rest) != 0 {
		return nil
	}
	return block.Bytes
}

// csrKey 仅从验签成功的请求中提取公钥，Subject、SAN 和用途均由本服务重建。
func csrKey(raw, cn string) (crypto.PublicKey, error) {
	if raw == "" || len(raw) > 16<<10 {
		return nil, biz.ErrCSR
	}
	req, err := x509.ParseCertificateRequest(singlePEM([]byte(raw), "CERTIFICATE REQUEST"))
	if err != nil || req.Version != 0 || req.Subject.CommonName != cn || !allowedKey(req.PublicKey) {
		return nil, biz.ErrCSR
	}
	count := 0
	for _, name := range req.Subject.Names {
		if name.Type.Equal([]int{2, 5, 4, 3}) {
			count++
		}
	}
	if count != 1 || !allowedSignature(req.SignatureAlgorithm) || req.CheckSignature() != nil {
		return nil, biz.ErrCSR
	}
	return req.PublicKey, nil
}

// CSR 与接入端的证书检查共用同一策略。
func allowedKey(key crypto.PublicKey) bool { return platformcrypto.AllowedKey(key) }

func allowedSignature(a x509.SignatureAlgorithm) bool { return platformcrypto.AllowedSignature(a) }

func deviceKey(in biz.IssueInput, cn string) (crypto.PublicKey, []byte, error) {
	if !in.Generate {
		key, err := csrKey(in.CSR, cn)
		return key, nil, err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, biz.ErrUnavailable.WithCause(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, biz.ErrUnavailable.WithCause(err)
	}
	defer clear(der)
	return key.Public(), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// Sign 从平台表取得当前代的受保护材料。X.509 时间精度为秒。
func (s *Store) Sign(ctx context.Context, in biz.IssueInput, at time.Time) (*biz.Certificate, []byte, error) {
	cn := identity.ClientID(in.ProductKey, in.DeviceName)
	pub, private, err := deviceKey(in, cn)
	if err != nil {
		return nil, nil, err
	}
	issuer, err := s.active(ctx, at)
	if err != nil {
		clear(private)
		return nil, nil, err
	}
	c, err := issuer.issue(cn, pub, at.UTC().Truncate(time.Second), in.Validity)
	if err != nil {
		clear(private)
		return nil, nil, err
	}
	return c, private, nil
}

func (issuer *signer) issue(cn string, pub crypto.PublicKey, at time.Time, validity time.Duration,
) (*biz.Certificate, error) {
	start := at.Add(-5 * time.Minute)
	if start.Before(issuer.cert.NotBefore) {
		start = issuer.cert.NotBefore
	}
	end := at.Add(validity).Truncate(time.Second)
	if end.After(issuer.cert.NotAfter) || !end.After(at) {
		return nil, biz.ErrValidity
	}
	var serial [16]byte
	rand.Read(serial[:])
	serial[0] |= 0x80
	tpl := &x509.Certificate{
		SerialNumber: new(big.Int).SetBytes(serial[:]),
		Subject:      pkix.Name{CommonName: cn}, NotBefore: start, NotAfter: end,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true, IsCA: false,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, issuer.cert, pub, issuer.key)
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	return &biz.Certificate{
		SerialNumber: tpl.SerialNumber.Text(16), Fingerprint: fingerprint(der),
		PEM:   string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		Chain: issuer.ca.ChainPEM, IssuerID: issuer.ca.ID, StartTime: start, ExpireTime: end,
	}, nil
}
