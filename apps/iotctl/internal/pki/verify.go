package pki

import (
	"context"
	stdcrypto "crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// 检查结果级别。
const (
	// LevelOK 表示检查通过。
	LevelOK = "ok"
	// LevelWarn 表示需要关注但不影响使用（如即将到期）。
	LevelWarn = "warn"
	// LevelError 表示 CA 不可用或不一致。
	LevelError = "error"
)

// Finding 是一条检查结果（不含任何秘密）。
type Finding struct {
	// Level 为 ok / warn / error。
	Level string `json:"level"`
	// Target 为检查对象，如 "root G1"、"cross-root-g2-by-g1.crt"。
	Target string `json:"target"`
	// Message 为结果说明。
	Message string `json:"message"`
}

// Report 是 Verify 的结果。
type Report struct {
	// Findings 为全部检查结果。
	Findings []Finding `json:"findings"`
}

// OK 表示没有 error 级别的结果。
func (r *Report) OK() bool {
	for _, f := range r.Findings {
		if f.Level == LevelError {
			return false
		}
	}
	return true
}

func (r *Report) add(level, target, format string, args ...any) {
	r.Findings = append(r.Findings, Finding{Level: level, Target: target, Message: fmt.Sprintf(format, args...)})
}

// Verify 检查目录中全部未退役的 CA：证书指纹与清单一致；私钥可解密且与证书公钥匹配（私钥不输出）；
// 签发关系与证书链可验证；有效期（active 的 CA 在 warnWithin 内到期时给出警告）；交叉证书的签名与公钥；
// ca-chain.pem 与清单一致并可验证到信任库；用当前中间 CA 在内存中签发一张临时终端证书，
// 验证它既能经 ca-chain.pem 验证到 trust-bundle.pem，也能被只信任任一旧根的设备经交叉证书验证（临时证书与私钥不落盘）。
func (m *Manager) Verify(ctx context.Context, warnWithin time.Duration) (*Report, error) {
	man, err := m.Load()
	if err != nil {
		return nil, err
	}
	s, err := m.begin(ctx, man)
	if err != nil {
		return nil, err
	}
	rep := &Report{}
	certs := make(map[string]*x509.Certificate)
	var interKey *ecdsa.PrivateKey
	for i := range man.CAs {
		ca := &man.CAs[i]
		if ca.Status == StatusRetired {
			continue
		}
		cert, key := s.verifyCA(ctx, rep, ca)
		if cert == nil {
			continue
		}
		certs[ca.ID] = cert
		if ca.Kind == KindIntermediate && ca.Status == StatusActive {
			interKey = key
		}
	}
	for i := range man.CAs {
		ca := &man.CAs[i]
		if cert, ok := certs[ca.ID]; ok {
			s.verifyIssuer(rep, ca, cert, certs, warnWithin)
		}
	}
	var crosses []*x509.Certificate
	for _, cc := range man.CrossCerts {
		if cert := s.verifyCross(rep, cc, certs); cert != nil {
			crosses = append(crosses, cert)
		}
	}
	chain := s.verifyChainFile(rep, certs)
	if chain != nil && interKey != nil {
		s.verifyLeafProbe(rep, chain, interKey, certs, crosses)
	}
	return rep, nil
}

// verifyCA 校验证书文件、指纹与私钥，返回解析出的证书（失败时返回 nil）与匹配的私钥（不可用时返回 nil）。
func (s *session) verifyCA(ctx context.Context, rep *Report, ca *CA) (*x509.Certificate, *ecdsa.PrivateKey) {
	target := fmt.Sprintf("%s G%d", ca.Kind, ca.Generation)
	der, err := readCertDER(filepath.Join(s.m.dir, ca.CertFile))
	if err != nil {
		rep.add(LevelError, target, "%v", err)
		return nil, nil
	}
	if fingerprint(der) != ca.FingerprintSHA256 {
		rep.add(LevelError, target, "证书指纹与清单不一致（文件被替换？）")
		return nil, nil
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		rep.add(LevelError, target, "解析证书: %v", err)
		return nil, nil
	}
	if !cert.IsCA || !cert.BasicConstraintsValid {
		rep.add(LevelError, target, "证书不是 CA 证书")
	}
	if ca.Kind == KindRoot && cert.MaxPathLen >= 0 {
		rep.add(LevelWarn, target, "根 CA 带路径长度限制 pathlen=%d：根轮换后经交叉证书的终端证书会超出限制而验证失败",
			cert.MaxPathLen)
	}
	key, err := s.unsealKey(ctx, ca)
	switch {
	case err != nil:
		rep.add(LevelError, target, "%v", err)
	case !key.PublicKey.Equal(cert.PublicKey):
		rep.add(LevelError, target, "私钥与证书公钥不匹配")
	default:
		rep.add(LevelOK, target, "私钥可解密且与证书匹配（DEK v%d）", ca.KeyVersion)
		return cert, key
	}
	return cert, nil
}

// verifyIssuer 校验签发关系、证书链与有效期。
func (s *session) verifyIssuer(rep *Report, ca *CA, cert *x509.Certificate, certs map[string]*x509.Certificate,
	warnWithin time.Duration,
) {
	target := fmt.Sprintf("%s G%d", ca.Kind, ca.Generation)
	issuer, ok := certs[ca.IssuerID]
	switch {
	case !ok:
		rep.add(LevelError, target, "签发者 %s 不存在或已退役", ca.IssuerID)
	case cert.CheckSignatureFrom(issuer) != nil:
		rep.add(LevelError, target, "证书签名无法用签发者 %s 验证", ca.IssuerID)
	default:
		rep.add(LevelOK, target, "签发关系有效")
	}
	switch left := cert.NotAfter.Sub(s.now); {
	case left <= 0:
		level := LevelError
		if ca.Status != StatusActive {
			level = LevelWarn
		}
		rep.add(level, target, "证书已于 %s 过期", cert.NotAfter.UTC().Format(time.RFC3339))
	case ca.Status == StatusActive && left < warnWithin:
		rep.add(LevelWarn, target, "证书将于 %s 到期（剩余 %d 天），请安排轮换",
			cert.NotAfter.UTC().Format(time.RFC3339), int(left.Hours()/24))
	default:
		rep.add(LevelOK, target, "有效期至 %s", cert.NotAfter.UTC().Format(time.RFC3339))
	}
}

// verifyCross 校验交叉证书由旧根签发、公钥与新根一致；返回解析出的证书（仅在指纹与清单一致时，否则为 nil）。
func (s *session) verifyCross(rep *Report, cc CrossCert, certs map[string]*x509.Certificate) *x509.Certificate {
	der, err := readCertDER(filepath.Join(s.m.dir, cc.CertFile))
	if err != nil {
		rep.add(LevelError, cc.CertFile, "%v", err)
		return nil
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		rep.add(LevelError, cc.CertFile, "解析证书: %v", err)
		return nil
	}
	subject, okSub := certs[cc.SubjectID]
	issuer, okIss := certs[cc.IssuerID]
	if fingerprint(der) != cc.FingerprintSHA256 {
		rep.add(LevelError, cc.CertFile, "证书指纹与清单不一致")
		return nil
	}
	switch {
	case !okSub || !okIss:
		rep.add(LevelWarn, cc.CertFile, "关联的根 CA 已退役，交叉证书不再需要")
	case cert.CheckSignatureFrom(issuer) != nil:
		rep.add(LevelError, cc.CertFile, "交叉证书签名无法用旧根验证")
	case !samePublicKey(subject.PublicKey, cert.PublicKey):
		rep.add(LevelError, cc.CertFile, "交叉证书公钥与新根不一致")
	default:
		rep.add(LevelOK, cc.CertFile, "交叉证书有效")
	}
	return cert
}

// verifyChainFile 校验 ca-chain.pem（实际交给 pki 服务与 TLS 端点的文件）：恰好包含当前中间 CA 与其签发者两张证书、
// 指纹与清单一致，并能验证到 trust-bundle.pem。通过时返回链中的证书（中间 CA 在前），否则返回 nil。
func (s *session) verifyChainFile(rep *Report, certs map[string]*x509.Certificate) []*x509.Certificate {
	inter, err := s.man.Active(KindIntermediate)
	if err != nil {
		rep.add(LevelError, ChainFile, "%v", err)
		return nil
	}
	issuer, err := s.man.byID(inter.IssuerID)
	if err != nil {
		rep.add(LevelError, ChainFile, "%v", err)
		return nil
	}
	if _, ok := certs[inter.ID]; !ok {
		return nil // 已在 verifyCA 中报告
	}
	chain, err := readPEMCerts(filepath.Join(s.m.dir, ChainFile))
	if err != nil {
		rep.add(LevelError, ChainFile, "%v", err)
		return nil
	}
	want := []*CA{inter, issuer}
	if len(chain) != len(want) {
		rep.add(LevelError, ChainFile, "应包含当前中间 CA 与其签发者共 %d 张证书，实际 %d 张", len(want), len(chain))
		return nil
	}
	for i, ca := range want {
		if fingerprint(chain[i].Raw) != ca.FingerprintSHA256 {
			rep.add(LevelError, ChainFile, "第 %d 张证书与清单中的 %s G%d 不一致（文件被替换或未同步？）",
				i+1, ca.Kind, ca.Generation)
			return nil
		}
	}
	roots, err := s.trustBundle()
	if err != nil {
		rep.add(LevelError, TrustBundleFile, "%v", err)
		return nil
	}
	if _, err := chain[0].Verify(s.verifyOptions(roots, chain[1:])); err != nil {
		rep.add(LevelError, ChainFile, "当前中间 CA 无法验证到信任库中的根: %v", err)
		return nil
	}
	rep.add(LevelOK, ChainFile, "与清单一致，可验证到信任库")
	return chain
}

// verifyLeafProbe 用当前中间 CA 在内存中签发一张临时终端证书（不落盘），验证真实的终端证书链：
// 经 ca-chain.pem 验证到 trust-bundle.pem；对每个未退役的旧根，只信任该旧根、借助交叉证书也能验证。
func (s *session) verifyLeafProbe(rep *Report, chain []*x509.Certificate, interKey *ecdsa.PrivateKey,
	certs map[string]*x509.Certificate, crosses []*x509.Certificate,
) {
	const target = "终端证书探针"
	leaf, err := s.probeLeaf(chain[0], interKey)
	if err != nil {
		rep.add(LevelError, target, "%v", err)
		return
	}
	roots, err := s.trustBundle()
	if err != nil {
		rep.add(LevelError, target, "%v", err)
		return
	}
	if _, err := leaf.Verify(s.verifyOptions(roots, chain)); err != nil {
		rep.add(LevelError, target, "当前中间 CA 签发的终端证书无法经 %s 验证到信任库: %v", ChainFile, err)
		return
	}
	rep.add(LevelOK, target, "当前中间 CA 签发的终端证书可经 %s 验证到信任库", ChainFile)
	activeIssuer := chain[1]
	for i := range s.man.CAs {
		ca := &s.man.CAs[i]
		root, ok := certs[ca.ID]
		if ca.Kind != KindRoot || !ok || root.Equal(activeIssuer) {
			continue
		}
		only := x509.NewCertPool()
		only.AddCert(root)
		label := fmt.Sprintf("%s（只信任 root G%d）", target, ca.Generation)
		if _, err := leaf.Verify(s.verifyOptions(only, append([]*x509.Certificate{chain[0]}, crosses...))); err != nil {
			rep.add(LevelError, label, "只信任 root G%d 的设备无法经交叉证书验证当前链: %v", ca.Generation, err)
			continue
		}
		rep.add(LevelOK, label, "只信任 root G%d 的设备可经交叉证书验证当前链", ca.Generation)
	}
}

// probeLeaf 由中间 CA 签发一张临时终端证书（新生成的私钥随即丢弃）。
func (s *session) probeLeaf(inter *x509.Certificate, interKey *ecdsa.PrivateKey) (*x509.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("生成探针私钥: %w", err)
	}
	notAfter := s.now.Add(time.Hour)
	if inter.NotAfter.Before(notAfter) {
		notAfter = inter.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber: randomSerial(),
		Subject:      pkix.Name{CommonName: "iotctl verify probe"},
		NotBefore:    s.now.Add(-clockSkew),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, inter, &key.PublicKey, interKey)
	if err != nil {
		return nil, fmt.Errorf("签发探针证书: %w", err)
	}
	return x509.ParseCertificate(der)
}

// trustBundle 读取 trust-bundle.pem 为证书池。
func (s *session) trustBundle() (*x509.CertPool, error) {
	bundle, err := os.ReadFile(filepath.Join(filepath.Clean(s.m.dir), TrustBundleFile))
	if err != nil {
		return nil, fmt.Errorf("读取信任库: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle) {
		return nil, fmt.Errorf("%s 中没有可用的证书", TrustBundleFile)
	}
	return roots, nil
}

func (s *session) verifyOptions(roots *x509.CertPool, intermediates []*x509.Certificate) x509.VerifyOptions {
	pool := x509.NewCertPool()
	for _, c := range intermediates {
		pool.AddCert(c)
	}
	return x509.VerifyOptions{
		Roots: roots, Intermediates: pool, CurrentTime: s.now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	}
}

// readPEMCerts 读取 PEM 文件中的全部证书。
func readPEMCerts(path string) ([]*x509.Certificate, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("读取 %s: %w", filepath.Base(path), err)
	}
	var out []*x509.Certificate
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("%s 含有非证书的 PEM 块 %q", filepath.Base(path), block.Type)
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("解析 %s: %w", filepath.Base(path), err)
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s 中没有证书", filepath.Base(path))
	}
	return out, nil
}

func readCertDER(path string) ([]byte, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("读取证书: %w", err)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("%s 不是 PEM 证书", filepath.Base(path))
	}
	return block.Bytes, nil
}

// samePublicKey 判断两个公钥是否相同（标准库公钥类型都实现了 Equal）。
func samePublicKey(a, b stdcrypto.PublicKey) bool {
	k, ok := a.(interface {
		Equal(x stdcrypto.PublicKey) bool
	})
	return ok && k.Equal(b)
}
