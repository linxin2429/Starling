// Package pki 初始化与轮换平台根 CA / 中间 CA（设计文档 §6 pki、SEC-24、SEC-31）。
//
// 算法为 ECDSA P-256：根 CA（自签名，不设路径长度限制）签发中间 CA（pathlen 0），中间 CA 由 pki 服务用于签发设备证书。
// 根 CA 与交叉证书不设 pathlen：根轮换后只信任旧根的设备要构建「终端证书 → 中间 CA → 交叉证书（新根）→ 旧根」，
// 旧根之下有两张非自签发的 CA 证书，每多轮换一次再多一张；若根 CA 带 pathlen=1，经交叉证书的终端证书会因
// 超出路径长度限制而验证失败（RFC 5280 §4.2.1.9）。签发终端证书的约束由中间 CA 的 pathlen 0 保证。
// 私钥只以信封加密的形式落盘（AGENTS.md §8）：用 pkg/crypto 的 Envelope 加密 PKCS#8 私钥，
// 数据密钥（DEK）经 KMS 的 KEK 包裹后保存在同目录的 dek-store.json；明文私钥只在进程内存中短暂存在，绝不输出。
//
// 输出目录布局（全部由清单 pki.json 描述）：
//
//	pki.json                        清单：各代 CA 的 ID、状态、有效期、指纹、文件名（非秘密）
//	dek-store.json                  wrapped DEK（0600）
//	root-ca-g<N>.crt / .key.sealed  第 N 代根 CA 证书（0644）与 sealed 私钥（0600）
//	intermediate-ca-g<N>.crt / .key.sealed
//	cross-root-g<N>-by-g<M>.crt     根轮换时旧根为新根签发的交叉证书
//	ca-chain.pem                    当前中间 CA + 当前根 CA
//	trust-bundle.pem                全部未退役的根 CA（设备与客户端的信任库）
//
// CA 状态：active（当前使用，每类一个）→ previous（已被轮换，仍在信任库中、其签发的证书仍有效）→ retired（移出信任库）。
package pki

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/fsutil"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

// 文件名与格式。
const (
	// ManifestFile 是清单文件名。
	ManifestFile = "pki.json"
	// ChainFile 是当前证书链文件名。
	ChainFile = "ca-chain.pem"
	// TrustBundleFile 是信任库文件名。
	TrustBundleFile = "trust-bundle.pem"
	// ManifestFormat 是清单格式版本。
	ManifestFormat = "iot-pki-v1"
)

// CA 类型。
const (
	// KindRoot 表示根 CA。
	KindRoot = "root"
	// KindIntermediate 表示中间 CA。
	KindIntermediate = "intermediate"
)

// CA 状态。
const (
	// StatusActive 表示当前使用的 CA。
	StatusActive = "active"
	// StatusPrevious 表示已被轮换但仍受信任的 CA。
	StatusPrevious = "previous"
	// StatusRetired 表示已移出信任库的 CA。
	StatusRetired = "retired"
)

// clockSkew 是证书 NotBefore 相对当前时间的回拨量，容忍设备与服务器之间的时钟偏差。
const clockSkew = 5 * time.Minute

// ErrNotInitialized 表示目录中没有清单。
var ErrNotInitialized = errors.New("pki: 目录中没有 " + ManifestFile + "，请先执行 ca init")

// CA 是清单中的一代 CA（不含私钥）。
type CA struct {
	// ID 为 CA 标识（UUIDv7），也是私钥密文 AAD 的行 ID。
	ID string `json:"id"`
	// Kind 为 root 或 intermediate。
	Kind string `json:"kind"`
	// Generation 为同类 CA 的代数，从 1 开始。
	Generation int `json:"generation"`
	// Status 为 active / previous / retired。
	Status string `json:"status"`
	// Subject 为证书主题。
	Subject string `json:"subject"`
	// IssuerID 为签发者 CA 的 ID；根 CA 为自身 ID。
	IssuerID string `json:"issuerId"`
	// SerialHex 为证书序列号（十六进制）。
	SerialHex string `json:"serial"`
	// NotBefore、NotAfter 为证书有效期。
	NotBefore time.Time `json:"notBefore"`
	NotAfter  time.Time `json:"notAfter"`
	// CertFile、KeyFile 为证书与 sealed 私钥的文件名。
	CertFile string `json:"certFile"`
	KeyFile  string `json:"keyFile"`
	// FingerprintSHA256 为证书 DER 的 SHA-256 指纹（十六进制）。
	FingerprintSHA256 string `json:"fingerprintSha256"`
	// KeyVersion 为私钥密文使用的 DEK 版本。
	KeyVersion uint32 `json:"keyVersion"`
	// CreatedAt 为创建时间（UTC）。
	CreatedAt time.Time `json:"createdAt"`
}

// CrossCert 是根轮换时旧根为新根签发的交叉证书。
type CrossCert struct {
	// SubjectID 为被签发的新根 CA 的 ID。
	SubjectID string `json:"subjectId"`
	// IssuerID 为签发者（旧根 CA）的 ID。
	IssuerID string `json:"issuerId"`
	// CertFile 为证书文件名。
	CertFile string `json:"certFile"`
	// FingerprintSHA256 为证书指纹。
	FingerprintSHA256 string `json:"fingerprintSha256"`
	// NotAfter 为证书到期时间。
	NotAfter time.Time `json:"notAfter"`
}

// Manifest 是 CA 清单。
type Manifest struct {
	// Format 为清单格式版本。
	Format string `json:"format"`
	// CAs 为全部 CA，按创建顺序排列。
	CAs []CA `json:"cas"`
	// CrossCerts 为交叉证书。
	CrossCerts []CrossCert `json:"crossCerts,omitempty"`
}

// Active 返回指定类型的当前 CA。
func (m *Manifest) Active(kind string) (*CA, error) {
	for i := range m.CAs {
		if m.CAs[i].Kind == kind && m.CAs[i].Status == StatusActive {
			return &m.CAs[i], nil
		}
	}
	return nil, fmt.Errorf("pki: 清单中没有处于 active 状态的 %s CA", kind)
}

// byID 返回指定 ID 的 CA。
func (m *Manifest) byID(id string) (*CA, error) {
	for i := range m.CAs {
		if m.CAs[i].ID == id {
			return &m.CAs[i], nil
		}
	}
	return nil, fmt.Errorf("pki: CA %s 不存在", id)
}

// nextGeneration 返回指定类型的下一代编号。
func (m *Manifest) nextGeneration(kind string) int {
	n := 0
	for i := range m.CAs {
		if m.CAs[i].Kind == kind {
			n = max(n, m.CAs[i].Generation)
		}
	}
	return n + 1
}

// Options 是 CA 的主题与有效期参数。
type Options struct {
	// Organization 为证书主题的组织名。
	Organization string
	// RootCommonName、IntermediateCommonName 为通用名前缀，实际 CN 追加代数，如 "IoT Platform Root CA G1"。
	RootCommonName         string
	IntermediateCommonName string
	// RootValidity、IntermediateValidity 为有效期；中间 CA 的到期时间不会晚于其根 CA。
	RootValidity         time.Duration
	IntermediateValidity time.Duration
}

// DefaultOptions 返回默认参数：根 CA 20 年、中间 CA 5 年。
func DefaultOptions() Options {
	return Options{
		Organization:           "IoT Platform",
		RootCommonName:         "IoT Platform Root CA",
		IntermediateCommonName: "IoT Platform Device CA",
		RootValidity:           20 * 365 * 24 * time.Hour,
		IntermediateValidity:   5 * 365 * 24 * time.Hour,
	}
}

func (o Options) validate() error {
	if o.Organization == "" || o.RootCommonName == "" || o.IntermediateCommonName == "" {
		return errors.New("pki: 组织名与通用名不能为空")
	}
	if o.RootValidity < 24*time.Hour || o.IntermediateValidity < 24*time.Hour {
		return errors.New("pki: 有效期不能短于 1 天")
	}
	if o.IntermediateValidity > o.RootValidity {
		return errors.New("pki: 中间 CA 的有效期不能长于根 CA")
	}
	return nil
}

// Manager 管理一个目录中的平台 CA。
type Manager struct {
	dir   string
	kms   crypto.KMS
	clock clock.Clock
}

// NewManager 创建管理器。kms 只在需要加解密私钥的操作中使用，Load 不需要（可传 nil）；clk 为 nil 时使用系统时钟。
func NewManager(dir string, kms crypto.KMS, clk clock.Clock) *Manager {
	if clk == nil {
		clk = clock.Real()
	}
	return &Manager{dir: dir, kms: kms, clock: clk}
}

// Load 读取清单。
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
		return nil, fmt.Errorf("pki: %w", err)
	}
	if man.Format != ManifestFormat {
		return nil, fmt.Errorf("pki: 不支持的清单格式 %q", man.Format)
	}
	return &man, nil
}

// session 是一次修改操作的上下文：清单、信封加密器与本次新写出的文件。
//
// 新一代 CA 的证书与 sealed 私钥在签发时立即落盘（不覆盖），清单最后写出作为提交点；
// 提交前任何一步失败都由 rollback 删除本次写出的文件，使同一代数可以干净地重试。
type session struct {
	m       *Manager
	man     *Manifest
	vault   *vault
	now     time.Time
	written []string
}

func (m *Manager) begin(ctx context.Context, man *Manifest) (*session, error) {
	if m.kms == nil {
		return nil, errors.New("pki: 未配置 KMS")
	}
	v, err := openVault(ctx, m.dir, m.kms, m.clock)
	if err != nil {
		return nil, err
	}
	return &session{m: m, man: man, vault: v, now: m.clock.Now().UTC()}, nil
}

// writeNew 写出本次新生成的文件（不覆盖）并记录，供失败时回滚。
// 目标已存在说明有未被清单引用的残留文件（上次操作在回滚前被强行中断），提示人工核对后删除。
func (s *session) writeNew(file string, data []byte, perm fs.FileMode) error {
	path := filepath.Join(s.m.dir, file)
	if err := fsutil.WriteFile(path, data, perm, false); err != nil {
		if errors.Is(err, fsutil.ErrExists) {
			return fmt.Errorf("pki: %w（该文件未被 %s 引用，可能是上次被中断的操作留下的残留；核对后手动删除再重试）",
				err, ManifestFile)
		}
		return fmt.Errorf("pki: %w", err)
	}
	s.written = append(s.written, path)
	return nil
}

// rollback 删除本次写出的文件（尽力而为：删除失败时残留文件会在重试时被 writeNew 报告）。
func (s *session) rollback() {
	for _, path := range slices.Backward(s.written) {
		_ = os.Remove(path)
	}
	s.written = nil
}

// Init 生成第一代根 CA 与中间 CA。目录中已有清单时返回 fsutil.ErrExists（CA 不允许被静默覆盖）。
func (m *Manager) Init(ctx context.Context, opts Options) (_ *Manifest, err error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	exists, err := fsutil.Exists(filepath.Join(m.dir, ManifestFile))
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, fmt.Errorf("pki: %w: %s 已初始化，轮换请使用 ca rotate", fsutil.ErrExists, m.dir)
	}
	if err := fsutil.EnsureDir(m.dir); err != nil {
		return nil, err
	}
	s, err := m.begin(ctx, &Manifest{Format: ManifestFormat})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			s.rollback()
		}
	}()
	root, rootCert, rootKey, err := s.newRoot(ctx, opts)
	if err != nil {
		return nil, err
	}
	if _, err := s.newIntermediate(ctx, opts, root, rootCert, rootKey); err != nil {
		return nil, err
	}
	if err := s.commit(ctx); err != nil {
		return nil, err
	}
	return s.man, nil
}

// RotateIntermediate 由当前根 CA 签发新一代中间 CA，原中间 CA 转为 previous。
func (m *Manager) RotateIntermediate(ctx context.Context, opts Options) (_ *CA, err error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	man, err := m.Load()
	if err != nil {
		return nil, err
	}
	s, err := m.begin(ctx, man)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			s.rollback()
		}
	}()
	root, rootCert, rootKey, err := s.loadActive(ctx, KindRoot)
	if err != nil {
		return nil, err
	}
	old, err := man.Active(KindIntermediate)
	if err != nil {
		return nil, err
	}
	old.Status = StatusPrevious
	ca, err := s.newIntermediate(ctx, opts, root, rootCert, rootKey)
	if err != nil {
		return nil, err
	}
	if err := s.commit(ctx); err != nil {
		return nil, err
	}
	return ca, nil
}

// RotateRoot 生成新一代根 CA，并由旧根为其签发交叉证书（只信任旧根的设备仍可验证新链），
// 同时由新根签发新一代中间 CA；旧根与旧中间 CA 转为 previous。返回新根与新中间 CA。
func (m *Manager) RotateRoot(ctx context.Context, opts Options) (root, intermediate *CA, err error) {
	if err := opts.validate(); err != nil {
		return nil, nil, err
	}
	man, err := m.Load()
	if err != nil {
		return nil, nil, err
	}
	s, err := m.begin(ctx, man)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			s.rollback()
		}
	}()
	oldRoot, oldRootCert, oldRootKey, err := s.loadActive(ctx, KindRoot)
	if err != nil {
		return nil, nil, err
	}
	oldInter, err := man.Active(KindIntermediate)
	if err != nil {
		return nil, nil, err
	}
	oldRootID := oldRoot.ID
	oldRoot.Status, oldInter.Status = StatusPrevious, StatusPrevious
	newRoot, newRootCert, newRootKey, err := s.newRoot(ctx, opts)
	if err != nil {
		return nil, nil, err
	}
	if err := s.crossSign(newRoot, newRootCert, oldRootID, oldRootCert, oldRootKey); err != nil {
		return nil, nil, err
	}
	inter, err := s.newIntermediate(ctx, opts, newRoot, newRootCert, newRootKey)
	if err != nil {
		return nil, nil, err
	}
	// newRoot 指向 s.man.CAs 中的元素，后续追加可能使其失效，因此按 ID 重新取
	root, err = s.man.byID(newRoot.ID)
	if err != nil {
		return nil, nil, err
	}
	rootCopy, interCopy := *root, *inter
	if err := s.commit(ctx); err != nil {
		return nil, nil, err
	}
	return &rootCopy, &interCopy, nil
}

// Retire 把 previous 状态的 CA 标记为 retired（移出信任库）；active 的 CA 不能退役。
func (m *Manager) Retire(id string) error {
	man, err := m.Load()
	if err != nil {
		return err
	}
	ca, err := man.byID(id)
	if err != nil {
		return err
	}
	if ca.Status != StatusPrevious {
		return fmt.Errorf("pki: 只能退役 previous 状态的 CA，%s 当前为 %s", id, ca.Status)
	}
	// 根 CA 退役后其签发的中间 CA 无法再验证到信任库，因此必须先退役由它签发的全部中间 CA
	var issued []string
	for i := range man.CAs {
		if c := &man.CAs[i]; c.ID != id && c.IssuerID == id && c.Status != StatusRetired {
			issued = append(issued, fmt.Sprintf("%s G%d（%s，%s）", c.Kind, c.Generation, c.ID, c.Status))
		}
	}
	if len(issued) > 0 {
		return fmt.Errorf("pki: CA %s 仍签发着未退役的 CA：%s；请先退役它们（其签发的证书全部过期或已替换后）",
			id, strings.Join(issued, "、"))
	}
	ca.Status = StatusRetired
	s := &session{m: m, man: man, now: m.clock.Now().UTC()}
	return s.writeOutputs()
}

// Rewrap 把 dek-store.json 中 KEK 版本落后的 wrapped DEK 升级到 KMS 当前版本（KEK 轮换后执行），返回升级数量。
func (m *Manager) Rewrap(ctx context.Context) (int, error) {
	if _, err := m.Load(); err != nil {
		return 0, err
	}
	s, err := m.begin(ctx, nil)
	if err != nil {
		return 0, err
	}
	n, err := s.vault.env.RewrapDEKs(ctx, 100)
	if err != nil {
		return n, fmt.Errorf("pki: Rewrap: %w", err)
	}
	if n == 0 {
		return 0, nil
	}
	return n, s.vault.save(ctx)
}

// loadActive 返回当前 CA、证书与解密后的私钥。
func (s *session) loadActive(ctx context.Context, kind string) (*CA, *x509.Certificate, *ecdsa.PrivateKey, error) {
	ca, err := s.man.Active(kind)
	if err != nil {
		return nil, nil, nil, err
	}
	der, err := readCertDER(filepath.Join(s.m.dir, ca.CertFile))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("pki: %w", err)
	}
	if fingerprint(der) != ca.FingerprintSHA256 {
		return nil, nil, nil, fmt.Errorf("pki: CA %s 的证书指纹与清单不一致（文件被替换？）", ca.ID)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("pki: 解析 CA %s 的证书: %w", ca.ID, err)
	}
	key, err := s.unsealKey(ctx, ca)
	if err != nil {
		return nil, nil, nil, err
	}
	if !key.PublicKey.Equal(cert.PublicKey) {
		return nil, nil, nil, fmt.Errorf("pki: CA %s 的私钥与证书不匹配", ca.ID)
	}
	return ca, cert, key, nil
}

func (s *session) unsealKey(ctx context.Context, ca *CA) (*ecdsa.PrivateKey, error) {
	der, err := s.vault.unseal(ctx, ca.ID, ca.KeyFile)
	if err != nil {
		return nil, err
	}
	defer clear(der)
	k, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, fmt.Errorf("pki: 解析 CA %s 的私钥: %w", ca.ID, err)
	}
	key, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("pki: CA %s 的私钥不是 ECDSA", ca.ID)
	}
	return key, nil
}

// newRoot 生成新一代自签名根 CA 并追加到清单（证书与 sealed 私钥立即落盘）。
func (s *session) newRoot(ctx context.Context, opts Options) (*CA, *x509.Certificate, *ecdsa.PrivateKey, error) {
	gen := s.man.nextGeneration(KindRoot)
	cn := fmt.Sprintf("%s G%d", opts.RootCommonName, gen)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("pki: 生成根 CA 私钥: %w", err)
	}
	tmpl := s.caTemplate(opts.Organization, cn, s.now.Add(opts.RootValidity), noPathLen)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("pki: 签发根 CA 证书: %w", err)
	}
	ca, cert, err := s.store(ctx, KindRoot, gen, "", der, key)
	if err != nil {
		return nil, nil, nil, err
	}
	return ca, cert, key, nil
}

// newIntermediate 由 root 签发新一代中间 CA 并追加到清单。
func (s *session) newIntermediate(ctx context.Context, opts Options, root *CA, rootCert *x509.Certificate,
	rootKey *ecdsa.PrivateKey,
) (*CA, error) {
	gen := s.man.nextGeneration(KindIntermediate)
	cn := fmt.Sprintf("%s G%d", opts.IntermediateCommonName, gen)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("pki: 生成中间 CA 私钥: %w", err)
	}
	notAfter := s.now.Add(opts.IntermediateValidity)
	if notAfter.After(rootCert.NotAfter) {
		notAfter = rootCert.NotAfter
	}
	tmpl := s.caTemplate(opts.Organization, cn, notAfter, 0)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, rootCert, &key.PublicKey, rootKey)
	if err != nil {
		return nil, fmt.Errorf("pki: 签发中间 CA 证书: %w", err)
	}
	ca, _, err := s.store(ctx, KindIntermediate, gen, root.ID, der, key)
	return ca, err
}

// crossSign 由旧根为新根签发交叉证书：主题、公钥与扩展取自新根，有效期不超过两者中较早的到期时间。
func (s *session) crossSign(newRoot *CA, newRootCert *x509.Certificate, oldRootID string,
	oldRootCert *x509.Certificate, oldRootKey *ecdsa.PrivateKey,
) error {
	notAfter := newRootCert.NotAfter
	if oldRootCert.NotAfter.Before(notAfter) {
		notAfter = oldRootCert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber:          randomSerial(),
		Subject:               newRootCert.Subject,
		NotBefore:             s.now.Add(-clockSkew),
		NotAfter:              notAfter,
		KeyUsage:              newRootCert.KeyUsage,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            noPathLen, // 与新根一致：不设路径长度限制，否则经交叉证书的链会超限
		SubjectKeyId:          newRootCert.SubjectKeyId,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, oldRootCert, newRootCert.PublicKey, oldRootKey)
	if err != nil {
		return fmt.Errorf("pki: 签发交叉证书: %w", err)
	}
	oldRoot, err := s.man.byID(oldRootID)
	if err != nil {
		return err
	}
	file := fmt.Sprintf("cross-root-g%d-by-g%d.crt", newRoot.Generation, oldRoot.Generation)
	if err := s.writeNew(file, pemCert(der), fsutil.PublicPerm); err != nil {
		return err
	}
	s.man.CrossCerts = append(s.man.CrossCerts, CrossCert{
		SubjectID: newRoot.ID, IssuerID: oldRootID, CertFile: file,
		FingerprintSHA256: fingerprint(der), NotAfter: notAfter,
	})
	return nil
}

// noPathLen 表示 CA 证书不带 pathLenConstraint（x509.Certificate.MaxPathLen 的 -1 语义）。
const noPathLen = -1

// caTemplate 构造 CA 证书模板。maxPathLen 为 0 时设置 MaxPathLenZero，表示只能签发终端证书；
// 为 noPathLen 时不设路径长度限制（根 CA）。
func (s *session) caTemplate(org, cn string, notAfter time.Time, maxPathLen int) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber:          randomSerial(),
		Subject:               pkix.Name{Organization: []string{org}, CommonName: cn},
		NotBefore:             s.now.Add(-clockSkew),
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            maxPathLen,
		MaxPathLenZero:        maxPathLen == 0,
	}
}

// store 写出证书与 sealed 私钥，并把 CA 追加到清单；issuerID 为空表示自签名。
func (s *session) store(ctx context.Context, kind string, gen int, issuerID string, der []byte,
	key *ecdsa.PrivateKey,
) (*CA, *x509.Certificate, error) {
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, fmt.Errorf("pki: 解析新证书: %w", err)
	}
	id := idgen.NewString()
	if issuerID == "" {
		issuerID = id
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, fmt.Errorf("pki: 编码私钥: %w", err)
	}
	defer clear(pkcs8)
	ca := CA{
		ID: id, Kind: kind, Generation: gen, Status: StatusActive, Subject: cert.Subject.String(), IssuerID: issuerID,
		SerialHex: cert.SerialNumber.Text(16), NotBefore: cert.NotBefore.UTC(), NotAfter: cert.NotAfter.UTC(),
		CertFile:          fmt.Sprintf("%s-ca-g%d.crt", kind, gen),
		KeyFile:           fmt.Sprintf("%s-ca-g%d.key.sealed", kind, gen),
		FingerprintSHA256: fingerprint(der), CreatedAt: s.now,
	}
	sealed, ver, err := s.vault.seal(ctx, id, pkcs8)
	if err != nil {
		return nil, nil, err
	}
	ca.KeyVersion = ver
	if err := s.writeNew(ca.KeyFile, sealed, fsutil.SecretPerm); err != nil {
		return nil, nil, err
	}
	if err := s.writeNew(ca.CertFile, pemCert(der), fsutil.PublicPerm); err != nil {
		return nil, nil, err
	}
	s.man.CAs = append(s.man.CAs, ca)
	return &s.man.CAs[len(s.man.CAs)-1], cert, nil
}

// commit 保存 DEK 存储、链与信任库，最后写清单（提交点）。
func (s *session) commit(ctx context.Context) error {
	if err := s.vault.save(ctx); err != nil {
		return err
	}
	return s.writeOutputs()
}

// writeOutputs 重建 ca-chain.pem 与 trust-bundle.pem 并写清单。
func (s *session) writeOutputs() error {
	inter, err := s.man.Active(KindIntermediate)
	if err != nil {
		return err
	}
	issuer, err := s.man.byID(inter.IssuerID)
	if err != nil {
		return err
	}
	chain, err := s.concat(inter.CertFile, issuer.CertFile)
	if err != nil {
		return err
	}
	var roots []string
	for i := range s.man.CAs {
		if ca := &s.man.CAs[i]; ca.Kind == KindRoot && ca.Status != StatusRetired {
			roots = append(roots, ca.CertFile)
		}
	}
	bundle, err := s.concat(roots...)
	if err != nil {
		return err
	}
	// 链与信任库先于清单写出；清单写出失败时恢复两者的原内容，使其与磁盘上的旧清单保持一致
	prev, err := s.snapshot(ChainFile, TrustBundleFile)
	if err != nil {
		return err
	}
	err = s.writeDerived(map[string][]byte{ChainFile: chain, TrustBundleFile: bundle})
	if err == nil {
		err = fsutil.WriteJSON(filepath.Join(s.m.dir, ManifestFile), s.man, fsutil.PublicPerm, true)
	}
	if err != nil {
		s.restore(prev)
		return fmt.Errorf("pki: %w", err)
	}
	return nil
}

// writeDerived 依次覆盖写出链与信任库。
func (s *session) writeDerived(files map[string][]byte) error {
	for _, name := range []string{ChainFile, TrustBundleFile} {
		if err := fsutil.WriteFile(filepath.Join(s.m.dir, name), files[name], fsutil.PublicPerm, true); err != nil {
			return err
		}
	}
	return nil
}

// snapshot 读取文件的当前内容；不存在的文件记为 nil。
func (s *session) snapshot(files ...string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(files))
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(filepath.Clean(s.m.dir), filepath.Base(f)))
		switch {
		case err == nil:
			out[f] = data
		case errors.Is(err, fs.ErrNotExist):
			out[f] = nil
		default:
			return nil, fmt.Errorf("pki: 读取 %s: %w", f, err)
		}
	}
	return out, nil
}

// restore 把文件恢复为 snapshot 的内容（尽力而为；原来不存在的文件被删除）。
func (s *session) restore(prev map[string][]byte) {
	for f, data := range prev {
		path := filepath.Join(s.m.dir, f)
		if data == nil {
			_ = os.Remove(path)
			continue
		}
		_ = fsutil.WriteFile(path, data, fsutil.PublicPerm, true)
	}
}

func (s *session) concat(files ...string) ([]byte, error) {
	var buf bytes.Buffer
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(filepath.Clean(s.m.dir), filepath.Base(f)))
		if err != nil {
			return nil, fmt.Errorf("pki: 读取 %s: %w", f, err)
		}
		buf.Write(data)
	}
	return buf.Bytes(), nil
}

// randomSerial 返回 128 位正随机序列号（RFC 5280 要求不超过 20 字节且为正数）。
func randomSerial() *big.Int {
	b := crypto.RandomBytes(16)
	b[0] &= 0x7f
	b[0] |= 0x01 // 保证非零
	return new(big.Int).SetBytes(b)
}

func fingerprint(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}

func pemCert(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// SortedCAs 返回按类型（根在前）与代数排序的 CA 副本，供展示使用。
func SortedCAs(man *Manifest) []CA {
	out := slices.Clone(man.CAs)
	slices.SortStableFunc(out, func(a, b CA) int {
		if a.Kind != b.Kind {
			if a.Kind == KindRoot {
				return -1
			}
			return 1
		}
		return a.Generation - b.Generation
	})
	return out
}
