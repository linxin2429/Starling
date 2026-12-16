package data

import (
	"bytes"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/crypto"
)

// 只解析 iotctl 的公开清单和被密封的中间 CA。根私钥文件绝不打开。
type manifest struct {
	Format     string  `json:"format"`
	CAs        []entry `json:"cas"`
	CrossCerts []struct {
		SubjectID   string    `json:"subjectId"`
		IssuerID    string    `json:"issuerId"`
		CertFile    string    `json:"certFile"`
		Fingerprint string    `json:"fingerprintSha256"`
		NotAfter    time.Time `json:"notAfter"`
	} `json:"crossCerts,omitempty"`
}

type entry struct {
	ID          string    `json:"id"`
	Kind        string    `json:"kind"`
	Generation  int64     `json:"generation"`
	Status      string    `json:"status"`
	Subject     string    `json:"subject"`
	IssuerID    string    `json:"issuerId"`
	Serial      string    `json:"serial"`
	NotBefore   time.Time `json:"notBefore"`
	NotAfter    time.Time `json:"notAfter"`
	CertFile    string    `json:"certFile"`
	KeyFile     string    `json:"keyFile"`
	Fingerprint string    `json:"fingerprintSha256"`
	KeyVersion  uint32    `json:"keyVersion"`
	CreatedAt   time.Time `json:"createdAt"`
}

type sealedKey struct {
	Format     string `json:"format"`
	CAID       string `json:"caId"`
	Tenant     string `json:"tenant"`
	Table      string `json:"table"`
	Column     string `json:"column"`
	KeyVersion uint32 `json:"keyVersion"`
	Ciphertext []byte `json:"ciphertext"`
}

type dekFile struct {
	Format string `json:"format"`
	DEKs   []struct {
		TenantID   string    `json:"tenantId"`
		Version    uint32    `json:"version"`
		Wrapped    []byte    `json:"wrapped"`
		KEKVersion uint32    `json:"kekVersion"`
		CreatedAt  time.Time `json:"createdAt"`
	} `json:"deks"`
}

var errBundle = errors.New("pki: 平台 CA 密封包格式或内容无效")

func readBundleFile(dir *os.Root, name string) ([]byte, error) {
	const limit = 1 << 20
	info, err := dir.Lstat(name)
	if err != nil {
		return nil, fmt.Errorf("pki: 检查材料文件: %w", err)
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errBundle
	}
	f, err := dir.Open(name)
	if err != nil {
		return nil, fmt.Errorf("pki: 打开材料文件: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, fmt.Errorf("pki: 读取材料文件: %w", err)
	}
	if len(raw) > limit {
		return nil, errBundle
	}
	return raw, nil
}

func readJSON(dir *os.Root, name string, out any) error {
	raw, err := readBundleFile(dir, name)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, out, json.RejectUnknownMembers(true)); err != nil {
		// 解码错误可能回显输入，运维错误只指明预检过的文件名。
		return fmt.Errorf("%w: %s", errBundle, name)
	}
	return nil
}

func (e *entry) validate() error {
	id, err := uuid.Parse(e.ID)
	if err != nil || id == uuid.Nil || id.String() != e.ID || id.Version() != 7 {
		return errBundle
	}
	if e.Kind != "root" && e.Kind != "intermediate" || e.Generation < 1 || e.CreatedAt.IsZero() {
		return errBundle
	}
	base := fmt.Sprintf("%s-ca-g%d", e.Kind, e.Generation)
	if e.CertFile != base+".crt" || e.KeyFile != base+".key.sealed" || e.KeyVersion == 0 {
		return errBundle
	}
	return nil
}

func (m *manifest) current() (*entry, *entry, error) {
	if m.Format != "iot-pki-v1" {
		return nil, nil, errBundle
	}
	active := make(map[string]*entry)
	seen := make(map[string]bool)
	for i := range m.CAs {
		e := &m.CAs[i]
		if e.validate() != nil || seen[e.ID] || seen[e.CertFile] {
			return nil, nil, errBundle
		}
		seen[e.ID], seen[e.CertFile] = true, true
		switch e.Status {
		case "active":
			if active[e.Kind] != nil {
				return nil, nil, errBundle
			}
			active[e.Kind] = e
		case "previous", "retired":
		default:
			return nil, nil, errBundle
		}
	}
	return m.checkGenerations(active)
}

func (m *manifest) checkGenerations(active map[string]*entry) (*entry, *entry, error) {
	r, c := active["root"], active["intermediate"]
	if r == nil || c == nil || r.IssuerID != r.ID || c.IssuerID != r.ID {
		return nil, nil, errBundle
	}
	for i := range m.CAs {
		e := &m.CAs[i]
		if e.Generation > active[e.Kind].Generation {
			return nil, nil, errBundle
		}
	}
	return r, c, nil
}

func (e *entry) certificate(dir *os.Root) ([]byte, error) {
	raw, err := readBundleFile(dir, e.CertFile)
	if err != nil {
		return nil, err
	}
	der := singlePEM(raw, "CERTIFICATE")
	cert, err := x509.ParseCertificate(der)
	if err != nil || cert.Subject.String() != e.Subject || cert.SerialNumber.Text(16) != e.Serial ||
		fingerprint(der) != e.Fingerprint || !cert.NotAfter.Equal(e.NotAfter) || !cert.NotBefore.Equal(e.NotBefore) {
		return nil, errBundle
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

func (e *entry) sealed(dir *os.Root) (*sealedKey, error) {
	var s sealedKey
	if err := readJSON(dir, e.KeyFile, &s); err != nil {
		return nil, err
	}
	if s.Format != "iot-sealed-key-v1" || s.CAID != e.ID || s.Tenant != "platform" || s.Table != "pki_ca" ||
		s.Column != "private_key" || s.KeyVersion != e.KeyVersion {
		return nil, errBundle
	}
	version, err := crypto.CiphertextVersion(s.Ciphertext)
	if err != nil || version != s.KeyVersion {
		return nil, errBundle
	}
	return &s, nil
}

func (d *dekFile) attach(ca *caRow) error {
	if d.Format != "iot-dek-store-v1" {
		return errBundle
	}
	for _, dek := range d.DEKs {
		if dek.TenantID != "platform" || dek.Version != ca.KeyVersion {
			continue
		}
		if len(ca.WrappedDEK) > 0 || len(dek.Wrapped) == 0 || dek.KEKVersion == 0 || dek.CreatedAt.IsZero() {
			return errBundle
		}
		ca.WrappedDEK, ca.KEKVersion = dek.Wrapped, dek.KEKVersion
	}
	if len(ca.WrappedDEK) == 0 {
		return errBundle
	}
	return nil
}

type bundle struct {
	*caRow
	deks dekFile
}

func loadBundle(path string) (*bundle, error) {
	dir, err := os.OpenRoot(path)
	if err != nil {
		return nil, fmt.Errorf("pki: 打开 CA 目录: %w", err)
	}
	defer dir.Close()
	var m manifest
	if err := readJSON(dir, "pki.json", &m); err != nil {
		return nil, err
	}
	root, ca, err := m.current()
	if err != nil {
		return nil, err
	}
	rootPEM, err := root.certificate(dir)
	if err != nil {
		return nil, err
	}
	interPEM, err := ca.certificate(dir)
	if err != nil {
		return nil, err
	}
	sk, err := ca.sealed(dir)
	if err != nil {
		return nil, err
	}
	var deks dekFile
	if err := readJSON(dir, "dek-store.json", &deks); err != nil {
		return nil, err
	}
	id, err := uuid.Parse(ca.ID)
	if err != nil {
		return nil, errBundle
	}
	row := &caRow{
		ID: id, Generation: ca.Generation, Active: true,
		ChainPEM: string(bytes.Join([][]byte{interPEM, rootPEM}, nil)), Fingerprint: ca.Fingerprint,
		ExpireTime:       ca.NotAfter,
		PrivateKeyCipher: sk.Ciphertext, KeyVersion: ca.KeyVersion,
	}
	if err := deks.attach(row); err != nil {
		return nil, err
	}
	return &bundle{caRow: row, deks: deks}, nil
}
