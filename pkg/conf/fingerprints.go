package conf

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Fingerprints 是部署注入的开发材料拒绝清单，内容为用空白分隔的 SHA-256 十六进制摘要。
// Load 和 CheckSecrets 收集配置中的全部此类型字段，以追加方式合并到服务的 SecretPolicy。
type Fingerprints string

// UnmarshalText 区分未配置与误挂载的空文件。错误不得回显清单内容。
func (f *Fingerprints) UnmarshalText(data []byte) error {
	if strings.TrimSpace(string(data)) == "" {
		return errors.New("dev_secret_sha256: 指纹清单为空")
	}
	*f = Fingerprints(data)
	return nil
}

// AddTo 为配置以外的入口（如 IAM 初始口令、PKI 导入）追加相同的开发材料指纹。
func (f Fingerprints) AddTo(policy SecretPolicy) SecretPolicy {
	policy.DenySHA256 = slices.Concat(policy.DenySHA256, strings.Fields(string(f)))
	return policy
}

type denyList map[string]struct{}

func (p SecretPolicy) denyList() (denyList, error) {
	// .env.example 中的三个固定本地 KEK。对原始密钥字节计算，所有服务与 iotctl 共享，
	// 不能通过跨服务复用、修改版本号或拼入另一份密钥环绕过。
	deny := denyList{
		"3bbef369bb6b1e5b814f8b1e05bb7a2b6716225c655f5c21412d4161d45efc97": {}, // IOT_IAM_KEK
		"18aafb260bc9ed3d5cf67e92cb0f3f2a9e981acf7a34b7fc13f4a1b5e1775323": {}, // IOT_PRODUCT_KEK
		"e2c89e54db1c8175e04caef10e267efabe8822f4285ec07c3c45376e2ff5f6a7": {}, // IOT_DEVICE_KEK
	}
	for _, fp := range p.DenySHA256 {
		if hash, err := hex.DecodeString(fp); err != nil || len(hash) != sha256.Size {
			return nil, errors.New("dev_secret_sha256: 指纹须为 64 位十六进制 SHA-256")
		}
		deny[strings.ToLower(fp)] = struct{}{}
	}
	return deny, nil
}

func (d denyList) contains(value []byte) bool {
	sum := sha256.Sum256(value)
	_, ok := d[hex.EncodeToString(sum[:])]
	return ok
}

const localDevelopment = "Starling Local Development"

// matches 同时支持已有的配置原文摘要和 PEM 内部的 DER 摘要。PEM 前的开发标记可在跨机器误拷时兜底。
func (d denyList) matches(value string) bool {
	if d.contains([]byte(value)) {
		return true
	}
	if !strings.Contains(value, "-----BEGIN ") {
		return false
	}
	block, _ := pem.Decode([]byte(value))
	return block != nil && (d.contains(block.Bytes) || strings.Contains(value, localDevelopment))
}

func (d denyList) matchesKeyring(spec string) bool {
	for entry := range strings.SplitSeq(spec, ",") {
		_, encoded, ok := strings.Cut(entry, ":")
		if !ok {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
		denied := err == nil && d.contains(raw)
		clear(raw)
		if denied {
			return true
		}
	}
	return false
}

// CheckCA 在解封或使用签发密钥前对已解析的证书执行与信任文件相同的检查。
func (p SecretPolicy) CheckCA(cert *x509.Certificate) error {
	deny, err := p.denyList()
	if err != nil {
		return err
	}
	return deny.checkCA(cert)
}

func (d denyList) checkCA(cert *x509.Certificate) error {
	if d.contains(cert.Raw) || slices.Contains(cert.Subject.Organization, localDevelopment) {
		return errors.New("CA 命中禁用指纹或本地开发标记")
	}
	return nil
}

// readCredentialFile 只读取部署配置指定的挂载目录内的文件。允许 Secret 卷指向同一目录下的 ..data。
func readCredentialFile(path string) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return root.ReadFile(filepath.Base(path))
}

// caFileProblem 检查整个信任包，防止在正常证书后混入开发 CA。路径和 PEM 正文均不回显。
func (d denyList) caFileProblem(path string) string {
	if path == "" {
		return ""
	}
	data, err := readCredentialFile(path)
	if err != nil {
		return "无法读取 CA 信任文件"
	}
	found := false
	for {
		block, rest := pem.Decode(data)
		if block == nil {
			break
		}
		data = rest
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return "CA 证书格式非法"
		}
		found = true
		if err := d.checkCA(cert); err != nil {
			return err.Error()
		}
	}
	if !found {
		return "CA 信任文件不含证书"
	}
	return ""
}
