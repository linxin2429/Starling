package ota

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/url"
	"strings"
	"uuid"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/chunk"
	"github.com/linxin2429/Starling/protocol/dsl"
)

const (
	// DefaultModule 是未指定模块时的默认名称。
	DefaultModule = "default"
	// MaxModules 是每台设备的模块数上限。
	MaxModules = 20
	// MaxModuleBytes 是模块名的字节上限。
	MaxModuleBytes = 64
	// MaxVersionBytes 是目标版本与源版本各自的字节上限。
	MaxVersionBytes = 64
	// MaxPackageBytes 是单个升级包的字节上限。
	MaxPackageBytes = 1 << 30
	// MaxMQTTPackageBytes 是使用 MQTT 分片下载时升级包的字节上限。
	MaxMQTTPackageBytes = 16 << 20
	// MaxExtDataBytes 是用户附加信息的 JSON 字节上限。
	MaxExtDataBytes = 4 << 10
	// DownloadHTTPS 表示通过 HTTPS 预签名地址下载。
	DownloadHTTPS = "https"
	// DownloadMQTT 表示通过 MQTT 按分片下载。
	DownloadMQTT = "mqtt"
)

// ErrInvalidParams 表示参数不符合升级通知的字段、范围或组合约束，错误不包含下载凭据。
var ErrInvalidParams = errors.New("ota: 升级参数无效")

// Params 是升级通知的 params，也是查询到待执行升级时返回的 data。
// URL 与 FileID 是临时下载凭据，禁止写入日志。
type Params struct {
	// JobID 是进度上报需要原样带回的任务 ID。
	JobID string `json:"jobId"`
	// Module 是目标模块，缺省为 default。
	Module string `json:"module,omitempty"`
	// Version 是目标版本，保留原始拼写。
	Version string `json:"version"`
	// Size 是升级包字节数。
	Size int64 `json:"size"`
	// IsDiff 标记是否为差分包。
	IsDiff bool `json:"isDiff"`
	// BaseVersion 是差分包要求的当前版本，整包省略。
	BaseVersion string `json:"baseVersion,omitempty"`
	// SignMethod 是摘要算法，取 SHA256 或 MD5。
	SignMethod string `json:"signMethod"`
	// Sign 是文件摘要的小写十六进制。
	Sign string `json:"sign"`
	// PlatformSign 是平台签名的标准 Base64 编码，带填充。
	PlatformSign string `json:"platformSign,omitempty"`
	// PlatformSignKeyID 指定用于验签的内置公钥。
	PlatformSignKeyID string `json:"platformSignKeyId,omitempty"`
	// DownloadProtocol 是下载方式，取 https 或 mqtt。
	DownloadProtocol string `json:"dProtocol"`
	// URL 是 HTTPS 下载地址。
	URL string `json:"url,omitempty"`
	// URLExpireAt 是下载地址或文件标识的过期时间，单位为 Unix 毫秒。
	URLExpireAt int64 `json:"urlExpireAt"`
	// FileID 是 MQTT 分片下载使用的固件文件标识。
	FileID string `json:"fileId,omitempty"`
	// BlockSize 是推荐的 MQTT 分片字节数。
	BlockSize int `json:"blockSize,omitzero"`
	// ExtData 是用户附加的 JSON 对象。
	ExtData jsontext.Value `json:"extData,omitzero"`
}

// String 隐藏预签名地址、文件标识和用户附加信息。
func (p Params) String() string { return "ota.Params{…}" }

// GoString 同 String，供 %#v 使用。
func (p Params) GoString() string { return p.String() }

// ParseParams 解析通知参数，忽略未知字段，并为外层请求或应答预留一层 JSON 深度。
// 查询返回的空对象表示没有待执行升级，由调用方先行处理。
func ParseParams(raw []byte) (Params, error) {
	// isDiff 必须显式给出，避免漏传时将差分包当作整包。
	var wire struct {
		Params
		IsDiff *bool `json:"isDiff"`
	}
	wire.Module = DefaultModule
	if len(raw) > alink.MaxPayloadBytes || alink.JSONDepth(raw) >= alink.MaxDepth ||
		json.Unmarshal(raw, &wire, nonzeroFields) != nil || wire.IsDiff == nil {
		return Params{}, ErrInvalidParams
	}
	p := wire.Params
	p.IsDiff = *wire.IsDiff
	if err := p.Validate(); err != nil {
		return Params{}, err
	}
	return p, nil
}

// 可选的字符串和 blockSize 只能省略，不能以 null、空串或 0 代替。
// extData 以原始 JSON 接收，其内部字段不受此约束。
var nonzeroFields = json.WithUnmarshalers(json.JoinUnmarshalers(
	json.UnmarshalFunc(readNonzero[string]),
	json.UnmarshalFunc(readNonzero[int]),
))

func readNonzero[T string | int](raw []byte, dst *T) error {
	var zero T
	if json.Unmarshal(raw, dst) != nil || *dst == zero {
		return ErrInvalidParams
	}
	return nil
}

// Validate 校验通知的结构、大小、编码与下载方式。它不验签，也不判断地址是否已过期。
func (p Params) Validate() error {
	id, err := uuid.Parse(p.JobID)
	if err != nil || id == uuid.Nil() || id.String() != p.JobID || !p.validPackage() || !p.validDownload() {
		return ErrInvalidParams
	}
	// extData 位于外层报文和 params（或 data）两层对象之内。
	if p.ExtData != nil && (len(p.ExtData) > MaxExtDataBytes || p.ExtData.Kind() != '{' ||
		alink.JSONDepth(p.ExtData) > alink.MaxDepth-2 || !p.ExtData.IsValid()) {
		return ErrInvalidParams
	}
	if p.SignMethod == SignMD5 {
		if p.PlatformSign != "" || p.PlatformSignKeyID != "" {
			return ErrInvalidParams
		}
		return nil
	}
	_, err = p.signature()
	return err
}

func (p Params) validPackage() bool {
	if p.Size < 1 || p.Size > MaxPackageBytes || !ValidModule(cmp.Or(p.Module, DefaultModule)) ||
		len(p.Version) > MaxVersionBytes || !dsl.ValidVersion(p.Version) {
		return false
	}
	if p.IsDiff != (p.BaseVersion != "") ||
		p.IsDiff && (p.BaseVersion == p.Version || !ValidReportedVersion(p.BaseVersion)) {
		return false
	}
	return validDigest(p.SignMethod, p.Sign)
}

func validDigest(method, digest string) bool {
	validLength := method == SignSHA256 && len(digest) == 64 || method == SignMD5 && len(digest) == 32
	return validLength && strings.Trim(digest, "0123456789abcdef") == ""
}

// ValidModule 检查显式指定的模块名。省略模块时使用 DefaultModule。
func ValidModule(s string) bool {
	return s != "" && len(s) <= MaxModuleBytes && strings.Trim(s, alnum+"._-") == ""
}

const alnum = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

// ValidReportedVersion 检查设备上报的版本或差分源版本，允许不符合 DSL 版本序的可打印 ASCII。
func ValidReportedVersion(s string) bool {
	if s == "" || len(s) > MaxVersionBytes {
		return false
	}
	for i := range len(s) {
		if s[i] < '!' || s[i] > '~' {
			return false
		}
	}
	return true
}

func (p Params) validDownload() bool {
	if p.URLExpireAt <= 0 {
		return false
	}
	switch p.DownloadProtocol {
	case DownloadHTTPS:
		return p.FileID == "" && p.BlockSize == 0 && validHTTPSURL(p.URL)
	case DownloadMQTT:
		token, ok := strings.CutPrefix(p.FileID, "fw-")
		return p.Size <= MaxMQTTPackageBytes && p.URL == "" && ok && token != "" &&
			len(p.FileID) <= chunk.MaxFileID && strings.Trim(token, alnum+"_-") == "" &&
			p.BlockSize >= chunk.MinSize && p.BlockSize <= chunk.MaxSize
	default:
		return false
	}
}

func validHTTPSURL(s string) bool {
	if len(s) > alink.MaxPayloadBytes {
		return false
	}
	u, err := url.Parse(s)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Fragment == ""
}
