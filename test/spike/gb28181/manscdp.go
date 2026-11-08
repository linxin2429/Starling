package gb28181

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/transform"
)

// MANSCDP 报文相关常量。
const (
	// ContentTypeMANSCDP 是 MANSCDP 报文的 Content-Type（GB/T 28181 附录 A）。
	ContentTypeMANSCDP = "Application/MANSCDP+xml"
	// MaxMANSCDPSize 是可接受的 MANSCDP 报文上限；超过即拒绝，避免恶意设备耗尽内存。
	MaxMANSCDPSize = 256 << 10

	xmlHeaderGB2312 = `<?xml version="1.0" encoding="GB2312"?>` + "\r\n"
)

// 报文根元素（命令类别）。
const (
	CategoryQuery    = "Query"
	CategoryNotify   = "Notify"
	CategoryResponse = "Response"
	CategoryControl  = "Control"
)

// 命令类型（CmdType）。
const (
	CmdKeepalive = "Keepalive"
	CmdCatalog   = "Catalog"
)

// ErrMANSCDP 表示 MANSCDP 报文不合法。
var ErrMANSCDP = errors.New("gb28181: invalid manscdp")

// Envelope 是任意 MANSCDP 报文的公共部分，用于分发。
type Envelope struct {
	// Category 是根元素名：Query / Notify / Response / Control。
	Category string
	// CmdType 是命令类型，如 Keepalive、Catalog。
	CmdType string
	// SN 是命令序列号，请求与响应以 SN 关联。
	SN int
	// DeviceID 是报文所涉及的设备或通道编码。
	DeviceID string
}

// Keepalive 是设备心跳（Notify/Keepalive）。
type Keepalive struct {
	XMLName  xml.Name `xml:"Notify"`
	CmdType  string   `xml:"CmdType"`
	SN       int      `xml:"SN"`
	DeviceID string   `xml:"DeviceID"`
	Status   string   `xml:"Status"`
}

// CatalogQuery 是平台发起的目录查询（Query/Catalog）。
type CatalogQuery struct {
	XMLName  xml.Name `xml:"Query"`
	CmdType  string   `xml:"CmdType"`
	SN       int      `xml:"SN"`
	DeviceID string   `xml:"DeviceID"`
}

// CatalogResponse 是设备返回的目录（Response/Catalog）。目录较大时设备会分多条报文发送，
// 每条报文的 SumNum 相同，DeviceList 只包含其中一部分。
type CatalogResponse struct {
	XMLName    xml.Name    `xml:"Response"`
	CmdType    string      `xml:"CmdType"`
	SN         int         `xml:"SN"`
	DeviceID   string      `xml:"DeviceID"`
	SumNum     int         `xml:"SumNum"`
	DeviceList CatalogList `xml:"DeviceList"`
}

// CatalogList 是目录项列表，Num 为本条报文携带的条目数。
type CatalogList struct {
	Num   int           `xml:"Num,attr"`
	Items []CatalogItem `xml:"Item"`
}

// CatalogItem 是一个目录项（设备、通道或组织节点），字段取自 GB/T 28181 附录 A.2.4。
type CatalogItem struct {
	DeviceID     string `xml:"DeviceID"`
	Name         string `xml:"Name"`
	Manufacturer string `xml:"Manufacturer,omitempty"`
	Model        string `xml:"Model,omitempty"`
	Owner        string `xml:"Owner,omitempty"`
	CivilCode    string `xml:"CivilCode,omitempty"`
	Address      string `xml:"Address,omitempty"`
	Parental     int    `xml:"Parental"`
	ParentID     string `xml:"ParentID,omitempty"`
	SafetyWay    int    `xml:"SafetyWay"`
	RegisterWay  int    `xml:"RegisterWay"`
	Secrecy      int    `xml:"Secrecy"`
	Status       string `xml:"Status"`
}

// MarshalMANSCDP 把报文编码为 GB2312 声明的 XML。
// GB2312 是 GBK 的子集，编码使用 GBK：两者对 GB2312 字符集的编码完全相同，且能覆盖更多常用汉字；
// 无法用 GBK 表示的字符返回错误，而不是静默替换。
func MarshalMANSCDP(v any) ([]byte, error) {
	body, err := xml.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("gb28181: marshal manscdp: %w", err)
	}
	encoded, _, err := transform.Bytes(simplifiedchinese.GBK.NewEncoder(), body)
	if err != nil {
		return nil, fmt.Errorf("gb28181: encode manscdp as gb2312: %w", err)
	}
	out := make([]byte, 0, len(xmlHeaderGB2312)+len(encoded))
	out = append(out, xmlHeaderGB2312...)
	return append(out, encoded...), nil
}

// UnmarshalMANSCDP 解码 MANSCDP 报文到 v。
func UnmarshalMANSCDP(data []byte, v any) error {
	utf8Body, err := toUTF8(data)
	if err != nil {
		return err
	}
	dec := newXMLDecoder(utf8Body)
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%w: %w", ErrMANSCDP, err)
	}
	return nil
}

// PeekMANSCDP 解析报文的根元素与公共字段，用于按 Category + CmdType 分发。
func PeekMANSCDP(data []byte) (Envelope, error) {
	var raw struct {
		XMLName  xml.Name
		CmdType  string `xml:"CmdType"`
		SN       int    `xml:"SN"`
		DeviceID string `xml:"DeviceID"`
	}
	if err := UnmarshalMANSCDP(data, &raw); err != nil {
		return Envelope{}, err
	}
	env := Envelope{
		Category: raw.XMLName.Local,
		CmdType:  strings.TrimSpace(raw.CmdType),
		SN:       raw.SN,
		DeviceID: strings.TrimSpace(raw.DeviceID),
	}
	switch env.Category {
	case CategoryQuery, CategoryNotify, CategoryResponse, CategoryControl:
	default:
		return Envelope{}, fmt.Errorf("%w: unknown category %q", ErrMANSCDP, env.Category)
	}
	if env.CmdType == "" {
		return Envelope{}, fmt.Errorf("%w: missing CmdType", ErrMANSCDP)
	}
	return env, nil
}

// encodingDecl 匹配 XML 声明中的 encoding 属性。
var encodingDecl = regexp.MustCompile(`(?i)^\s*<\?xml[^>]*encoding\s*=\s*["']([A-Za-z0-9._-]+)["']`)

// toUTF8 把报文统一转换为 UTF-8：
//   - 声明为 UTF-8：内容必须是合法 UTF-8，否则拒绝；
//   - 声明为 GB 系列（或未声明）且内容不是合法 UTF-8：按 GB18030 解码（GB18030 ⊃ GBK ⊃ GB2312）；
//   - 声明为 GB 系列（或未声明）且内容恰好是合法 UTF-8：只有当其中的非 ASCII 字符全部落在中文常用区段
//     （见 plausibleChineseUTF8）时才按 UTF-8 处理，以兼容「声明 GB2312、实际发 UTF-8」的设备；否则仍按 GB18030 解码。
//     这是因为约 900 个 GB2312 汉字（首字节 0xC2～0xDF、尾字节 0xA1～0xBF）的编码本身就是合法的 2 字节 UTF-8，
//     例如「路」的 GBK 编码 C2 B7 恰好是 UTF-8 的「·」，只凭 utf8.Valid 判断会把短名称解成乱码；
//   - 声明为其他编码：拒绝。
//
// 残余风险：声明 GB 系列、实际发 UTF-8 且含有「·」「°」等非中文区段字符的报文会被误判为 GBK；极少数 GBK 字节序列
// 恰好构成 3 字节 UTF-8 汉字时会被误判为 UTF-8。生产实现应支持按设备配置编码（覆盖自动判断）。
func toUTF8(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: empty body", ErrMANSCDP)
	}
	if len(data) > MaxMANSCDPSize {
		return nil, fmt.Errorf("%w: body too large (%d bytes)", ErrMANSCDP, len(data))
	}
	label := ""
	if m := encodingDecl.FindSubmatch(data); m != nil {
		label = strings.ToUpper(string(m[1]))
	}
	switch label {
	case "UTF-8", "UTF8":
		if !utf8.Valid(data) {
			return nil, fmt.Errorf("%w: invalid utf-8 body", ErrMANSCDP)
		}
		return data, nil
	case "", "GB2312", "GBK", "GB18030":
	default:
		return nil, fmt.Errorf("%w: unsupported encoding %q", ErrMANSCDP, label)
	}
	if utf8.Valid(data) && plausibleChineseUTF8(data) {
		return data, nil
	}
	out, _, err := transform.Bytes(simplifiedchinese.GB18030.NewDecoder(), data)
	if err != nil {
		return nil, fmt.Errorf("%w: decode gb18030: %w", ErrMANSCDP, err)
	}
	return out, nil
}

// plausibleChineseUTF8 判断合法 UTF-8 文本中的非 ASCII 字符是否全部属于中文报文的常见区段：
// 汉字、通用标点（U+2000～U+206F）、CJK 符号与假名（U+3000～U+30FF）、全角字符（U+FF00～U+FFEF）与 BOM。
// GBK 双字节被误读为 UTF-8 时只会得到 U+0080～U+07FF 的字符，因此不在该集合内。
func plausibleChineseUTF8(data []byte) bool {
	for _, r := range string(data) {
		switch {
		case r < utf8.RuneSelf,
			unicode.Is(unicode.Han, r),
			r >= 0x2000 && r <= 0x206F,
			r >= 0x3000 && r <= 0x30FF,
			r >= 0xFF00 && r <= 0xFFEF,
			r == 0xFEFF:
		default:
			return false
		}
	}
	return true
}

// newXMLDecoder 创建解码器。输入已经统一为 UTF-8，因此 CharsetReader 对任何声明都原样返回。
func newXMLDecoder(utf8Body []byte) *xml.Decoder {
	dec := xml.NewDecoder(bytes.NewReader(utf8Body))
	dec.CharsetReader = func(_ string, input io.Reader) (io.Reader, error) { return input, nil }
	return dec
}
