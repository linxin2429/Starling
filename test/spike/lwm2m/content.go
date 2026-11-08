package lwm2m

import (
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// ContentFormat 是 CoAP Content-Format 编号（IANA CoAP Content-Formats 注册表）。
type ContentFormat uint16

// LwM2M 1.0 / 1.1 / 1.2 使用的内容格式。
const (
	FormatText       ContentFormat = 0
	FormatLinkFormat ContentFormat = 40
	FormatOpaque     ContentFormat = 42
	FormatCBOR       ContentFormat = 60
	FormatSenMLJSON  ContentFormat = 110
	FormatSenMLCBOR  ContentFormat = 112
	FormatTLV        ContentFormat = 11542
	FormatLwM2MJSON  ContentFormat = 11543
	FormatLwM2MCBOR  ContentFormat = 11544
)

// String 返回内容格式的简称。
func (f ContentFormat) String() string {
	switch f {
	case FormatText:
		return "text"
	case FormatLinkFormat:
		return "link-format"
	case FormatOpaque:
		return "opaque"
	case FormatCBOR:
		return "cbor"
	case FormatSenMLJSON:
		return "senml+json"
	case FormatSenMLCBOR:
		return "senml+cbor"
	case FormatTLV:
		return "tlv"
	case FormatLwM2MJSON:
		return "lwm2m+json"
	case FormatLwM2MCBOR:
		return "lwm2m+cbor"
	default:
		return "ct(" + strconv.Itoa(int(f)) + ")"
	}
}

// Decode 按内容格式把设备返回的负载解码为记录；base 是请求路径。
func Decode(format ContentFormat, base Path, payload []byte) ([]Record, error) {
	switch format {
	case FormatTLV:
		return DecodeTLV(base, payload)
	case FormatSenMLJSON:
		return DecodeSenMLJSON(payload)
	case FormatSenMLCBOR:
		return DecodeSenMLCBOR(payload)
	case FormatText:
		if base.Depth() < 3 {
			return nil, errorx.InvalidArgument(ReasonInvalidPayload, "text 只能用于单个资源")
		}
		if !utf8.Valid(payload) {
			return nil, errorx.InvalidArgument(ReasonInvalidPayload, "text 负载不是合法的 UTF-8")
		}
		return []Record{{Path: base, Value: StringValue(string(payload))}}, nil
	case FormatOpaque:
		if base.Depth() < 3 {
			return nil, errorx.InvalidArgument(ReasonInvalidPayload, "opaque 只能用于单个资源")
		}
		return []Record{{Path: base, Value: OpaqueValue(payload)}}, nil
	default:
		return nil, errorx.Newf(errorx.CodeUnimplemented, ReasonUnsupportedFormat, "不支持解码内容格式 %s", format)
	}
}

// Encode 按内容格式编码要写入设备的记录；base 是写入目标路径。
func Encode(format ContentFormat, base Path, records []Record) ([]byte, error) {
	switch format {
	case FormatTLV:
		return EncodeTLV(base, records)
	case FormatSenMLJSON:
		return EncodeSenMLJSON(records)
	case FormatSenMLCBOR:
		return EncodeSenMLCBOR(records)
	case FormatText, FormatOpaque:
		if len(records) != 1 || records[0].Path != base || base.Depth() < 3 {
			return nil, errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPayload,
				"%s 只能写单个资源，且记录路径必须等于目标路径 %s", format, base)
		}
		if format == FormatOpaque {
			return records[0].Value.AsBytes(), nil
		}
		return []byte(records[0].Value.AsString()), nil
	default:
		return nil, errorx.Newf(errorx.CodeUnimplemented, ReasonUnsupportedFormat, "不支持编码内容格式 %s", format)
	}
}

// Link 是 CoRE Link Format（RFC 6690）中的一条链接。
type Link struct {
	// Target 是尖括号内的 URI，例如 "/3/0"。
	Target string
	// Params 是链接参数；没有值的参数（如 "obs"）对应空串，带引号的值已去掉引号。
	Params map[string]string
}

// ParseLinkFormat 解析 CoRE Link Format 负载（注册与 Discover 使用）。
func ParseLinkFormat(s string) ([]Link, error) {
	var links []Link
	for _, item := range splitOutsideQuotes(s, ',') {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if !strings.HasPrefix(item, "<") {
			return nil, linkErr("链接必须以 < 开头：%q", item)
		}
		end := strings.IndexByte(item, '>')
		if end < 0 {
			return nil, linkErr("链接缺少 >：%q", item)
		}
		l := Link{Target: item[1:end], Params: map[string]string{}}
		for _, p := range splitOutsideQuotes(item[end+1:], ';') {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			k, v, _ := strings.Cut(p, "=")
			if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
				v = v[1 : len(v)-1]
			}
			l.Params[strings.TrimSpace(k)] = v
		}
		links = append(links, l)
	}
	return links, nil
}

// splitOutsideQuotes 按分隔符切分字符串，忽略双引号内的分隔符。
func splitOutsideQuotes(s string, sep byte) []string {
	var parts []string
	inQuote := false
	start := 0
	for i := range len(s) {
		switch s[i] {
		case '"':
			inQuote = !inQuote
		case sep:
			if !inQuote {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, s[start:])
}

// ObjectLinks 从注册负载的链接中提取对象与对象实例路径，跳过根链接 "</>"（带 rt="oma.lwm2m"）
// 与非数字路径（替代路径前缀不在本原型范围内）。
func ObjectLinks(links []Link) []Path {
	var out []Path
	for _, l := range links {
		p, err := ParsePath(l.Target)
		if err != nil || p.Depth() == 0 || p.Depth() > 2 {
			continue
		}
		out = append(out, p)
	}
	return out
}

func linkErr(format string, args ...any) *errorx.Error {
	return errorx.Newf(errorx.CodeInvalidArgument, ReasonInvalidPayload, "link-format: "+format, args...)
}
