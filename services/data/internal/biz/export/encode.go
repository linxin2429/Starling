package export

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

const (
	partSize    = 8 << 20
	maxRow      = 128 << 10
	maxSequence = 16 << 20
	maxCells    = 32767
	stepRows    = 10000
	maxRefs     = 256
)

func limits(format string) (int, int) {
	if format == XLSX {
		return 100000, 64 << 20
	}
	return 500000, 256 << 20
}

func limit(dimension string, n int) error {
	return biz.ErrExportLimitExceeded.WithMetadata("dimension", dimension, "limit", strconv.Itoa(n))
}

// 公式检查在可见化控制字符之前完成，避免控制字符与空白组合绕过检查。
func dangerous(text string) bool {
	for _, r := range text {
		if strings.ContainsRune("\t\r\n=+-@＝＋－＠", r) {
			return true
		}
		if !unicode.IsSpace(r) && !unicode.IsControl(r) && !unicode.Is(unicode.Cf, r) {
			return false
		}
	}
	return false
}

func sanitize(text string) string {
	var out strings.Builder
	if dangerous(text) {
		out.WriteByte('\'')
	}
	for _, r := range text {
		switch {
		case unicode.IsControl(r) || r == 0xfffe || r == 0xffff:
			fmt.Fprintf(&out, "\\u%04x", r)
		default:
			out.WriteRune(r)
		}
	}
	return out.String()
}

// encodeCells 暂不写 XML 行号。多条整序列归并后，才按实际输出位置生成连续编号。
func encodeCells(format string, fields []string) ([]byte, error) {
	var out bytes.Buffer
	for i, field := range fields {
		if len(field) > maxRow {
			return nil, limit("row_bytes", maxRow)
		}
		safe := sanitize(field)
		if format == CSV {
			if i > 0 {
				out.WriteByte(',')
			}
			out.WriteByte('"')
			out.WriteString(strings.ReplaceAll(safe, `"`, `""`))
			out.WriteByte('"')
		} else {
			if err := writeCell(&out, safe); err != nil {
				return nil, err
			}
		}
		if out.Len() > maxRow {
			return nil, limit("row_bytes", maxRow)
		}
	}
	if format == CSV {
		out.WriteString("\r\n")
	}
	if out.Len() > maxRow {
		return nil, limit("row_bytes", maxRow)
	}
	return out.Bytes(), nil
}

func writeCell(out *bytes.Buffer, text string) error {
	length := 0
	for _, r := range text {
		length += utf16.RuneLen(r)
	}
	if length > maxCells {
		return limit("cell_utf16", maxCells)
	}
	out.WriteString(`<c t="inlineStr"><is><t xml:space="preserve">`)
	if err := xml.EscapeText(out, []byte(text)); err != nil {
		return err
	}
	out.WriteString(`</t></is></c>`)
	return nil
}

func appendRow(dst *bytes.Buffer, format string, row int, cells []byte) error {
	before := dst.Len()
	if format == CSV {
		dst.Write(cells)
	} else {
		dst.WriteString(`<row r="`)
		dst.WriteString(strconv.Itoa(row))
		dst.WriteString(`">`)
		dst.Write(cells)
		dst.WriteString(`</row>`)
	}
	if dst.Len()-before > maxRow {
		return limit("row_bytes", maxRow)
	}
	return nil
}
