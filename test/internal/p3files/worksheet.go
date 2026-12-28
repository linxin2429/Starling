// Package p3files 独立读取 P3 验收用小型导出文件，不复用导出器或连接任何文档关系指向的目标。
package p3files

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	sheet = "xl/worksheets/sheet1.xml"
	limit = 2 << 20
)

var errInvalid = errors.New("验收工作簿不符合单表或安全约定")

// Rows 只接受无外部关系、公式、宏和共享字符串的单表文件。限制解压后的总大小和工作表行数。
func Rows(body []byte) ([][]string, error) {
	if len(body) > limit {
		return nil, errInvalid
	}
	book, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return nil, fmt.Errorf("读取工作簿: %w", err)
	}
	if len(book.File) > 32 {
		return nil, errInvalid
	}
	files := map[string][]byte{}
	remaining := limit
	for _, file := range book.File {
		name := file.Name
		if _, ok := files[name]; ok || !allowed(name) {
			return nil, errInvalid
		}
		raw, err := readPart(file, remaining)
		if err != nil {
			return nil, err
		}
		if strings.HasSuffix(name, ".rels") && !local(raw) {
			return nil, errInvalid
		}
		files[name] = raw
		remaining -= len(raw)
	}
	for _, part := range []string{
		"[Content_Types].xml", "_rels/.rels", "xl/workbook.xml", "xl/_rels/workbook.xml.rels", sheet,
	} {
		if len(files[part]) == 0 {
			return nil, errInvalid
		}
	}
	return rows(files[sheet])
}

func allowed(name string) bool {
	lower := strings.ToLower(name)
	if strings.Contains(lower, "macro") || strings.Contains(lower, "vba") || strings.Contains(lower, "externallinks") ||
		strings.Contains(lower, "sharedstrings") || strings.Contains(lower, "..") {
		return false
	}
	if strings.HasPrefix(lower, "xl/worksheets/") {
		return name == sheet
	}
	return strings.HasSuffix(name, ".rels") || strings.HasSuffix(name, ".xml")
}

func local(raw []byte) bool {
	var rel struct {
		XMLName xml.Name `xml:"Relationships"`
		Items   []struct {
			Mode   string `xml:"TargetMode,attr"`
			Target string `xml:"Target,attr"`
		} `xml:"Relationship"`
	}
	if xml.Unmarshal(raw, &rel) != nil || len(rel.Items) == 0 {
		return false
	}
	for _, r := range rel.Items {
		if r.Mode != "" && r.Mode != "Internal" || r.Target == "" ||
			strings.Contains(r.Target, ":") || strings.HasPrefix(r.Target, "//") {
			return false
		}
	}
	return true
}

func readPart(file *zip.File, remaining int) ([]byte, error) {
	f, err := file.Open()
	if err != nil {
		return nil, fmt.Errorf("打开工作表文件: %w", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, int64(remaining)+1))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return nil, fmt.Errorf("读取工作表文件: %w", err)
	}
	if len(raw) > remaining {
		return nil, errInvalid
	}
	return raw, nil
}

type cell struct {
	Kind    string  `xml:"t,attr"`
	Inline  *string `xml:"is>t"`
	Value   *string `xml:"v"`
	Formula *string `xml:"f"`
}

func (c cell) text() (string, error) {
	if c.Formula != nil {
		return "", errInvalid
	}
	if c.Kind == "inlineStr" && c.Inline != nil && c.Value == nil {
		return *c.Inline, nil
	}
	// 时间、UUID 和长整数禁止以可能损失精度的数字形式存储。
	if (c.Kind == "" || c.Kind == "n") && c.Value != nil && c.Inline == nil && len(*c.Value) < 13 {
		return *c.Value, nil
	}
	return "", errInvalid
}

func rows(raw []byte) ([][]string, error) {
	var table struct {
		XMLName xml.Name `xml:"worksheet"`
		Rows    []struct {
			Number int    `xml:"r,attr"`
			Cells  []cell `xml:"c"`
		} `xml:"sheetData>row"`
	}
	if err := xml.Unmarshal(raw, &table); err != nil {
		return nil, fmt.Errorf("解码工作表: %w", err)
	}
	if len(table.Rows) == 0 || len(table.Rows) > 1024 {
		return nil, errInvalid
	}
	out := make([][]string, len(table.Rows))
	for i, row := range table.Rows {
		if row.Number != i+1 || len(row.Cells) == 0 || len(row.Cells) != len(table.Rows[0].Cells) {
			return nil, errInvalid
		}
		for _, c := range row.Cells {
			text, err := c.text()
			if err != nil {
				return nil, err
			}
			out[i] = append(out[i], text)
		}
	}
	return out, nil
}
