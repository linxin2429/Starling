package export

import (
	"archive/zip"
	"bytes"
	"io"
)

const (
	xmlStart       = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>`
	sheetNS        = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
	relNS          = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
	packageNS      = "http://schemas.openxmlformats.org/package/2006/relationships"
	contentNS      = "http://schemas.openxmlformats.org/package/2006/content-types"
	workbookType   = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"
	worksheetType  = "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"
	worksheetStart = xmlStart + `<worksheet xmlns="` + sheetNS + `"><sheetData>`
	worksheetEnd   = `</sheetData></worksheet>`
)

type zipFile struct{ name, body string }

func workbook() []zipFile {
	return []zipFile{
		{"[Content_Types].xml", xmlStart + `<Types xmlns="` + contentNS + `">` +
			`<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>` +
			`<Default Extension="xml" ContentType="application/xml"/>` +
			`<Override PartName="/xl/workbook.xml" ContentType="` + workbookType + `"/>` +
			`<Override PartName="/xl/worksheets/sheet1.xml" ContentType="` + worksheetType + `"/></Types>`},
		{"_rels/.rels", xmlStart + `<Relationships xmlns="` + packageNS + `">` +
			`<Relationship Id="rId1" Target="xl/workbook.xml" Type="` + relNS +
			`/officeDocument"/></Relationships>`},
		{"xl/workbook.xml", xmlStart + `<workbook xmlns="` + sheetNS + `" xmlns:r="` + relNS + `">` +
			`<sheets><sheet name="Data" sheetId="1" r:id="rId1"/></sheets></workbook>`},
		{"xl/_rels/workbook.xml.rels", xmlStart + `<Relationships xmlns="` + packageNS + `">` +
			`<Relationship Id="rId1" Target="worksheets/sheet1.xml" Type="` + relNS +
			`/worksheet"/></Relationships>`},
	}
}

func overhead(format string) int {
	if format == CSV {
		return 0
	}
	n := len(worksheetStart) + len(worksheetEnd)
	for _, f := range workbook() {
		n += len(f.body)
	}
	return n
}

// zipBlocks 只保留尚未凑齐一片的压缩字节，中央目录与所有内容共用同一个 zip.Writer。
type zipBlocks struct {
	buf   bytes.Buffer
	stage func([]byte) error
}

func (z *zipBlocks) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		n := min(partSize-z.buf.Len(), len(p))
		z.buf.Write(p[:n])
		written += n
		p = p[n:]
		if z.buf.Len() == partSize {
			if err := z.flush(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

func (z *zipBlocks) flush() error {
	if z.buf.Len() == 0 {
		return nil
	}
	if err := z.stage(z.buf.Bytes()); err != nil {
		return err
	}
	z.buf.Reset()
	return nil
}

func buildWorkbook(z *zipBlocks, writeRows func(io.Writer) error) error {
	archive := zip.NewWriter(z)
	for _, f := range workbook() {
		w, err := archive.Create(f.name)
		if err != nil {
			return err
		}
		if _, err := io.WriteString(w, f.body); err != nil {
			return err
		}
	}
	w, err := archive.Create("xl/worksheets/sheet1.xml")
	if err != nil {
		return err
	}
	if _, err := io.WriteString(w, worksheetStart); err != nil {
		return err
	}
	if err := writeRows(w); err != nil {
		return err
	}
	if _, err := io.WriteString(w, worksheetEnd); err != nil {
		return err
	}
	if err := archive.Close(); err != nil {
		return err
	}
	return z.flush()
}
