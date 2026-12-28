package p3files

import (
	"archive/zip"
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	valid        = `<row r="1"><c t="inlineStr"><is><t>a &amp; b</t></is></c></row><row r="2"><c t="n"><v>3</v></c></row>`
	relationship = `<Relationships><Relationship Target="worksheets/sheet1.xml"/></Relationships>`
)

func workbook(t testing.TB, content string, modify func(map[string]string)) []byte {
	t.Helper()
	parts := map[string]string{
		"[Content_Types].xml": "<Types/>", "xl/workbook.xml": "<workbook/>",
		"_rels/.rels": relationship, "xl/_rels/workbook.xml.rels": relationship,
		sheet: "<worksheet><sheetData>" + content + "</sheetData></worksheet>",
	}
	if modify != nil {
		modify(parts)
	}
	var out bytes.Buffer
	w := zip.NewWriter(&out)
	for name, part := range parts {
		item, err := w.Create(name)
		require.NoError(t, err)
		_, err = item.Write([]byte(part))
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	return out.Bytes()
}

func TestRows(t *testing.T) {
	got, err := Rows(workbook(t, valid, nil))
	require.NoError(t, err)
	require.Equal(t, [][]string{{"a & b"}, {"3"}}, got)
	for name, content := range map[string]string{
		"空工作表":  "",
		"格式错误":  "<unexpected>",
		"行号跳跃":  `<row r="2"><c><v>3</v></c></row>`,
		"列缺失":   valid + `<row r="3"/>`,
		"公式":    `<row r="1"><c><f>1+1</f><v>2</v></c></row>`,
		"共享字符串": `<row r="1"><c t="s"><v>0</v></c></row>`,
		"长数精度":  `<row r="1"><c><v>9007199254740993</v></c></row>`,
	} {
		_, err := Rows(workbook(t, content, nil))
		require.Error(t, err, name)
	}
	for name, mutate := range map[string]func(map[string]string){
		"缺少工作簿": func(m map[string]string) { delete(m, "xl/workbook.xml") },
		"外链": func(m map[string]string) {
			m["_rels/.rels"] = `<Relationships><Relationship TargetMode="External" Target="remote"/></Relationships>`
		},
		"缺少关系": func(m map[string]string) { m["_rels/.rels"] = "<Relationships/>" },
		"多表":   func(m map[string]string) { m["xl/worksheets/sheet2.xml"] = "<worksheet/>" },
		"宏":    func(m map[string]string) { m["xl/vbaProject.bin"] = "content" },
		"膨胀":   func(m map[string]string) { m["xl/workbook.xml"] = string(make([]byte, limit+1)) },
	} {
		_, err := Rows(workbook(t, valid, mutate))
		require.ErrorIs(t, err, errInvalid, name)
	}
	_, err = Rows(make([]byte, limit+1))
	require.ErrorIs(t, err, errInvalid)
}

func FuzzReadWorksheet(f *testing.F) {
	f.Add(workbook(f, valid, nil))
	f.Add([]byte("PK"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		got, err := Rows(raw)
		if err == nil {
			require.NotEmpty(t, got)
			for _, r := range got {
				require.Len(t, r, len(got[0]))
			}
		}
	})
}
