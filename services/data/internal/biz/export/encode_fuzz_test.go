package export

import (
	"bytes"
	"encoding/csv"
	"encoding/xml"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// FuzzExportCells 以两种独立解析器回读同一行，控制转义不能引入新行、单元格或公式。
func FuzzExportCells(f *testing.F) {
	for _, text := range []string{
		"", "a,b\"<c>&", " \t=3+1", "\uFEFF\u200B+2", "\r\n", "＋1",
		"设备😀", "\uFFFE<bad>", "'hello", "\x00\x01\x7f\xff", "</t></is></c><c><f>1</f>",
	} {
		f.Add(text)
	}
	f.Fuzz(func(t *testing.T, text string) {
		if len(text) > maxRow+1 {
			return
		}
		want := sanitize(text)
		require.True(t, utf8.ValidString(want))
		require.False(t, dangerous(want))
		fields := []string{"first", text, "last"}
		for _, format := range []string{CSV, XLSX} {
			row, err := encodeCells(format, fields)
			if err != nil {
				require.ErrorIs(t, err, biz.ErrExportLimitExceeded)
				continue
			}
			require.LessOrEqual(t, len(row), maxRow)
			if format == CSV {
				require.True(t, bytes.HasSuffix(row, []byte("\r\n")))
				rows, err := csv.NewReader(bytes.NewReader(row)).ReadAll()
				require.NoError(t, err)
				require.Equal(t, [][]string{{"first", want, "last"}}, rows)
				continue
			}
			verifyXMLCells(t, row, want)
		}
	})
}

func verifyXMLCells(t *testing.T, row []byte, want string) {
	t.Helper()
	var buf bytes.Buffer
	if err := appendRow(&buf, XLSX, 4, row); err != nil {
		require.ErrorIs(t, err, biz.ErrExportLimitExceeded)
		return
	}
	var parsed struct {
		Index int      `xml:"r,attr"`
		Cells []string `xml:"c>is>t"`
	}
	require.NoError(t, xml.Unmarshal(buf.Bytes(), &parsed))
	require.Equal(t, 4, parsed.Index)
	require.False(t, strings.Contains(buf.String(), "<f>"))
	require.Equal(t, []string{"first", want, "last"}, parsed.Cells)
}
