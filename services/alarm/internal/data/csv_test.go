package data

import (
	"bytes"
	"encoding/csv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCSV(t *testing.T) {
	for in, want := range map[string]string{
		"  =1": "'  =1", "\uFEFF+3": "'\uFEFF+3", "  -2": "'  -2", " @x": "' @x",
		"\ttext": "'\ttext", "\n": "'\n", "\r\n": "'\r\n",
		"text": "text", "备注,1": "备注,1", "甲\n乙": "甲\n乙", "中文标点。": "中文标点。",
	} {
		require.Equal(t, want, safeCell(in))
	}
	require.Equal(t, "", average(0, 0))
	require.Equal(t, "0.5", average(1, 2))
}

func FuzzCSV(f *testing.F) {
	for _, input := range []string{"", "=3", "中文,时间", "abc\nxyz", "\uFEFF\r+1", "值\"引号", "\u2009-5"} {
		f.Add(input)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 16<<10 {
			t.Skip()
		}
		safe := safeCell(input)
		if safeCell(safe) != safe {
			t.Fatal("转义应保持幂等")
		}
		row, err := line([]string{input, "END"})
		require.NoError(t, err)
		rows, err := csv.NewReader(bytes.NewReader(row)).ReadAll()
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Len(t, rows[0], 2)
		require.Equal(t, "END", rows[0][1])
	})
}
