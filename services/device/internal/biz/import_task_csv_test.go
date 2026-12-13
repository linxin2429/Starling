package biz_test

import (
	"bytes"
	"encoding/csv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// fileRule 返回 DEVICE_IMPORT_FILE_INVALID 的 rule 与 row。
func fileRule(t *testing.T, err error) (string, string) {
	t.Helper()
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	require.Equal(t, biz.ErrDeviceImportFileInvalid.Reason(), xe.Reason())
	return xe.Metadata()["rule"], xe.Metadata()["row"]
}

func TestParseImportFileInvalid(t *testing.T) {
	long := "dev-0001," + strings.Repeat("x", biz.MaxImportLineBytes)
	tests := []struct {
		name, src string
		rule, row string
	}{
		{"empty", "", biz.FileRuleHeader, ""},
		{"missing_device_name", "displayName\r\nx\r\n", biz.FileRuleHeader, ""},
		{"unknown_column", "deviceName,secret\r\ndev-0001,x\r\n", biz.FileRuleHeader, ""},
		{"duplicate_column", "deviceName,deviceName\r\na,b\r\n", biz.FileRuleHeader, ""},
		{"case_sensitive", "DeviceName\r\ndev-0001\r\n", biz.FileRuleHeader, ""},
		{"invalid_utf8", "deviceName\r\n\xff\xfe\r\n", biz.FileRuleEncoding, ""},
		{"nul_device_name", "deviceName\r\ndev-\x0001\r\n", biz.FileRuleEncoding, ""},
		{"nul_display_name", "deviceName,displayName\r\ndev-0001,a\x00b\r\n", biz.FileRuleEncoding, ""},
		{"bare_quote", "deviceName,displayName\r\ndev-0001,a\"b\r\n", biz.FileRuleEncoding, "1"},
		{"too_many_rows", "deviceName\r\ndev-0001\r\ndev-0002\r\ndev-0003\r\n", biz.FileRuleTooManyRows, ""},
		{"line_too_long", "deviceName,displayName\r\n" + long + "\r\n", biz.FileRuleLineTooLong, "1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := biz.ParseImportFile([]byte(tt.src), 2)
			rule, row := fileRule(t, err)
			assert.Equal(t, tt.rule, rule)
			assert.Equal(t, tt.row, row)
		})
	}
}

func TestParseImportFileRows(t *testing.T) {
	src := "\xEF\xBB\xBFdeviceName,displayName,tags,longitude,latitude,altitude,coordinateSystem\r\n" +
		"dev-0001,一号,region=sh;note=a\\=b\\;c\\\\d,121.5,31.2,10,gcj02\r\n" +
		"'@dev-0002,'=SUM(A1),,,,,\r\n" +
		"dev-0001,dup,,,,,\r\n" +
		",,,,,,\r\n" +
		"=cmd,,,,,,\r\n" +
		"dev-0006," + strings.Repeat("长", 65) + ",,,,,\r\n" +
		"dev-0007,,sys_x=1,,,,\r\n" +
		"dev-0008,,=x;b=1,,,,\r\n" +
		"dev-0009,,a=1;a=2,,,,\r\n" +
		"dev-0010,,a\\x=1,,,,\r\n" +
		"dev-0011,,noeq,,,,\r\n" +
		"dev-0012,,,121.5,,,\r\n" +
		"dev-0013,,,,,5,\r\n" +
		"dev-0014,,,abc,1,,\r\n" +
		"dev-0015,,,200,1,,\r\n" +
		"dev-0016,,,1,1,,MARS\r\n" +
		"dev-0017,,k=\x01,,,,\r\n" +
		"dev-0018,,,1,2,,\r\n" +
		"dev-0019,x\r\n" +
		"dev-0020,,a=1;,,,,\r\n" +
		"dev-0007,,,,,,\r\n" +
		strings.Repeat("\r\n", biz.MaxImportLineBytes/2+2) +
		"dev-0022,,;,,,,\r\n"
	rows, err := biz.ParseImportFile([]byte(src), 100)
	require.NoError(t, err)
	require.Len(t, rows, 22)
	byRow := map[int]biz.ImportRow{}
	for _, r := range rows {
		byRow[r.RowNumber] = r
	}
	first := byRow[1]
	assert.Equal(t, biz.ImportRowPending, first.Status)
	assert.Equal(t, "一号", first.Settings.DisplayName)
	assert.Equal(t, map[string]string{"region": "sh", "note": `a=b;c\d`}, first.Settings.Tags)
	assert.Equal(t, &biz.Location{Longitude: 121.5, Latitude: 31.2, Altitude: 10, CoordinateSystem: biz.CoordGCJ02},
		first.Settings.Location)
	assert.Equal(t, "@dev-0002", byRow[2].DeviceName, "去掉公式转义前缀")
	assert.Equal(t, "=SUM(A1)", byRow[2].Settings.DisplayName)
	assert.Equal(t, &biz.Location{Longitude: 1, Latitude: 2, CoordinateSystem: biz.CoordWGS84},
		byRow[18].Settings.Location, "坐标系缺省 WGS84")
	assert.Equal(t, map[string]string{"a": "1"}, byRow[20].Settings.Tags, "末尾的 ; 跳过")
	assert.Equal(t, biz.ImportRowPending, byRow[22].Status, "记录前连续空行不计入行长")
	assert.Nil(t, byRow[22].Settings.Tags, "仅含分号的标签返回 nil 以便往返一致")

	invalid := map[int][2]string{
		3:  {biz.RowReasonDuplicated, "deviceName: duplicated"},
		4:  {biz.RowReasonInvalid, "deviceName: required"},
		5:  {biz.RowReasonInvalid, "deviceName: invalid_device_name"},
		6:  {biz.RowReasonInvalid, "displayName: too_long"},
		7:  {biz.RowReasonInvalid, "tags.sys_x: reserved_key"},
		8:  {biz.RowReasonInvalid, "tags: invalid_key"},
		9:  {biz.RowReasonInvalid, "tags: invalid_format"},
		10: {biz.RowReasonInvalid, "tags: invalid_format"},
		11: {biz.RowReasonInvalid, "tags: invalid_format"},
		12: {biz.RowReasonInvalid, "location: incomplete"},
		13: {biz.RowReasonInvalid, "location: incomplete"},
		14: {biz.RowReasonInvalid, "longitude: invalid_number"},
		15: {biz.RowReasonInvalid, "location: out_of_range"},
		16: {biz.RowReasonInvalid, "coordinateSystem: invalid_coordinate_system"},
		17: {biz.RowReasonInvalid, "tags.k: invalid_value"},
		19: {biz.RowReasonInvalid, "row: field_count"},
		// 第一次出现（第 7 行）不合法时，之后的同名行同样按重名处理
		21: {biz.RowReasonDuplicated, "deviceName: duplicated"},
	}
	for n, want := range invalid {
		r := byRow[n]
		assert.Equal(t, biz.ImportRowInvalid, r.Status, n)
		assert.Equal(t, want[0], r.Reason, n)
		assert.Equal(t, want[1], r.Detail, n)
		assert.Equal(t, biz.DeviceSettings{}, r.Settings, n)
	}
	for _, r := range rows {
		for _, in := range []string{"=cmd", "=x", "@dev", "SUM", "MARS", "noeq", "abc"} {
			assert.NotContains(t, r.Detail, in, "detail 不回显输入值")
		}
	}
}

func TestEscapeCell(t *testing.T) {
	for in, want := range map[string]string{
		"": "", "plain": "plain", "=1+1": "'=1+1", "+1": "'+1", "-1": "'-1", "@x": "'@x", "\tx": "'\tx",
		"\rx": "'\rx", "'=x": "'=x", "a=b": "a=b",
	} {
		assert.Equal(t, want, biz.EscapeCell(in), in)
	}
}

func TestFormatTags(t *testing.T) {
	assert.Empty(t, biz.FormatTags(nil))
	assert.Equal(t, `a=1;b=x\=y\;z\\w`, biz.FormatTags(map[string]string{"b": `x=y;z\w`, "a": "1"}))
}

// exportThenImport 把设备的导出行投影为导入 CSV 并解析（「导出 → 再导入」往返）。
func exportThenImport(t *testing.T, devices ...*biz.Device) []biz.ImportRow {
	t.Helper()
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	require.NoError(t, w.Write([]string{
		"deviceName", "displayName", "tags", "longitude", "latitude", "altitude",
		"coordinateSystem",
	}))
	for _, d := range devices {
		rec := biz.ExportRecord(d)
		require.NoError(t, w.Write(append([]string{rec[2], rec[3], rec[6]}, rec[7:11]...)))
	}
	w.Flush()
	rows, err := biz.ParseImportFile(buf.Bytes(), 100)
	require.NoError(t, err)
	return rows
}

func TestExportRecordRoundTrip(t *testing.T) {
	act := testNow.Add(time.Hour)
	d := &biz.Device{
		ID: uuid.MustParse("0193a1b2-0000-7000-8000-000000000001"), ProductKey: "a1B2c3D4e5F", Name: "@dev-0001",
		DeviceSettings: biz.DeviceSettings{
			DisplayName: "=HYPERLINK(\"x\")", Tags: map[string]string{"note": "=a;b", "k": "+1"}, OrgID: deptA,
			Location: &biz.Location{Longitude: 121.4737, Latitude: -31.25, Altitude: 0.5, CoordinateSystem: biz.CoordBD09},
		},
		Enabled: true, ActivateTime: &act, CreatedAt: testNow,
	}
	rec := biz.ExportRecord(d)
	assert.Equal(t, []string{
		"devices/0193a1b2-0000-7000-8000-000000000001", "a1B2c3D4e5F", "'@dev-0001", `'=HYPERLINK("x")`,
		"STATE_OFFLINE", "departments/" + deptA.String(), `k=+1;note=\=a\;b`, "121.4737", "-31.25", "0.5", "BD09",
		"2026-12-12T09:00:00Z", "2026-12-12T08:00:00Z",
	}, rec)
	plain := &biz.Device{ID: d.ID, Name: "-dev-2", DeviceSettings: biz.DeviceSettings{DisplayName: "+x"}, CreatedAt: testNow}
	rows := exportThenImport(t, d, plain)
	require.Len(t, rows, 2)
	assert.Equal(t, biz.ImportRowPending, rows[0].Status, rows[0].Detail)
	assert.Equal(t, d.Name, rows[0].DeviceName)
	assert.Equal(t, d.DisplayName, rows[0].Settings.DisplayName)
	assert.Equal(t, d.Tags, rows[0].Settings.Tags)
	assert.Equal(t, d.Location, rows[0].Settings.Location)
	assert.Equal(t, "-dev-2", rows[1].DeviceName)
	assert.Equal(t, "+x", rows[1].Settings.DisplayName)
	assert.Nil(t, rows[1].Settings.Location)
	assert.Empty(t, biz.ExportRecord(plain)[11], "未激活时激活时间为空")
}

func TestImportFiles(t *testing.T) {
	id := uuid.MustParse("0193a1b2-0000-7000-8000-000000000009")
	failures, result, err := biz.ImportFiles([]biz.ImportRow{
		{RowNumber: 1, DeviceName: "dev-0001", Status: biz.ImportRowCreated, DeviceID: id},
		{
			RowNumber: 2, DeviceName: "=x", Status: biz.ImportRowInvalid, Reason: biz.RowReasonInvalid,
			Detail: "deviceName: invalid_device_name",
		},
		{RowNumber: 3, DeviceName: "dev-0003", Status: biz.ImportRowPending},
		{RowNumber: 4, DeviceName: "dev-0004", Status: biz.ImportRowFailed, Reason: biz.RowReasonQuota},
	})
	require.NoError(t, err)
	assert.Equal(t, "rowNumber,deviceName,reason,detail\r\n2,'=x,INVALID_ARGUMENT,deviceName: invalid_device_name\r\n"+
		"3,dev-0003,NOT_PROCESSED,\r\n4,dev-0004,QUOTA_EXCEEDED,\r\n", string(failures))
	assert.Equal(t, "rowNumber,deviceName,device\r\n1,dev-0001,devices/"+id.String()+"\r\n", string(result))
	failures, result, err = biz.ImportFiles(nil)
	require.NoError(t, err)
	assert.Nil(t, failures)
	assert.Nil(t, result)
}

// FuzzParseImportFile：任意输入不 panic；行数不超过上限；不合法行的 detail 只由固定的字段路径与 rule 组成（不含逗号、
// 引号与换行，不超过暂存表的 256 字节）；导出的单元格经再解析后不变。
func FuzzParseImportFile(f *testing.F) {
	f.Add([]byte("deviceName,displayName,tags\r\ndev-0001,a,k=v\r\n"))
	f.Add([]byte("deviceName,tags\r\n=1,sys_x=1;a\\;=2\r\n"))
	f.Add([]byte("deviceName,tags\r\ndev-0001,;\r\n"))
	f.Add([]byte("deviceName,displayName\r\ndev-0001,a\x00b\r\n"))
	f.Add([]byte("deviceName,longitude,latitude\r\ndev-0001,1e400,2\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		rows, err := biz.ParseImportFile(data, 50)
		if err != nil {
			fileRule(t, err)
			return
		}
		require.LessOrEqual(t, len(rows), 50)
		for i := range rows {
			r := &rows[i]
			require.NotContains(t, r.DeviceName, "\x00")
			require.NotContains(t, r.Settings.DisplayName, "\x00")
			require.LessOrEqual(t, len(r.Detail), 256)
			require.NotContains(t, r.Detail, ",")
			require.NotContains(t, r.Detail, "\n")
			if r.Status == biz.ImportRowPending {
				require.NoError(t, biz.ValidateDeviceName("deviceName", r.DeviceName))
				var buf bytes.Buffer
				w := csv.NewWriter(&buf)
				require.NoError(t, w.Write([]string{
					"deviceName", "displayName", "tags", "longitude", "latitude", "altitude", "coordinateSystem",
				}))
				rec := biz.ExportRecord(&biz.Device{Name: r.DeviceName, DeviceSettings: r.Settings})
				require.NoError(t, w.Write(append([]string{rec[2], rec[3], rec[6]}, rec[7:11]...)))
				w.Flush()
				headerEnd := bytes.IndexByte(buf.Bytes(), '\n')
				if len(bytes.TrimRight(buf.Bytes()[headerEnd+1:], "\r\n")) > biz.MaxImportLineBytes {
					continue // 原先 2 列接近 4 KiB 时，投影为 7 列加逗号与转义可能超过单行上限
				}
				back, err := biz.ParseImportFile(buf.Bytes(), 100)
				require.NoError(t, err)
				require.Equal(t, r.DeviceName, back[0].DeviceName)
				require.Equal(t, r.Settings.Tags, back[0].Settings.Tags)
				require.Equal(t, r.Settings.DisplayName, back[0].Settings.DisplayName)
			}
		}
	})
}
