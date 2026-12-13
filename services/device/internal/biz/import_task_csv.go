package biz

import (
	"bytes"
	"encoding/csv"
	"errors"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 本文件是导入导出的文件格式（设计第 5.7 节）：导入 CSV 的解析与逐行校验、文件内重名，三类输出文件（失败明细、成功明细、
// 导出）的格式化与公式注入转义（SEC-65）。只处理内存中的字节，不涉及对象存储。

// 导入 CSV 的列名（区分大小写）。
const (
	colDeviceName       = "deviceName"
	colDisplayName      = "displayName"
	colTags             = "tags"
	colLongitude        = "longitude"
	colLatitude         = "latitude"
	colAltitude         = "altitude"
	colCoordinateSystem = "coordinateSystem"
)

// importColumns 是导入 CSV 允许的列。
var importColumns = []string{
	colDeviceName, colDisplayName, colTags, colLongitude, colLatitude, colAltitude, colCoordinateSystem,
}

// MaxImportLineBytes 是导入 CSV 单行（一条记录，不含行尾）的字节数上限。
const MaxImportLineBytes = 4 << 10

// DEVICE_IMPORT_FILE_INVALID 的 rule（metadata rule，第 9.6 节）。
const (
	FileRuleUploadNotFound = "upload_not_found"
	FileRuleTooLarge       = "too_large"
	FileRuleHeader         = "header"
	FileRuleEncoding       = "encoding"
	FileRuleTooManyRows    = "too_many_rows"
	FileRuleLineTooLong    = "line_too_long"
)

// 暂存行与失败明细的原因（reason 列）。
const (
	RowReasonInvalid      = "INVALID_ARGUMENT"
	RowReasonDuplicated   = "DEVICE_NAME_DUPLICATED"
	RowReasonProductGone  = "DEVICE_PRODUCT_NOT_FOUND"
	RowReasonQuota        = "QUOTA_EXCEEDED"
	RowReasonNotProcessed = "NOT_PROCESSED"
)

// 行级 rule（detail 为「字段路径: rule」）。
const (
	rowRuleRequired      = "required"
	rowRuleDuplicated    = "duplicated"
	rowRuleTooLong       = "too_long"
	rowRuleInvalidFormat = "invalid_format"
	rowRuleInvalidNumber = "invalid_number"
	rowRuleIncomplete    = "incomplete"
	rowRuleFieldCount    = "field_count"
)

// utf8BOM 是 UTF-8 的字节序标记（导入文件可以带）。
var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// FileInvalid 返回 DEVICE_IMPORT_FILE_INVALID（metadata rule，row 为数据行号，0 表示不针对某一行）。
func FileInvalid(rule string, row int) *errorx.Error {
	e := ErrDeviceImportFileInvalid.WithMetadata("rule", rule)
	if row > 0 {
		e = e.WithMetadata("row", strconv.Itoa(row))
	}
	return e
}

// ParseImportFile 解析导入 CSV（UTF-8，可带 BOM；RFC 4180；首行为表头）：文件整体不合法（表头缺少 deviceName、未知或重复
// 的列、编码或 CSV 语法错误、超过 maxRows 个数据行、单行超过 4 KiB）时返回 DEVICE_IMPORT_FILE_INVALID；否则逐行校验，
// 不合法与文件内重名（第二次及以后出现）的行为 invalid，其余为 pending。大小上限由读取对象时判定。
func ParseImportFile(data []byte, maxRows int) ([]ImportRow, error) {
	data = bytes.TrimPrefix(data, utf8BOM)
	if !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
		return nil, FileInvalid(FileRuleEncoding, 0)
	}
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	header, err := r.Read()
	if err != nil {
		return nil, FileInvalid(FileRuleHeader, 0)
	}
	index, err := importHeader(header)
	if err != nil {
		return nil, err
	}
	var rows []ImportRow
	seen := map[string]bool{}
	for n := 1; ; n++ {
		start := r.InputOffset()
		record, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, FileInvalid(FileRuleEncoding, n)
		}
		if n > maxRows {
			return nil, FileInvalid(FileRuleTooManyRows, 0)
		}
		if len(bytes.Trim(data[start:r.InputOffset()], "\r\n")) > MaxImportLineBytes {
			return nil, FileInvalid(FileRuleLineTooLong, n)
		}
		row := parseImportRecord(n, index, len(header), record)
		// 只导入第一次出现的行（第 5.7 节）：第一次出现的行即使不合法，之后同名的行也按重名处理
		if row.Status == ImportRowPending && seen[row.DeviceName] {
			row.Status, row.Reason = ImportRowInvalid, RowReasonDuplicated
			row.Detail, row.Settings = colDeviceName+": "+rowRuleDuplicated, DeviceSettings{}
		}
		if row.DeviceName != "" {
			seen[row.DeviceName] = true
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// importHeader 校验表头并返回列名 → 下标。
func importHeader(header []string) (map[string]int, error) {
	index := make(map[string]int, len(header))
	for i, name := range header {
		if _, dup := index[name]; dup || !slices.Contains(importColumns, name) {
			return nil, FileInvalid(FileRuleHeader, 0)
		}
		index[name] = i
	}
	if _, ok := index[colDeviceName]; !ok {
		return nil, FileInvalid(FileRuleHeader, 0)
	}
	return index, nil
}

// parseImportRecord 校验一条记录：只记录第一个不合法之处（detail 只含字段路径与 rule，不回显取值）。
func parseImportRecord(n int, index map[string]int, columns int, record []string) ImportRow {
	cell := func(name string) string {
		i, ok := index[name]
		if !ok || i >= len(record) {
			return ""
		}
		return record[i]
	}
	row := ImportRow{RowNumber: n, DeviceName: unescapeCell(cell(colDeviceName))}
	invalid := func(detail string) ImportRow {
		row.Status, row.Reason, row.Detail, row.Settings = ImportRowInvalid, RowReasonInvalid, detail, DeviceSettings{}
		return row
	}
	switch {
	case len(record) != columns:
		return invalid("row: " + rowRuleFieldCount)
	case row.DeviceName == "":
		return invalid(colDeviceName + ": " + rowRuleRequired)
	case ValidateDeviceName(colDeviceName, row.DeviceName) != nil:
		return invalid(colDeviceName + ": " + RuleInvalidDeviceName)
	}
	row.Settings.DisplayName = unescapeCell(cell(colDisplayName))
	if utf8.RuneCountInString(row.Settings.DisplayName) > maxDisplayNameChars {
		return invalid(colDisplayName + ": " + rowRuleTooLong)
	}
	tags, detail := parseImportTags(unescapeCell(cell(colTags)))
	if detail != "" {
		return invalid(detail)
	}
	row.Settings.Tags = tags
	loc, detail := parseImportLocation(cell)
	if detail != "" {
		return invalid(detail)
	}
	row.Settings.Location = loc
	row.Status = ImportRowPending
	return row
}

// parseImportTags 解析并校验 tags 单元格（k1=v1;k2=v2，; = \ 在键值中以 \ 转义），返回标签或失败说明。
func parseImportTags(s string) (map[string]string, string) {
	if s == "" {
		return nil, ""
	}
	bad := colTags + ": " + rowRuleInvalidFormat
	tags := map[string]string{}
	for _, seg := range splitUnescaped(s, ';') {
		if seg == "" {
			continue // 空段（如末尾的 ;）跳过
		}
		kv := splitUnescaped(seg, '=')
		if len(kv) != 2 {
			return nil, bad
		}
		k, okKey := unescapeTag(kv[0])
		v, okValue := unescapeTag(kv[1])
		if _, dup := tags[k]; dup || !okKey || !okValue {
			return nil, bad
		}
		tags[k] = v
	}
	if len(tags) == 0 {
		return nil, ""
	}
	if te := CheckTags(tags); te != nil {
		field := colTags
		if te.Key != "" {
			field += "." + te.Key // 键本身合法时才出现（protocol/tag），不含任意输入
		}
		return nil, field + ": " + te.Rule
	}
	return tags, ""
}

// splitUnescaped 按未被 \ 转义的 sep 切分 s（保留转义序列，由 unescapeTag 还原与校验）。
func splitUnescaped(s string, sep byte) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case sep:
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}

// unescapeTag 还原标签键或值中的 \; \= \\；其他转义或末尾单独的 \ 不合法。
func unescapeTag(s string) (string, bool) {
	if !strings.Contains(s, `\`) {
		return s, true
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 >= len(s) || !strings.ContainsRune(`;=\`, rune(s[i+1])) {
			return "", false
		}
		i++
		b.WriteByte(s[i])
	}
	return b.String(), true
}

// parseImportLocation 解析位置四列：经纬度必须同时提供，海拔与坐标系只能随经纬度提供，坐标系缺省 WGS84。
func parseImportLocation(cell func(string) string) (*Location, string) {
	lon, lat, alt, cs := cell(colLongitude), cell(colLatitude), cell(colAltitude), cell(colCoordinateSystem)
	if lon == "" && lat == "" {
		if alt != "" || cs != "" {
			return nil, "location: " + rowRuleIncomplete
		}
		return nil, ""
	}
	if lon == "" || lat == "" {
		return nil, "location: " + rowRuleIncomplete
	}
	loc := &Location{CoordinateSystem: CoordWGS84}
	for _, f := range []struct {
		name string
		raw  string
		dst  *float64
	}{{colLongitude, lon, &loc.Longitude}, {colLatitude, lat, &loc.Latitude}, {colAltitude, alt, &loc.Altitude}} {
		if f.raw == "" {
			continue
		}
		v, err := strconv.ParseFloat(f.raw, 64)
		if err != nil {
			return nil, f.name + ": " + rowRuleInvalidNumber
		}
		*f.dst = v
	}
	if cs != "" {
		switch CoordinateSystem(strings.ToLower(cs)) {
		case CoordWGS84, CoordGCJ02, CoordBD09:
			loc.CoordinateSystem = CoordinateSystem(strings.ToLower(cs))
		default:
			return nil, colCoordinateSystem + ": " + RuleInvalidCoordinateSystem
		}
	}
	if ValidateLocation("location", loc) != nil {
		return nil, "location: " + RuleOutOfRange
	}
	return loc, ""
}

// formulaLead 是公式注入的起始字符（SEC-65）：以它们开头的自由文本单元格在输出时加前缀 '。
const formulaLead = "=+-@\t\r"

// EscapeCell 转义自由文本单元格（设备名、昵称、标签）：以 = + - @ 制表符或回车开头时加前缀 '。三类输出文件共用。
func EscapeCell(s string) string {
	if s != "" && strings.IndexByte(formulaLead, s[0]) >= 0 {
		return "'" + s
	}
	return s
}

// unescapeCell 去掉 EscapeCell 加的前缀：以 ' 开头且第二个字符是公式起始字符时去掉 '，使「导出 → 再导入」可以往返。
func unescapeCell(s string) string {
	if len(s) >= 2 && s[0] == '\'' && strings.IndexByte(formulaLead, s[1]) >= 0 {
		return s[1:]
	}
	return s
}

// FormatTags 把标签格式化为 k1=v1;k2=v2（按键排序，; = \ 以 \ 转义），与导入格式相同。
func FormatTags(tags map[string]string) string {
	esc := strings.NewReplacer(`\`, `\\`, `;`, `\;`, `=`, `\=`)
	var b strings.Builder
	for i, k := range slices.Sorted(maps.Keys(tags)) {
		if i > 0 {
			b.WriteByte(';')
		}
		b.WriteString(esc.Replace(k))
		b.WriteByte('=')
		b.WriteString(esc.Replace(tags[k]))
	}
	return b.String()
}

// 输出文件的表头（第 5.7 节）。
var (
	failuresHeader = []string{"rowNumber", colDeviceName, "reason", "detail"}
	resultHeader   = []string{"rowNumber", colDeviceName, "device"}
	// ExportHeader 是导出 CSV 的表头。
	ExportHeader = []string{
		"device", "productKey", colDeviceName, colDisplayName, "state", "department", colTags, colLongitude,
		colLatitude, colAltitude, colCoordinateSystem, "activateTime", "createTime",
	}
)

// writeCSV 以 RFC 4180（CRLF 行尾）写出记录。
func writeCSV(records [][]string) ([]byte, error) {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	w.UseCRLF = true
	if err := w.WriteAll(records); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// ImportFiles 由收尾步骤读到的全部暂存行生成失败明细与成功明细（pending 行写为 NOT_PROCESSED）；没有对应的行时为 nil。
func ImportFiles(rows []ImportRow) (failures, result []byte, err error) {
	var fails, oks [][]string
	for i := range rows {
		r := &rows[i]
		n := strconv.Itoa(r.RowNumber)
		switch r.Status {
		case ImportRowCreated:
			oks = append(oks, []string{n, EscapeCell(r.DeviceName), DeviceResourceName(r.DeviceID)})
		case ImportRowPending:
			fails = append(fails, []string{n, EscapeCell(r.DeviceName), RowReasonNotProcessed, ""})
		default:
			fails = append(fails, []string{n, EscapeCell(r.DeviceName), r.Reason, r.Detail})
		}
	}
	if len(fails) > 0 {
		if failures, err = writeCSV(append([][]string{failuresHeader}, fails...)); err != nil {
			return nil, nil, err
		}
	}
	if len(oks) > 0 {
		if result, err = writeCSV(append([][]string{resultHeader}, oks...)); err != nil {
			return nil, nil, err
		}
	}
	return failures, result, nil
}

// ExportRecord 返回一台设备的导出行（不含密钥）：自由文本列经 EscapeCell，数值与时间按类型格式化后原样输出。
func ExportRecord(d *Device) []string {
	rec := make([]string, len(ExportHeader))
	rec[0], rec[1], rec[2] = DeviceResourceName(d.ID), d.ProductKey, EscapeCell(d.Name)
	rec[3], rec[4] = EscapeCell(d.DisplayName), d.State().String()
	rec[5] = departmentName(d.OrgID)
	rec[6] = EscapeCell(FormatTags(d.Tags))
	if loc := d.Location; loc != nil {
		rec[7], rec[8], rec[9] = formatFloat(loc.Longitude), formatFloat(loc.Latitude), formatFloat(loc.Altitude)
		rec[10] = strings.ToUpper(string(loc.CoordinateSystem))
	}
	if d.ActivateTime != nil {
		rec[11] = d.ActivateTime.UTC().Format(time.RFC3339Nano)
	}
	rec[12] = d.CreatedAt.UTC().Format(time.RFC3339Nano)
	return rec
}

func formatFloat(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return ""
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}
