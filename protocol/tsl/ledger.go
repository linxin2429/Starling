package tsl

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// LedgerFormat 是本版本读写的台账格式号。新增台账字段两步上线：先发布能读取它的版本，再开启写入；
// 读到高于 LedgerFormat 的台账时 UnmarshalLedger 返回 ErrUnsupported（product 设计第 5.5 节）。
const LedgerFormat = 1

// ErrInvalidLedger 表示台账 JSON 无法解析或内容自相矛盾（数据损坏）。
var ErrInvalidLedger = errors.New("tsl: 台账不合法")

// Ledger 是发布台账：全部已发布版本的累积要素（种类、类型签名、存储位置、按列存储的 text 的列宽上限、首次与最近版本、
// 是否废弃）、累积存储列与 prop_ext 属性清单。台账只增不减，是兼容性与预算的唯一基准。
// 零值表示从未发布；可用 encoding/json 序列化（带 format 版本号），用 UnmarshalLedger 读取。
type Ledger struct {
	format   int
	version  int64
	elements map[string]*element   // 键：小写标识路径
	columns  map[string]*columnRec // 键：列名
	ext      map[string]*extRec    // 键：小写完整标识符
}

type element struct {
	Kind elementKind
	// Path 是保留大小写的标识路径（见 melem）。
	Path    string
	Type    string
	Storage storageKind // 只有属性有
	// TextCap 是按列存储的 text（属性或 struct 字段）的列宽上限：首次发布时的扩展阈值。
	TextCap      int
	FirstVersion int64
	LastVersion  int64
	Deprecated   bool
}

type columnRec struct {
	Column
	// Source 是产生该列的属性或字段的键。
	Source string
}

type extRec struct {
	ExtProperty
	FirstVersion int64
}

// ledgerJSON 是台账的持久化格式；切片按键排序，输出确定。
type ledgerJSON struct {
	Format   int           `json:"format"`
	Version  int64         `json:"version"`
	Elements []elementJSON `json:"elements,omitempty"`
	Columns  []columnJSON  `json:"columns,omitempty"`
	Ext      []extJSON     `json:"extProperties,omitempty"`
}

type elementJSON struct {
	Kind         string `json:"kind"`
	Path         string `json:"path"`
	Type         string `json:"type,omitempty"`
	Storage      string `json:"storage,omitempty"`
	TextCap      int    `json:"textCap,omitempty"`
	FirstVersion int64  `json:"firstVersion"`
	LastVersion  int64  `json:"lastVersion"`
	Deprecated   bool   `json:"deprecated,omitempty"`
}

type columnJSON struct {
	Name         string `json:"name"`
	Type         string `json:"type"`
	Length       int    `json:"length,omitempty"`
	FirstVersion int64  `json:"firstVersion"`
	Deprecated   bool   `json:"deprecated,omitempty"`
	Source       string `json:"source"`
}

type extJSON struct {
	Identifier   string `json:"identifier"`
	Encoding     string `json:"encoding"`
	FirstVersion int64  `json:"firstVersion"`
}

// UnmarshalLedger 读取台账 JSON（忽略未知字段）。format 高于 LedgerFormat 时返回 ErrUnsupported，
// 内容不合法时返回 ErrInvalidLedger。
func UnmarshalLedger(data []byte) (*Ledger, error) {
	l := &Ledger{}
	if err := json.Unmarshal(data, l); err != nil {
		if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrInvalidLedger) {
			return nil, err
		}
		// 语法错误由 encoding/json 在调用 UnmarshalJSON 之前返回。
		return nil, fmt.Errorf("%w: %w", ErrInvalidLedger, err)
	}
	return l, nil
}

// Version 返回最新已发布的物模型版本号，0 表示从未发布。
func (l *Ledger) Version() int64 {
	if l == nil {
		return 0
	}
	return l.version
}

// Columns 返回累积存储列（含已废弃），按列名升序。
func (l *Ledger) Columns() []Column {
	if l == nil {
		return nil
	}
	out := make([]Column, 0, len(l.columns))
	for _, name := range slices.Sorted(maps.Keys(l.columns)) {
		out = append(out, l.columns[name].Column)
	}
	return out
}

// ExtProperties 返回累积写入 prop_ext 的属性（含已废弃），按完整标识符的字典序。
func (l *Ledger) ExtProperties() []ExtProperty {
	if l == nil {
		return nil
	}
	out := make([]ExtProperty, 0, len(l.ext))
	for _, r := range l.ext {
		out = append(out, r.ExtProperty)
	}
	slices.SortFunc(out, func(a, b ExtProperty) int { return strings.Compare(a.Identifier, b.Identifier) })
	return out
}

// RowBytes 返回累积行长：TimestampBytes + Σ 累积列字节数（与 pkg/tdx.RowBytes 同口径）。
func (l *Ledger) RowBytes() int {
	n := TimestampBytes
	if l == nil {
		return n
	}
	for _, c := range l.columns {
		n += ColumnBytes(c.Type, c.Length)
	}
	return n
}

// columnCount 返回超级表的列数（含 ts 与标签）。
func (l *Ledger) columnCount() int {
	if l == nil {
		return 1 + TagColumns
	}
	return 1 + len(l.columns) + TagColumns
}

// MirrorColumnCount 返回数值镜像的累积列数（含固定列和标签）。没有数值列时不建表。
func (l *Ledger) MirrorColumnCount() int {
	if l == nil {
		return 0
	}
	n := 0
	for _, c := range l.columns {
		t, _ := lookupName(typeNames, l.elements[c.Source].Type)
		if t.Numeric() {
			n++
		}
	}
	if n == 0 {
		return 0
	}
	return mirrorFixedColumns + n + TagColumns
}

// EncodedBytes 返回台账序列化后的字节数（ledger_size_exceeded 与试算余量）。
func (l *Ledger) EncodedBytes() int {
	return len(l.encode())
}

// MarshalJSON 输出台账 JSON（format 恒为 LedgerFormat）。值接收者使 Ledger 值与指针序列化的结果相同
// （例如作为其他结构体的字段时）。
func (l Ledger) MarshalJSON() ([]byte, error) {
	return l.encode(), nil
}

func (l *Ledger) encode() []byte {
	lj := ledgerJSON{Format: LedgerFormat}
	if l != nil {
		lj.Version = l.version
		lj.Elements = make([]elementJSON, 0, len(l.elements))
		lj.Columns = make([]columnJSON, 0, len(l.columns))
		lj.Ext = make([]extJSON, 0, len(l.ext))
		for _, k := range slices.Sorted(maps.Keys(l.elements)) {
			e := l.elements[k]
			lj.Elements = append(lj.Elements, elementJSON{
				Kind: e.Kind.String(), Path: e.Path, Type: e.Type, Storage: string(e.Storage), TextCap: e.TextCap,
				FirstVersion: e.FirstVersion, LastVersion: e.LastVersion, Deprecated: e.Deprecated,
			})
		}
		for _, k := range slices.Sorted(maps.Keys(l.columns)) {
			c := l.columns[k]
			lj.Columns = append(lj.Columns, columnJSON{
				Name: c.Name, Type: c.Type.String(), Length: c.Length, FirstVersion: c.FirstVersion,
				Deprecated: c.Deprecated, Source: c.Source,
			})
		}
		for _, k := range slices.Sorted(maps.Keys(l.ext)) {
			r := l.ext[k]
			lj.Ext = append(lj.Ext, extJSON{
				Identifier: r.Identifier, Encoding: r.Encoding.String(), FirstVersion: r.FirstVersion,
			})
		}
	}
	b, err := json.Marshal(lj)
	if err != nil {
		// ledgerJSON 只含字符串、整数、布尔与切片，序列化不会失败。
		panic(fmt.Sprintf("tsl: 序列化台账失败：%v", err))
	}
	return b
}

// UnmarshalJSON 读取台账 JSON，规则同 UnmarshalLedger。
func (l *Ledger) UnmarshalJSON(data []byte) error {
	var lj ledgerJSON
	if err := json.Unmarshal(data, &lj); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidLedger, err)
	}
	if lj.Format > LedgerFormat {
		return fmt.Errorf("%w: 台账格式 %d 高于本版本支持的 %d", ErrUnsupported, lj.Format, LedgerFormat)
	}
	if lj.Format < 1 || lj.Version < 0 {
		return fmt.Errorf("%w: format %d、version %d", ErrInvalidLedger, lj.Format, lj.Version)
	}
	out := Ledger{
		format: lj.Format, version: lj.Version,
		elements: make(map[string]*element, len(lj.Elements)),
		columns:  make(map[string]*columnRec, len(lj.Columns)),
		ext:      make(map[string]*extRec, len(lj.Ext)),
	}
	if err := out.loadElements(lj.Elements); err != nil {
		return err
	}
	if err := out.loadColumns(lj.Columns); err != nil {
		return err
	}
	if err := out.loadExt(lj.Ext); err != nil {
		return err
	}
	*l = out
	return nil
}

func (l *Ledger) checkVersions(first, last int64) bool {
	return first >= 1 && first <= last && last <= l.version
}

func (l *Ledger) loadElements(list []elementJSON) error {
	for _, ej := range list {
		kind, ok := lookupName(kindNames, ej.Kind)
		key := strings.ToLower(ej.Path)
		switch {
		case !ok || ej.Path == "":
			return fmt.Errorf("%w: 要素 %q 的种类 %q 无效", ErrInvalidLedger, ej.Path, ej.Kind)
		case l.elements[key] != nil:
			return fmt.Errorf("%w: 要素 %q 重复", ErrInvalidLedger, ej.Path)
		case !l.checkVersions(ej.FirstVersion, ej.LastVersion):
			return fmt.Errorf("%w: 要素 %q 的版本号无效", ErrInvalidLedger, ej.Path)
		case (kind == kindProperty) != (ej.Storage == string(storageColumn) || ej.Storage == string(storageExt)):
			return fmt.Errorf("%w: 要素 %q 的存储位置 %q 无效", ErrInvalidLedger, ej.Path, ej.Storage)
		case ej.TextCap < 0:
			return fmt.Errorf("%w: 要素 %q 的列宽上限无效", ErrInvalidLedger, ej.Path)
		}
		l.elements[key] = &element{
			Kind: kind, Path: ej.Path, Type: ej.Type, Storage: storageKind(ej.Storage), TextCap: ej.TextCap,
			FirstVersion: ej.FirstVersion, LastVersion: ej.LastVersion, Deprecated: ej.Deprecated,
		}
	}
	return nil
}

func (l *Ledger) loadColumns(list []columnJSON) error {
	for _, cj := range list {
		t, ok := lookupName(columnTypeNames, cj.Type)
		switch {
		case !ok || !strings.HasPrefix(cj.Name, "c_") || len(cj.Name) > MaxColumnNameLen:
			return fmt.Errorf("%w: 列 %q 的名称或类型 %q 无效", ErrInvalidLedger, cj.Name, cj.Type)
		case l.columns[cj.Name] != nil:
			return fmt.Errorf("%w: 列 %q 重复", ErrInvalidLedger, cj.Name)
		case (t == ColumnVarchar) != (cj.Length > 0):
			return fmt.Errorf("%w: 列 %q 的宽度 %d 无效", ErrInvalidLedger, cj.Name, cj.Length)
		case !l.checkVersions(cj.FirstVersion, l.version):
			return fmt.Errorf("%w: 列 %q 的版本号无效", ErrInvalidLedger, cj.Name)
		case l.elements[cj.Source] == nil:
			return fmt.Errorf("%w: 列 %q 的来源要素 %q 不存在", ErrInvalidLedger, cj.Name, cj.Source)
		}
		l.columns[cj.Name] = &columnRec{
			Column: Column{
				Name: cj.Name, Type: t, Length: cj.Length, FirstVersion: cj.FirstVersion, Deprecated: cj.Deprecated,
			},
			Source: cj.Source,
		}
	}
	return nil
}

func (l *Ledger) loadExt(list []extJSON) error {
	for _, xj := range list {
		enc, ok := lookupName(extEncodingNames, xj.Encoding)
		key := strings.ToLower(xj.Identifier)
		switch {
		case !ok:
			return fmt.Errorf("%w: prop_ext 属性 %q 的编码 %q 无效", ErrInvalidLedger, xj.Identifier, xj.Encoding)
		case l.ext[key] != nil:
			return fmt.Errorf("%w: prop_ext 属性 %q 重复", ErrInvalidLedger, xj.Identifier)
		case l.elements[key] == nil || l.elements[key].Kind != kindProperty:
			return fmt.Errorf("%w: prop_ext 属性 %q 没有对应的属性要素", ErrInvalidLedger, xj.Identifier)
		case !l.checkVersions(xj.FirstVersion, l.version):
			return fmt.Errorf("%w: prop_ext 属性 %q 的版本号无效", ErrInvalidLedger, xj.Identifier)
		}
		l.ext[key] = &extRec{
			ExtProperty:  ExtProperty{Identifier: xj.Identifier, Encoding: enc},
			FirstVersion: xj.FirstVersion,
		}
	}
	return nil
}

// clone 深拷贝台账。
func (l *Ledger) clone() *Ledger {
	out := &Ledger{
		format:   LedgerFormat,
		elements: make(map[string]*element),
		columns:  make(map[string]*columnRec),
		ext:      make(map[string]*extRec),
	}
	if l == nil {
		return out
	}
	out.version = l.version
	for k, e := range l.elements {
		c := *e
		out.elements[k] = &c
	}
	for k, c := range l.columns {
		cc := *c
		out.columns[k] = &cc
	}
	for k, r := range l.ext {
		rr := *r
		out.ext[k] = &rr
	}
	return out
}

// displayPath 返回台账要素在问题中的路径（与 walkModel 的 display 一致）。
func (l *Ledger) displayPath(e *element) string {
	id := lastSegment(e.Path)
	switch e.Kind {
	case kindModule:
		return "modules." + e.Path
	case kindProperty, kindEvent, kindService:
		if mod, _, ok := strings.Cut(e.Path, ":"); ok {
			return "modules." + mod + "." + e.Kind.collection() + "." + id
		}
		return e.Kind.collection() + "." + id
	case kindParam:
		owner, _, _ := cutLast(e.Path)
		ownerOfDir, dir, ok := cutLast(owner)
		if !ok {
			return e.Path
		}
		return l.displayOf(ownerOfDir) + "." + dir + "." + id
	default: // kindField
		owner, _, ok := cutLast(e.Path)
		if !ok {
			return e.Path
		}
		mid := ".data_type.fields."
		if oe := l.elements[strings.ToLower(owner)]; oe != nil && strings.HasPrefix(oe.Type, "array") {
			mid = ".data_type.item.fields."
		}
		return l.displayOf(owner) + mid + id
	}
}

// cutLast 在最后一个 . 处切分标识路径。
func cutLast(path string) (before, after string, found bool) {
	i := strings.LastIndexByte(path, '.')
	if i < 0 {
		return path, "", false
	}
	return path[:i], path[i+1:], true
}

func (l *Ledger) displayOf(path string) string {
	if e := l.elements[strings.ToLower(path)]; e != nil {
		return l.displayPath(e)
	}
	return path
}
