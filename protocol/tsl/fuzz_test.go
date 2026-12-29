package tsl

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"
)

var columnNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func addGoldenSeeds(f *testing.F) {
	f.Helper()
	files, _ := filepath.Glob(filepath.Join("testdata", "golden", "*"))
	for _, name := range files {
		data, err := os.ReadFile(name)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
}

// FuzzParse 断言：两种解析都不 panic，失败时返回带规则的 *ValidationError；Parse 成功则 ParseCanonical 也成功且结果相同；
// 解析成功的模型 Marshal 后再 Parse 得到相同的模型，Marshal 的结果是不动点；超大输入快速拒绝。
func FuzzParse(f *testing.F) {
	addGoldenSeeds(f)
	for _, s := range []string{
		`{"schema":"starling.tsl/v1","x":1}`, `{"schema":"starling.tsl/v2"}`, `{"schema":1}`, `[]`, `{`,
		propDoc(`{"type":"long","specs":{"min":"9007199254740993"}}`), propDoc(`{"type":"date","specs":{}}`),
		propDoc(`{"type":"array","specs":{"maxSize":2,"item":{"type":"struct","specs":{"fields":[]}}}}`),
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, doc []byte) {
		m, err := Parse(doc)
		mc, errc := ParseCanonical(doc)
		checkParseError(t, err)
		checkParseError(t, errc)
		if len(doc) > MaxDocumentBytes && (err == nil || errc == nil) {
			t.Fatal("超大文档应被拒绝")
		}
		if err == nil {
			if errc != nil || !reflect.DeepEqual(m, mc) {
				t.Fatalf("Parse 成功而 ParseCanonical 结果不同：%v\nParse %s\nParseCanonical %s", errc, dump(m), dump(mc))
			}
		}
		if errc == nil {
			checkCanonicalRoundTrip(t, mc)
		}
	})
}

func checkParseError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	var ve *ValidationError
	if !errors.As(err, &ve) || len(ve.Issues) == 0 {
		t.Fatalf("解析错误不是 *ValidationError：%v", err)
	}
	for _, is := range ve.Issues {
		if is.Rule == "" || is.Severity != SeverityError {
			t.Fatalf("问题字段不完整：%+v", is)
		}
	}
}

func checkCanonicalRoundTrip(t *testing.T, m *Model) {
	t.Helper()
	out, err := m.Marshal()
	if err != nil {
		// 只有 long 约束改写为字符串时输出可能变长并超出上限。
		assertRule(t, err, RuleLimitExceeded, "")
		return
	}
	m2, err := Parse(out)
	if err != nil {
		t.Fatalf("规范输出不能被 Parse：%v\n%s", err, out)
	}
	if !reflect.DeepEqual(m, m2) {
		t.Fatalf("规范输出解析后模型不同：%s\n得到 %s\n期望 %s", out, dump(m2), dump(m))
	}
	out2, err := m2.Marshal()
	if err != nil || !bytes.Equal(out, out2) {
		t.Fatalf("Marshal 不是不动点：%v", err)
	}
}

// FuzzPlan 以任意两份合法模型连续发布两个版本，断言：结果可序列化并原样读回，RowBytes 与列字节和一致，
// 台账单调（要素、列、prop_ext 只增不减，列宽不变小），列名互不相同且合法，没有错误时累积上限不被突破。
func FuzzPlan(f *testing.F) {
	f.Add([]byte{3, 1, 0, 1, 8, 2, 4, 1, 7, 2}, []byte{3, 1, 0, 1, 2, 2, 4, 1, 7, 3}, uint8(1))
	f.Add([]byte{4, 9, 2, 9, 1, 9, 3, 1, 2}, []byte{4, 9, 2, 9, 1, 8, 3, 1, 2}, uint8(0))
	f.Add([]byte{2, 0, 1, 7, 4, 5, 1, 7, 6}, []byte{}, uint8(2))
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}, []byte{12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}, uint8(1))
	f.Fuzz(func(t *testing.T, a, b []byte, thrSel uint8) {
		thrs := []int{64, DefaultTextExtThreshold, 4096}
		m1, m2 := genModel(a), genModel(b)
		if m1.Validate() != nil || m2.Validate() != nil {
			return
		}
		thr := thrs[int(thrSel)%len(thrs)]
		var zero Ledger
		p1, err := zero.Plan(m1, PlanOptions{TextExtThreshold: thr})
		if err != nil {
			t.Fatal(err)
		}
		checkPlan(t, &zero, p1)
		if len(p1.Errors()) > 0 {
			return
		}
		p2, err := p1.Next.Plan(m2, PlanOptions{TextExtThreshold: thrs[(int(thrSel)+1)%len(thrs)], Previous: m1})
		if err != nil {
			t.Fatal(err)
		}
		checkPlan(t, p1.Next, p2)
	})
}

func checkPlan(t *testing.T, old *Ledger, p *Plan) {
	t.Helper()
	next := p.Next
	if next == nil || next.Version() != old.Version()+1 {
		t.Fatal("合法模型应产出下一份台账")
	}
	data, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	back, err := UnmarshalLedger(data)
	if err != nil || !reflect.DeepEqual(back, next) {
		t.Fatalf("台账不能原样读回：%v\n得到 %s\n期望 %s", err, dump(back), data)
	}
	cols := next.Columns()
	sum := TimestampBytes
	for i, c := range cols {
		sum += ColumnBytes(c.Type, c.Length)
		if !columnNamePattern.MatchString(c.Name) || len(c.Name) > MaxColumnNameLen || (i > 0 && cols[i-1].Name >= c.Name) {
			t.Fatalf("列名不合法或重复：%s", c.Name)
		}
	}
	if p.RowBytes != sum || next.RowBytes() != sum || p.ColumnCount != 1+len(cols)+TagColumns {
		t.Fatalf("行长 %d / %d，列数 %d", p.RowBytes, sum, p.ColumnCount)
	}
	mirror := checkMirrorCount(t, next)
	checkMonotonic(t, old, next, p)
	if len(p.Errors()) == 0 && (p.RowBytes >= RowBudgetBytes || p.ColumnCount > MaxColumns || mirror > MaxColumns ||
		len(next.ExtProperties()) > MaxExtProperties || next.EncodedBytes() > MaxLedgerBytes) {
		t.Fatal("没有错误但累积上限被突破")
	}
}

func checkMirrorCount(t *testing.T, l *Ledger) int {
	t.Helper()
	n := 0
	for _, col := range l.columns {
		switch l.elements[col.Source].Type {
		case "int", "long", "float", "double":
			n++
		}
	}
	if n != 0 {
		n += 8
	}
	if got := l.MirrorColumnCount(); got != n {
		t.Fatalf("数值镜像列数 %d，预期 %d", got, n)
	}
	return n
}

func checkMonotonic(t *testing.T, old, next *Ledger, p *Plan) {
	t.Helper()
	for k := range old.elements {
		if next.elements[k] == nil {
			t.Fatalf("要素 %s 丢失", k)
		}
	}
	for k := range old.ext {
		if next.ext[k] == nil || next.ext[k].Encoding != old.ext[k].Encoding {
			t.Fatalf("prop_ext 属性 %s 丢失或编码改变", k)
		}
	}
	for name, oc := range old.columns {
		nc := next.columns[name]
		if nc == nil || nc.Type != oc.Type || nc.Length < oc.Length || nc.FirstVersion != oc.FirstVersion || nc.Source != oc.Source {
			t.Fatalf("列 %s 不单调", name)
		}
	}
	for _, c := range p.Added {
		if old.columns[c.Name] != nil || next.columns[c.Name] == nil {
			t.Fatalf("新增列 %s 不正确", c.Name)
		}
	}
	for _, c := range p.Widened {
		if oc := old.columns[c.Name]; oc == nil || c.Length <= oc.Length {
			t.Fatalf("加宽列 %s 不正确", c.Name)
		}
	}
}

// FuzzColumnName 断言：结果满足 [a-z][a-z0-9_]* 且不超过 64 字节，否则返回两种哨兵错误之一。
func FuzzColumnName(f *testing.F) {
	for _, s := range [][2]string{
		{"temperature", ""},
		{"pump:Speed", "x"},
		{"a:b:c", ""},
		{"_x", ""},
		{"a", "b__c"},
		{"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz0123456789", "ab"},
		{"", ""},
		{"é", ""},
	} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, propertyID, fieldID string) {
		name, err := ColumnName(propertyID, fieldID)
		if err != nil {
			if name != "" || (!errors.Is(err, ErrInvalidIdentifier) && !errors.Is(err, ErrColumnNameTooLong)) {
				t.Fatalf("错误不符合约定：%q %v", name, err)
			}
			return
		}
		if !columnNamePattern.MatchString(name) || len(name) > MaxColumnNameLen {
			t.Fatalf("列名不合法：%q", name)
		}
	})
}

// FuzzColumnsDistinct 断言：通过 Validate 的模型中，两条不同路径展开后的列名互不相同（D7）。
func FuzzColumnsDistinct(f *testing.F) {
	f.Add([]byte{2, 3, 1, 9, 2, 1, 0, 0, 1, 3, 1, 9, 1})
	f.Add([]byte{4, 0, 1, 9, 2, 1, 0, 1, 0, 0, 0, 2, 4, 1, 0, 2, 1, 4})
	f.Add([]byte{1, 11, 1, 3, 0, 0, 0, 2, 11, 1, 11, 1, 3})
	f.Fuzz(func(t *testing.T, data []byte) {
		m := genModel(data)
		if m.Validate() != nil {
			return
		}
		seen := map[string]string{}
		record := func(propID, fieldID string) {
			name, err := ColumnName(propID, fieldID)
			if err != nil {
				t.Fatalf("合法模型的列名计算失败：%v", err)
			}
			path := propID + "/" + fieldID
			if other, ok := seen[name]; ok {
				t.Fatalf("%s 与 %s 的列名都是 %s", path, other, name)
			}
			seen[name] = path
		}
		visit := func(prefix string, props []Property) {
			for i := range props {
				pr := &props[i]
				switch pr.DataType.Type {
				case TypeArray:
				case TypeStruct:
					for _, fd := range pr.DataType.Struct.Fields {
						record(prefix+pr.Identifier, fd.Identifier)
					}
				default:
					record(prefix+pr.Identifier, "")
				}
			}
		}
		visit("", m.Properties)
		for i := range m.Modules {
			visit(m.Modules[i].Identifier+":", m.Modules[i].Properties)
		}
	})
}

// FuzzUnmarshalLedger 断言：任意输入不 panic；读取成功的台账可以原样序列化，并且可以在其上规划。
func FuzzUnmarshalLedger(f *testing.F) {
	f.Add([]byte(`{"format":1,"version":0}`))
	f.Add([]byte(`{"format":2,"version":1}`))
	f.Add([]byte(`{"format":1,"version":2,"elements":[{"kind":"property","path":"a","type":"text","storage":"column",` +
		`"textCap":64,"firstVersion":1,"lastVersion":2},{"kind":"param","path":"s.inputs.p","type":"int","firstVersion":1,` +
		`"lastVersion":1},{"kind":"field","path":"a.f","type":"int","firstVersion":1,"lastVersion":2}],` +
		`"columns":[{"name":"c_a","type":"varchar","length":10,"firstVersion":1,"source":"a"}],` +
		`"extProperties":[{"identifier":"a","encoding":"text","firstVersion":2}]}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		l, err := UnmarshalLedger(data)
		if err != nil {
			if !errors.Is(err, ErrInvalidLedger) && !errors.Is(err, ErrUnsupported) {
				t.Fatalf("错误不符合约定：%v", err)
			}
			return
		}
		out, err := json.Marshal(l)
		if err != nil {
			t.Fatal(err)
		}
		again, err := UnmarshalLedger(out)
		if err != nil || !reflect.DeepEqual(again, l) {
			t.Fatalf("台账不能原样读回：%v\n得到 %s\n期望 %s", err, dump(again), out)
		}
		var prev *Model
		if l.Version() > 0 {
			prev = &Model{}
		}
		m := &Model{Properties: []Property{prop("a", text(10)), prop("b", scalar(TypeInt))}}
		if _, err := l.Plan(m, PlanOptions{Previous: prev}); err != nil {
			t.Fatal(err)
		}
	})
}
