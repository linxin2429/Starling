package tsl

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestLedgerJSONRoundTrip(t *testing.T) {
	t.Parallel()
	m := baseModel()
	l1, _ := publish(t, nil, m, nil, 0)
	l2, _ := publish(t, l1, &Model{Properties: m.Properties[:2]}, m, 0)
	data, err := json.Marshal(l2)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(data), `{"format":1,"version":2,`) || l2.EncodedBytes() != len(data) {
		t.Fatalf("台账 JSON %s", data)
	}
	got, err := UnmarshalLedger(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, l2) {
		t.Fatalf("往返后的台账不同\n得到 %s\n期望 %s", dump(got), dump(l2))
	}
	again, err := json.Marshal(got)
	if err != nil || !bytes.Equal(again, data) {
		t.Fatalf("序列化不确定：%v", err)
	}
	// 未知字段被忽略。
	withUnknown := strings.Replace(string(data), `{"format":1,`, `{"future":{"x":1},"format":1,`, 1)
	if _, err := UnmarshalLedger([]byte(withUnknown)); err != nil {
		t.Fatalf("未知字段应被忽略：%v", err)
	}
	// 零值台账也可以序列化与读取。
	zero, err := json.Marshal(&Ledger{})
	if err != nil || string(zero) != `{"format":1,"version":0}` {
		t.Fatalf("零值台账 %s", zero)
	}
	if l, err := UnmarshalLedger(zero); err != nil || l.Version() != 0 || l.RowBytes() != TimestampBytes {
		t.Fatalf("读取零值台账：%v", err)
	}
}

// TestLedgerMarshalValueAndPointer 覆盖台账以值形式（如作为其他结构体的字段）序列化：结果与指针形式相同且可读回。
func TestLedgerMarshalValueAndPointer(t *testing.T) {
	t.Parallel()
	l, _ := publish(t, nil, baseModel(), nil, 0)
	byPtr, err := json.Marshal(l)
	if err != nil {
		t.Fatal(err)
	}
	type holder struct{ Ledger Ledger }
	tests := []struct {
		name string
		v    any
		want string
	}{
		{"pointer", l, string(byPtr)},
		{"value", *l, string(byPtr)},
		{"struct_field", holder{Ledger: *l}, `{"Ledger":` + string(byPtr) + `}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			data, err := json.Marshal(tt.v)
			if err != nil || string(data) != tt.want {
				t.Fatalf("序列化 %s（%v），期望 %s", data, err, tt.want)
			}
		})
	}
	var h holder
	if err := json.Unmarshal([]byte(`{"Ledger":`+string(byPtr)+`}`), &h); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&h.Ledger, l) {
		t.Fatalf("读回的台账不同\n得到 %s\n期望 %s", dump(&h.Ledger), dump(l))
	}
}

func TestLedgerNilAccessors(t *testing.T) {
	t.Parallel()
	var l *Ledger
	if l.Version() != 0 || l.Columns() != nil || l.ExtProperties() != nil || l.RowBytes() != TimestampBytes ||
		l.columnCount() != 4 || l.EncodedBytes() != len(`{"format":1,"version":0}`) {
		t.Fatal("nil 台账应按从未发布处理")
	}
	p, err := l.Plan(&Model{}, PlanOptions{})
	if err != nil || p.Next.Version() != 1 {
		t.Fatalf("nil 台账规划：%v", err)
	}
}

func TestUnmarshalLedgerErrors(t *testing.T) {
	t.Parallel()
	const elem = `{"kind":"property","path":"a","type":"int","storage":"column","firstVersion":1,"lastVersion":1}`
	tests := []struct {
		name string
		data string
		want error
	}{
		{"更高的格式", `{"format":2,"version":1}`, ErrUnsupported},
		{"缺少格式", `{"version":1}`, ErrInvalidLedger},
		{"null", `null`, ErrInvalidLedger},
		{"不是 JSON", `{`, ErrInvalidLedger},
		{"字段类型错误", `{"format":"1"}`, ErrInvalidLedger},
		{"版本为负", `{"format":1,"version":-1}`, ErrInvalidLedger},
		{"未知种类", `{"format":1,"version":1,"elements":[{"kind":"x","path":"a","firstVersion":1,"lastVersion":1}]}`, ErrInvalidLedger},
		{"要素重复", `{"format":1,"version":1,"elements":[` + elem + `,` + strings.Replace(elem, `"a"`, `"A"`, 1) + `]}`, ErrInvalidLedger},
		{"要素版本超出台账版本", `{"format":1,"version":0,"elements":[` + elem + `]}`, ErrInvalidLedger},
		{"属性缺少存储位置", `{"format":1,"version":1,"elements":[{"kind":"property","path":"a","firstVersion":1,"lastVersion":1}]}`, ErrInvalidLedger},
		{"非属性带存储位置", `{"format":1,"version":1,"elements":[{"kind":"event","path":"a","storage":"ext","firstVersion":1,"lastVersion":1}]}`, ErrInvalidLedger},
		{"列宽上限为负", `{"format":1,"version":1,"elements":[` + strings.Replace(elem, `"storage"`, `"textCap":-1,"storage"`, 1) + `]}`, ErrInvalidLedger},
		{"列名无效", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"a","type":"int","firstVersion":1,"source":"a"}]}`, ErrInvalidLedger},
		{"列类型无效", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"c_a","type":"json","firstVersion":1,"source":"a"}]}`, ErrInvalidLedger},
		{"列重复", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"c_a","type":"int","firstVersion":1,"source":"a"},{"name":"c_a","type":"int","firstVersion":1,"source":"a"}]}`, ErrInvalidLedger},
		{"VARCHAR 缺少宽度", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"c_a","type":"varchar","firstVersion":1,"source":"a"}]}`, ErrInvalidLedger},
		{"定长列带宽度", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"c_a","type":"int","length":4,"firstVersion":1,"source":"a"}]}`, ErrInvalidLedger},
		{"列版本无效", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"c_a","type":"int","firstVersion":0,"source":"a"}]}`, ErrInvalidLedger},
		{"列来源不存在", `{"format":1,"version":1,"elements":[` + elem + `],"columns":[{"name":"c_a","type":"int","firstVersion":1,"source":"b"}]}`, ErrInvalidLedger},
		{"编码无效", `{"format":1,"version":1,"elements":[` + elem + `],"extProperties":[{"identifier":"a","encoding":"xml","firstVersion":1}]}`, ErrInvalidLedger},
		{"prop_ext 重复", `{"format":1,"version":1,"elements":[` + elem + `],"extProperties":[{"identifier":"a","encoding":"json","firstVersion":1},{"identifier":"A","encoding":"json","firstVersion":1}]}`, ErrInvalidLedger},
		{"prop_ext 没有属性", `{"format":1,"version":1,"extProperties":[{"identifier":"a","encoding":"json","firstVersion":1}]}`, ErrInvalidLedger},
		{"prop_ext 版本无效", `{"format":1,"version":1,"elements":[` + elem + `],"extProperties":[{"identifier":"a","encoding":"json","firstVersion":2}]}`, ErrInvalidLedger},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			l, err := UnmarshalLedger([]byte(tt.data))
			if err == nil || l != nil {
				t.Fatalf("期望失败，得到 %v", err)
			}
			if tt.want != nil && !errors.Is(err, tt.want) {
				t.Fatalf("错误 %v，期望 %v", err, tt.want)
			}
		})
	}
}

// TestLedgerDisplayPathFallback 覆盖损坏的标识路径：问题路径退回为标识路径本身。
func TestLedgerDisplayPathFallback(t *testing.T) {
	t.Parallel()
	l := &Ledger{elements: map[string]*element{}}
	for _, e := range []*element{{Kind: kindParam, Path: "p"}, {Kind: kindField, Path: "f"}} {
		if got := l.displayPath(e); got != e.Path {
			t.Fatalf("%v：%s", e.Kind, got)
		}
	}
	if got := l.displayOf("missing"); got != "missing" {
		t.Fatalf("缺失的父要素：%s", got)
	}
}

func TestKindLabels(t *testing.T) {
	t.Parallel()
	for k := range kindNames {
		if kindLabel(k) == "" || k.String() == "" {
			t.Fatalf("种类 %d 没有名称", k)
		}
	}
}
