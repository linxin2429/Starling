// Package tsltest 提供 protocol/tsl 的测试辅助：构造累积上限都用满的最坏台账，供 product 测量
// dom.product.tsl.published 事件与 StorageSchema 的编码大小（product 设计第 10 节）。
package tsltest

import (
	"fmt"
	"testing"

	"github.com/linxin2429/Starling/protocol/tsl"
)

const (
	// WorstColumns 是最坏台账的累积列数（4096 列减去 ts 与 3 个标签）。
	WorstColumns = tsl.MaxColumns - 1 - tsl.TagColumns
	// WorstExtProperties 是最坏台账的累积 prop_ext 属性数。
	WorstExtProperties = tsl.MaxExtProperties

	// firstVersion 使列与 prop_ext 属性的首次版本号不小于 128，在 protobuf 中与上限 500 一样编码为 2 字节 varint。
	firstVersion = 128
	modules      = tsl.MaxModules
	modIDLen     = 20 // 模块标识符长度
	extPropIDLen = tsl.MaxIdentifierLen - modIDLen - 1
	colPropIDLen = 20 // c_ + 20 + __ + 20 + __ + 18 = 64
	fieldIDLen   = tsl.MaxColumnNameLen - 2 - modIDLen - 2 - colPropIDLen - 2
	varcharLen   = 8 // 4092 × (8 + 2) + 8 = 40928 < 40960
)

// WorstLedger 经 Ledger.Plan 逐版本构造最坏台账：累积列 WorstColumns 个，列名都是 64 字节、类型都是 VARCHAR；
// 累积 prop_ext 属性 WorstExtProperties 个，完整标识符都是 64 字节；全部列与属性都已废弃；版本号不小于 128。
// 构造失败时以 tb.Fatal 结束测试。
func WorstLedger(tb testing.TB) *tsl.Ledger {
	tb.Helper()
	l := &tsl.Ledger{}
	var prev *tsl.Model
	step := func(m *tsl.Model) {
		tb.Helper()
		p, err := l.Plan(m, tsl.PlanOptions{Previous: prev})
		if err != nil {
			tb.Fatalf("tsltest: 规划第 %d 版失败：%v", l.Version()+1, err)
		}
		if errs := p.Errors(); len(errs) > 0 {
			tb.Fatalf("tsltest: 第 %d 版有错误：%v", l.Version()+1, errs)
		}
		l, prev = p.Next, m
	}
	for l.Version() < firstVersion-1 {
		step(&tsl.Model{})
	}
	step(extModel())
	step(columnsModel())
	step(&tsl.Model{})
	return l
}

func moduleID(i int) string { return fmt.Sprintf("m%0*d", modIDLen-1, i) }

// NumericModel 将 n 个 DOUBLE 字段分组到 struct，供发布和建表核对实际列数边界。
func NumericModel(n int) *tsl.Model {
	m := &tsl.Model{}
	for i := 0; n > 0; i++ {
		fields := make([]tsl.Field, min(n, tsl.MaxStructFields))
		for j := range fields {
			fields[j] = tsl.Field{
				Identifier: fmt.Sprintf("f%d", j), Name: "f", DataType: tsl.DataType{Type: tsl.TypeDouble},
			}
		}
		m.Properties = append(m.Properties, tsl.Property{
			Identifier: fmt.Sprintf("s%d", i), Name: "s", AccessMode: tsl.ReadOnly,
			DataType: tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: fields}},
		})
		n -= len(fields)
	}
	return m
}

// extModel 返回 20 个模块、每个 50 个数组属性的模型：1000 个 prop_ext 属性，完整标识符 64 字节。
func extModel() *tsl.Model {
	m := &tsl.Model{}
	perModule := WorstExtProperties / modules
	for i := range modules {
		mod := tsl.Module{Identifier: moduleID(i), Name: "m"}
		for j := range perModule {
			mod.Properties = append(mod.Properties, tsl.Property{
				Identifier: fmt.Sprintf("p%0*d", extPropIDLen-1, j), Name: "p", AccessMode: tsl.ReadOnly,
				DataType: tsl.DataType{Type: tsl.TypeArray, Array: &tsl.ArraySpecs{
					MaxSize: 1, Item: tsl.DataType{Type: tsl.TypeInt},
				}},
			})
		}
		m.Modules = append(m.Modules, mod)
	}
	return m
}

// columnsModel 返回 WorstColumns 个 VARCHAR 列的模型：struct 属性分布在 20 个模块中，每个最多 50 个 text 字段，
// 列名 c_{mod}__{prop}__{field} 都是 64 字节。
func columnsModel() *tsl.Model {
	m := &tsl.Model{}
	for i := range modules {
		m.Modules = append(m.Modules, tsl.Module{Identifier: moduleID(i), Name: "m"})
	}
	for n, k := WorstColumns, 0; n > 0; k++ {
		fields := make([]tsl.Field, 0, tsl.MaxStructFields)
		for j := range min(n, tsl.MaxStructFields) {
			fields = append(fields, tsl.Field{
				Identifier: fmt.Sprintf("f%0*d", fieldIDLen-1, j), Name: "f",
				DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: varcharLen}},
			})
		}
		n -= len(fields)
		mod := &m.Modules[k%modules]
		mod.Properties = append(mod.Properties, tsl.Property{
			Identifier: fmt.Sprintf("s%0*d", colPropIDLen-1, k), Name: "s", AccessMode: tsl.ReadOnly,
			DataType: tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: fields}},
		})
	}
	return m
}
