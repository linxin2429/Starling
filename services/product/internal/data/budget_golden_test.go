package data_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// 预算对照测试（设计 D9、第 5.4 节）：protocol/tsl 的行长与列数预算和 pkg/tdx.CheckBudget 对同一组模型的结论与字节数一致。
// 列取自发布后台账经 service.StorageSchemaFromLedger 转换的存储 schema（data 服务实际收到的 tsl.published 内容），
// 再按 ColumnType 与 length_bytes 转换为 tdx.Column（首列 ts TIMESTAMP）；标签为 3 个 VARCHAR(32)（tenant_id、product_id、
// device_id）。

// tdxColumns 把存储 schema 的列转换为超级表的列定义（含 ts），转换方式与 data 服务按事件建表相同。
func tdxColumns(t *testing.T, cols []*productv1.StorageColumn) []tdx.Column {
	t.Helper()
	out := make([]tdx.Column, 0, 1+len(cols))
	out = append(out, tdx.Column{Name: "ts", Type: tdx.TypeTimestamp})
	for _, c := range cols {
		var typ tdx.ColumnType
		switch c.GetType() {
		case productv1.StorageColumn_COLUMN_TYPE_BOOL:
			typ = tdx.TypeBool
		case productv1.StorageColumn_COLUMN_TYPE_INT:
			typ = tdx.TypeInt
		case productv1.StorageColumn_COLUMN_TYPE_BIGINT:
			typ = tdx.TypeBigInt
		case productv1.StorageColumn_COLUMN_TYPE_FLOAT:
			typ = tdx.TypeFloat
		case productv1.StorageColumn_COLUMN_TYPE_DOUBLE:
			typ = tdx.TypeDouble
		case productv1.StorageColumn_COLUMN_TYPE_VARCHAR:
			typ = tdx.Varchar(int(c.GetLengthBytes()))
		default:
			t.Fatalf("未知列类型 %v", c.GetType())
		}
		if c.GetType() != productv1.StorageColumn_COLUMN_TYPE_VARCHAR {
			assert.Zero(t, c.GetLengthBytes(), "非 VARCHAR 列的宽度为 0：%s", c.GetColumnName())
		}
		out = append(out, tdx.Column{Name: c.GetColumnName(), Type: typ})
	}
	return out
}

var budgetTags = []tdx.Column{
	{Name: "tenant_id", Type: tdx.Varchar(32)},
	{Name: "product_id", Type: tdx.Varchar(32)},
	{Name: "device_id", Type: tdx.Varchar(32)},
}

func textProp(id string, n int) tsl.Property {
	return tsl.Property{
		Identifier: id, Name: id, AccessMode: tsl.ReadOnly,
		DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: n}},
	}
}

func scalarProp(id string, typ tsl.Type) tsl.Property {
	dt := tsl.DataType{Type: typ}
	if typ == tsl.TypeEnum {
		dt.Enum = &tsl.EnumSpecs{Items: []tsl.EnumItem{{Value: 1, Label: "a"}}}
	}
	return tsl.Property{Identifier: id, Name: id, AccessMode: tsl.ReadOnly, DataType: dt}
}

// rowBytesModel 返回累积行长恰好为 rowBytes 的模型：k 个 text(1024)（按列 1026 字节）加一个补足余数的 text。
func rowBytesModel(rowBytes int) *tsl.Model {
	m := &tsl.Model{}
	rest := rowBytes - tsl.TimestampBytes
	for i := 0; rest > 1026+2; i++ {
		m.Properties = append(m.Properties, textProp(fmt.Sprintf("t%d", i), 1024))
		rest -= 1026
	}
	m.Properties = append(m.Properties, textProp("tail", rest-2))
	return m
}

// columnsModel 返回含 n 个 BOOL 列的模型：每个 struct 属性 50 个 bool 字段，余数为单独的 bool 属性。
func columnsModel(n int) *tsl.Model {
	m := &tsl.Model{}
	for s := 0; n >= tsl.MaxStructFields; s++ {
		specs := &tsl.StructSpecs{}
		for f := range tsl.MaxStructFields {
			specs.Fields = append(specs.Fields, tsl.Field{
				Identifier: fmt.Sprintf("f%d", f), Name: "f", DataType: tsl.DataType{Type: tsl.TypeBool},
			})
		}
		m.Properties = append(m.Properties, tsl.Property{
			Identifier: fmt.Sprintf("s%d", s), Name: "s", AccessMode: tsl.ReadOnly,
			DataType: tsl.DataType{Type: tsl.TypeStruct, Struct: specs},
		})
		n -= tsl.MaxStructFields
	}
	for i := range n {
		m.Properties = append(m.Properties, scalarProp(fmt.Sprintf("b%d", i), tsl.TypeBool))
	}
	return m
}

func TestBudgetGolden(t *testing.T) {
	t.Parallel()
	allTypes := &tsl.Model{Properties: []tsl.Property{
		scalarProp("i", tsl.TypeInt), scalarProp("l", tsl.TypeLong), scalarProp("f", tsl.TypeFloat),
		scalarProp("d", tsl.TypeDouble), scalarProp("b", tsl.TypeBool), scalarProp("e", tsl.TypeEnum),
		scalarProp("dt", tsl.TypeDate), textProp("s", 100), textProp("ext", 2000),
	}}
	// TD-50 原例：50 个 text(1000) 与 20 个 double
	td50 := &tsl.Model{}
	for i := range 50 {
		td50.Properties = append(td50.Properties, textProp(fmt.Sprintf("t%d", i), 1000))
	}
	for i := range 20 {
		td50.Properties = append(td50.Properties, scalarProp(fmt.Sprintf("d%d", i), tsl.TypeDouble))
	}

	tests := []struct {
		name     string
		model    *tsl.Model
		rowBytes int
		columns  int
		pass     bool
	}{
		{name: "empty", model: &tsl.Model{}, rowBytes: 8, columns: 4, pass: true},
		{name: "all_types", model: allTypes, rowBytes: 8 + 4 + 8 + 4 + 8 + 1 + 4 + 8 + 102, columns: 12, pass: true},
		{name: "td50_example", model: td50, rowBytes: 50268, columns: 74},
		{name: "row_40959", model: rowBytesModel(40959), rowBytes: 40959, columns: 44, pass: true},
		{name: "row_40960", model: rowBytesModel(40960), rowBytes: 40960, columns: 44},
		{name: "columns_4096", model: columnsModel(4092), rowBytes: 8 + 4092, columns: 4096, pass: true},
		{name: "columns_4097", model: columnsModel(4093), rowBytes: 8 + 4093, columns: 4097},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := (&tsl.Ledger{}).Plan(tt.model, tsl.PlanOptions{})
			require.NoError(t, err)
			require.NotNil(t, p.Next, "结构校验通过：%v", p.Issues)
			var budgetIssue bool
			for _, is := range p.Errors() {
				require.Equal(t, tsl.RuleBudgetExceeded, is.Rule, "只应有预算问题：%v", is)
				budgetIssue = true
			}
			schema := service.StorageSchemaFromLedger(p.Next)
			cols := tdxColumns(t, schema.GetColumns())
			assert.Equal(t, tt.rowBytes, p.RowBytes, "protocol/tsl 行长")
			assert.Equal(t, tt.rowBytes, tdx.RowBytes(cols), "pkg/tdx 行长")
			assert.Equal(t, tt.rowBytes, p.Next.RowBytes())
			assert.Equal(t, int32(tt.rowBytes), schema.GetRowBytes(), "存储 schema 的 row_bytes")
			assert.Equal(t, tt.columns, p.ColumnCount, "protocol/tsl 列数")
			assert.Equal(t, tt.columns, len(cols)+len(budgetTags), "pkg/tdx 列数")
			assert.Equal(t, tt.pass, !budgetIssue, "protocol/tsl 结论")
			assert.Equal(t, tt.pass, tdx.CheckBudget(cols, budgetTags) == nil, "pkg/tdx 结论")
		})
	}
}

// TestBudgetConstants 校验两边的预算常量相同。
func TestBudgetConstants(t *testing.T) {
	t.Parallel()
	assert.Equal(t, tdx.RowBudgetBytes, tsl.RowBudgetBytes)
	assert.Equal(t, tdx.MaxColumns, tsl.MaxColumns)
	assert.Equal(t, tdx.TypeTimestamp.Bytes(), tsl.TimestampBytes)
	for _, c := range []struct {
		tsl tsl.ColumnType
		tdx tdx.ColumnType
	}{
		{tsl.ColumnBool, tdx.TypeBool},
		{tsl.ColumnInt, tdx.TypeInt},
		{tsl.ColumnBigInt, tdx.TypeBigInt},
		{tsl.ColumnFloat, tdx.TypeFloat},
		{tsl.ColumnDouble, tdx.TypeDouble},
		{tsl.ColumnVarchar, tdx.Varchar(100)},
	} {
		assert.Equal(t, c.tdx.Bytes(), tsl.ColumnBytes(c.tsl, 100), c.tsl.String())
	}
}
