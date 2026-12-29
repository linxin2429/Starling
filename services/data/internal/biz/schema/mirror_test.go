package schema

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/protocol/tsl/tsltest"
)

func TestMirrorPublicationBudget(t *testing.T) {
	t.Parallel()
	v1 := tsltest.NumericModel(4088)
	first, err := new(tsl.Ledger).Plan(v1, tsl.PlanOptions{})
	require.NoError(t, err)
	require.Empty(t, first.Errors())
	raw, err := first.Next.MarshalJSON()
	require.NoError(t, err)
	ledger, err := tsl.UnmarshalLedger(raw)
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		typ  tsl.Type
		full bool
	}{
		{"int", tsl.TypeInt, true},
		{"long", tsl.TypeLong, true},
		{"float", tsl.TypeFloat, true},
		{"double", tsl.TypeDouble, true},
		{"date", tsl.TypeDate, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 废弃的字段仍在两张表中。日期和枚举虽与数值共用存储类型，只占属性表。
			v2 := &tsl.Model{Properties: []tsl.Property{
				{Identifier: "extra", Name: "x", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tc.typ}},
				{Identifier: "state", Name: "e", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
					Type: tsl.TypeEnum, Enum: &tsl.EnumSpecs{Items: []tsl.EnumItem{{Value: 1, Label: "a"}}},
				}},
				{Identifier: "flag", Name: "b", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeBool}},
				{Identifier: "text", Name: "t", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
					Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 10},
				}},
			}}
			p, err := ledger.Plan(v2, tsl.PlanOptions{Previous: v1})
			require.NoError(t, err)
			require.Equal(t, 4096, p.ColumnCount)
			s := &Storage{Version: 2, Columns: p.Next.Columns()}
			dir, err := s.directory(t.Context(), &models{versions: map[int64]*tsl.Model{1: v1, 2: v2}}, Key{})
			require.NoError(t, err)
			cols, err := MirrorColumns(s.Columns, dir)
			if tc.full {
				require.ErrorIs(t, err, ErrBudget)
				require.Len(t, p.Errors(), 1)
				require.Equal(t, tsl.RuleBudgetExceeded, p.Errors()[0].Rule)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 4096, len(cols)+tsl.TagColumns)
			require.Empty(t, p.Errors())
		})
	}
}

func TestMirrorSchema(t *testing.T) {
	t.Parallel()
	fields := []Field{
		{Name: "c_a", Type: tsl.TypeInt},
		{Name: "c_b", Type: tsl.TypeEnum},
		{Name: "c_c", Type: tsl.TypeDate},
		{Name: "c_d", Type: tsl.TypeDouble},
	}
	dir := Directory{"p": {ID: "p", Columns: fields}}
	cols := []tsl.Column{
		{Name: "c_d", Type: tsl.ColumnDouble, FirstVersion: 1},
		{Name: "c_c", Type: tsl.ColumnBigInt, FirstVersion: 1},
		{Name: "c_a", Type: tsl.ColumnInt, FirstVersion: 2},
		{Name: "c_b", Type: tsl.ColumnInt, FirstVersion: 2},
	}
	mirror, err := MirrorColumns(cols, dir)
	require.NoError(t, err)
	require.Len(t, mirror, 7)
	require.Equal(t, Column{Name: "mid", Kind: "VARCHAR", Width: 32, PrimaryKey: true}, mirror[1])
	require.Equal(t, Column{Name: "c_d", Kind: "DOUBLE", FirstVersion: 1}, mirror[5])
	require.Equal(t, Column{Name: "c_a", Kind: "INT", FirstVersion: 2}, mirror[6])
	_, err = MirrorColumns(cols[:2], dir)
	require.ErrorIs(t, err, ErrInvalidSchema)
	onlyText := Directory{"text": {Ext: tsl.ExtText}}
	got, err := MirrorColumns(nil, onlyText)
	require.NoError(t, err)
	require.Empty(t, got)
	all := make([]Field, tsl.MaxColumns)
	for i := range all {
		all[i] = Field{Name: "c_" + strconv.Itoa(i), Type: tsl.TypeDouble}
	}
	_, err = MirrorColumns(nil, Directory{"full": {Columns: all}})
	require.ErrorIs(t, err, ErrBudget)
	key := Key{TenantID: idgen.New(), ProductID: idgen.New()}
	table := MirrorTable("iot_d30", key)
	require.NoError(t, table.Validate([]string{"iot_d30"}))
	table.Product.ProductID = idgen.New()
	require.ErrorIs(t, table.Validate([]string{"iot_d30"}), ErrInvalidSchema)
	require.Equal(t, "s", unit(tsl.DataType{Int: &tsl.IntSpecs{Unit: "s"}}))
	require.Equal(t, "m", unit(tsl.DataType{Float: &tsl.FloatSpecs{Unit: "m"}}))
	require.Empty(t, unit(tsl.DataType{}))
}
