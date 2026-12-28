package schema

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
)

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
