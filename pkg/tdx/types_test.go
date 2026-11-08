package tdx

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFromTSL(t *testing.T) {
	t.Parallel()
	tests := []struct {
		tsl    string
		maxLen int
		want   string
		bytes  int
	}{
		{TSLInt, 0, "INT", 4},
		{TSLLong, 0, "BIGINT", 8},
		{TSLFloat, 0, "FLOAT", 4},
		{TSLDouble, 0, "DOUBLE", 8},
		{TSLBool, 0, "BOOL", 1},
		{TSLEnum, 0, "INT", 4},
		{TSLDate, 0, "BIGINT", 8},
		{TSLText, 64, "VARCHAR(64)", 66},
	}
	for _, tt := range tests {
		t.Run(tt.tsl, func(t *testing.T) {
			t.Parallel()
			ct, err := FromTSL(tt.tsl, tt.maxLen)
			require.NoError(t, err)
			assert.Equal(t, tt.want, ct.SQL())
			assert.Equal(t, tt.want, ct.String())
			assert.Equal(t, tt.bytes, ct.Bytes())
		})
	}
	for _, bad := range []struct {
		tsl    string
		maxLen int
	}{{"struct", 0}, {"array", 0}, {TSLText, 0}, {TSLText, MaxVarcharLen + 1}, {"", 0}} {
		_, err := FromTSL(bad.tsl, bad.maxLen)
		assert.ErrorIs(t, err, ErrInvalidSchema, bad.tsl)
	}
}

func TestParseColumnType(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		length int
		want   ColumnType
	}{
		{"TIMESTAMP", 8, TypeTimestamp},
		{"BOOL", 1, TypeBool},
		{"INT", 4, TypeInt},
		{"BIGINT", 8, TypeBigInt},
		{"FLOAT", 4, TypeFloat},
		{"DOUBLE", 8, TypeDouble},
		{"VARCHAR", 32, Varchar(32)},
		{"binary", 16, Varchar(16)},
		{"VARBINARY", 100, Varbinary(100)},
	}
	for _, tt := range tests {
		got, err := ParseColumnType(tt.name, tt.length)
		require.NoError(t, err, tt.name)
		assert.Equal(t, tt.want, got, tt.name)
	}
	_, err := ParseColumnType("NCHAR", 10)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	assert.Equal(t, "INVALID", Kind(99).String())
}

func TestColumnTypeValidate(t *testing.T) {
	t.Parallel()
	assert.NoError(t, Varbinary(16).Validate())
	assert.NoError(t, TypeInt.Validate())
	assert.ErrorIs(t, ColumnType{}.Validate(), ErrInvalidSchema)
	assert.ErrorIs(t, ColumnType{Kind: KindInt, Length: 4}.Validate(), ErrInvalidSchema)
	assert.ErrorIs(t, Varchar(0).Validate(), ErrInvalidSchema)
	assert.Equal(t, 18, Varbinary(16).Bytes())
}

func TestCheckBudget(t *testing.T) {
	t.Parallel()
	tags := []Column{{Name: "tenant_id", Type: Varchar(32)}}
	ts := Column{Name: "ts", Type: TypeTimestamp}

	// 设计示例：50 个 text(1000) + 20 个 double = 50 260 字节，超过 40KB 预算
	cols := make([]Column, 0, 71)
	cols = append(cols, ts)
	for range 50 {
		cols = append(cols, Column{Name: "t", Type: Varchar(1000)})
	}
	for range 20 {
		cols = append(cols, Column{Name: "d", Type: TypeDouble})
	}
	err := CheckBudget(cols, tags)
	require.ErrorIs(t, err, ErrRowBudgetExceeded)

	ok := []Column{ts, {Name: "a", Type: Varchar(RowBudgetBytes - 8 - 2 - 1)}}
	assert.NoError(t, CheckBudget(ok, tags))
	edge := []Column{ts, {Name: "a", Type: Varchar(RowBudgetBytes - 8 - 2)}}
	assert.ErrorIs(t, CheckBudget(edge, tags), ErrRowBudgetExceeded, "等于预算也拒绝（必须小于 40KB）")

	many := make([]Column, MaxColumns)
	for i := range many {
		many[i] = Column{Name: "b", Type: TypeBool}
	}
	assert.ErrorIs(t, CheckBudget(many, tags), ErrRowBudgetExceeded)

	manyTags := make([]Column, MaxTags+1)
	for i := range manyTags {
		manyTags[i] = Column{Name: "t", Type: TypeInt}
	}
	assert.ErrorIs(t, CheckBudget([]Column{ts}, manyTags), ErrRowBudgetExceeded)

	bigTags := []Column{{Name: "a", Type: Varchar(MaxVarcharLen)}, {Name: "b", Type: Varchar(100)}}
	assert.ErrorIs(t, CheckBudget([]Column{ts}, bigTags), ErrRowBudgetExceeded)
	assert.Equal(t, 8+34, RowBytes([]Column{ts, {Name: "x", Type: Varchar(32)}}))
}
