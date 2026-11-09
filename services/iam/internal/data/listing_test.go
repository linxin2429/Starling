package data

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

var testCols = map[string]Column{
	"code":        {Name: "t.code", Kind: ColText},
	"state":       {Name: "t.state", Kind: ColText, Values: map[string]string{"STATE_ACTIVE": "active"}},
	"id":          {Name: "t.id", Kind: ColUUID},
	"create_time": {Name: "t.created_at", Kind: ColTime},
	"platform":    {Name: "t.is_platform", Kind: ColBool},
	"depth":       {Name: "t.depth", Kind: ColInt},
}

func TestApplyFilterOrderPage(t *testing.T) {
	t.Parallel()
	b := psql.Select("t.id").From("tenant t")
	b, err := applyFilter(b, []biz.FilterCondition{
		{Field: "code", Op: biz.OpEq, Value: "a_b%", Prefix: true},
		{Field: "state", Op: biz.OpEq, Value: "STATE_ACTIVE"},
		{Field: "id", Op: biz.OpNe, Value: "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"},
		{Field: "create_time", Op: biz.OpGe, Value: "2026-11-01T00:00:00Z"},
		{Field: "create_time", Op: biz.OpLt, Value: "2026-12-01T00:00:00Z"},
		{Field: "platform", Op: biz.OpEq, Value: "true"},
		{Field: "depth", Op: biz.OpLe, Value: "3"},
		{Field: "depth", Op: biz.OpGt, Value: "1"},
	}, testCols)
	require.NoError(t, err)
	b, err = applyOrder(b, []biz.OrderField{{Field: "code", Desc: true}}, testCols, nil, "t.id")
	require.NoError(t, err)
	sql, args, err := applyPage(b, biz.Page{Offset: 20, Limit: 11}).ToSql()
	require.NoError(t, err)
	assert.Equal(t, "SELECT t.id FROM tenant t WHERE t.code LIKE $1 ESCAPE '\\' AND t.state = $2 AND t.id <> $3 "+
		"AND t.created_at >= $4 AND t.created_at < $5 AND t.is_platform = $6 AND t.depth <= $7 AND t.depth > $8 "+
		"ORDER BY t.code DESC, t.id ASC LIMIT 11 OFFSET 20", sql)
	assert.Equal(t, `a\_b\%%`, args[0])
	assert.Equal(t, "active", args[1])
	assert.Len(t, args, 8)

	// 默认排序。
	sql, _, err = mustOrder(t, nil, []biz.OrderField{{Field: "create_time"}})
	require.NoError(t, err)
	assert.Contains(t, sql, "ORDER BY t.created_at ASC, t.id ASC")
}

func mustOrder(t *testing.T, order, def []biz.OrderField) (string, []any, error) {
	t.Helper()
	b, err := applyOrder(psql.Select("1").From("x"), order, testCols, def, "t.id")
	require.NoError(t, err)
	return b.ToSql()
}

func TestApplyFilterErrors(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]biz.FilterCondition{
		"未知字段":    {Field: "nope", Op: biz.OpEq, Value: "x"},
		"非文本前缀":   {Field: "id", Op: biz.OpEq, Value: "x", Prefix: true},
		"非法 UUID": {Field: "id", Op: biz.OpEq, Value: "x"},
		"非法时间":    {Field: "create_time", Op: biz.OpEq, Value: "yesterday"},
		"非法布尔":    {Field: "platform", Op: biz.OpEq, Value: "maybe"},
		"非法整数":    {Field: "depth", Op: biz.OpEq, Value: "1.5"},
		"未知枚举值":   {Field: "state", Op: biz.OpEq, Value: "STATE_X"},
	} {
		_, err := applyFilter(psql.Select("1"), []biz.FilterCondition{c}, testCols)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), name)
	}
	_, err := applyOrder(psql.Select("1"), []biz.OrderField{{Field: "nope"}}, testCols, nil, "id")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}
