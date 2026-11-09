package data

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/db/dbtest"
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

// fakeQuery 返回基于假驱动的查询起点（SELECT t.id FROM tenant t），执行后从假驱动读取实际的 SQL 与参数。
func fakeQuery(t *testing.T) (*gorm.DB, *dbtest.Driver) {
	t.Helper()
	fake := dbtest.New()
	d, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(d.Close)
	return d.Conn(t.Context()).Table("tenant t").Select("t.id"), fake
}

// run 执行查询并返回驱动收到的语句与参数。
func run(t *testing.T, q *gorm.DB, fake *dbtest.Driver) (string, []any) {
	t.Helper()
	var ids []string
	require.NoError(t, q.Find(&ids).Error)
	calls := fake.Calls()
	require.Len(t, calls, 1)
	return calls[0].SQL, calls[0].Args
}

func TestApplyFilterOrderPage(t *testing.T) {
	t.Parallel()
	q, fake := fakeQuery(t)
	q, err := applyFilter(q, []biz.FilterCondition{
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
	q, err = applyOrder(q, []biz.OrderField{{Field: "code", Desc: true}}, testCols, nil, "t.id")
	require.NoError(t, err)
	sql, args := run(t, applyPage(q, biz.Page{Offset: 20, Limit: 11}), fake)
	assert.Equal(t, "SELECT t.id FROM tenant t WHERE t.code LIKE $1 ESCAPE '\\' AND t.state = $2 AND t.id <> $3 "+
		"AND t.created_at >= $4 AND t.created_at < $5 AND t.is_platform = $6 AND t.depth <= $7 AND t.depth > $8 "+
		"ORDER BY t.code DESC,t.id ASC LIMIT $9 OFFSET $10", sql)
	assert.Equal(t, `a\_b\%%`, args[0])
	assert.Equal(t, "active", args[1])
	assert.Len(t, args, 10)

	// 默认排序；不分页。
	q, fake = fakeQuery(t)
	q, err = applyOrder(q, nil, testCols, []biz.OrderField{{Field: "create_time"}}, "t.id")
	require.NoError(t, err)
	sql, _ = run(t, applyPage(q, biz.Page{}), fake)
	assert.Equal(t, "SELECT t.id FROM tenant t ORDER BY t.created_at ASC,t.id ASC", sql)
}

func TestApplyFilterErrors(t *testing.T) {
	t.Parallel()
	q, _ := fakeQuery(t)
	for name, c := range map[string]biz.FilterCondition{
		"未知字段":    {Field: "nope", Op: biz.OpEq, Value: "x"},
		"非文本前缀":   {Field: "id", Op: biz.OpEq, Value: "x", Prefix: true},
		"非法 UUID": {Field: "id", Op: biz.OpEq, Value: "x"},
		"非法时间":    {Field: "create_time", Op: biz.OpEq, Value: "yesterday"},
		"非法布尔":    {Field: "platform", Op: biz.OpEq, Value: "maybe"},
		"非法整数":    {Field: "depth", Op: biz.OpEq, Value: "1.5"},
		"未知枚举值":   {Field: "state", Op: biz.OpEq, Value: "STATE_X"},
	} {
		_, err := applyFilter(q, []biz.FilterCondition{c}, testCols)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), name)
	}
	_, err := applyOrder(q, []biz.OrderField{{Field: "nope"}}, testCols, nil, "id")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}
