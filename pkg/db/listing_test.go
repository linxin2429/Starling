package db_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
)

var listingCols = map[string]db.FilterColumn{
	"code":        {Name: "t.code", Kind: db.ColText},
	"state":       {Name: "t.state", Kind: db.ColText, Values: map[string]string{"STATE_ACTIVE": "active"}},
	"id":          {Name: "t.id", Kind: db.ColUUID},
	"create_time": {Name: "t.created_at", Kind: db.ColTime},
	"platform":    {Name: "t.is_platform", Kind: db.ColBool},
	"depth":       {Name: "t.depth", Kind: db.ColInt},
}

// listingQuery 返回基于假驱动的查询起点（SELECT t.id FROM tenant t），执行后从假驱动读取实际的 SQL 与参数。
func listingQuery(t *testing.T) (*gorm.DB, *dbtest.Driver) {
	t.Helper()
	fake := dbtest.New()
	d, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(d.Close)
	return d.Conn(t.Context()).Table("tenant t").Select("t.id"), fake
}

// runListing 执行查询并返回驱动收到的语句与参数。
func runListing(t *testing.T, q *gorm.DB, fake *dbtest.Driver) (string, []any) {
	t.Helper()
	var ids []string
	require.NoError(t, q.Find(&ids).Error)
	calls := fake.Calls()
	require.Len(t, calls, 1)
	return calls[0].SQL, calls[0].Args
}

func TestApplyFilterOrderPage(t *testing.T) {
	t.Parallel()
	q, fake := listingQuery(t)
	q, err := db.ApplyFilter(q, []listing.FilterCondition{
		{Field: "code", Op: listing.OpEq, Value: "a_b%", Prefix: true},
		{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"},
		{Field: "id", Op: listing.OpNe, Value: "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"},
		{Field: "create_time", Op: listing.OpGe, Value: "2026-11-01T00:00:00Z"},
		{Field: "create_time", Op: listing.OpLt, Value: "2026-12-01T00:00:00Z"},
		{Field: "platform", Op: listing.OpEq, Value: "true"},
		{Field: "depth", Op: listing.OpLe, Value: "3"},
		{Field: "depth", Op: listing.OpGt, Value: "1"},
		{Field: "code", Op: listing.OpEq, Value: "x"},
	}, listingCols)
	require.NoError(t, err)
	q, err = db.ApplyOrder(q, []listing.OrderField{{Field: "code", Desc: true}}, listingCols, nil, "t.id")
	require.NoError(t, err)
	sql, args := runListing(t, db.ApplyPage(q, listing.Page{Offset: 20, Limit: 11}), fake)
	assert.Equal(t, "SELECT t.id FROM tenant t WHERE t.code LIKE $1 ESCAPE '\\' AND t.state = $2 AND t.id <> $3 "+
		"AND t.created_at >= $4 AND t.created_at < $5 AND t.is_platform = $6 AND t.depth <= $7 AND t.depth > $8 "+
		"AND t.code = $9 ORDER BY t.code DESC,t.id ASC LIMIT $10 OFFSET $11", sql)
	assert.Equal(t, `a\_b\%%`, args[0])
	assert.Equal(t, "active", args[1])
	assert.Len(t, args, 11)

	// 默认排序；不分页。
	q, fake = listingQuery(t)
	q, err = db.ApplyOrder(q, nil, listingCols, []listing.OrderField{{Field: "create_time"}}, "t.id")
	require.NoError(t, err)
	sql, _ = runListing(t, db.ApplyPage(q, listing.Page{}), fake)
	assert.Equal(t, "SELECT t.id FROM tenant t ORDER BY t.created_at ASC,t.id ASC", sql)
}

func TestApplyFilterErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cond listing.FilterCondition
	}{
		{"unknown_field", listing.FilterCondition{Field: "nope", Op: listing.OpEq, Value: "x"}},
		{"prefix_on_non_text", listing.FilterCondition{Field: "id", Op: listing.OpEq, Value: "x", Prefix: true}},
		{"invalid_uuid", listing.FilterCondition{Field: "id", Op: listing.OpEq, Value: "x"}},
		{"invalid_time", listing.FilterCondition{Field: "create_time", Op: listing.OpEq, Value: "yesterday"}},
		{"invalid_bool", listing.FilterCondition{Field: "platform", Op: listing.OpEq, Value: "maybe"}},
		{"invalid_int", listing.FilterCondition{Field: "depth", Op: listing.OpEq, Value: "1.5"}},
		{"unknown_enum", listing.FilterCondition{Field: "state", Op: listing.OpEq, Value: "STATE_X"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q, _ := listingQuery(t)
			_, err := db.ApplyFilter(q, []listing.FilterCondition{tt.cond}, listingCols)
			e := errorx.From(err)
			assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
			assert.Equal(t, "请求参数校验失败", e.Message())
			assert.Contains(t, e.Metadata(), "field.filter")
		})
	}

	t.Run("unknown_order_field", func(t *testing.T) {
		t.Parallel()
		q, _ := listingQuery(t)
		_, err := db.ApplyOrder(q, []listing.OrderField{{Field: "nope"}}, listingCols, nil, "id")
		e := errorx.From(err)
		assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
		assert.Contains(t, e.Metadata(), "field.order_by")
	})
}

// 不合法的条件是调用方的编程错误：返回非 errorx 错误（对外为服务内部错误），不生成查询条件。
func TestApplyFilterInvalidCondition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cond listing.FilterCondition
		want string
	}{
		{"prefix_with_ne", listing.FilterCondition{Field: "code", Op: listing.OpNe, Value: "a", Prefix: true}, "前缀条件"},
		{"prefix_zero_op", listing.FilterCondition{Field: "code", Value: "a", Prefix: true}, "前缀条件"},
		{"zero_op", listing.FilterCondition{Field: "code", Value: "a"}, "未定义"},
		{"unknown_op", listing.FilterCondition{Field: "code", Op: listing.OpGe + 1, Value: "a"}, "未定义"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q, _ := listingQuery(t)
			_, err := db.ApplyFilter(q, []listing.FilterCondition{tt.cond}, listingCols)
			require.ErrorContains(t, err, tt.want)
			assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
		})
	}
}
