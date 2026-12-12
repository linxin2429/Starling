//go:build integration

package data_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

var (
	seedEnvironment = uuid.MustParse("00000000-0000-7000-8100-000000000001")
	seedTempSensor  = uuid.MustParse("00000000-0000-7000-8100-000000000002")
)

func TestCategoryRepo(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	// 品类是平台级表：在任何租户的事务中都可读写（写方法由 biz 限定平台租户）
	inTx := func(fn func(ctx context.Context) error) error { return e.tx.InTx(ctx, biz.PlatformTenantID, fn) }
	codes := func(q listing.Query) []string {
		var out []string
		require.NoError(t, e.tx.InSnapshot(ctx, idgen.New(), func(ctx context.Context) error {
			rows, err := e.categories.ListCategories(ctx, q)
			for _, c := range rows {
				assert.Nil(t, c.Template, "列表不含模板")
				out = append(out, c.Code)
			}
			return err
		}))
		return out
	}
	top := []listing.FilterCondition{{Field: "parent", Op: listing.OpEq}}
	assert.Equal(t, []string{"environment", "energy", "industrial", "smart_home", "gateway"}, codes(listing.Query{Filter: top}))
	assert.Equal(t, []string{"temp_humidity_sensor"}, codes(listing.Query{
		Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpEq, Value: seedEnvironment.String()}},
	}))
	assert.Equal(t, []string{"smart_plug", "smart_meter", "smart_home"}, codes(listing.Query{
		Filter:  []listing.FilterCondition{{Field: "code", Op: listing.OpEq, Value: "smart", Prefix: true}},
		OrderBy: []listing.OrderField{{Field: "code", Desc: true}, {Field: "create_time"}},
	}))
	assert.Len(t, codes(listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpNe}}}), 5, "子品类")
	assert.Len(t, codes(listing.Query{Filter: []listing.FilterCondition{
		{Field: "parent", Op: listing.OpNe, Value: seedEnvironment.String()},
	}}), 9)
	assert.Len(t, codes(listing.Query{Page: listing.Page{Offset: 8, Limit: 5}}), 2)
	for _, bad := range []listing.FilterCondition{
		{Field: "parent", Op: listing.OpLt},
		{Field: "parent", Op: listing.OpEq, Value: "x"},
		{Field: "parent", Op: listing.OpEq, Value: "x", Prefix: true},
		{Field: "thing_model", Op: listing.OpEq},
	} {
		err := e.tx.InSnapshot(ctx, idgen.New(), func(ctx context.Context) error {
			_, err := e.categories.CountCategories(ctx, []listing.FilterCondition{bad})
			return err
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad.Field)
	}
	require.Error(t, e.tx.InSnapshot(ctx, idgen.New(), func(ctx context.Context) error {
		_, err := e.categories.ListCategories(ctx, listing.Query{OrderBy: []listing.OrderField{{Field: "parent"}}})
		return err
	}))

	// 新建带模板的品类：模板以规范字节存储，读出的字节与摘要相同
	doc := templateDoc(t)
	var created *biz.Category
	require.NoError(t, inTx(func(ctx context.Context) error {
		var err error
		created, err = e.categories.InsertCategory(ctx, &biz.Category{
			Code: "thermostat", DisplayName: "温控器", ParentID: seedEnvironment, SortOrder: 20, Template: &doc,
		})
		return err
	}))
	var got *biz.Category
	require.NoError(t, e.tx.InSnapshot(ctx, idgen.New(), func(ctx context.Context) error {
		var err error
		got, err = e.categories.GetCategory(ctx, created.ID, biz.LockNone)
		return err
	}))
	assert.Equal(t, doc, *got.Template)
	assert.Equal(t, seedEnvironment, got.ParentID)
	assert.Equal(t, int64(1), got.Revision)

	// 编码全平台唯一（含已删除的品类）
	err := inTx(func(ctx context.Context) error {
		_, err := e.categories.InsertCategory(ctx, &biz.Category{Code: "thermostat", DisplayName: "x"})
		return err
	})
	require.ErrorIs(t, err, biz.ErrCategoryCodeDuplicated)
	assert.Equal(t, "thermostat", errorx.From(err).Metadata()["code"])

	// 更新：清除模板、revision + 1
	next := *got
	next.Template, next.DisplayName = nil, "温控器 v2"
	require.NoError(t, inTx(func(ctx context.Context) error {
		if _, err := e.categories.GetCategory(ctx, created.ID, biz.LockUpdate); err != nil {
			return err
		}
		updated, err := e.categories.UpdateCategory(ctx, &next)
		if err == nil {
			assert.Nil(t, updated.Template)
			assert.Equal(t, int64(2), updated.Revision)
		}
		return err
	}))
	assert.Equal(t, 1, e.countRows(t,
		"product_category WHERE id = $1 AND thing_model IS NULL AND thing_model_sha256 IS NULL", created.ID))

	// 子品类与软删除
	hasChildren := func(id uuid.UUID) bool {
		var has bool
		require.NoError(t, inTx(func(ctx context.Context) error {
			var err error
			has, err = e.categories.HasChildren(ctx, id)
			return err
		}))
		return has
	}
	assert.True(t, hasChildren(seedEnvironment))
	require.NoError(t, inTx(func(ctx context.Context) error { return e.categories.SoftDeleteCategory(ctx, created.ID) }))
	require.NoError(t, inTx(func(ctx context.Context) error { return e.categories.SoftDeleteCategory(ctx, seedTempSensor) }))
	assert.False(t, hasChildren(seedEnvironment), "已删除的子品类不计")
	for name, fn := range map[string]func(ctx context.Context) error{
		"get": func(ctx context.Context) error {
			_, err := e.categories.GetCategory(ctx, created.ID, biz.LockNone)
			return err
		},
		"update": func(ctx context.Context) error { _, err := e.categories.UpdateCategory(ctx, &next); return err },
		"delete": func(ctx context.Context) error { return e.categories.SoftDeleteCategory(ctx, created.ID) },
	} {
		require.ErrorIs(t, inTx(fn), biz.ErrCategoryNotFound, name)
	}
	err = inTx(func(ctx context.Context) error {
		_, err := e.categories.InsertCategory(ctx, &biz.Category{Code: "thermostat", DisplayName: "x"})
		return err
	})
	require.ErrorIs(t, err, biz.ErrCategoryCodeDuplicated, "已删除品类的编码不复用")

	// 模板与摘要不一致（数据损坏）时拒绝读取
	e.adminExec(t, `UPDATE product_category SET thing_model = $1, thing_model_sha256 = $2 WHERE id = $3`,
		string(doc.Content), strings.Repeat("a", 64), seedEnvironment)
	err = inTx(func(ctx context.Context) error {
		_, err := e.categories.GetCategory(ctx, seedEnvironment, biz.LockShare)
		return err
	})
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
}
