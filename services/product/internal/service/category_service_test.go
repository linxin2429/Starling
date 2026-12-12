package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

type categorySvcEnv struct {
	repo *mock.MockCategoryRepo
	svc  *CategoryService
	// platform 为平台租户用户的 context，tenant 为普通租户用户的 context。
	platform, tenant context.Context
}

func newCategorySvcEnv(t *testing.T) *categorySvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	auditor := mock.NewMockAuditor(ctrl)
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	e := &categorySvcEnv{
		repo: mock.NewMockCategoryRepo(ctrl), platform: tenantCtx(biz.PlatformTenantID), tenant: tenantCtx(svcTenant),
	}
	uc := biz.NewCategoryUsecase(biz.CategoryDeps{Tx: directTx{}, Auditor: auditor, Categories: e.repo})
	e.svc = NewCategoryService(uc, testPager(t))
	return e
}

func TestCategoryServiceRead(t *testing.T) {
	t.Parallel()
	e := newCategorySvcEnv(t)
	c := testCategory(t)
	e.repo.EXPECT().GetCategory(gomock.Any(), c.ID, biz.LockNone).Return(c, nil)
	got, err := e.svc.GetCategory(e.tenant, &productv1.GetCategoryRequest{Name: CategoryName(c.ID)})
	require.NoError(t, err)
	assert.NotNil(t, got.GetThingModel(), "Get 返回标准模板")
	_, err = e.svc.GetCategory(e.tenant, &productv1.GetCategoryRequest{Name: "categories/x"})
	require.ErrorIs(t, err, biz.ErrCategoryNotFound)

	e.repo.EXPECT().ListCategories(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, q listing.Query) ([]*biz.Category, error) {
			assert.Equal(t, []listing.FilterCondition{{Field: "parent", Op: listing.OpEq}}, q.Filter)
			return []*biz.Category{c}, nil
		})
	e.repo.EXPECT().CountCategories(gomock.Any(), gomock.Any()).Return(int64(1), nil)
	resp, err := e.svc.ListCategories(e.tenant, &productv1.ListCategoriesRequest{Filter: `parent = ""`})
	require.NoError(t, err)
	require.Len(t, resp.GetCategories(), 1)
	assert.Nil(t, resp.GetCategories()[0].GetThingModel(), "列表不含标准模板")
	assert.Equal(t, int32(1), resp.GetTotalSize())
	assert.Empty(t, resp.GetNextPageToken())

	for _, req := range []*productv1.ListCategoriesRequest{{Filter: `x = 1`}, {OrderBy: "parent"}, {PageToken: "bad"}} {
		_, err := e.svc.ListCategories(e.tenant, req)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), req.String())
	}
	_, err = e.svc.ListCategories(context.Background(), &productv1.ListCategoriesRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestCategoryServiceWrite(t *testing.T) {
	t.Parallel()
	m, err := tsl.Parse([]byte(fullThingModel))
	require.NoError(t, err)

	t.Run("非平台租户写品类被拒", func(t *testing.T) {
		t.Parallel()
		e := newCategorySvcEnv(t)
		_, err := e.svc.CreateCategory(e.tenant, &productv1.CreateCategoryRequest{
			Category: &productv1.Category{Code: "c1", DisplayName: "c"},
		})
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		_, err = e.svc.UpdateCategory(e.tenant, &productv1.UpdateCategoryRequest{
			Category: &productv1.Category{Name: CategoryName(testCategoryID), DisplayName: "n"},
		})
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		_, err = e.svc.DeleteCategory(e.tenant, &productv1.DeleteCategoryRequest{Name: CategoryName(testCategoryID)})
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	})

	t.Run("平台租户创建带模板的品类", func(t *testing.T) {
		t.Parallel()
		e := newCategorySvcEnv(t)
		e.repo.EXPECT().InsertCategory(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, c *biz.Category) (*biz.Category, error) {
				require.NotNil(t, c.Template)
				want, err := m.Marshal()
				require.NoError(t, err)
				assert.Equal(t, want, c.Template.Content, "模板以规范字节存储")
				out := *c
				out.ID, out.Revision = testCategoryID, 1
				return &out, nil
			})
		got, err := e.svc.CreateCategory(e.platform, &productv1.CreateCategoryRequest{
			Category: &productv1.Category{Code: "c1", DisplayName: "c", ThingModel: ThingModelFromTSL(m)},
		})
		require.NoError(t, err)
		assert.Empty(t, cmpDiff(ThingModelFromTSL(m), got.GetThingModel()))

		_, err = e.svc.CreateCategory(e.platform, &productv1.CreateCategoryRequest{
			Category: &productv1.Category{Code: "c2", DisplayName: "c", Parent: "x"},
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	})

	t.Run("平台租户更新与删除", func(t *testing.T) {
		t.Parallel()
		e := newCategorySvcEnv(t)
		cur := testCategory(t)
		e.repo.EXPECT().GetCategory(gomock.Any(), cur.ID, biz.LockUpdate).Return(cur, nil)
		e.repo.EXPECT().UpdateCategory(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, c *biz.Category) (*biz.Category, error) {
				assert.Nil(t, c.Template, "掩码含 thing_model 且请求未提供时清除模板")
				assert.Equal(t, "新名称", c.DisplayName)
				return c, nil
			})
		got, err := e.svc.UpdateCategory(e.platform, &productv1.UpdateCategoryRequest{
			Category:   &productv1.Category{Name: CategoryName(cur.ID), DisplayName: "新名称", Etag: `"2"`},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name", "thing_model"}},
		})
		require.NoError(t, err)
		assert.Nil(t, got.GetThingModel())

		for _, req := range []*productv1.UpdateCategoryRequest{
			{Category: &productv1.Category{Name: "bad"}},
			{Category: &productv1.Category{Name: CategoryName(cur.ID)}, UpdateMask: &fieldmaskpb.FieldMask{
				Paths: []string{"code"},
			}},
			{Category: &productv1.Category{Name: CategoryName(cur.ID), Etag: "x", DisplayName: "n"}},
		} {
			_, err := e.svc.UpdateCategory(e.platform, req)
			assert.Error(t, err)
		}

		e.repo.EXPECT().GetCategory(gomock.Any(), cur.ID, biz.LockUpdate).Return(cur, nil)
		e.repo.EXPECT().HasChildren(gomock.Any(), cur.ID).Return(false, nil)
		e.repo.EXPECT().SoftDeleteCategory(gomock.Any(), cur.ID).Return(nil)
		_, err = e.svc.DeleteCategory(e.platform, &productv1.DeleteCategoryRequest{Name: CategoryName(cur.ID)})
		require.NoError(t, err)
		_, err = e.svc.DeleteCategory(e.platform, &productv1.DeleteCategoryRequest{Name: "bad"})
		require.ErrorIs(t, err, biz.ErrCategoryNotFound)
		_, err = e.svc.DeleteCategory(e.platform, &productv1.DeleteCategoryRequest{
			Name: CategoryName(cur.ID), Etag: "x",
		})
		require.ErrorIs(t, err, biz.ErrConflict)
	})
}
