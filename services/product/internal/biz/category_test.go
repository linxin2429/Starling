package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	topCategory   = uuid.MustParse("00000000-0000-7000-8100-000000000001")
	childCategory = uuid.MustParse("00000000-0000-7000-8100-000000000002")
)

type categoryEnv struct {
	repo    *mock.MockCategoryRepo
	auditor *mock.MockAuditor
	txCalls []string
	uc      *biz.CategoryUsecase
	// platform 为平台租户用户的 context，tenant 为普通租户用户的 context。
	platform, tenant context.Context
}

func newCategoryEnv(t *testing.T) *categoryEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &categoryEnv{
		repo: mock.NewMockCategoryRepo(ctrl), auditor: mock.NewMockAuditor(ctrl),
		platform: userCtx(biz.PlatformTenantID), tenant: userCtx(testTenant),
	}
	e.uc = biz.NewCategoryUsecase(biz.CategoryDeps{Tx: directTx{calls: &e.txCalls}, Auditor: e.auditor, Categories: e.repo})
	return e
}

// expectAudit 断言写入一条品类审计（审计租户为平台租户），check 进一步核对审计内容。
func (e *categoryEnv) expectAudit(t *testing.T, action string, check func(biz.AuditEntry)) {
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, entries ...biz.AuditEntry) error {
			require.Len(t, entries, 1)
			en := entries[0]
			assert.Equal(t, "category", en.Entity)
			assert.Equal(t, action, en.Action)
			assert.Equal(t, biz.PlatformTenantID, en.TenantID)
			assert.Equal(t, biz.CategoryResourceType, en.ResourceType)
			if check != nil {
				check(en)
			}
			return nil
		})
}

func tempModel() *tsl.Model {
	return &tsl.Model{Properties: []tsl.Property{{
		Identifier: "temperature", Name: "温度", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeDouble},
	}}}
}

func TestCategoryPlatformOnly(t *testing.T) {
	t.Parallel()
	e := newCategoryEnv(t)
	_, err := e.uc.Create(e.tenant, biz.CategoryInput{Code: "c1", DisplayName: "c"})
	require.ErrorIs(t, err, biz.ErrPlatformOnly)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	_, err = e.uc.Update(e.tenant, biz.CategoryUpdate{ID: topCategory})
	require.ErrorIs(t, err, biz.ErrPlatformOnly)
	require.ErrorIs(t, e.uc.Delete(e.tenant, topCategory, 0), biz.ErrPlatformOnly)
	require.ErrorIs(t, e.uc.Delete(context.Background(), topCategory, 0), biz.ErrPlatformOnly, "没有主体")
	assert.Empty(t, e.txCalls, "被拒时不开启事务")
}

func TestCategoryCreate(t *testing.T) {
	t.Parallel()
	doc, err := biz.CanonicalTemplate(tempModel())
	require.NoError(t, err)
	tests := []struct {
		name    string
		in      biz.CategoryInput
		setup   func(t *testing.T, e *categoryEnv)
		wantErr error
		field   string
	}{
		{
			name: "缺少编码", in: biz.CategoryInput{DisplayName: "c"}, wantErr: biz.InvalidField("x", ""),
			field: "field.category.code",
		},
		{
			name: "缺少显示名", in: biz.CategoryInput{Code: "c1"}, wantErr: biz.InvalidField("x", ""),
			field: "field.category.display_name",
		},
		{
			name: "模板不合法", wantErr: biz.ErrThingModelInvalid,
			in: biz.CategoryInput{Code: "c1", DisplayName: "c", Template: &tsl.Model{Properties: []tsl.Property{{
				Identifier: "_bad", Name: "x", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeInt},
			}}}},
		},
		{
			name: "上级品类不存在", in: biz.CategoryInput{Code: "c1", DisplayName: "c", ParentID: topCategory},
			setup: func(_ *testing.T, e *categoryEnv) {
				e.repo.EXPECT().GetCategory(gomock.Any(), topCategory, biz.LockShare).Return(nil, biz.ErrCategoryNotFound)
			},
			wantErr: biz.ErrCategoryNotFound,
		},
		{
			name: "只允许两级", in: biz.CategoryInput{Code: "c1", DisplayName: "c", ParentID: childCategory},
			setup: func(_ *testing.T, e *categoryEnv) {
				e.repo.EXPECT().GetCategory(gomock.Any(), childCategory, biz.LockShare).
					Return(&biz.Category{ID: childCategory, ParentID: topCategory}, nil)
			},
			wantErr: biz.InvalidField("x", ""), field: "field.category.parent",
		},
		{
			name: "编码重复", in: biz.CategoryInput{Code: "c1", DisplayName: "c"},
			setup: func(_ *testing.T, e *categoryEnv) {
				e.repo.EXPECT().InsertCategory(gomock.Any(), gomock.Any()).Return(nil, biz.ErrCategoryCodeDuplicated)
			},
			wantErr: biz.ErrCategoryCodeDuplicated,
		},
		{
			name: "带模板的子品类",
			in: biz.CategoryInput{
				Code: "c1", DisplayName: "c", Description: "d", ParentID: topCategory, SortOrder: 5, Template: tempModel(),
			},
			setup: func(t *testing.T, e *categoryEnv) {
				e.repo.EXPECT().GetCategory(gomock.Any(), topCategory, biz.LockShare).
					Return(&biz.Category{ID: topCategory}, nil)
				e.repo.EXPECT().InsertCategory(gomock.Any(), &biz.Category{
					Code: "c1", DisplayName: "c", Description: "d", ParentID: topCategory, SortOrder: 5, Template: &doc,
				}).DoAndReturn(func(_ context.Context, c *biz.Category) (*biz.Category, error) {
					out := *c
					out.ID, out.Revision = childCategory, 1
					return &out, nil
				})
				e.expectAudit(t, "created", func(en biz.AuditEntry) {
					assert.NotNil(t, en.New)
					assert.Equal(t, biz.CategoryResourceName(childCategory), en.ResourceName)
				})
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCategoryEnv(t)
			if tt.setup != nil {
				tt.setup(t, e)
			}
			got, err := e.uc.Create(e.platform, tt.in)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				if tt.field != "" {
					assert.Contains(t, errorx.From(err).Metadata(), tt.field)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, childCategory, got.ID)
			assert.Equal(t, []string{"tx:" + biz.PlatformTenantID.String()}, e.txCalls, "品类事务在平台租户名下")
		})
	}
}

func TestCategoryUpdate(t *testing.T) {
	t.Parallel()
	doc, err := biz.CanonicalTemplate(tempModel())
	require.NoError(t, err)
	current := func() *biz.Category {
		return &biz.Category{ID: topCategory, Code: "env", DisplayName: "环境", SortOrder: 10, Template: &doc, Revision: 2}
	}
	tests := []struct {
		name        string
		in          biz.CategoryUpdate
		wantErr     error
		wantChanged []string
		wantWrite   func(t *testing.T, c *biz.Category)
	}{
		{
			name: "清除模板并改显示名", wantChanged: []string{"display_name", "thing_model"},
			in: biz.CategoryUpdate{
				ID: topCategory, Fields: []string{"display_name", "thing_model"}, Values: biz.CategoryInput{DisplayName: "新"},
			},
			wantWrite: func(t *testing.T, c *biz.Category) {
				assert.Equal(t, "新", c.DisplayName)
				assert.Nil(t, c.Template)
				assert.Equal(t, int32(10), c.SortOrder, "未在掩码中的字段不变")
			},
		},
		{
			name: "描述与排序", wantChanged: []string{"description", "sort_order"},
			in: biz.CategoryUpdate{
				ID: topCategory, ExpectedRevision: 2, Fields: []string{"description", "sort_order"},
				Values: biz.CategoryInput{Description: "d", SortOrder: 1},
			},
			wantWrite: func(t *testing.T, c *biz.Category) { assert.Equal(t, &doc, c.Template) },
		},
		{
			name: "模板内容相同时无变化",
			in: biz.CategoryUpdate{
				ID: topCategory, Fields: []string{"thing_model"}, Values: biz.CategoryInput{Template: tempModel()},
			},
		},
		{
			name: "etag 不匹配", wantErr: biz.ErrConflict,
			in: biz.CategoryUpdate{ID: topCategory, ExpectedRevision: 1, Fields: []string{"description"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCategoryEnv(t)
			cur := current()
			e.repo.EXPECT().GetCategory(gomock.Any(), topCategory, biz.LockUpdate).Return(cur, nil)
			if tt.wantWrite != nil {
				e.repo.EXPECT().UpdateCategory(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, c *biz.Category) (*biz.Category, error) {
						tt.wantWrite(t, c)
						return c, nil
					})
				e.expectAudit(t, "updated", func(en biz.AuditEntry) {
					assert.Same(t, cur, en.Old)
					assert.Equal(t, tt.wantChanged, en.ChangedFields)
				})
			}
			got, err := e.uc.Update(e.platform, tt.in)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			if tt.wantWrite == nil {
				assert.Same(t, cur, got)
			}
		})
	}

	t.Run("模板不合法", func(t *testing.T) {
		t.Parallel()
		e := newCategoryEnv(t)
		_, err := e.uc.Update(e.platform, biz.CategoryUpdate{
			ID: topCategory, Fields: []string{"thing_model"},
			Values: biz.CategoryInput{Template: &tsl.Model{Modules: []tsl.Module{{Identifier: "m"}}}},
		})
		require.ErrorIs(t, err, biz.ErrThingModelInvalid)
	})

	t.Run("掩码中的显示名为空", func(t *testing.T) {
		t.Parallel()
		e := newCategoryEnv(t)
		_, err := e.uc.Update(e.platform, biz.CategoryUpdate{ID: topCategory, Fields: []string{"display_name"}})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	})
}

func TestCategoryDelete(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		expected int64
		children bool
		wantErr  error
	}{
		{name: "有子品类", children: true, wantErr: biz.ErrCategoryHasChildren},
		{name: "etag 不匹配", expected: 5, wantErr: biz.ErrConflict},
		{name: "删除", expected: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newCategoryEnv(t)
			cur := &biz.Category{ID: topCategory, Revision: 2}
			e.repo.EXPECT().GetCategory(gomock.Any(), topCategory, biz.LockUpdate).Return(cur, nil)
			if tt.expected != 5 {
				e.repo.EXPECT().HasChildren(gomock.Any(), topCategory).Return(tt.children, nil)
			}
			if tt.wantErr == nil {
				e.repo.EXPECT().SoftDeleteCategory(gomock.Any(), topCategory).Return(nil)
				e.expectAudit(t, "deleted", func(en biz.AuditEntry) { assert.Same(t, cur, en.Old) })
			}
			err := e.uc.Delete(e.platform, topCategory, tt.expected)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestCategoryRead(t *testing.T) {
	t.Parallel()
	e := newCategoryEnv(t)
	c := &biz.Category{ID: topCategory}
	e.repo.EXPECT().GetCategory(gomock.Any(), topCategory, biz.LockNone).Return(c, nil)
	got, err := e.uc.Get(e.tenant, topCategory)
	require.NoError(t, err)
	assert.Same(t, c, got)

	q := listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpEq}}}
	e.repo.EXPECT().ListCategories(gomock.Any(), q).Return([]*biz.Category{c}, nil)
	e.repo.EXPECT().CountCategories(gomock.Any(), q.Filter).Return(int64(1), nil)
	list, err := e.uc.List(e.tenant, q)
	require.NoError(t, err)
	assert.Equal(t, int64(1), list.Total)
	assert.Equal(t, []string{
		"snapshot:" + biz.PlatformTenantID.String(), "snapshot:" + biz.PlatformTenantID.String(),
	}, e.txCalls, "所有租户可读，读取在平台租户的只读事务中")

	e.repo.EXPECT().ListCategories(gomock.Any(), q).Return(nil, errBoom)
	_, err = e.uc.List(e.tenant, q)
	require.ErrorIs(t, err, errBoom)
}
