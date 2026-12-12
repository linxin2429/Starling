package service

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// CategoryService 实现 iot.product.v1.CategoryService：只做 proto 与领域对象的转换、掩码与分页过滤解析，
// 平台租户判定等业务规则在 biz。
type CategoryService struct {
	productv1.UnimplementedCategoryServiceServer

	uc    *biz.CategoryUsecase
	pager *pagination.Pager
}

// NewCategoryService 创建品类服务。
func NewCategoryService(uc *biz.CategoryUsecase, pager *pagination.Pager) *CategoryService {
	return &CategoryService{uc: uc, pager: pager}
}

// GetCategory 实现 CategoryService。
func (s *CategoryService) GetCategory(ctx context.Context, req *productv1.GetCategoryRequest,
) (*productv1.Category, error) {
	id, err := categoryParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return categoryToProto(c)
}

// ListCategories 实现 CategoryService（结果不含标准模板）。品类是平台级数据，分页令牌不绑定租户。
func (s *CategoryService) ListCategories(ctx context.Context, req *productv1.ListCategoriesRequest,
) (*productv1.ListCategoriesResponse, error) {
	if _, err := CallerFrom(ctx); err != nil {
		return nil, err
	}
	filter, err := categoryFilterFromProto(req.GetFilter())
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(req.GetOrderBy(), categoryOrderFields...)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, categoryCollection, req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	list, err := s.uc.List(ctx, listing.Query{Filter: filter, OrderBy: order, Page: page.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list.Categories)
	if err != nil {
		return nil, err
	}
	resp := &productv1.ListCategoriesResponse{
		Categories: make([]*productv1.Category, 0, len(rows)), NextPageToken: next, TotalSize: totalSize(list.Total),
	}
	for _, c := range rows {
		resp.Categories = append(resp.Categories, categoryBaseToProto(c))
	}
	return resp, nil
}

// CreateCategory 实现 CategoryService（平台级接口）。request_id 只接受不去重（设计第 9.1 节）。
func (s *CategoryService) CreateCategory(ctx context.Context, req *productv1.CreateCategoryRequest,
) (*productv1.Category, error) {
	in, err := categoryInputFromProto(req.GetCategory())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Create(ctx, in)
	if err != nil {
		return nil, err
	}
	return categoryToProto(c)
}

// UpdateCategory 实现 CategoryService（平台级接口）。
func (s *CategoryService) UpdateCategory(ctx context.Context, req *productv1.UpdateCategoryRequest,
) (*productv1.Category, error) {
	pb := req.GetCategory()
	id, err := categoryParseName(pb.GetName())
	if err != nil {
		return nil, err
	}
	fields, err := categoryUpdateFields(req)
	if err != nil {
		return nil, err
	}
	values, err := categoryInputFromProto(&productv1.Category{
		DisplayName: pb.GetDisplayName(), Description: pb.GetDescription(), SortOrder: pb.GetSortOrder(),
		ThingModel: pb.GetThingModel(),
	})
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, pb.GetEtag())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Update(ctx, biz.CategoryUpdate{ID: id, ExpectedRevision: rev, Fields: fields, Values: values})
	if err != nil {
		return nil, err
	}
	return categoryToProto(c)
}

// DeleteCategory 实现 CategoryService（平台级接口，软删除）。
func (s *CategoryService) DeleteCategory(ctx context.Context, req *productv1.DeleteCategoryRequest,
) (*emptypb.Empty, error) {
	id, err := categoryParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, id, rev); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}
