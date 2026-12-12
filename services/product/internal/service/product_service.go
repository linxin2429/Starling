package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// ProductService 实现 iot.product.v1.ProductService：只做 proto 与领域对象的转换、掩码与分页过滤解析，业务规则在 biz。
// 租户只来自调用主体（第 14 节）；他租户的产品统一返回 PRODUCT_NOT_FOUND（RLS + 显式租户条件）。
type ProductService struct {
	productv1.UnimplementedProductServiceServer

	uc    *biz.ProductUsecase
	pager *pagination.Pager
}

// NewProductService 创建产品服务。
func NewProductService(uc *biz.ProductUsecase, pager *pagination.Pager) *ProductService {
	return &ProductService{uc: uc, pager: pager}
}

// target 返回调用方租户与资源名中的产品 ID。
func target(ctx context.Context, name string) (uuid.UUID, uuid.UUID, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := productParseName(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return caller.TenantID, id, nil
}

// GetProduct 实现 ProductService。
func (s *ProductService) GetProduct(ctx context.Context, req *productv1.GetProductRequest,
) (*productv1.Product, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Get(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	return productToProto(p), nil
}

// ListProducts 实现 ProductService。
func (s *ProductService) ListProducts(ctx context.Context, req *productv1.ListProductsRequest,
) (*productv1.ListProductsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := productFilterFromProto(req.GetFilter())
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(req.GetOrderBy(), productOrderFields...)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, productCollection, caller.TenantID.String(), req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	list, err := s.uc.List(ctx, caller.TenantID, listing.Query{Filter: filter, OrderBy: order, Page: page.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list.Products)
	if err != nil {
		return nil, err
	}
	resp := &productv1.ListProductsResponse{
		Products: make([]*productv1.Product, 0, len(rows)), NextPageToken: next, TotalSize: totalSize(list.Total),
	}
	for _, p := range rows {
		resp.Products = append(resp.Products, productToProto(p))
	}
	return resp, nil
}

// CreateProduct 实现 ProductService。响应不含 productSecret（需要时经 RevealProductSecret 查看）；request_id 只接受不去重。
func (s *ProductService) CreateProduct(ctx context.Context, req *productv1.CreateProductRequest,
) (*productv1.Product, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	in, err := productCreateFromProto(caller.TenantID, req.GetProduct())
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Create(ctx, in)
	if err != nil {
		return nil, err
	}
	return productToProto(p), nil
}

// UpdateProduct 实现 ProductService（按叶子合并，第 9.1 节）。
func (s *ProductService) UpdateProduct(ctx context.Context, req *productv1.UpdateProductRequest,
) (*productv1.Product, error) {
	pb := req.GetProduct()
	tenantID, id, err := target(ctx, pb.GetName())
	if err != nil {
		return nil, err
	}
	fields, err := productUpdateFields(req)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, pb.GetEtag())
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Update(ctx, biz.UpdateProductInput{
		TenantID: tenantID, ID: id, ExpectedRevision: rev, Fields: fields, Values: settingsFromProto(pb),
	})
	if err != nil {
		return nil, err
	}
	return productToProto(p), nil
}

// DeleteProduct 实现 ProductService。
func (s *ProductService) DeleteProduct(ctx context.Context, req *productv1.DeleteProductRequest,
) (*emptypb.Empty, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, tenantID, id, rev); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// PublishProduct 实现 ProductService。
func (s *ProductService) PublishProduct(ctx context.Context, req *productv1.PublishProductRequest,
) (*productv1.Product, error) {
	return s.transition(ctx, req.GetName(), req.GetEtag(), s.uc.Publish)
}

// UnpublishProduct 实现 ProductService。
func (s *ProductService) UnpublishProduct(ctx context.Context, req *productv1.UnpublishProductRequest,
) (*productv1.Product, error) {
	return s.transition(ctx, req.GetName(), req.GetEtag(), s.uc.Unpublish)
}

// transition 执行状态变更（发布 / 撤销发布）。
func (s *ProductService) transition(ctx context.Context, name, etag string,
	fn func(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) (*biz.Product, error),
) (*productv1.Product, error) {
	tenantID, id, err := target(ctx, name)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return nil, err
	}
	p, err := fn(ctx, tenantID, id, rev)
	if err != nil {
		return nil, err
	}
	return productToProto(p), nil
}

// CopyProduct 实现 ProductService。
func (s *ProductService) CopyProduct(ctx context.Context, req *productv1.CopyProductRequest,
) (*productv1.Product, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	p, err := s.uc.Copy(ctx, biz.CopyProductInput{TenantID: tenantID, SourceID: id, DisplayName: req.GetDisplayName()})
	if err != nil {
		return nil, err
	}
	return productToProto(p), nil
}

// ResetProductSecret 实现 ProductService（只允许用户主体，由鉴权保证）。
func (s *ProductService) ResetProductSecret(ctx context.Context, req *productv1.ResetProductSecretRequest,
) (*productv1.ResetProductSecretResponse, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	secret, err := s.uc.ResetSecret(ctx, tenantID, id, rev)
	if err != nil {
		return nil, err
	}
	return &productv1.ResetProductSecretResponse{ProductSecret: secret}, nil
}

// RevealProductSecret 实现 ProductService（只允许用户主体，由鉴权保证；审计提交后才返回明文）。request_id 只接受、不去重。
func (s *ProductService) RevealProductSecret(ctx context.Context, req *productv1.RevealProductSecretRequest,
) (*productv1.RevealProductSecretResponse, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	secret, err := s.uc.RevealSecret(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	return &productv1.RevealProductSecretResponse{ProductSecret: secret}, nil
}
