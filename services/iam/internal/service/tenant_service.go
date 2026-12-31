package service

import (
	"context"
	"math"
	"strings"

	"github.com/google/uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// TenantService 实现 iot.iam.v1.TenantService：只做 proto 与领域对象的转换、字段掩码与分页过滤解析，
// 调用方判定（平台租户的用户主体）与业务规则在 biz.TenantUsecase。每个方法先调用 TenantUsecase.Authorize 再解析输入，
// 不满足条件的调用方无论输入如何都得到 PERMISSION_DENIED。request_id 只接受、不去重（设计 Q6）。
type TenantService struct {
	iamv1.UnimplementedTenantServiceServer

	tenants *biz.TenantUsecase
	pager   *pagination.Pager
}

// NewTenantService 创建租户服务。
func NewTenantService(uc *biz.TenantUsecase, pager *pagination.Pager) *TenantService {
	return &TenantService{tenants: uc, pager: pager}
}

// GetTenant 实现 TenantService。
func (s *TenantService) GetTenant(ctx context.Context, req *iamv1.GetTenantRequest) (*iamv1.Tenant, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	id, err := parseTenantName(req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.tenants.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return tenantToProto(v), nil
}

// ListTenants 实现 TenantService。
func (s *TenantService) ListTenants(ctx context.Context, req *iamv1.ListTenantsRequest,
) (*iamv1.ListTenantsResponse, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	filter, err := parseTenantFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(req.GetOrderBy(), tenantOrderFields...)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, "tenants", req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	res, err := s.tenants.List(ctx, listing.Query{Filter: filter, OrderBy: order, Page: page.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, res.Tenants)
	if err != nil {
		return nil, err
	}
	resp := &iamv1.ListTenantsResponse{
		Tenants: make([]*iamv1.Tenant, 0, len(rows)), NextPageToken: next,
		TotalSize: int32(min(res.Total, math.MaxInt32)), //nolint:gosec // 已截断到 int32 上限
	}
	for _, v := range rows {
		resp.Tenants = append(resp.Tenants, tenantToProto(v))
	}
	return resp, nil
}

// CreateTenant 实现 TenantService。
func (s *TenantService) CreateTenant(ctx context.Context, req *iamv1.CreateTenantRequest) (*iamv1.Tenant, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	in, err := tenantCreateFromProto(req.GetTenant())
	if err != nil {
		return nil, err
	}
	v, err := s.tenants.Create(ctx, in)
	if err != nil {
		return nil, err
	}
	return tenantToProto(v), nil
}

// UpdateTenant 实现 TenantService。改档只对生效之后接收的数据起作用，须显式选择更新路径。
func (s *TenantService) UpdateTenant(ctx context.Context, req *iamv1.UpdateTenantRequest) (*iamv1.Tenant, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	t := req.GetTenant()
	id, err := parseTenantName(t.GetName())
	if err != nil {
		return nil, err
	}
	if len(req.GetUpdateMask().GetPaths()) == 0 && t.GetStorageTier() != iamv1.StorageTier_STORAGE_TIER_UNSPECIFIED {
		return nil, biz.InvalidField("update_mask", "修改档位须指定 storage_tier")
	}
	mask, err := aip.ResolveMask(req.GetUpdateMask(), t, tenantUpdatableFields...)
	if err != nil {
		return nil, err
	}
	in, err := tenantUpdateFromProto(t, mask)
	if err != nil {
		return nil, err
	}
	if in.ExpectedRevision, err = aip.ExpectedRevision(ctx, t.GetEtag()); err != nil {
		return nil, err
	}
	in.ID = id
	v, err := s.tenants.Update(ctx, in)
	if err != nil {
		return nil, err
	}
	return tenantToProto(v), nil
}

// DisableTenant 实现 TenantService。
func (s *TenantService) DisableTenant(ctx context.Context, req *iamv1.DisableTenantRequest) (*iamv1.Tenant, error) {
	return s.setState(ctx, req.GetName(), req.GetEtag(), s.tenants.Disable)
}

// EnableTenant 实现 TenantService。
func (s *TenantService) EnableTenant(ctx context.Context, req *iamv1.EnableTenantRequest) (*iamv1.Tenant, error) {
	return s.setState(ctx, req.GetName(), req.GetEtag(), s.tenants.Enable)
}

// setState 是 DisableTenant / EnableTenant 的公共转换。
func (s *TenantService) setState(ctx context.Context, name, etag string,
	fn func(context.Context, uuid.UUID, int64) (*biz.TenantView, error),
) (*iamv1.Tenant, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	id, err := parseTenantName(name)
	if err != nil {
		return nil, err
	}
	expected, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return nil, err
	}
	v, err := fn(ctx, id, expected)
	if err != nil {
		return nil, err
	}
	return tenantToProto(v), nil
}

// GetPlan 实现 TenantService：名称非法按「不存在」处理。
func (s *TenantService) GetPlan(ctx context.Context, req *iamv1.GetPlanRequest) (*iamv1.Plan, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	code, ok := strings.CutPrefix(req.GetName(), planNamePrefix)
	if !ok || code == "" {
		return nil, biz.ErrPlanNotFound.WithMetadata("plan", req.GetName())
	}
	p, err := s.tenants.GetPlan(ctx, code)
	if err != nil {
		return nil, err
	}
	return planToProto(p, grpcx.Languages(ctx)[0]), nil
}

// ListPlans 实现 TenantService：按目录顺序对套餐做 offset 分页。
func (s *TenantService) ListPlans(ctx context.Context, req *iamv1.ListPlansRequest) (*iamv1.ListPlansResponse, error) {
	if err := s.tenants.Authorize(ctx); err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()},
		"plans")
	if err != nil {
		return nil, err
	}
	plans, err := s.tenants.ListPlans(ctx)
	if err != nil {
		return nil, err
	}
	p := page.Listing()
	start := min(int(p.Offset), len(plans))
	rows, next, err := pagination.Finish(s.pager, page, plans[start:min(start+int(p.Limit), len(plans))])
	if err != nil {
		return nil, err
	}
	lang := grpcx.Languages(ctx)[0]
	resp := &iamv1.ListPlansResponse{Plans: make([]*iamv1.Plan, 0, len(rows)), NextPageToken: next}
	for i := range rows {
		resp.Plans = append(resp.Plans, planToProto(&rows[i], lang))
	}
	return resp, nil
}
