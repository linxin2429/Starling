package service

import (
	"context"
	"math"

	"google.golang.org/protobuf/types/known/emptypb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// roleFilterFields 是 ListRoles 的可过滤字段（proto 方法注释）。
var roleFilterFields = map[string]listing.FilterField{
	"builtin":      {},
	"code":         {Prefix: true},
	"display_name": {Prefix: true},
}

// roleOrderFields 是 ListRoles 的可排序字段。
var roleOrderFields = []string{"create_time", "code"}

// RoleService 实现 iot.iam.v1.RoleService：只做 proto 与领域对象的转换、字段掩码与分页过滤解析，业务规则在 biz。
type RoleService struct {
	iamv1.UnimplementedRoleServiceServer

	roles *biz.RoleUseCase
	pager *pagination.Pager
}

// NewRoleService 创建角色服务。
func NewRoleService(roles *biz.RoleUseCase, pager *pagination.Pager) *RoleService {
	return &RoleService{roles: roles, pager: pager}
}

// GetRole 实现 RoleService。
func (s *RoleService) GetRole(ctx context.Context, req *iamv1.GetRoleRequest) (*iamv1.Role, error) {
	id, err := roleParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	r, err := s.roles.GetRole(ctx, id)
	if err != nil {
		return nil, err
	}
	return RoleToProto(r), nil
}

// ListRoles 实现 RoleService。
func (s *RoleService) ListRoles(ctx context.Context, req *iamv1.ListRolesRequest) (*iamv1.ListRolesResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := listing.ParseFilter(req.GetFilter(), roleFilterFields)
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(req.GetOrderBy(), roleOrderFields...)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, "roles", caller.TenantID.String(), req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	rows, total, err := s.roles.ListRoles(ctx, listing.Query{Filter: filter, OrderBy: order, Page: page.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, rows)
	if err != nil {
		return nil, err
	}
	resp := &iamv1.ListRolesResponse{
		Roles: make([]*iamv1.Role, 0, len(rows)), NextPageToken: next, TotalSize: roleTotalSize(total),
	}
	for _, r := range rows {
		resp.Roles = append(resp.Roles, RoleToProto(r))
	}
	return resp, nil
}

// roleTotalSize 把总数转换为 total_size（int32），超出范围时取上限。
func roleTotalSize(n int64) int32 {
	switch {
	case n > math.MaxInt32:
		return math.MaxInt32
	case n < 0:
		return 0
	default:
		return int32(n)
	}
}

// CreateRole 实现 RoleService。request_id 只接受不去重（设计 Q6）。
func (s *RoleService) CreateRole(ctx context.Context, req *iamv1.CreateRoleRequest) (*iamv1.Role, error) {
	if req.GetRole() == nil {
		return nil, biz.InvalidField("role", "必填")
	}
	draft, err := roleDraftFromProto(req.GetRole())
	if err != nil {
		return nil, err
	}
	r, err := s.roles.CreateRole(ctx, draft)
	if err != nil {
		return nil, err
	}
	return RoleToProto(r), nil
}

// UpdateRole 实现 RoleService：update_mask 只允许 display_name、description、permissions、data_scope、
// custom_departments；etag 取 role.etag 或 metadata if-match。
func (s *RoleService) UpdateRole(ctx context.Context, req *iamv1.UpdateRoleRequest) (*iamv1.Role, error) {
	in := req.GetRole()
	if in == nil {
		return nil, biz.InvalidField("role", "必填")
	}
	id, err := roleParseName(in.GetName())
	if err != nil {
		return nil, err
	}
	mask, err := aip.ResolveMask(req.GetUpdateMask(), in, roleUpdatableFields...)
	if err != nil {
		return nil, err
	}
	patch, err := rolePatchFromProto(in, mask)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, in.GetEtag())
	if err != nil {
		return nil, err
	}
	r, err := s.roles.UpdateRole(ctx, id, rev, patch)
	if err != nil {
		return nil, err
	}
	return RoleToProto(r), nil
}

// DeleteRole 实现 RoleService。
func (s *RoleService) DeleteRole(ctx context.Context, req *iamv1.DeleteRoleRequest) (*emptypb.Empty, error) {
	id, err := roleParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.roles.DeleteRole(ctx, id, rev); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}
