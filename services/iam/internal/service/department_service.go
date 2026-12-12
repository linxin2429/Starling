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

// DepartmentService 实现 iot.iam.v1.DepartmentService：proto ↔ 领域模型转换、update_mask 白名单、过滤与分页解析，
// 业务规则在 biz.DepartmentUsecase。request_id 只接受、不去重（设计 Q6）。
type DepartmentService struct {
	iamv1.UnimplementedDepartmentServiceServer

	uc    *biz.DepartmentUsecase
	pager *pagination.Pager
}

// NewDepartmentService 创建部门服务。
func NewDepartmentService(uc *biz.DepartmentUsecase, pager *pagination.Pager) *DepartmentService {
	return &DepartmentService{uc: uc, pager: pager}
}

// GetDepartment 实现 DepartmentService。
func (s *DepartmentService) GetDepartment(ctx context.Context, req *iamv1.GetDepartmentRequest,
) (*iamv1.Department, error) {
	id, err := deptIDFromName(req.GetName())
	if err != nil {
		return nil, err
	}
	d, err := s.uc.GetDepartment(ctx, id)
	if err != nil {
		return nil, err
	}
	return deptToProto(d)
}

// ListDepartments 实现 DepartmentService：默认按 (depth, sort_order, display_name) 排序（请求不含 order_by）。
func (s *DepartmentService) ListDepartments(ctx context.Context, req *iamv1.ListDepartmentsRequest,
) (*iamv1.ListDepartmentsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := deptFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	hash := append([]string{"departments", caller.TenantID.String()}, deptFilterHashParts(filter)...)
	pg, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, hash...)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.ListDepartments(ctx, listing.Query{Filter: filter, Page: pg.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, pg, res.Departments)
	if err != nil {
		return nil, err
	}
	departments, err := deptToProtos(rows)
	if err != nil {
		return nil, err
	}
	return &iamv1.ListDepartmentsResponse{
		Departments: departments, NextPageToken: next,
		TotalSize: int32(min(res.TotalSize, math.MaxInt32)), //nolint:gosec // 已截断到 int32 上限
	}, nil
}

// CreateDepartment 实现 DepartmentService：只取可写字段（parent、display_name、kind、sort_order、leader）。
func (s *DepartmentService) CreateDepartment(ctx context.Context, req *iamv1.CreateDepartmentRequest,
) (*iamv1.Department, error) {
	in := req.GetDepartment()
	parent, err := deptParentFromName(in.GetParent())
	if err != nil {
		return nil, err
	}
	leader, err := deptLeaderFromName(in.GetLeader())
	if err != nil {
		return nil, err
	}
	d, err := s.uc.CreateDepartment(ctx, biz.DepartmentInput{
		ParentID: parent, Kind: deptKindFromProto(in.GetKind()), DisplayName: in.GetDisplayName(),
		SortOrder: in.GetSortOrder(), LeaderUserID: leader,
	})
	if err != nil {
		return nil, err
	}
	return deptToProto(d)
}

// UpdateDepartment 实现 DepartmentService：可更新字段为 display_name、sort_order、leader（leader 为空串表示清空）。
func (s *DepartmentService) UpdateDepartment(ctx context.Context, req *iamv1.UpdateDepartmentRequest,
) (*iamv1.Department, error) {
	in := req.GetDepartment()
	id, err := deptIDFromName(in.GetName())
	if err != nil {
		return nil, err
	}
	mask, err := aip.ResolveMask(req.GetUpdateMask(), in, deptUpdatable...)
	if err != nil {
		return nil, err
	}
	expected, err := aip.ExpectedRevision(ctx, in.GetEtag())
	if err != nil {
		return nil, err
	}
	patch, err := deptPatch(in, mask)
	if err != nil {
		return nil, err
	}
	d, err := s.uc.UpdateDepartment(ctx, id, patch, expected)
	if err != nil {
		return nil, err
	}
	return deptToProto(d)
}

// deptPatch 按规范化后的掩码生成领域补丁。
func deptPatch(in *iamv1.Department, mask []string) (biz.DepartmentPatch, error) {
	var p biz.DepartmentPatch
	if aip.MaskHas(mask, "display_name") {
		v := in.GetDisplayName()
		p.DisplayName = &v
	}
	if aip.MaskHas(mask, "sort_order") {
		v := in.GetSortOrder()
		p.SortOrder = &v
	}
	if aip.MaskHas(mask, "leader") {
		leader, err := deptLeaderFromName(in.GetLeader())
		if err != nil {
			return biz.DepartmentPatch{}, err
		}
		p.LeaderUserID = &leader
	}
	return p, nil
}

// DeleteDepartment 实现 DepartmentService。
func (s *DepartmentService) DeleteDepartment(ctx context.Context, req *iamv1.DeleteDepartmentRequest,
) (*emptypb.Empty, error) {
	id, err := deptIDFromName(req.GetName())
	if err != nil {
		return nil, err
	}
	expected, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.uc.DeleteDepartment(ctx, id, expected); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// MoveDepartment 实现 DepartmentService：parent 为空串表示移为根部门。
func (s *DepartmentService) MoveDepartment(ctx context.Context, req *iamv1.MoveDepartmentRequest,
) (*iamv1.Department, error) {
	id, err := deptIDFromName(req.GetName())
	if err != nil {
		return nil, err
	}
	parent, err := deptParentFromName(req.GetParent())
	if err != nil {
		return nil, err
	}
	expected, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	d, err := s.uc.MoveDepartment(ctx, id, parent, expected)
	if err != nil {
		return nil, err
	}
	return deptToProto(d)
}
