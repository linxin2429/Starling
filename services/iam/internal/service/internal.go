package service

import (
	"context"

	"github.com/google/uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// InternalService 实现 iot.iam.v1.InternalService（只供平台内部服务调用：grpcx 校验 internal + SERVICE 主体，
// server 的鉴权包装器按 internal.callers 白名单判定调用方）。T1 实现 ResolveRolePermissions；
// ExpandDepartments（T2）、ListTenantStates（T3）、ResolveAccessKey（T5）在 internal_<method>.go 中补充。
type InternalService struct {
	iamv1.UnimplementedInternalServiceServer

	roles *biz.RoleResolver
	// departments 供 ExpandDepartments 使用（SetDepartments 设置）。
	departments *biz.DepartmentUsecase
	// tenants 与 tenantPager 供 ListTenantStates 使用（SetTenantStates 设置）。
	tenants     *biz.TenantUsecase
	tenantPager *pagination.Pager
	// accessKeys 供 ResolveAccessKey 使用（SetAccessKeys 设置）。
	accessKeys     *biz.AccessKeyResolver
	grants         *biz.GrantReviewer
	grantSlots     chan struct{}
	grantMetrics   GrantMetrics
	recipients     *biz.RecipientResolver
	recipientSlots chan struct{}
}

// NewInternalService 创建内部服务。
func NewInternalService(roles *biz.RoleResolver) *InternalService {
	return &InternalService{roles: roles}
}

// ResolveRolePermissions 实现 InternalService：同一只读快照中读取角色权限与租户权限版本。
func (s *InternalService) ResolveRolePermissions(ctx context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	tenantID, err := uuid.Parse(req.GetTenantId())
	if err != nil {
		return nil, biz.InvalidField("tenant_id", "须为 UUID")
	}
	perms, version, err := s.roles.Resolve(ctx, tenantID, req.GetRole())
	if err != nil {
		return nil, err
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: perms, PermVersion: version}, nil
}
