package service

import (
	"context"

	"github.com/google/uuid"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// SetDepartments 设置 ExpandDepartments 的依赖（由 server 的部门装配钩子在注册 InternalService 之前调用）。
func (s *InternalService) SetDepartments(uc *biz.DepartmentUsecase) { s.departments = uc }

// ExpandDepartments 实现 InternalService：租户取自请求（调用方为服务主体，不带租户），展开结果与 org_tree_version
// 在同一只读快照中读出。调用方白名单由 server 的鉴权包装器判定。
func (s *InternalService) ExpandDepartments(ctx context.Context, req *iamv1.ExpandDepartmentsRequest,
) (*iamv1.ExpandDepartmentsResponse, error) {
	tenantID, err := uuid.Parse(req.GetTenantId())
	if err != nil {
		return nil, biz.InvalidField("tenant_id", "须为 UUID")
	}
	ids := make([]uuid.UUID, len(req.GetDepartmentIds()))
	for i, v := range req.GetDepartmentIds() {
		if ids[i], err = uuid.Parse(v); err != nil {
			return nil, biz.InvalidField("department_ids", "须为 UUID")
		}
	}
	expanded, version, err := s.departments.ExpandDepartments(ctx, tenantID, ids)
	if err != nil {
		return nil, err
	}
	out := &iamv1.ExpandDepartmentsResponse{DepartmentIds: make([]string, len(expanded)), OrgTreeVersion: version}
	for i, id := range expanded {
		out.DepartmentIds[i] = id.String()
	}
	return out, nil
}
