package service

import (
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 角色的资源名前缀与 UpdateRole 可更新的字段（proto 方法注释）。
const (
	roleNamePrefix           = "roles/"
	roleDepartmentNamePrefix = "departments/"
)

var roleUpdatableFields = []string{"display_name", "description", "permissions", "data_scope", "custom_departments"}

// roleScopes 是数据范围的领域值与 API 枚举的对应（数值相同，显式映射避免整数转换）。
var roleScopes = map[biz.DataScope]iamv1.DataScope{
	biz.DataScopeAll:                iamv1.DataScope_DATA_SCOPE_ALL,
	biz.DataScopeDepartmentAndBelow: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW,
	biz.DataScopeDepartment:         iamv1.DataScope_DATA_SCOPE_DEPARTMENT,
	biz.DataScopeSelf:               iamv1.DataScope_DATA_SCOPE_SELF,
	biz.DataScopeCustom:             iamv1.DataScope_DATA_SCOPE_CUSTOM,
}

// roleScopeFromProto 把 API 枚举转换为领域值；未指定或未知取值为 DataScopeUnspecified（由 biz 判定必填）。
func roleScopeFromProto(s iamv1.DataScope) biz.DataScope {
	for k, v := range roleScopes {
		if v == s {
			return k
		}
	}
	return biz.DataScopeUnspecified
}

// RegisterRoleAudit 注册角色的审计值编码（审计前后值为 API 表示）。
func RegisterRoleAudit(c *aip.Codec) {
	aip.Register(c, func(r *biz.Role) (proto.Message, error) { return RoleToProto(r), nil })
}

// RoleToProto 把角色转换为 API 表示。
func RoleToProto(r *biz.Role) *iamv1.Role {
	depts := make([]string, 0, len(r.CustomDepartmentIDs))
	for _, id := range r.CustomDepartmentIDs {
		depts = append(depts, roleDepartmentNamePrefix+id.String())
	}
	return &iamv1.Role{
		Name: roleNamePrefix + r.ID.String(), Code: r.Code, DisplayName: r.DisplayName, Description: r.Description,
		Builtin: r.Builtin(), Permissions: r.Permissions, DataScope: roleScopes[r.DataScope],
		CustomDepartments: depts, CreateTime: timestamppb.New(r.CreatedAt), UpdateTime: timestamppb.New(r.UpdatedAt),
		Etag: aip.Etag(r.Revision),
	}
}

// roleParseName 解析角色资源名；格式非法时按「不存在」处理（BOLA）。metadata role 为去掉 roles/ 前缀后的值，
// 与其他路径的角色错误（裸 ID）一致；没有该前缀时为原值。
func roleParseName(name string) (uuid.UUID, error) {
	s, ok := strings.CutPrefix(name, roleNamePrefix)
	notFound := biz.ErrRoleNotFound.WithMetadata("role", s)
	if !ok {
		return uuid.Nil, notFound
	}
	return parseID(s, notFound)
}

// roleParseDepartments 解析自定义部门的资源名列表。
func roleParseDepartments(names []string) ([]uuid.UUID, error) {
	ids := make([]uuid.UUID, 0, len(names))
	for _, n := range names {
		s, ok := strings.CutPrefix(n, roleDepartmentNamePrefix)
		id, err := uuid.Parse(s)
		if !ok || err != nil {
			return nil, biz.InvalidField("role.custom_departments", "部门资源名非法："+n)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// roleDraftFromProto 把 CreateRole 的请求转换为创建输入（必填与业务校验由 biz 判定）。
func roleDraftFromProto(r *iamv1.Role) (biz.RoleDraft, error) {
	depts, err := roleParseDepartments(r.GetCustomDepartments())
	if err != nil {
		return biz.RoleDraft{}, err
	}
	return biz.RoleDraft{
		Code: r.GetCode(), DisplayName: r.GetDisplayName(), Description: r.GetDescription(),
		DataScope: roleScopeFromProto(r.GetDataScope()), Permissions: r.GetPermissions(), CustomDepartmentIDs: depts,
	}, nil
}

// rolePatchFromProto 按规范化后的 update_mask 构造 patch：掩码中的字段一律视为显式提供（零值由 biz 判定）。
func rolePatchFromProto(r *iamv1.Role, mask []string) (biz.RolePatch, error) {
	var p biz.RolePatch
	if aip.MaskHas(mask, "display_name") {
		p.DisplayName = proto.String(r.GetDisplayName())
	}
	if aip.MaskHas(mask, "description") {
		p.Description = proto.String(r.GetDescription())
	}
	if aip.MaskHas(mask, "data_scope") {
		scope := roleScopeFromProto(r.GetDataScope())
		p.DataScope = &scope
	}
	if aip.MaskHas(mask, "permissions") {
		perms := r.GetPermissions()
		if perms == nil {
			perms = []string{}
		}
		p.Permissions = &perms
	}
	if aip.MaskHas(mask, "custom_departments") {
		depts, err := roleParseDepartments(r.GetCustomDepartments())
		if err != nil {
			return biz.RolePatch{}, err
		}
		p.CustomDepartmentIDs = &depts
	}
	return p, nil
}
