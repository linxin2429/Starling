package service

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 部门与用户的资源名前缀。
const (
	deptNamePrefix   = "departments/"
	deptLeaderPrefix = "users/"
)

// deptFilterFields 是 ListDepartments 的可过滤字段（proto 方法注释）：parent 只支持 = 与 !=（空串表示根部门），
// display_name 支持前缀，kind 取 Department.Kind 的枚举名。
var deptFilterFields = map[string]listing.FilterField{
	"parent":       {},
	"display_name": {Prefix: true},
	"kind":         {},
}

// deptUpdatable 是 UpdateDepartment 的 update_mask 白名单。
var deptUpdatable = []string{"display_name", "sort_order", "leader"}

// deptIDFromName 解析 departments/<id>；格式非法按不存在处理（BOLA 一致）。
func deptIDFromName(name string) (uuid.UUID, error) {
	raw, ok := strings.CutPrefix(name, deptNamePrefix)
	if !ok {
		return uuid.Nil, biz.ErrDepartmentNotFound.WithMetadata("department_id", name)
	}
	id, err := uuid.Parse(raw)
	if err != nil || raw != id.String() {
		return uuid.Nil, biz.ErrDepartmentNotFound.WithMetadata("department_id", raw)
	}
	return id, nil
}

// deptParentFromName 解析上级部门资源名；空串表示根部门（uuid.Nil）。
func deptParentFromName(name string) (uuid.UUID, error) {
	if name == "" {
		return uuid.Nil, nil
	}
	return deptIDFromName(name)
}

// deptLeaderFromName 解析负责人 users/<id>；空串表示未指定（uuid.Nil），格式非法按用户不存在处理。
func deptLeaderFromName(name string) (uuid.UUID, error) {
	if name == "" {
		return uuid.Nil, nil
	}
	raw, ok := strings.CutPrefix(name, deptLeaderPrefix)
	id, err := uuid.Parse(raw)
	if !ok || err != nil || raw != id.String() {
		return uuid.Nil, biz.ErrUserNotFound.WithMetadata("user_id", raw)
	}
	return id, nil
}

// deptKindFromProto 把 API 节点类型转换为领域值（未指定为空值，由 biz 按 department 处理）。
func deptKindFromProto(k iamv1.Department_Kind) biz.DepartmentKind {
	switch k {
	case iamv1.Department_KIND_DEPARTMENT:
		return biz.DepartmentKindDepartment
	case iamv1.Department_KIND_CUSTOMER:
		return biz.DepartmentKindCustomer
	default:
		return ""
	}
}

func deptKindToProto(k biz.DepartmentKind) iamv1.Department_Kind {
	switch k {
	case biz.DepartmentKindDepartment:
		return iamv1.Department_KIND_DEPARTMENT
	case biz.DepartmentKindCustomer:
		return iamv1.Department_KIND_CUSTOMER
	default:
		return iamv1.Department_KIND_UNSPECIFIED
	}
}

// deptRefName 返回 prefix + id；uuid.Nil 返回空串。
func deptRefName(prefix string, id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return prefix + id.String()
}

// deptRefNames 把部门 ID 列表转换为资源名。
func deptRefNames(ids []uuid.UUID) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = deptNamePrefix + id.String()
	}
	return out
}

// deptToProto 把领域部门转换为 API 表示；物化路径格式非法时返回错误（ancestors 无法生成）。
func deptToProto(d *biz.Department) (*iamv1.Department, error) {
	ancestors, err := d.AncestorIDs()
	if err != nil {
		return nil, fmt.Errorf("转换部门 %s: %w", d.ID, err)
	}
	return &iamv1.Department{
		Name:        deptNamePrefix + d.ID.String(),
		DisplayName: d.DisplayName,
		Parent:      deptRefName(deptNamePrefix, d.ParentID),
		Kind:        deptKindToProto(d.Kind),
		SortOrder:   d.SortOrder,
		Leader:      deptRefName(deptLeaderPrefix, d.LeaderUserID),
		Ancestors:   deptRefNames(ancestors),
		Depth:       int32(d.Depth), //nolint:gosec // ck_department_depth 保证层级为 1～10
		CreateTime:  timestamppb.New(d.CreatedAt),
		UpdateTime:  timestamppb.New(d.UpdatedAt),
		Etag:        aip.Etag(d.Revision),
	}, nil
}

// deptAuditValue 是部门审计值的编码。审计的部门要么由 biz 按 ChildDepartmentPath 构造，要么读自受
// ck_department_path 约束的行，路径非法说明数据已损坏：panic 由 gRPC recovery 拦截器转为 INTERNAL，事务随之回滚，
// 不会提交缺少审计值的变更。
func deptAuditValue(d *biz.Department) proto.Message {
	m, err := deptToProto(d)
	if err != nil {
		panic(fmt.Sprintf("iam: 编码部门审计值: %v", err))
	}
	return m
}

// deptRoleRefsAuditValue 是删除部门连带修改角色的审计值：Role 的 API 表示中这次变更涉及的字段
// （name、code、custom_departments、etag），变化字段由前后值比较得出。
func deptRoleRefsAuditValue(r *biz.RoleCustomDepartments) proto.Message {
	return &iamv1.Role{
		Name: "roles/" + r.ID.String(), Code: r.Code, CustomDepartments: deptRefNames(r.DepartmentIDs),
		Etag: aip.Etag(r.Revision),
	}
}

// RegisterDepartmentAuditValues 注册部门审计值的编码（server 的部门装配钩子调用）。
func RegisterDepartmentAuditValues(c *aip.Codec) {
	aip.Register(c, func(d *biz.Department) (proto.Message, error) { return deptAuditValue(d), nil })
	aip.Register(c, func(r *biz.RoleCustomDepartments) (proto.Message, error) { return deptRoleRefsAuditValue(r), nil })
}

// deptToProtos 批量转换部门。
func deptToProtos(ds []*biz.Department) ([]*iamv1.Department, error) {
	out := make([]*iamv1.Department, len(ds))
	for i, d := range ds {
		m, err := deptToProto(d)
		if err != nil {
			return nil, err
		}
		out[i] = m
	}
	return out, nil
}

// deptFilter 解析 ListDepartments 的过滤条件，并把 API 取值转换为仓储取值：parent 的资源名转换为部门 ID，
// kind 的枚举名转换为存储值。
func deptFilter(s string) ([]listing.FilterCondition, error) {
	conds, err := listing.ParseFilter(s, deptFilterFields)
	if err != nil {
		return nil, err
	}
	for i := range conds {
		switch conds[i].Field {
		case "parent":
			if conds[i].Value == "" {
				continue
			}
			raw, ok := strings.CutPrefix(conds[i].Value, deptNamePrefix)
			if _, err := uuid.Parse(raw); !ok || err != nil {
				return nil, listing.InvalidFilter("字段 parent 须为 departments/{id} 或空串")
			}
			conds[i].Value = raw
		case "kind":
			kind := deptKindFromProto(iamv1.Department_Kind(iamv1.Department_Kind_value[conds[i].Value]))
			if kind == "" {
				return nil, listing.InvalidFilter("字段 kind 须为 KIND_DEPARTMENT 或 KIND_CUSTOMER")
			}
			conds[i].Value = string(kind)
		default:
		}
	}
	return conds, nil
}

// deptFilterHashParts 把过滤条件展开为分页令牌摘要的组成部分（字段、运算符、取值、前缀标记）。
func deptFilterHashParts(conds []listing.FilterCondition) []string {
	out := make([]string, 0, len(conds)*4)
	for _, c := range conds {
		out = append(out, c.Field, strconv.Itoa(int(c.Op)), c.Value, strconv.FormatBool(c.Prefix))
	}
	return out
}
