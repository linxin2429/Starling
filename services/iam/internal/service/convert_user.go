package service

import (
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 用户及其引用的资源名前缀（标识符带 user 前缀，避免与其他子领域的同类常量冲突）。
const (
	userNamePrefix     = "users/"
	userDeptRefPrefix  = "departments/"
	userRoleRefPrefix  = "roles/"
	userFilterDeptHint = "department 的值须为部门资源名 departments/{id}"
)

// RegisterUserAudit 注册用户审计值（*biz.UserView）的编码：与接口返回相同的 API 表示，由 pkg/audit 按 sensitivity
// 注解脱敏（审计值本身不含邮箱 / 手机号）。
func RegisterUserAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.UserView) (proto.Message, error) { return userToProto(v), nil })
}

// userToProto 把用户转换为 API 表示（邮箱 / 手机号已由 biz 掩码）。
func userToProto(v *biz.UserView) *iamv1.User {
	u := v.User
	out := &iamv1.User{
		Name: userNamePrefix + u.ID.String(), Username: u.Username, DisplayName: u.DisplayName,
		Email: v.Email, Phone: v.Phone, State: userStateToProto(u.State), Locked: v.Locked,
		PasswordChangeRequired: u.PasswordChangeRequired, PasswordUpdateTime: userTimestamp(u.PasswordUpdatedAt),
		PlatformAdmin: v.PlatformAdmin, CreateTime: userTimestamp(u.CreatedAt), UpdateTime: userTimestamp(u.UpdatedAt),
		Etag: aip.Etag(u.Revision),
	}
	if u.DepartmentID != uuid.Nil {
		out.Department = userDeptRefPrefix + u.DepartmentID.String()
	}
	for _, id := range v.RoleIDs {
		out.Roles = append(out.Roles, userRoleRefPrefix+id.String())
	}
	if v.Locked && u.LockedUntil != nil {
		out.LockExpireTime = timestamppb.New(*u.LockedUntil)
	}
	if u.LastLoginAt != nil {
		out.LastLoginTime = timestamppb.New(*u.LastLoginAt)
	}
	if u.LastLoginIP.IsValid() {
		out.LastLoginIp = u.LastLoginIP.String()
	}
	return out
}

// userTimestamp 转换时间；零值输出 nil。
func userTimestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func userStateToProto(s biz.UserState) iamv1.User_State {
	switch s {
	case biz.UserActive:
		return iamv1.User_STATE_ACTIVE
	case biz.UserDisabled:
		return iamv1.User_STATE_DISABLED
	default:
		return iamv1.User_STATE_UNSPECIFIED
	}
}

// parseUserName 解析 users/{id}；格式非法按「不存在」处理（与 BOLA 的 NOT_FOUND 一致，metadata user_id 为
// 资源名中的 ID 部分）。
func parseUserName(name string) (uuid.UUID, error) {
	s, ok := strings.CutPrefix(name, userNamePrefix)
	id, err := uuid.Parse(s)
	if !ok || err != nil {
		return uuid.Nil, biz.ErrUserNotFound.WithMetadata("user_id", s)
	}
	return id, nil
}

// parseUserDeptRef 解析用户的部门引用 departments/{id}；空串表示未分配部门（uuid.Nil），格式非法按部门不存在处理。
func parseUserDeptRef(name string) (uuid.UUID, error) {
	if name == "" {
		return uuid.Nil, nil
	}
	s, ok := strings.CutPrefix(name, userDeptRefPrefix)
	id, err := uuid.Parse(s)
	if !ok || err != nil || id == uuid.Nil {
		return uuid.Nil, biz.ErrDepartmentNotFound.WithMetadata("department_id", s)
	}
	return id, nil
}

// parseUserRoleRefs 解析用户的角色引用 roles/{id}；格式非法按角色不存在处理（metadata role）。
func parseUserRoleRefs(names []string) ([]uuid.UUID, error) {
	out := make([]uuid.UUID, 0, len(names))
	for _, n := range names {
		s, ok := strings.CutPrefix(n, userRoleRefPrefix)
		id, err := uuid.Parse(s)
		if !ok || err != nil {
			return nil, biz.ErrRoleNotFound.WithMetadata("role", s)
		}
		out = append(out, id)
	}
	return out, nil
}

// userCreateFromProto 把 CreateUserRequest.user 转换为创建输入（输出字段与 name 被忽略；必填由 biz 判定）。
func userCreateFromProto(u *iamv1.User) (biz.UserCreate, error) {
	dept, err := parseUserDeptRef(u.GetDepartment())
	if err != nil {
		return biz.UserCreate{}, err
	}
	roles, err := parseUserRoleRefs(u.GetRoles())
	if err != nil {
		return biz.UserCreate{}, err
	}
	return biz.UserCreate{
		Username: u.GetUsername(), DisplayName: u.GetDisplayName(), Email: u.GetEmail(), Phone: u.GetPhone(),
		DepartmentID: dept, RoleIDs: roles, Password: u.GetPassword(),
	}, nil
}

// userUpdatableFields 是 UpdateUser 的 update_mask 白名单。
var userUpdatableFields = []string{"display_name", "email", "phone", "department"}

// userUpdateFromProto 按规范化后的 update_mask 把请求转换为修改输入（掩码内的零值表示清除）。
func userUpdateFromProto(u *iamv1.User, mask []string) (biz.UserUpdate, error) {
	id, err := parseUserName(u.GetName())
	if err != nil {
		return biz.UserUpdate{}, err
	}
	in := biz.UserUpdate{ID: id}
	if aip.MaskHas(mask, "display_name") {
		in.DisplayName = proto.String(u.GetDisplayName())
	}
	if aip.MaskHas(mask, "email") {
		in.Email = proto.String(u.GetEmail())
	}
	if aip.MaskHas(mask, "phone") {
		in.Phone = proto.String(u.GetPhone())
	}
	if aip.MaskHas(mask, "department") {
		dept, err := parseUserDeptRef(u.GetDepartment())
		if err != nil {
			return biz.UserUpdate{}, err
		}
		in.DepartmentID = &dept
	}
	return in, nil
}

// userFilterFields 是 ListUsers 的可过滤字段（见方法注释）。
var userFilterFields = map[string]listing.FilterField{
	"state":        {},
	"department":   {},
	"username":     {Prefix: true},
	"display_name": {Prefix: true},
}

// userOrderFields 是 ListUsers 的可排序字段。
var userOrderFields = []string{"create_time", "username"}

// parseUserFilter 解析 ListUsers 的过滤：department 的值为部门资源名（转换为部门 ID）；username 按小写比较
// （登录名统一存小写）。
func parseUserFilter(s string) ([]listing.FilterCondition, error) {
	conds, err := listing.ParseFilter(s, userFilterFields)
	if err != nil {
		return nil, err
	}
	for i := range conds {
		switch conds[i].Field {
		case "department":
			v, ok := strings.CutPrefix(conds[i].Value, userDeptRefPrefix)
			if _, err := uuid.Parse(v); !ok || err != nil {
				return nil, listing.InvalidFilter(userFilterDeptHint)
			}
			conds[i].Value = v
		case "username":
			conds[i].Value = strings.ToLower(conds[i].Value)
		}
	}
	return conds, nil
}
