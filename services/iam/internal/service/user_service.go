package service

import (
	"context"
	"math"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// UserService 实现 iot.iam.v1.UserService：只做 proto ↔ biz 转换、update_mask 白名单、分页与过滤解析，
// 业务规则在 biz.UserUsecase。request_id 只接受、不去重（设计 Q6）。
type UserService struct {
	iamv1.UnimplementedUserServiceServer

	users *biz.UserUsecase
	pager *pagination.Pager
}

// NewUserService 创建用户服务。
func NewUserService(users *biz.UserUsecase, pager *pagination.Pager) *UserService {
	return &UserService{users: users, pager: pager}
}

// GetUser 实现 UserService。
func (s *UserService) GetUser(ctx context.Context, req *iamv1.GetUserRequest) (*iamv1.User, error) {
	id, err := parseUserName(req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.users.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return userToProto(v), nil
}

// ListUsers 实现 UserService：page_token 绑定租户、过滤与排序。
func (s *UserService) ListUsers(ctx context.Context, req *iamv1.ListUsersRequest) (*iamv1.ListUsersResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := parseUserFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(req.GetOrderBy(), userOrderFields...)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, "users", caller.TenantID.String(), req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	list, err := s.users.List(ctx, listing.Query{Filter: filter, OrderBy: order, Page: page.Listing()},
		int(page.Size()))
	if err != nil {
		return nil, err
	}
	views, next, err := pagination.Finish(s.pager, page, list.Users)
	if err != nil {
		return nil, err
	}
	total := int32(min(list.Total, math.MaxInt32)) //nolint:gosec // 已截断到 int32 上限
	resp := &iamv1.ListUsersResponse{NextPageToken: next, TotalSize: total}
	for _, v := range views {
		resp.Users = append(resp.Users, userToProto(v))
	}
	return resp, nil
}

// BatchGetUsers 实现 UserService：不存在、不可见或资源名非法的用户被省略。
func (s *UserService) BatchGetUsers(ctx context.Context, req *iamv1.BatchGetUsersRequest,
) (*iamv1.BatchGetUsersResponse, error) {
	if len(req.GetNames()) == 0 || len(req.GetNames()) > biz.MaxBatchUsers {
		return nil, biz.InvalidField("names", "须为 1～100 个")
	}
	ids := make([]uuid.UUID, 0, len(req.GetNames()))
	for _, n := range req.GetNames() {
		if id, err := parseUserName(n); err == nil {
			ids = append(ids, id)
		}
	}
	resp := &iamv1.BatchGetUsersResponse{}
	if len(ids) == 0 {
		return resp, nil
	}
	views, err := s.users.BatchGet(ctx, ids)
	if err != nil {
		return nil, err
	}
	for _, v := range views {
		resp.Users = append(resp.Users, userToProto(v))
	}
	return resp, nil
}

// CreateUser 实现 UserService。
func (s *UserService) CreateUser(ctx context.Context, req *iamv1.CreateUserRequest) (*iamv1.User, error) {
	in, err := userCreateFromProto(req.GetUser())
	if err != nil {
		return nil, err
	}
	v, err := s.users.Create(ctx, in)
	if err != nil {
		return nil, err
	}
	return userToProto(v), nil
}

// BatchCreateUsers 实现 UserService：全部成功或全部失败，结果顺序与请求一致。
func (s *UserService) BatchCreateUsers(ctx context.Context, req *iamv1.BatchCreateUsersRequest,
) (*iamv1.BatchCreateUsersResponse, error) {
	in := make([]biz.UserCreate, 0, len(req.GetRequests()))
	for _, r := range req.GetRequests() {
		c, err := userCreateFromProto(r.GetUser())
		if err != nil {
			return nil, err
		}
		in = append(in, c)
	}
	views, err := s.users.BatchCreate(ctx, in)
	if err != nil {
		return nil, err
	}
	resp := &iamv1.BatchCreateUsersResponse{Users: make([]*iamv1.User, len(views))}
	for i, v := range views {
		resp.Users[i] = userToProto(v)
	}
	return resp, nil
}

// UpdateUser 实现 UserService：update_mask 只允许 display_name、email、phone、department。
func (s *UserService) UpdateUser(ctx context.Context, req *iamv1.UpdateUserRequest) (*iamv1.User, error) {
	mask, err := aip.ResolveMask(req.GetUpdateMask(), req.GetUser(), userUpdatableFields...)
	if err != nil {
		return nil, err
	}
	in, err := userUpdateFromProto(req.GetUser(), mask)
	if err != nil {
		return nil, err
	}
	if in.ExpectedRevision, err = aip.ExpectedRevision(ctx, req.GetUser().GetEtag()); err != nil {
		return nil, err
	}
	v, err := s.users.Update(ctx, in)
	if err != nil {
		return nil, err
	}
	return userToProto(v), nil
}

// DeleteUser 实现 UserService。
func (s *UserService) DeleteUser(ctx context.Context, req *iamv1.DeleteUserRequest) (*emptypb.Empty, error) {
	id, rev, err := userTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.users.Delete(ctx, id, rev); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// DisableUser 实现 UserService。
func (s *UserService) DisableUser(ctx context.Context, req *iamv1.DisableUserRequest) (*iamv1.User, error) {
	id, rev, err := userTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	return userResult(s.users.Disable(ctx, id, rev))
}

// EnableUser 实现 UserService。
func (s *UserService) EnableUser(ctx context.Context, req *iamv1.EnableUserRequest) (*iamv1.User, error) {
	id, rev, err := userTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	return userResult(s.users.Enable(ctx, id, rev))
}

// ResetUserPassword 实现 UserService。
func (s *UserService) ResetUserPassword(ctx context.Context, req *iamv1.ResetUserPasswordRequest,
) (*iamv1.User, error) {
	id, rev, err := userTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	return userResult(s.users.ResetPassword(ctx, id, req.GetNewPassword(), rev))
}

// UnlockUser 实现 UserService。
func (s *UserService) UnlockUser(ctx context.Context, req *iamv1.UnlockUserRequest) (*iamv1.User, error) {
	id, err := parseUserName(req.GetName())
	if err != nil {
		return nil, err
	}
	return userResult(s.users.Unlock(ctx, id))
}

// ForceLogoutUser 实现 UserService。
func (s *UserService) ForceLogoutUser(ctx context.Context, req *iamv1.ForceLogoutUserRequest,
) (*iamv1.ForceLogoutUserResponse, error) {
	id, err := parseUserName(req.GetName())
	if err != nil {
		return nil, err
	}
	n, err := s.users.ForceLogout(ctx, id)
	if err != nil {
		return nil, err
	}
	count := int32(min(n, math.MaxInt32)) //nolint:gosec // 已截断到 int32 上限
	return &iamv1.ForceLogoutUserResponse{RevokedSessionCount: count}, nil
}

// AssignUserRoles 实现 UserService。
func (s *UserService) AssignUserRoles(ctx context.Context, req *iamv1.AssignUserRolesRequest) (*iamv1.User, error) {
	id, rev, err := userTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	roles, err := parseUserRoleRefs(req.GetRoles())
	if err != nil {
		return nil, err
	}
	return userResult(s.users.AssignRoles(ctx, id, roles, rev))
}

// userTarget 解析目标用户与期望的 revision（etag 字段或 if-match）。
func userTarget(ctx context.Context, name, etag string) (uuid.UUID, int64, error) {
	id, err := parseUserName(name)
	if err != nil {
		return uuid.Nil, 0, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return uuid.Nil, 0, err
	}
	return id, rev, nil
}

// userResult 把用例结果转换为 API 表示。
func userResult(v *biz.UserView, err error) (*iamv1.User, error) {
	if err != nil {
		return nil, err
	}
	return userToProto(v), nil
}
