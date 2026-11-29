package service

import (
	"context"

	"github.com/google/uuid"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// AccountService 实现 iot.iam.v1.AccountService（只作用于调用者本人）：只做 proto ↔ biz 转换，本人规则在
// biz.AccountUsecase，本人改密在 biz.AuthUsecase（与登录共用失败计数）。菜单显示名的语言取 accept-language。
type AccountService struct {
	iamv1.UnimplementedAccountServiceServer

	account *biz.AccountUsecase
	auth    *biz.AuthUsecase
}

// NewAccountService 创建本人账号服务。
func NewAccountService(account *biz.AccountUsecase, auth *biz.AuthUsecase) *AccountService {
	return &AccountService{account: account, auth: auth}
}

// GetAccount 实现 AccountService。
func (s *AccountService) GetAccount(ctx context.Context, _ *iamv1.GetAccountRequest) (*iamv1.Account, error) {
	v, err := s.account.Get(ctx)
	if err != nil {
		return nil, err
	}
	return accountToProto(v, grpcx.Languages(ctx)[0]), nil
}

// UpdateAccount 实现 AccountService。
func (s *AccountService) UpdateAccount(ctx context.Context, req *iamv1.UpdateAccountRequest) (*iamv1.Account, error) {
	in, err := accountUpdateFromProto(ctx, req)
	if err != nil {
		return nil, err
	}
	v, err := s.account.Update(ctx, in)
	if err != nil {
		return nil, err
	}
	return accountToProto(v, grpcx.Languages(ctx)[0]), nil
}

// ChangeAccountPassword 实现 AccountService。
func (s *AccountService) ChangeAccountPassword(ctx context.Context, req *iamv1.ChangeAccountPasswordRequest,
) (*iamv1.ChangeAccountPasswordResponse, error) {
	n, err := s.auth.ChangeAccountPassword(ctx, req.GetPassword(), req.GetNewPassword())
	if err != nil {
		return nil, err
	}
	return &iamv1.ChangeAccountPasswordResponse{RevokedSessionCount: int32(n)}, nil //nolint:gosec // 会话数 ≤ 上限
}

// ListAccountSessions 实现 AccountService。
func (s *AccountService) ListAccountSessions(ctx context.Context, _ *iamv1.ListAccountSessionsRequest,
) (*iamv1.ListAccountSessionsResponse, error) {
	sessions, current, uid, err := s.account.ListSessions(ctx)
	if err != nil {
		return nil, err
	}
	out := &iamv1.ListAccountSessionsResponse{Sessions: make([]*iamv1.Session, 0, len(sessions))}
	for _, ss := range sessions {
		out.Sessions = append(out.Sessions, sessionToProto(ss))
	}
	if current != uuid.Nil {
		out.CurrentSession = userNamePrefix + uid.String() + sessionNameSegment + current.String()
	}
	return out, nil
}

// RevokeAccountSession 实现 AccountService。
func (s *AccountService) RevokeAccountSession(ctx context.Context, req *iamv1.RevokeAccountSessionRequest,
) (*iamv1.RevokeAccountSessionResponse, error) {
	uid, sid, err := parseSessionName(req.GetSession())
	if err != nil {
		return nil, err
	}
	if err := s.account.RevokeSession(ctx, uid, sid); err != nil {
		return nil, err
	}
	return &iamv1.RevokeAccountSessionResponse{}, nil
}
