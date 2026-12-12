package service

import (
	"context"
	"math"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// SessionService 实现 iot.iam.v1.SessionService（管理员查看与吊销用户会话）：只做 proto ↔ biz 转换，可见性与吊销规则在
// biz.SessionUsecase。
type SessionService struct {
	iamv1.UnimplementedSessionServiceServer

	sessions *biz.SessionUsecase
	pager    *pagination.Pager
}

// NewSessionService 创建会话管理服务。
func NewSessionService(sessions *biz.SessionUsecase, pager *pagination.Pager) *SessionService {
	return &SessionService{sessions: sessions, pager: pager}
}

// GetSession 实现 SessionService。
func (s *SessionService) GetSession(ctx context.Context, req *iamv1.GetSessionRequest) (*iamv1.Session, error) {
	uid, sid, err := parseSessionName(req.GetName())
	if err != nil {
		return nil, err
	}
	out, err := s.sessions.Get(ctx, uid, sid)
	if err != nil {
		return nil, err
	}
	return sessionToProto(out), nil
}

// ListSessions 实现 SessionService：page_token 绑定租户、parent 与规范化后的状态过滤。
func (s *SessionService) ListSessions(ctx context.Context, req *iamv1.ListSessionsRequest,
) (*iamv1.ListSessionsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	uid, err := parseSessionParent(req.GetParent())
	if err != nil {
		return nil, err
	}
	filter, err := parseSessionFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, "sessions", caller.TenantID.String(), req.GetParent(), string(filter.State))
	if err != nil {
		return nil, err
	}
	list, err := s.sessions.List(ctx, uid, filter, page.Listing())
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list.Sessions)
	if err != nil {
		return nil, err
	}
	total := int32(min(list.Total, math.MaxInt32)) //nolint:gosec // 已截断到 int32 上限
	resp := &iamv1.ListSessionsResponse{
		Sessions: make([]*iamv1.Session, 0, len(rows)), NextPageToken: next, TotalSize: total,
	}
	for _, r := range rows {
		resp.Sessions = append(resp.Sessions, sessionToProto(r))
	}
	return resp, nil
}

// RevokeSession 实现 SessionService：返回会话的当前状态（已结束的会话幂等返回）。
func (s *SessionService) RevokeSession(ctx context.Context, req *iamv1.RevokeSessionRequest) (*iamv1.Session, error) {
	uid, sid, err := parseSessionName(req.GetName())
	if err != nil {
		return nil, err
	}
	out, err := s.sessions.Revoke(ctx, uid, sid)
	if err != nil {
		return nil, err
	}
	return sessionToProto(out), nil
}
