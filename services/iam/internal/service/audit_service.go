package service

import (
	"context"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 日志列表令牌条件摘要中的资源集合名。
const (
	auditLogCollection = "auditLogs"
	loginLogCollection = "loginLogs"
)

// AuditService 实现 iot.iam.v1.AuditService（审计日志与登录日志查询）：只做 proto ↔ biz 转换、过滤解析与键集令牌，
// 租户、窗口与分页规则在 biz.AuditLogUsecase / biz.LoginLogUsecase。
type AuditService struct {
	iamv1.UnimplementedAuditServiceServer

	audits *biz.AuditLogUsecase
	logins *biz.LoginLogUsecase
	pager  *pagination.Pager
}

// NewAuditService 创建日志查询服务。
func NewAuditService(audits *biz.AuditLogUsecase, logins *biz.LoginLogUsecase, pager *pagination.Pager) *AuditService {
	return &AuditService{audits: audits, logins: logins, pager: pager}
}

// GetAuditLog 实现 AuditService：资源名非法、ID 不是 UUIDv7、不存在或不可见一律 NOT_FOUND。
func (s *AuditService) GetAuditLog(ctx context.Context, req *iamv1.GetAuditLogRequest) (*iamv1.AuditLog, error) {
	id, err := parseLogName(req.GetName(), auditLogNamePrefix, biz.ErrAuditLogNotFound)
	if err != nil {
		return nil, err
	}
	r, err := s.audits.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return auditLogToProto(r)
}

// ListAuditLogs 实现 AuditService：page_token 绑定租户、规范化过滤与首页解析出的时间窗口。
func (s *AuditService) ListAuditLogs(ctx context.Context, req *iamv1.ListAuditLogsRequest,
) (*iamv1.ListAuditLogsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	f, err := parseAuditLogFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	hash := logPageHash(auditLogCollection, caller.TenantID, f.Canonical)
	size, pos, err := resolveLogPage(s.pager, req.GetPageSize(), req.GetPageToken(), hash)
	if err != nil {
		return nil, err
	}
	page, err := s.audits.List(ctx, f.Filter, biz.LogListRequest{Range: f.Range, Position: pos, PageSize: size})
	if err != nil {
		return nil, err
	}
	resp := &iamv1.ListAuditLogsResponse{AuditLogs: make([]*iamv1.AuditLog, len(page.Items))}
	for i, r := range page.Items {
		if resp.AuditLogs[i], err = auditLogToProto(r); err != nil {
			return nil, err
		}
	}
	if page.HasMore {
		last := page.Items[len(page.Items)-1]
		cur := biz.LogCursor{CreatedAt: last.CreatedAt, ID: last.ID}
		if resp.NextPageToken, err = nextLogPage(s.pager, page.Window, cur, hash); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

// GetLoginLog 实现 AuditService：资源名非法、ID 不是 UUIDv7、不存在或不可见一律 NOT_FOUND。
func (s *AuditService) GetLoginLog(ctx context.Context, req *iamv1.GetLoginLogRequest) (*iamv1.LoginLog, error) {
	id, err := parseLogName(req.GetName(), loginLogNamePrefix, biz.ErrLoginLogNotFound)
	if err != nil {
		return nil, err
	}
	l, err := s.logins.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return loginLogToProto(l), nil
}

// ListLoginLogs 实现 AuditService：page_token 绑定租户、规范化过滤与首页解析出的时间窗口。
func (s *AuditService) ListLoginLogs(ctx context.Context, req *iamv1.ListLoginLogsRequest,
) (*iamv1.ListLoginLogsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	f, err := parseLoginLogFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	hash := logPageHash(loginLogCollection, caller.TenantID, f.Canonical)
	size, pos, err := resolveLogPage(s.pager, req.GetPageSize(), req.GetPageToken(), hash)
	if err != nil {
		return nil, err
	}
	page, err := s.logins.List(ctx, f.Filter, biz.LogListRequest{Range: f.Range, Position: pos, PageSize: size})
	if err != nil {
		return nil, err
	}
	resp := &iamv1.ListLoginLogsResponse{LoginLogs: make([]*iamv1.LoginLog, len(page.Items))}
	for i, l := range page.Items {
		resp.LoginLogs[i] = loginLogToProto(l)
	}
	if page.HasMore {
		last := page.Items[len(page.Items)-1]
		cur := biz.LogCursor{CreatedAt: last.At, ID: last.ID}
		if resp.NextPageToken, err = nextLogPage(s.pager, page.Window, cur, hash); err != nil {
			return nil, err
		}
	}
	return resp, nil
}
