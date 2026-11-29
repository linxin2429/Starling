package biz

import (
	"context"

	"github.com/google/uuid"
)

// 本文件实现登录日志查询 AuditService.GetLoginLog / ListLoginLogs（设计第 8.2 节，T6）：租户、窗口与分页规则同审计日志
// （audit_query.go）。

// LoginLogDeps 是登录日志查询用例的依赖。
type LoginLogDeps struct {
	Tx      Transactor
	Callers *CallerResolver
	Logins  LoginLogReader
	Clock   Clock
}

// LoginLogUsecase 实现登录日志查询（AuditService.GetLoginLog / ListLoginLogs）。
type LoginLogUsecase struct{ d LoginLogDeps }

// NewLoginLogUsecase 创建登录日志查询用例。
func NewLoginLogUsecase(d LoginLogDeps) *LoginLogUsecase { return &LoginLogUsecase{d: d} }

// Get 读取调用方租户中 ID 为 id 的登录日志；ID 不是 UUIDv7、不存在或不可见返回 ErrLoginLogNotFound。
func (uc *LoginLogUsecase) Get(ctx context.Context, id uuid.UUID) (*LoginLog, error) {
	return getLog(ctx, uc.d.Callers, uc.d.Tx, id, ErrLoginLogNotFound,
		func(ctx context.Context, tid uuid.UUID, w TimeWindow) (*LoginLog, error) {
			return uc.d.Logins.GetLoginLog(ctx, tid, id, w)
		})
}

// List 按发生时间倒序列出调用方租户的登录日志（键集分页，窗口规则见 ResolveLogWindow）。
func (uc *LoginLogUsecase) List(ctx context.Context, f LoginLogFilter, req LogListRequest,
) (*LogPage[*LoginLog], error) {
	return listLogs(ctx, uc.d.Callers, uc.d.Tx, uc.d.Clock, req,
		func(ctx context.Context, q logQuerySpec) ([]*LoginLog, error) {
			return uc.d.Logins.ListLoginLogs(ctx, q.tenantID, LoginLogQuery{
				Window: q.window, After: q.after, Limit: q.limit, Filter: f,
			})
		})
}
