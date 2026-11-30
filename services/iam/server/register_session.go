package server

import (
	"context"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// sessionCleanupLeader 是会话清理的 leader 键（设计第 4 节 cleanup.iam；T5 的访问密钥清理使用独立键）。
const sessionCleanupLeader = "cleanup." + data.ServiceName

// registerSession 装配 SessionService 与会话清理组件（leader cleanup.iam）。会话用例与认证共用 authKit。
func registerSession(w *wireCtx) ([]app.Component, error) {
	kit, err := w.authComponents()
	if err != nil {
		return nil, err
	}
	if kit.sessions == nil {
		kit.sessions = biz.NewSessionUsecase(biz.SessionDeps{
			Tx: w.tx, Callers: biz.NewCallerResolver(w.tx, data.NewRoleRepo(w.data), data.NewDepartmentRepo(w.data)),
			Grants: biz.NewGrantChecker(w.catalog), Users: data.NewUserRepo(w.data),
			Sessions: data.NewSessionRepo(w.data), Versions: w.versions, Auditor: w.auditor, Clock: w.clock,
		})
	}
	if kit.cleaner == nil {
		kit.cleaner = biz.NewSessionCleaner(biz.SessionCleanerDeps{
			Tx: w.tx, Tenants: w.tenants, Repo: data.NewSessionCleanupRepo(w.data), Metrics: w.infra.metrics,
			Clock: w.clock, RetentionAfterEnd: w.cfg.Session.RetentionAfterEnd,
		})
	}
	iamv1.RegisterSessionServiceServer(w.grpc.GRPC(), service.NewSessionService(kit.sessions, w.pager))
	e, err := w.infra.elector(w.ctx, w.app, w.cfg.Leader, sessionCleanupLeader)
	if err != nil {
		return nil, err
	}
	return []app.Component{sessionCleanupComponent(w, e, kit.cleaner)}, nil
}

// sessionCleanupComponent 返回会话清理组件：当选 leader 后立即执行一次，之后每 session.cleanup_interval 执行一次。
// 每批之前校验 leader 租约（fencing）；部分租户失败时记 WARN 并等待下一轮，有改动时记 INFO 汇总。每轮一个 span
// iam.SessionCleanup。
func sessionCleanupComponent(w *wireCtx, e *leader.Elector, c *biz.SessionCleaner) app.Component {
	clk, logger, interval, tr := w.app.Clock(), w.app.Logger(), w.cfg.Session.CleanupInterval, w.tracing
	guard := func(ctx context.Context) error {
		_, err := e.FencingToken(ctx)
		return err
	}
	return app.ComponentFunc("session-cleanup", func(ctx context.Context) error {
		return e.Run(ctx, func(ctx context.Context) error {
			for {
				jobCtx, end := tr.startJob(ctx, "SessionCleanup")
				stats, err := c.RunOnce(jobCtx, guard)
				end(err)
				if err != nil {
					logger.WarnContext(ctx, "会话清理部分失败", "failed_tenants", stats.FailedTenants, log.Err(err))
				}
				if stats.Changed() {
					logger.InfoContext(ctx, "会话清理完成", "revoked", stats.Revoked, "expired", stats.Expired,
						"deleted", stats.Deleted)
				}
				select {
				case <-ctx.Done():
					return nil
				case <-clk.After(interval):
				}
			}
		})
	})
}
