package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// accessKeyCleanupLeader 是过期访问密钥清理的 leader key（组件自有 Elector，与会话清理等其他组件的 key 互不相同）。
const accessKeyCleanupLeader = "access-key-cleanup." + data.ServiceName

// accessKeyCleanupInterval 是过期访问密钥清理的周期。
const accessKeyCleanupInterval = time.Hour

// registerApp 装配 AppService：注册应用与访问密钥审计值的编码，并注册 gRPC 服务；为 InternalService 注入
// ResolveAccessKey 的依赖（与 AppService 共用同一个 SK 加密实例）；返回过期访问密钥清理组件（leader access-key-cleanup.iam）。
func registerApp(w *wireCtx) ([]app.Component, error) {
	sealer, err := data.NewSecretSealer(w.envelope)
	if err != nil {
		return nil, err
	}
	service.RegisterAppAudit(w.auditCodec)
	iamv1.RegisterAppServiceServer(w.grpc.GRPC(), service.NewAppService(newAppUsecase(w, sealer), w.pager))
	w.internal.SetAccessKeys(newAccessKeyResolver(w, sealer))

	m, err := newAppMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	e, err := w.infra.elector(w.ctx, w.app, w.cfg.Leader, accessKeyCleanupLeader)
	if err != nil {
		return nil, err
	}
	cleaner := biz.NewAccessKeyCleaner(w.tx, w.tenants, data.NewAccessKeyRepo(w.data), m, w.clock)
	return []app.Component{accessKeyCleanupComponent(e, cleaner, w.app.Clock(), w.app.Logger(), w.tracing)}, nil
}

// accessKeyCleanupComponent 返回过期访问密钥清理组件：当选 leader 后立即清理一次，之后每 accessKeyCleanupInterval 清理一次。
func accessKeyCleanupComponent(e *leader.Elector, cleaner *biz.AccessKeyCleaner, clk clock.Clock, logger *slog.Logger,
	tr *tracing,
) app.Component {
	return app.ComponentFunc("access-key-cleanup", func(ctx context.Context) error {
		return e.Run(ctx, func(ctx context.Context) error {
			for {
				cleanupExpiredAccessKeys(ctx, cleaner, logger, tr)
				select {
				case <-ctx.Done():
					return nil
				case <-clk.After(accessKeyCleanupInterval):
				}
			}
		})
	})
}

// cleanupExpiredAccessKeys 在 span iam.AccessKeyCleanup 内执行一轮清理：部分租户失败记 WARN（失败由下一轮重试），
// 有删除时记 INFO；ctx 取消导致的中断不记录。
func cleanupExpiredAccessKeys(ctx context.Context, cleaner *biz.AccessKeyCleaner, logger *slog.Logger, tr *tracing) {
	jobCtx, end := tr.startJob(ctx, "AccessKeyCleanup")
	deleted, failed, err := cleaner.CleanupExpired(jobCtx)
	end(err)
	switch {
	case err != nil && ctx.Err() == nil:
		logger.WarnContext(ctx, "过期访问密钥清理部分失败", "deleted", deleted, "failed_tenants", failed, log.Err(err))
	case deleted > 0:
		logger.InfoContext(ctx, "已清理过期访问密钥", "deleted", deleted)
	}
}

// appMetrics 实现 biz.AccessKeyCleanupMetrics。
type appMetrics struct {
	expiredDeleted prometheus.Counter
}

// newAppMetrics 注册应用子领域的指标（无标签）。
func newAppMetrics(reg prometheus.Registerer) (*appMetrics, error) {
	m := &appMetrics{expiredDeleted: prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "iam", Name: "expired_access_keys_deleted_total",
		Help: "过期访问密钥清理删除的密钥数（过期超过保留期 30 天）。",
	})}
	if err := reg.Register(m.expiredDeleted); err != nil {
		return nil, fmt.Errorf("iam: 注册应用指标: %w", err)
	}
	return m, nil
}

// ExpiredAccessKeysDeleted 实现 biz.AccessKeyCleanupMetrics。
func (m *appMetrics) ExpiredAccessKeysDeleted(n int) {
	if n > 0 {
		m.expiredDeleted.Add(float64(n))
	}
}

// newAccessKeyResolver 构造 AK 解析：结果计入 iot_iam_access_key_resolves_total，数据范围收窄计入
// iot_iam_data_scope_truncated_total。
func newAccessKeyResolver(w *wireCtx, sealer biz.SecretSealer) *biz.AccessKeyResolver {
	return biz.NewAccessKeyResolver(biz.AccessKeyResolverDeps{
		Tx: w.tx, Tenants: w.tenants, Features: w.features, Apps: data.NewAppRepo(w.data),
		Keys: data.NewAccessKeyRepo(w.data), Roles: data.NewRoleRepo(w.data), Users: data.NewUserRepo(w.data),
		Departments: data.NewDepartmentRepo(w.data), Sealer: sealer,
		Composer: biz.NewDataScopeComposer(w.infra.metrics), Metrics: w.infra.metrics, Clock: w.clock,
	})
}

// newAppUsecase 构造应用用例；sealer 为访问密钥 SK 的信封加密（AK 解析共用同一个实例）。
func newAppUsecase(w *wireCtx, sealer biz.SecretSealer) *biz.AppUsecase {
	roles := data.NewRoleRepo(w.data)
	departments := data.NewDepartmentRepo(w.data)
	return biz.NewAppUsecase(biz.AppDeps{
		Tx: w.tx, Callers: biz.NewCallerResolver(w.tx, roles, departments), Grants: biz.NewGrantChecker(w.catalog),
		Features: w.features, Apps: data.NewAppRepo(w.data), Keys: data.NewAccessKeyRepo(w.data), Roles: roles,
		Users: data.NewUserRepo(w.data), Departments: departments, Versions: w.versions, Events: w.events,
		Auditor: w.auditor, Sealer: sealer, Credentials: data.NewCredentialGenerator(), Clock: w.clock, IDs: w.ids,
	})
}
