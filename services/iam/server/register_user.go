package server

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerUser 装配 UserService：注册用户用例的指标与用户审计值的编码，并注册 gRPC 服务。
func registerUser(w *wireCtx) ([]app.Component, error) {
	userMetrics, err := newUserMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	users := newUserUsecase(w, userMetrics)
	service.RegisterUserAudit(w.auditCodec)
	iamv1.RegisterUserServiceServer(w.grpc.GRPC(), service.NewUserService(users, w.pager))
	return nil, nil
}

// newUserUsecase 构造用户用例：共享的口令与 PII 组件、可授予性判定与调用方解析（serve 与运维子命令共用；
// m 为 nil 时不记录指标）。
func newUserUsecase(w *wireCtx, m biz.UserMetrics) *biz.UserUsecase {
	roles := data.NewRoleRepo(w.data)
	departments := data.NewDepartmentRepo(w.data)
	return biz.NewUserUsecase(biz.UserDeps{
		Tx: w.tx, Callers: biz.NewCallerResolver(w.tx, roles, departments), Grants: biz.NewGrantChecker(w.catalog),
		Users: data.NewUserRepo(w.data), Roles: roles, Departments: departments, Versions: w.versions,
		Events: w.events, Auditor: w.auditor, Policies: w.policies, Bounds: w.bounds,
		Passwords: w.passwords, Sealer: w.sealer, LoginState: w.loginState, Metrics: m,
		Clock: w.clock, IDs: w.ids,
	})
}

// userMetrics 实现 biz.UserMetrics。
type userMetrics struct {
	cleanupFailures prometheus.Counter
}

// newUserMetrics 注册用户用例的指标（标签有界，不含租户与用户）。
func newUserMetrics(reg prometheus.Registerer) (*userMetrics, error) {
	m := &userMetrics{cleanupFailures: prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "iam", Name: "login_state_cleanup_failures_total",
		Help: "删除用户提交后清除 Valkey 登录状态（失败计数与锁标记）失败的次数。",
	})}
	if err := reg.Register(m.cleanupFailures); err != nil {
		return nil, fmt.Errorf("iam: 注册用户指标: %w", err)
	}
	return m, nil
}

// LoginStateCleanupFailed 实现 biz.UserMetrics。
func (m *userMetrics) LoginStateCleanupFailed() { m.cleanupFailures.Inc() }
