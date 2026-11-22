package server

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/weakpw"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerUser 装配 UserService：口令哈希（argon2id + 并发信号量）、内嵌弱口令表、PII 信封加密与盲索引、
// 可授予性判定与调用方解析，并注册用户审计值的编码。
func registerUser(w *wireCtx) ([]app.Component, error) {
	cfg := w.cfg
	hasher, err := data.NewPasswordHasher(cfg.Password.Hash, cfg.Password.MaxConcurrency, cfg.Password.QueueTimeout,
		w.app.Clock(), w.infra.metrics)
	if err != nil {
		return nil, err
	}
	weak, err := weakpw.Load()
	if err != nil {
		return nil, fmt.Errorf("iam: 加载弱口令表: %w", err)
	}
	sealer, err := data.NewPIISealer(w.envelope, []byte(cfg.PII.HMACKey))
	if err != nil {
		return nil, err
	}
	userMetrics, err := newUserMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	roles := data.NewRoleRepo(w.data)
	departments := data.NewDepartmentRepo(w.data)
	users := biz.NewUserUsecase(biz.UserDeps{
		Tx: w.tx, Callers: biz.NewCallerResolver(w.tx, roles, departments), Grants: biz.NewGrantChecker(w.catalog),
		Users: data.NewUserRepo(w.data), Roles: roles, Departments: departments, Versions: w.versions,
		Events: w.events, Auditor: w.auditor, Policies: w.policies, Bounds: w.bounds,
		Passwords: biz.NewPasswords(hasher, weak), Sealer: sealer, LoginState: w.loginState, Metrics: userMetrics,
		Clock: w.clock, IDs: w.ids,
	})
	service.RegisterUserAudit(w.auditCodec)
	iamv1.RegisterUserServiceServer(w.grpc.GRPC(), service.NewUserService(users, w.pager))
	return nil, nil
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
