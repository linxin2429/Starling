package server

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
	"github.com/linxin2429/Starling/services/iam/internal/data/weakpw"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// 装配分两段（设计第 16、19 节）：newWireCtx 完成不依赖 gRPC 与 NATS 的公共装配（data、共享端口、口令与 PII 组件），
// 供 iam serve 与运维子命令共用；wire 在其上创建 gRPC 服务端并调用各子领域的 register_<domain>.go 钩子。
// 各子领域任务只替换自己的钩子文件。

// wireCtx 是公共装配的结果，供各子领域的 register_<domain>.go 钩子与运维子命令使用。
type wireCtx struct {
	ctx   context.Context
	app   *app.App
	cfg   *conf.Config
	infra *infra
	grpc  *grpcx.Server

	// 公共依赖。
	clock   biz.Clock
	ids     biz.IDGenerator
	catalog *biz.Catalog
	bounds  biz.PolicyBounds
	pager   *pagination.Pager

	// data 与共享端口。
	data       *data.Data
	tx         biz.Transactor
	events     biz.EventPublisher
	auditor    biz.Auditor
	recorder   *audit.Recorder
	auditCodec *aip.Codec
	tenants    biz.TenantReader
	policies   biz.PolicyReader
	features   *biz.FeatureGate
	loginState biz.LoginStateStore
	versions   *biz.Versions
	envelope   *crypto.Envelope

	// 口令与 PII 组件（运维子命令与 serve 共用；argon2id 并发信号量全进程只有一个）。
	passwords *biz.Passwords
	sealer    biz.PIISealer

	// 鉴权与内部接口。
	authorizer  *authz.Authorizer
	internal    *service.InternalService
	roleResolve *biz.RoleResolver
	catalogSync *biz.CatalogSyncer

	// T4：认证组件，由 register_auth.go 的 authComponents 惰性创建，Auth / Account / Session 三个钩子共用。
	authKit *authKit

	// tracing 为 RPC 用例（gRPC 拦截器）与 leader 后台任务建立业务 span。
	tracing *tracing
}

// registers 是各子领域的装配钩子：注册 gRPC 服务，并可返回需要由 app 管理的后台组件。
var registers = []func(w *wireCtx) ([]app.Component, error){
	registerTenant,
	registerPolicy,
	registerDepartment,
	registerRole,
	registerMenu,
	registerUser,
	registerAuth,
	registerAccount,
	registerSession,
	registerApp,
	registerAudit,
}

// wire 在公共装配之上创建 gRPC 服务端并调用各子领域钩子，返回钩子提供的组件。
func wire(ctx context.Context, a *app.App, cfg *conf.Config, in *infra) (*wireCtx, []app.Component, error) {
	w, err := newWireCtx(ctx, a, cfg, in)
	if err != nil {
		return nil, nil, err
	}
	if err := w.newGRPC(); err != nil {
		return nil, nil, err
	}
	w.internal = service.NewInternalService(w.roleResolve)
	var comps []app.Component
	for _, register := range registers {
		c, err := register(w)
		if err != nil {
			return nil, nil, err
		}
		comps = append(comps, c...)
	}
	registerInternal(w)
	return w, comps, nil
}

// newWireCtx 按 data → biz → service 的顺序完成不依赖 gRPC 的公共装配。只使用 in 的 db、dbDEK、dbPlatform（可为 nil）、
// cache、kms 与 metrics：运维子命令不打开 NATS、迁移连接与令牌密钥集。
func newWireCtx(ctx context.Context, a *app.App, cfg *conf.Config, in *infra) (*wireCtx, error) {
	w := &wireCtx{
		ctx: ctx, app: a, cfg: cfg, infra: in, clock: a.Clock(), ids: idgen.V7{}, tracing: newTracing(nil),
	}
	var err error
	if w.catalog, err = catalog.Load(); err != nil {
		return nil, err
	}
	w.bounds = policyBounds(cfg)
	if w.pager, err = pagination.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey); err != nil {
		return nil, fmt.Errorf("iam: %w", err)
	}

	w.data = data.New(in.db, a.Clock(), w.ids)
	w.tx = data.NewTransactor(w.data)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: a.Clock(), IDs: idgen.V7{}})
	w.events = data.NewEventPublisher(w.data, writer)
	recorder, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	w.recorder = recorder
	w.auditCodec = aip.NewCodec("审计值")
	service.RegisterEpochAudit(w.auditCodec)
	w.auditor = data.NewAuditor(w.data, recorder, w.auditCodec)
	w.tenants = data.NewTenantReader(w.data)
	w.policies = data.NewPolicyReader(w.data)
	w.features = biz.NewFeatureGate(w.catalog, w.tenants, cfg.Features)
	w.loginState = data.NewLoginState(in.cache, []byte(cfg.Login.KeyHashKey), []byte(cfg.Captcha.Key), a.Clock())
	versionRepo := data.NewVersionRepo(w.data)
	revoker := data.NewRevokerRepo(w.data)
	w.versions = biz.NewVersions(versionRepo, revoker, revoker, w.events, in.metrics)
	dekStore, err := data.NewDEKStore(in.dbDEK, in.dbPlatform, a.Clock(), w.ids)
	if err != nil {
		return nil, err
	}
	if w.envelope, err = crypto.NewEnvelope(in.kms, dekStore, a.Clock(), cfg.Envelope); err != nil {
		return nil, fmt.Errorf("iam: 创建信封加密: %w", err)
	}
	w.roleResolve = biz.NewRoleResolver(w.tx, versionRepo, versionRepo)
	w.catalogSync = biz.NewCatalogSyncer(w.tx, w.catalog, w.tenants, data.NewBuiltinRoleRepo(w.data), w.versions,
		w.auditor, w.ids, in.metrics)

	hasher, err := data.NewPasswordHasher(cfg.Password.Hash, cfg.Password.MaxConcurrency, cfg.Password.QueueTimeout,
		a.Clock(), in.metrics)
	if err != nil {
		return nil, err
	}
	weak, err := weakpw.Load()
	if err != nil {
		return nil, fmt.Errorf("iam: 加载弱口令表: %w", err)
	}
	w.passwords = biz.NewPasswords(hasher, weak)
	if w.sealer, err = data.NewPIISealer(w.envelope, []byte(cfg.PII.HMACKey)); err != nil {
		return nil, err
	}
	return w, nil
}

// newGRPC 创建 gRPC 服务端：内部令牌按 kid 策略校验（受众 iot-internal-iam），鉴权器为调用方白名单包装器；
// 业务 span 拦截器追加在 grpcx 拦截器链之后（最内层）。
func (w *wireCtx) newGRPC() error {
	cfg := w.cfg
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, w.infra.verifierKeys,
		w.app.Clock(), authn.WithKeyPolicies(w.infra.keyPolicies))
	if err != nil {
		return fmt.Errorf("iam: 创建内部令牌校验器: %w", err)
	}
	authzMetrics, err := authz.NewMetrics(w.app.Metrics())
	if err != nil {
		return err
	}
	w.authorizer = authz.New(authz.RoleProviderFunc(w.localRoles), authz.WithMetrics(authzMetrics),
		authz.WithClock(w.app.Clock()))
	az, err := newCallerAuthorizer(w.authorizer, cfg.Internal.Callers, w.infra.metrics)
	if err != nil {
		return err
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	authn.RegisterMessages(messages)
	w.grpc, err = grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: w.app.Logger(), Registry: w.app.Metrics(), Health: w.app.Health(), Verifier: verifier,
		Authorizer: az, Catalog: messages, Domain: conf.Name + ".iot",
		TrustedClientInfoIssuers: cfg.PrincipalToken.TrustedClientInfoIssuers,
	}, grpc.ChainUnaryInterceptor(w.tracing.unary))
	if err != nil {
		return fmt.Errorf("iam: 创建 gRPC 服务端: %w", err)
	}
	return nil
}

// localRoles 是 iam 自身鉴权使用的本地 RoleProvider：直接调用 biz，不经 gRPC 回环（API-122）。
func (w *wireCtx) localRoles(ctx context.Context, tenantID, role string) (authz.Grant, error) {
	tid, err := uuid.Parse(tenantID)
	if err != nil {
		return authz.Grant{}, biz.ErrRoleNotFound
	}
	perms, version, err := w.roleResolve.Resolve(ctx, tid, role)
	if err != nil {
		return authz.Grant{}, err
	}
	return authz.Grant{Permissions: perms, Version: version}, nil
}

// policyBounds 由配置生成安全策略边界。
func policyBounds(cfg *conf.Config) biz.PolicyBounds {
	b := biz.DefaultPolicyBounds()
	pb := cfg.PolicyBounds
	b.MinPasswordLength = pb.MinPasswordLength
	b.Defaults.Password.MinLength = pb.DefaultMinPasswordLength
	b.AllowTenantLoginPolicyOverride = pb.AllowTenantLoginPolicyOverride
	b.Platform = biz.PlatformPolicyBounds{
		MaxFailures: pb.Platform.MaxFailures, MinLockDuration: pb.Platform.MinLockDuration,
		MaxIdleTimeout: pb.Platform.MaxIdleTimeout, MaxAbsoluteTimeout: pb.Platform.MaxAbsoluteTimeout,
		RequireLoginAllowlist: cfg.Platform.RequireLoginAllowlist,
	}
	return b
}
