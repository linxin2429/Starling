package server

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/audit"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/mq/outbox"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/catalog"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// wireCtx 是公共装配的结果，供各子领域的 register_<domain>.go 钩子使用（设计第 16、19 节：本文件由 T1 写定，
// T2～T6 只替换各自的钩子文件）。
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
	pager   *service.Pager

	// data 与共享端口。
	data       *data.Data
	tx         biz.Transactor
	events     biz.EventPublisher
	auditor    biz.Auditor
	auditCodec *service.AuditCodec
	tenants    biz.TenantReader
	policies   biz.PolicyReader
	features   *biz.FeatureGate
	loginState biz.LoginStateStore
	versions   *biz.Versions
	envelope   *crypto.Envelope
	dekStore   *data.DEKStore

	// 鉴权与内部接口。
	authorizer  *authz.Authorizer
	internal    *service.InternalService
	roleResolve *biz.RoleResolver
	catalogSync *biz.CatalogSyncer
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

// wire 按 data → biz → service 的顺序完成公共装配，创建 gRPC 服务端并调用各子领域钩子，返回钩子提供的组件。
func wire(ctx context.Context, a *app.App, cfg *conf.Config, in *infra) (*wireCtx, []app.Component, error) {
	w := &wireCtx{ctx: ctx, app: a, cfg: cfg, infra: in, clock: a.Clock(), ids: idgen.V7{}}
	var err error
	if w.catalog, err = catalog.Load(); err != nil {
		return nil, nil, err
	}
	w.bounds = policyBounds(cfg)
	if w.pager, err = service.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey); err != nil {
		return nil, nil, err
	}

	w.data = data.New(in.db, a.Clock(), w.ids)
	w.tx = data.NewTransactor(w.data)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: a.Clock(), IDs: idgen.V7{}})
	w.events = data.NewEventPublisher(w.data, writer)
	recorder, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, nil, err
	}
	w.auditCodec = service.NewAuditCodec()
	w.auditor = data.NewAuditor(w.data, recorder, w.auditCodec)
	w.tenants = data.NewTenantReader(w.data)
	w.policies = data.NewPolicyReader(w.data)
	w.features = biz.NewFeatureGate(w.catalog, w.tenants, cfg.Features)
	w.loginState = data.NewLoginState(in.cache, []byte(cfg.Login.KeyHashKey), []byte(cfg.Captcha.Key), a.Clock())
	versionRepo := data.NewVersionRepo(w.data)
	revoker := data.NewRevokerRepo(w.data)
	w.versions = biz.NewVersions(versionRepo, revoker, revoker, w.events, in.metrics)
	w.dekStore = data.NewDEKStore(in.dbDEK, in.dbPlatform, a.Clock(), w.ids)
	if w.envelope, err = crypto.NewEnvelope(in.kms, w.dekStore, a.Clock(), cfg.Envelope); err != nil {
		return nil, nil, fmt.Errorf("iam: 创建信封加密: %w", err)
	}
	w.roleResolve = biz.NewRoleResolver(w.tx, versionRepo, versionRepo)
	w.catalogSync = biz.NewCatalogSyncer(w.tx, w.catalog, w.tenants, data.NewBuiltinRoleRepo(w.data), w.versions,
		w.auditor, w.ids, in.metrics)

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

// newGRPC 创建 gRPC 服务端：内部令牌按 kid 策略校验（受众 iot-internal-iam），鉴权器为调用方白名单包装器。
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
	})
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
