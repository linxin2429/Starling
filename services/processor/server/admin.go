package server

import (
	"context"
	"fmt"

	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/services/processor/conf"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
	"github.com/linxin2429/Starling/services/processor/internal/data"
	"github.com/linxin2429/Starling/services/processor/internal/service"
)

// 管理接口仅平台管理员可访问，任何普通角色都无法从此授权源获得权限。
func noGrants(context.Context, string, string) (authz.Grant, error) { return authz.Grant{}, nil }

func (w *wiring) adminServer(ctx context.Context) (*grpcx.Server, error) {
	a, cfg := w.app, w.cfg
	pt := cfg.PrincipalToken
	keys, policies, err := authn.NewVerifierKeys(pt.Keys)
	if err != nil {
		return nil, err
	}
	verifier, err := authn.NewPrincipalTokenVerifier(pt.PrincipalTokenConfig,
		keys, a.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return nil, fmt.Errorf("processor: 创建令牌校验器: %w", err)
	}
	m, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	az := authz.New(authz.RoleProviderFunc(noGrants), authz.WithStrictServiceScopes(),
		authz.WithMetrics(m), authz.WithClock(a.Clock()))
	catalog := errorx.NewCatalog()
	authn.RegisterMessages(catalog)
	service.RegisterOverrideMessages(catalog)
	gs, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier, Authorizer: az,
		Catalog: catalog, Domain: conf.Name + ".iot", TrustedClientInfoIssuers: pt.TrustedClientInfoIssuers,
	})
	if err != nil {
		return nil, err
	}
	repo := data.NewOverrideStore(w.controls.UniversalClient)
	products := data.NewOverrideProducts(productv1.NewInternalServiceClient(w.product))
	audit, err := data.NewOverrideAudit(w.pub, a.Clock(), service.OverrideCircuit)
	if err != nil {
		return nil, err
	}
	uc := biz.NewOverrides(repo, products, audit, w.metrics, a.Logger(), a.Clock())
	watch := biz.NewOverrideSync(repo, w.scripts, w.metrics, a.Logger(), a.Clock(), cfg.ScriptOverride.PollInterval)
	watch.Load(ctx)
	a.Add(watch)
	processorv1.RegisterProcessorScriptCircuitServiceServer(gs.GRPC(), service.NewOverrideService(uc))
	return gs, nil
}
