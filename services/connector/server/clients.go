package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/service"
)

func dial(a *app.App, name string, c grpcx.ClientConfig, tokens grpcx.TokenSource) (*grpc.ClientConn, error) {
	conn, err := grpcx.Dial(c, tokens)
	if err != nil {
		return nil, fmt.Errorf("connector: 创建 %s 客户端: %w", name, err)
	}
	a.OnStop(name, func(context.Context) error { return conn.Close() })
	return conn, nil
}

// iam 使用单独的受众。认证回源与管理接口隔离连接，避免高峰期管理接口排队影响设备认证。
func (in *infra) openClients(a *app.App, cfg *conf.Config) error {
	keys, err := cfg.SigningKeys()
	if err != nil {
		return fmt.Errorf("connector: 服务签名密钥: %w", err)
	}
	tokenCfg := cfg.PrincipalToken.PrincipalTokenConfig
	iamTokens, err := iamclient.NewTokenSource(keys, tokenCfg, conf.Name, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	iam, err := dial(a, "iam", cfg.IAM, iamTokens)
	if err != nil {
		return err
	}
	in.iam = iamv1.NewInternalServiceClient(iam)
	if err := in.newGRPC(a, cfg, iamclient.New(iam)); err != nil {
		return err
	}

	issuer, err := authn.NewPrincipalTokenIssuer(tokenCfg, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return err
	}
	return in.openDataClients(a, cfg, tokens)
}

func (in *infra) openDataClients(a *app.App, cfg *conf.Config, tokens grpcx.TokenSource) error {
	pki, err := dial(a, "pki", cfg.PKI, tokens)
	if err != nil {
		return err
	}
	in.pki = pkiv1.NewInternalServiceClient(pki)
	dev, err := dial(a, "device-admin", cfg.Device, tokens)
	if err != nil {
		return err
	}
	in.device = devicev1.NewInternalServiceClient(dev)
	if in.resolver, err = deviceclient.Dial(cfg.Device, tokens); err != nil {
		return err
	}
	a.OnStop("device-auth", in.resolver.Close)

	prod, err := productclient.Dial(cfg.Product, tokens)
	if err != nil {
		return err
	}
	a.OnStop("product", prod.Close)
	opts := productclient.DefaultOptions()
	opts.Clock, opts.Registerer = a.Clock(), a.Metrics()
	in.products, err = productclient.NewCache(prod, opts)
	return err
}

func (in *infra) newGRPC(a *app.App, cfg *conf.Config, iam *iamclient.Client) error {
	keys, policies, err := authn.NewVerifierKeys(cfg.PrincipalToken.Keys)
	if err != nil {
		return err
	}
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, keys,
		a.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return err
	}
	metrics, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return err
	}
	in.authorizer = authz.New(iam, authz.WithStrictServiceScopes(), authz.WithMetrics(metrics),
		authz.WithClock(a.Clock()))
	messages := errorx.NewCatalog()
	authn.RegisterMessages(messages)
	service.RegisterMessages(messages)
	in.grpc, err = grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Verifier: verifier,
		Authorizer: in.authorizer, Catalog: messages, Domain: conf.Name + ".iot",
		TrustedClientInfoIssuers: cfg.PrincipalToken.TrustedClientInfoIssuers,
	})
	return err
}
