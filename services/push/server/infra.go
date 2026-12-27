package server

import (
	"context"
	"fmt"
	"maps"
	"slices"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/internal/data"
)

type infra struct {
	nats     *mq.Conn
	jwks     *authn.RemoteJWKS
	verifier *authn.UserTokenVerifier
	az       *authz.Authorizer
	iam      *iamclient.Client
	device   devicev1.InternalServiceClient
	metrics  *data.Metrics
}

func openInfra(ctx context.Context, a *app.App, cfg *conf.Config, opts clientOptions) (*infra, error) {
	m, err := data.NewMetrics(a.Metrics(), cfg.Limits.Capacity)
	if err != nil {
		return nil, err
	}
	// SEC-72：只拉取受部署控制的 iam 内部地址，客户端由 authn 按 jwks.timeout 创建。
	jwks, err := authn.NewRemoteJWKS(cfg.JWKS, nil, a.Clock(), authn.WithRemoteJWKSMetrics(a.Metrics()))
	if err != nil {
		return nil, fmt.Errorf("push: 创建远程 JWKS: %w", err)
	}
	v, err := authn.NewUserTokenVerifier(cfg.UserToken, jwks, a.Clock())
	if err != nil {
		return nil, fmt.Errorf("push: 创建用户令牌校验器: %w", err)
	}
	in := &infra{jwks: jwks, verifier: v, metrics: m}
	if err := in.clients(a, cfg, opts); err != nil {
		return nil, err
	}
	azMetrics, err := authz.NewMetrics(a.Metrics())
	if err != nil {
		return nil, fmt.Errorf("push: 注册鉴权指标: %w", err)
	}
	in.az = authz.New(in.iam, authz.WithMetrics(azMetrics), authz.WithClock(a.Clock()),
		authz.WithStrictServiceScopes(), authz.WithLoadTimeout(cfg.IAM.Timeout))
	in.nats, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("push: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.nats.Close)
	return in, nil
}

func (in *infra) clients(a *app.App, cfg *conf.Config, opts clientOptions) error {
	signing := cfg.ServiceToken
	ks := authn.KeySetConfig{Active: signing.Active}
	for _, kid := range slices.Sorted(maps.Keys(signing.Keys)) {
		ks.Keys = append(ks.Keys, authn.KeyConfig{ID: kid, PrivateKey: signing.Keys[kid].PrivateKey})
	}
	keys, err := authn.NewKeySetFromConfig(ks)
	if err != nil {
		return fmt.Errorf("push: 服务身份密钥集: %w", err)
	}
	source := func(audience string) (*authn.ServiceTokenSource, error) {
		token := signing.PrincipalTokenConfig
		token.Audience = audience
		issuer, err := authn.NewPrincipalTokenIssuer(token, keys, a.Clock(), idgen.V7{})
		if err != nil {
			return nil, err
		}
		return authn.NewServiceTokenSource(issuer, conf.Name, min(authn.DefaultServiceTokenRefreshBefore, token.TTL/4))
	}
	iamTokens, err := source(authn.AudienceInternalIAM)
	if err != nil {
		return fmt.Errorf("push: 创建 iam 令牌源: %w", err)
	}
	in.iam, err = iamclient.Dial(cfg.IAM, iamTokens, opts.iam...)
	if err != nil {
		return fmt.Errorf("push: 连接 iam: %w", err)
	}
	a.OnStop("iam", in.iam.Close)
	deviceTokens, err := source("iot-internal")
	if err != nil {
		return fmt.Errorf("push: 创建设备令牌源: %w", err)
	}
	conn, err := grpcx.Dial(cfg.Device, deviceTokens, opts.device...)
	if err != nil {
		return fmt.Errorf("push: 连接 device: %w", err)
	}
	a.OnStop("device", func(context.Context) error { return conn.Close() })
	in.device = devicev1.NewInternalServiceClient(conn)
	return nil
}
