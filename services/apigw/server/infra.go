package server

import (
	"context"
	"fmt"
	"sort"

	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// audienceInternal 是发往 iam 以外后端的内部主体令牌受众（D16）。
const audienceInternal = "iot-internal"

// infra 是 apigw 依赖的基础设施连接与密钥（创建后立即登记到 app 的生命周期，LAY-32）。
type infra struct {
	cache   *cache.Client
	metrics *data.Metrics
	// keys 为内部主体令牌签名密钥集（apigw 的 kid，ADR-0027）。
	keys *authn.KeySet
	// issuers 为受众 → 内部主体令牌签发器（iot-internal-iam 与 iot-internal）。
	issuers map[string]*authn.PrincipalTokenIssuer
	// serviceTokens 为受众 → apigw 服务令牌源（sub = apigw，匿名路由与后台调用使用；iot-internal-iam 的令牌源同时
	// 用于 iam_internal 连接）。
	serviceTokens map[string]*authn.ServiceTokenSource
	// jwks 为 iam 用户令牌公钥集的远程缓存。
	jwks *authn.RemoteJWKS
	// iamInternal 为调用 iam InternalService 的独立连接（apigw 服务令牌，受众 iot-internal-iam，T2 / T3 使用）。
	iamInternal *grpc.ClientConn
}

// openInfra 按配置创建客户端；每个资源创建成功后立即登记清理，装配失败时由调用方 a.Close 释放。
// Valkey 只建客户端、不连通：不可用时已认证请求 fail closed，匿名路由仍可用。NATS 连接与 DOMAIN / DLQ 校验由后台组件
// （T2）在 Run 内按 1s 起、上限 30s 退避建立，不阻塞启动和就绪（设计第 12、14 节）。
func openInfra(a *app.App, cfg *conf.Config) (*infra, error) {
	in := &infra{}
	var err error
	if in.metrics, err = data.NewMetrics(a.Metrics()); err != nil {
		return nil, err
	}
	if in.cache, err = cache.Open(cfg.Cache, cache.WithName("valkey"), cache.WithRegisterer(a.Metrics())); err != nil {
		return nil, fmt.Errorf("apigw: 创建 Valkey 客户端: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return in.cache.Close() })

	if err := in.openTokens(a, cfg); err != nil {
		return nil, err
	}
	if in.jwks, err = authn.NewRemoteJWKS(cfg.JWKS, nil, a.Clock(),
		authn.WithRemoteJWKSMetrics(a.Metrics())); err != nil {
		return nil, fmt.Errorf("apigw: 创建远程 JWKS: %w", err)
	}
	if in.iamInternal, err = grpcx.Dial(cfg.IAMInternal, in.serviceTokens[authn.AudienceInternalIAM]); err != nil {
		return nil, fmt.Errorf("apigw: 创建 iam_internal 连接: %w", err)
	}
	a.OnStop("iam-internal", func(context.Context) error { return in.iamInternal.Close() })
	return in, nil
}

// openTokens 创建内部令牌密钥集，以及两个受众各自的签发器与服务令牌源。
func (in *infra) openTokens(a *app.App, cfg *conf.Config) error {
	var err error
	if in.keys, err = signingKeySet(cfg.PrincipalToken); err != nil {
		return err
	}
	in.issuers = map[string]*authn.PrincipalTokenIssuer{}
	in.serviceTokens = map[string]*authn.ServiceTokenSource{}
	// 服务令牌提前刷新的时长不超过有效期的 1/4（principal_token.ttl 可小于默认的 60s）。
	refreshBefore := min(authn.DefaultServiceTokenRefreshBefore, cfg.PrincipalToken.TTL/4)
	for _, aud := range []string{authn.AudienceInternalIAM, audienceInternal} {
		iss, err := authn.NewPrincipalTokenIssuer(in.tokenConfig(cfg, aud), in.keys, a.Clock(), idgen.V7{})
		if err != nil {
			return fmt.Errorf("apigw: 创建内部令牌签发器（%s）: %w", aud, err)
		}
		ts, err := authn.NewServiceTokenSource(iss, conf.Name, refreshBefore)
		if err != nil {
			return fmt.Errorf("apigw: 创建服务令牌源（%s）: %w", aud, err)
		}
		in.issuers[aud], in.serviceTokens[aud] = iss, ts
	}
	return nil
}

func (in *infra) tokenConfig(cfg *conf.Config, audience string) authn.PrincipalTokenConfig {
	pt := cfg.PrincipalToken
	return authn.PrincipalTokenConfig{Issuer: pt.Issuer, Audience: audience, TTL: pt.TTL, Leeway: pt.Leeway}
}

// signingKeySet 把 principal_token 配置（kid → 密钥）转换为密钥集：配置了私钥的密钥按私钥加载（只有 active 用于签名）。
func signingKeySet(cfg conf.PrincipalTokenConfig) (*authn.KeySet, error) {
	kids := make([]string, 0, len(cfg.Keys))
	for kid := range cfg.Keys {
		kids = append(kids, kid)
	}
	sort.Strings(kids)
	ks := authn.KeySetConfig{Active: cfg.Active}
	for _, kid := range kids {
		k := cfg.Keys[kid]
		kc := authn.KeyConfig{ID: kid, PrivateKey: k.PrivateKey}
		if k.PrivateKey == "" {
			kc.PublicKey = k.PublicKey
		}
		ks.Keys = append(ks.Keys, kc)
	}
	set, err := authn.NewKeySetFromConfig(ks)
	if err != nil {
		return nil, fmt.Errorf("apigw: principal_token 密钥集: %w", err)
	}
	return set, nil
}

// audienceLabel 返回受众的指标标签：iam 或 internal。
func audienceLabel(audience string) string {
	if audience == authn.AudienceInternalIAM {
		return "iam"
	}
	return "internal"
}
