package server

import (
	"context"
	"errors"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
)

// inspect 与 apply 各自连接 product，以本次取得的物模型核验已发布版本。
func openRecoveryModel(ctx context.Context, path string, c clock.Clock) (
	schema.Source, func(context.Context) error, error,
) {
	cfg, err := conf.LoadRecoveryModel(path)
	if err != nil {
		return nil, nil, err
	}
	keys, err := cfg.ServiceToken.KeySet()
	if err != nil {
		return nil, nil, err
	}
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, keys, c, idgen.V7{})
	if err != nil {
		return nil, nil, err
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return nil, nil, err
	}
	conn, err := productclient.Dial(cfg.Product, tokens)
	if err != nil {
		return nil, nil, err
	}
	opts := productclient.DefaultOptions()
	opts.Clock = c
	cache, err := productclient.NewCache(conn, opts)
	if err != nil {
		return nil, nil, errors.Join(err, conn.Close(context.WithoutCancel(ctx)))
	}
	models := productclient.NewCompiledCache(cache, client.CompileModel, productclient.CompiledOptions{})
	return client.Products{Schemas: conn, Models: models}, conn.Close, nil
}
