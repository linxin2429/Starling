package server

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/command/conf"
	"github.com/linxin2429/Starling/services/command/internal/data"
)

type infra struct {
	rules                         rulev1.InternalServiceClient
	db, query, platform, migrator *db.DB
	cache                         *cache.Client
	nats                          *mq.Conn
	iam                           *iamclient.Client
	devices                       devicev1.InternalServiceClient
	productSource                 *productclient.Client
	products                      *productclient.Cache
	scheduler                     schedulerv1.InternalServiceClient
	scripts                       *scriptclient.Client
	metrics                       *data.Metrics
	identity                      string
}

func openInfra(ctx context.Context, a *app.App, cfg *conf.Config) (*infra, error) {
	in := &infra{identity: instanceID()}
	var err error
	if in.metrics, err = data.NewMetrics(a.Metrics(), a.Logger()); err != nil {
		return nil, err
	}
	if err := in.openPools(ctx, a, cfg); err != nil {
		return nil, err
	}
	in.nats, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("command: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.nats.Close)
	// Valkey 故障时仍需接收异步指令、处理事件并提供查询，不加入就绪检查。
	in.cache, err = cache.Open(cfg.Cache, cache.WithName(conf.Name), cache.WithRegisterer(a.Metrics()),
		cache.WithContextTimeout())
	if err != nil {
		return nil, fmt.Errorf("command: 打开 Valkey: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return in.cache.Close() })
	if err := in.openClients(ctx, a, cfg); err != nil {
		return nil, err
	}
	return in, nil
}

func (in *infra) openPools(ctx context.Context, a *app.App, cfg *conf.Config) error {
	pools := []struct {
		name   string
		config db.Config
		dest   **db.DB
	}{
		{"postgres", cfg.DB, &in.db},
		{"postgres-query", cfg.QueryPoolConfig(), &in.query},
		{"postgres-platform", cfg.DBPlatform, &in.platform},
		{"postgres-migrator", cfg.Migrate.Config, &in.migrator},
	}
	for i := range pools {
		p := &pools[i]
		pool, err := db.Open(ctx, p.config, db.WithName(p.name), db.WithRegisterer(a.Metrics()),
			db.WithClock(a.Clock()))
		if err != nil {
			return fmt.Errorf("command: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dest = pool
	}
	a.Health().Register(in.db.Checker())
	return nil
}

func serviceKeySet(cfg conf.ServiceTokenConfig) (*authn.KeySet, error) {
	set := authn.KeySetConfig{Active: cfg.Active}
	for _, kid := range slices.Sorted(maps.Keys(cfg.Keys)) {
		set.Keys = append(set.Keys, authn.KeyConfig{ID: kid, PrivateKey: cfg.Keys[kid].PrivateKey})
	}
	return authn.NewKeySetFromConfig(set)
}

func (in *infra) openClients(ctx context.Context, a *app.App, cfg *conf.Config) error {
	keys, err := serviceKeySet(cfg.ServiceToken)
	if err != nil {
		return fmt.Errorf("command: 出站签名密钥: %w", err)
	}
	opts := cfg.PrincipalToken.PrincipalTokenConfig
	iamTokens, err := iamclient.NewTokenSource(keys, opts, conf.Name, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	if in.iam, err = iamclient.Dial(cfg.IAM, iamTokens); err != nil {
		return fmt.Errorf("command: 连接 iam: %w", err)
	}
	a.OnStop("iam", in.iam.Close)
	issuer, err := authn.NewPrincipalTokenIssuer(opts, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	source, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return err
	}
	in.productSource, err = productclient.Dial(cfg.Product, source)
	if err != nil {
		return fmt.Errorf("command: 连接 product: %w", err)
	}
	a.OnStop("product", in.productSource.Close)
	in.products, err = productclient.NewCache(in.productSource, cfg.ProductCacheOptions(a.Clock(), a.Metrics()))
	if err != nil {
		return err
	}
	device, err := grpcx.Dial(cfg.Device, source)
	if err != nil {
		return fmt.Errorf("command: 连接 device: %w", err)
	}
	a.OnStop("device", func(context.Context) error { return device.Close() })
	in.devices = devicev1.NewInternalServiceClient(device)
	rules, err := grpcx.Dial(cfg.Rule, source)
	if err != nil {
		return fmt.Errorf("command: 连接 rule: %w", err)
	}
	a.OnStop("rule", func(context.Context) error { return rules.Close() })
	in.rules = rulev1.NewInternalServiceClient(rules)
	scheduler, err := grpcx.Dial(cfg.Scheduler.ClientConfig, source)
	if err != nil {
		return fmt.Errorf("command: 连接 scheduler: %w", err)
	}
	a.OnStop("scheduler", func(context.Context) error { return scheduler.Close() })
	in.scheduler = schedulerv1.NewInternalServiceClient(scheduler)
	in.scripts, err = scriptclient.NewWithContext(ctx, cfg.Script, source, a.Metrics(), a.Logger(),
		scriptclient.WithClock(a.Clock()))
	if err != nil {
		return fmt.Errorf("command: 创建脚本客户端: %w", err)
	}
	a.OnStop("script", in.scripts.Close)
	return nil
}

func (in *infra) elector(ctx context.Context, a *app.App, cfg leader.Config, key string) (*leader.Elector, error) {
	return leader.New(ctx, in.nats.JetStream(), cfg, key, in.identity, leader.WithLogger(a.Logger()),
		leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
}

func instanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = conf.Name
	}
	return host + "-" + idgen.Compact(idgen.New())[24:]
}
