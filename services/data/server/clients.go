package server

import (
	"context"
	"fmt"
	"log/slog"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

func (w *wiring) openClients() error {
	a, cfg := w.app, w.cfg
	keys, err := cfg.ServiceToken.KeySet()
	if err != nil {
		return err
	}
	if err := w.openIAM(keys); err != nil {
		return err
	}
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return fmt.Errorf("data: 创建签发器: %w", err)
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return fmt.Errorf("data: 创建服务令牌源: %w", err)
	}
	if cfg.Has(conf.UnitAPI) {
		conn, err := grpcx.Dial(cfg.Device, tokens)
		if err != nil {
			return fmt.Errorf("data: 连接 device: %w", err)
		}
		a.OnStop("device", func(context.Context) error { return conn.Close() })
		w.device = devicev1.NewInternalServiceClient(conn)
		sched, err := grpcx.Dial(cfg.Scheduler, tokens)
		if err != nil {
			return fmt.Errorf("data: 连接 scheduler: %w", err)
		}
		a.OnStop("scheduler", func(context.Context) error { return sched.Close() })
		w.scheduler = schedulerv1.NewInternalServiceClient(sched)
	}
	return w.openProduct(tokens)
}

func (w *wiring) openIAM(keys *authn.KeySet) error {
	a, cfg := w.app, w.cfg
	tokens, err := iamclient.NewTokenSource(keys, cfg.PrincipalToken.PrincipalTokenConfig, conf.Name,
		a.Clock(), idgen.V7{})
	if err != nil {
		return fmt.Errorf("data: 创建 iam 令牌源: %w", err)
	}
	conn, err := grpcx.Dial(cfg.IAM, tokens)
	if err != nil {
		return fmt.Errorf("data: 连接 iam: %w", err)
	}
	a.OnStop("iam", func(context.Context) error { return conn.Close() })
	if cfg.Has(conf.UnitAPI) {
		m, err := authz.NewMetrics(a.Metrics())
		if err != nil {
			return err
		}
		w.iam = iamclient.New(conn)
		w.authorizer = authz.New(w.iam, authz.WithStrictServiceScopes(), authz.WithMetrics(m),
			authz.WithClock(a.Clock()))
	}
	catalog := databaseCatalog()
	w.evidence = pg.Evidence{DB: w.db, Clock: a.Clock(), Catalog: catalog}
	opts := route.Options{
		Clock: a.Clock(), Catalog: catalog, Refresh: cfg.Route.RefreshInterval,
		Reconcile: cfg.Route.ReconcileInterval, ActivationDelay: cfg.Route.ActivationDelay,
	}
	if cfg.Has(conf.UnitWriter) {
		opts.Source = client.IAM{Client: iamv1.NewInternalServiceClient(conn)}
		opts.Observe = w.write.metrics.route
		opts.Unknown = w.write.metrics.unknown.Inc
	}
	w.routes = route.NewCache(pg.Routes{DB: w.db, Audit: w.audit}, opts)
	a.Add(app.ComponentFunc("route", func(ctx context.Context) error {
		w.routes.Run(ctx, func(err error) {
			a.Logger().WarnContext(ctx, "租户档位刷新失败", slog.Any("error", err))
		})
		return nil
	}))
	return nil
}

func (w *wiring) openProduct(tokens *authn.ServiceTokenSource) error {
	a := w.app
	c, err := productclient.Dial(w.cfg.Product, tokens)
	if err != nil {
		return fmt.Errorf("data: 连接 product: %w", err)
	}
	a.OnStop("product", c.Close)
	opts := productclient.DefaultOptions()
	opts.Clock, opts.Registerer = a.Clock(), a.Metrics()
	w.products, err = productclient.NewCache(c, opts)
	if err != nil {
		return fmt.Errorf("data: 创建产品缓存: %w", err)
	}
	products, err := productclient.NewBroadcast(w.mq, a.Logger(), w.products, productclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return fmt.Errorf("data: 创建产品广播组件: %w", err)
	}
	a.Add(w.products, products)
	source := client.Products{
		Schemas: c,
		Models:  productclient.NewCompiledCache(w.products, client.CompileModel, productclient.CompiledOptions{}),
	}
	w.source = source
	sc := schema.Options{Clock: a.Clock()}
	if w.write == nil || w.cfg.Writer.Ingest.SourceEpoch != "" {
		sc.Semantics = &w.evidence
	}
	if w.write != nil {
		sc.Breaker, sc.Refreshed = w.write.product, w.write.metrics.refreshed
	}
	w.schemas = schema.NewCache(source, sc)
	return nil
}

func databaseCatalog() route.Catalog {
	catalog := make(route.Catalog)
	for _, s := range tdx.DatabaseSpecs() {
		if s.Tier != "" {
			catalog[s.Tier] = route.Database{Name: s.Name, KeepDays: s.KeepDays}
		}
	}
	return catalog
}
