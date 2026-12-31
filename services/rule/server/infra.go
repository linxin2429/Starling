package server

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/rule/conf"
)

func (w *wiring) connect(ctx context.Context) error {
	cfg, a := w.cfg, w.app
	var err error
	if w.db, err = w.pool(ctx, "postgres", cfg.DB); err != nil {
		return err
	}
	w.nats, err = mq.Connect(
		ctx,
		cfg.NATS,
		mq.WithLogger(a.Logger()),
		mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock()),
	)
	if err != nil {
		return fmt.Errorf("rule: 连接 NATS: %w", err)
	}
	a.OnStop("nats", w.nats.Close)
	a.Health().Register(w.db.Checker(), w.nats.Checker())
	w.publisher = mq.NewPublisher(w.nats, mq.PublisherOptions{Service: cfg.Identity(), IDs: idgen.V7{}})
	keys, err := serviceKeys(cfg.ServiceToken)
	if err != nil {
		return fmt.Errorf("rule: 加载出站签名密钥: %w", err)
	}
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	source, err := authn.NewServiceTokenSource(issuer, cfg.Identity(), authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return err
	}
	if cfg.Units == "sink" {
		w.rule, err = dial(w, "rule", cfg.Rule, source, rulev1.NewInternalServiceClient)
		return err
	}
	w.outbox = outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: a.Clock(), IDs: idgen.V7{}})
	if err := w.storage(ctx); err != nil {
		return err
	}
	return w.clients(ctx, keys, source)
}

func (w *wiring) pool(ctx context.Context, name string, cfg db.Config) (*db.DB, error) {
	pool, err := db.Open(ctx, cfg, db.WithName(name), db.WithRegisterer(w.app.Metrics()), db.WithClock(w.app.Clock()))
	if err != nil {
		return nil, fmt.Errorf("rule: 连接 %s: %w", name, err)
	}
	w.app.OnStop(name, func(context.Context) error { pool.Close(); return nil })
	return pool, nil
}

func serviceKeys(c conf.ServiceTokenConfig) (*authn.KeySet, error) {
	keys := authn.KeySetConfig{Active: c.Active}
	for _, id := range slices.Sorted(maps.Keys(c.Keys)) {
		keys.Keys = append(keys.Keys, authn.KeyConfig{ID: id, PrivateKey: c.Keys[id].PrivateKey})
	}
	return authn.NewKeySetFromConfig(keys)
}

func (w *wiring) storage(ctx context.Context) error {
	cfg, a := w.cfg, w.app
	var err error
	if w.platform, err = w.pool(ctx, "postgres-platform", cfg.DBPlatform); err != nil {
		return err
	}
	dek, err := w.pool(ctx, "postgres-dek", cfg.DEKDB)
	if err != nil {
		return err
	}
	kms, err := crypto.NewKMS(cfg.KMS, nil)
	if err != nil {
		return err
	}
	store, err := dekstore.New(conf.Name, dek, nil, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	if w.env, err = crypto.NewEnvelope(kms, store, a.Clock(), crypto.DefaultEnvelopeConfig()); err != nil {
		return err
	}
	w.cache, err = cache.Open(
		*cfg.Cache,
		cache.WithName(conf.Name),
		cache.WithRegisterer(a.Metrics()),
		cache.WithContextTimeout(),
	)
	if err != nil {
		return fmt.Errorf("rule: 创建 Valkey 客户端: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return w.cache.Close() })
	a.Health().Register(w.cache.Checker())
	w.latest, err = latest.NewRuleReader(w.cache, uuid.MustParse(cfg.Latest.ProofEpoch), a.Clock())
	return err
}

func dial[T any](
	w *wiring,
	name string,
	cfg grpcx.ClientConfig,
	src grpcx.TokenSource,
	newClient func(grpc.ClientConnInterface) T,
) (T, error) {
	conn, err := grpcx.Dial(cfg, src)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("rule: 创建 %s 客户端: %w", name, err)
	}
	w.app.OnStop(name, func(context.Context) error { return conn.Close() })
	return newClient(conn), nil
}

func (w *wiring) clients(ctx context.Context, keys *authn.KeySet, source grpcx.TokenSource) error {
	c, a := w.cfg, w.app
	iamTokens, err := iamclient.NewTokenSource(
		keys,
		c.PrincipalToken.PrincipalTokenConfig,
		conf.Name,
		a.Clock(),
		idgen.V7{},
	)
	if err != nil {
		return err
	}
	if w.iam, err = iamclient.Dial(c.IAM, iamTokens); err != nil {
		return fmt.Errorf("rule: 创建 IAM 客户端: %w", err)
	}
	a.OnStop("iam", w.iam.Close)
	w.leases = iamclient.NewGrantLeases(w.iam, a.Clock())
	w.quotas, err = iamclient.NewQuotaCache(w.iam, iamclient.QuotaCacheOptions{
		Keys: []string{quota.RulesPerTenant, quota.SubscriptionsPerTenant}, Clock: a.Clock(), Registerer: a.Metrics(),
		TTL: c.QuotaCache.TTL, Capacity: c.QuotaCache.Capacity,
	})
	if err != nil {
		return fmt.Errorf("rule: 创建租户限额缓存: %w", err)
	}
	w.product, err = productclient.Dial(c.Product, source)
	if err != nil {
		return fmt.Errorf("rule: 创建产品客户端: %w", err)
	}
	a.OnStop("product", w.product.Close)
	opts := productclient.DefaultOptions()
	opts.Clock, opts.Registerer, opts.RefreshChanges = a.Clock(), a.Metrics(), true
	w.products, err = productclient.NewCache(w.product, opts)
	if err != nil {
		return err
	}
	w.script, err = scriptclient.NewWithContext(
		ctx,
		c.Script,
		source,
		a.Metrics(),
		a.Logger(),
		scriptclient.WithClock(a.Clock()),
	)
	if err != nil {
		return fmt.Errorf("rule: 脚本专用池: %w", err)
	}
	a.OnStop("script", w.script.Close)
	if w.devices, err = dial(w, "device", c.Device, source, devicev1.NewInternalServiceClient); err != nil {
		return err
	}
	w.device = deviceclient.NewScopeClient(w.devices)
	if w.command, err = dial(w, "command", c.Command, source, commandv1.NewInternalServiceClient); err != nil {
		return err
	}
	if w.scheduler, err = dial(w, "scheduler", c.Scheduler, source, schedulerv1.NewInternalServiceClient); err != nil {
		return err
	}
	if w.alarm, err = dial(w, "alarm", c.Alarm, source, alarmv1.NewInternalServiceClient); err != nil {
		return err
	}
	if w.notify, err = dial(w, "notify", c.Notify, source, notifyv1.NewInternalServiceClient); err != nil {
		return err
	}
	w.dataAPI, err = dial(w, "data", c.Data, source, datav1.NewInternalServiceClient)
	return err
}
