package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/data/migrations"
)

type infra struct {
	db, platform, dek *db.DB
	iam               *iamclient.Client
	clients           *data.Clients
	bus               *mq.Conn
	envelope          *crypto.Envelope
	bucket            *oss.Bucket
	identity          string
}

func open(ctx context.Context, a *app.App, c *conf.Config) (*infra, error) {
	in := &infra{identity: idgen.NewV7At(a.Clock().Now()).String()}
	if err := in.openPools(ctx, a, c); err != nil {
		return nil, err
	}
	bus, err := mq.Connect(ctx, c.NATS, mq.WithLogger(a.Logger()),
		mq.WithRegisterer(a.Metrics()), mq.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("alarm: 连接 NATS: %w", err)
	}
	a.OnStop("nats", bus.Close)
	in.bus = bus
	if err := in.openClients(a, c); err != nil {
		return nil, err
	}
	if err := in.openSecure(a, c); err != nil {
		return nil, err
	}
	return in, nil
}

func (in *infra) openPools(ctx context.Context, a *app.App, c *conf.Config) error {
	pools := []struct {
		name   string
		config db.Config
		dest   **db.DB
	}{
		{"alarm", c.DB, &in.db}, {"alarm-platform", c.DBPlatform, &in.platform}, {"alarm-dek", c.DEKDB, &in.dek},
	}
	for idx := range pools {
		p := &pools[idx]
		pool, err := db.Open(ctx, p.config, db.WithName(p.name),
			db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return fmt.Errorf("alarm: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dest = pool
	}
	if err := migrations.Ready(ctx, in.db, a.Clock().Now()); err != nil {
		return err
	}
	a.Health().Register(in.db.Checker())
	a.Health().Register(in.platform.Checker())
	return nil
}

// 密钥与对象存储只影响备注或导出，短时不可用时客观告警仍可接收。
func (in *infra) openSecure(a *app.App, c *conf.Config) error {
	kms, err := crypto.NewKMS(c.KMS, nil)
	if err != nil {
		return fmt.Errorf("alarm: KMS 配置: %w", err)
	}
	store, err := dekstore.New(conf.Name, in.dek, nil, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	in.envelope, err = crypto.NewEnvelope(kms, store, a.Clock(), c.Envelope)
	if err != nil {
		return err
	}
	storage, err := oss.Open(c.OSS, oss.Deps{Clock: a.Clock(), Registerer: a.Metrics()})
	if err != nil {
		return err
	}
	in.bucket, err = storage.Bucket("iot-exports")
	return err
}

func dial[T any](a *app.App, name string, c grpcx.ClientConfig, t grpcx.TokenSource,
	newClient func(grpc.ClientConnInterface) T,
) (T, error) {
	conn, err := grpcx.Dial(c, t)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("alarm: 连接 %s: %w", name, err)
	}
	a.OnStop(name, func(context.Context) error { return conn.Close() })
	return newClient(conn), nil
}

func (in *infra) openClients(a *app.App, c *conf.Config) error {
	keys, err := c.ServiceToken.KeySet()
	if err != nil {
		return err
	}
	pt := c.PrincipalToken.PrincipalTokenConfig
	iamTokens, err := iamclient.NewTokenSource(keys, pt, conf.Name, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	in.iam, err = iamclient.Dial(c.IAM, iamTokens)
	if err != nil {
		return err
	}
	a.OnStop("iam", in.iam.Close)
	issuer, err := authn.NewPrincipalTokenIssuer(pt, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return err
	}
	clients := &data.Clients{
		Clock: a.Clock(), Grants: iamclient.NewGrantLeases(in.iam, a.Clock()),
		MaxAge: c.Grant.MaxAge, DispatchTTL: c.Grant.DispatchTTL, RenewInterval: c.Grant.RenewInterval,
	}
	// 发布前直接读取产品与模型，立即发现发布状态、模型版本和内容摘要的变化。
	products, err := productclient.Dial(c.Product, tokens)
	if err != nil {
		return err
	}
	a.OnStop("product", products.Close)
	clients.Product = products
	if clients.Device, err = dial(a, "device", c.Device, tokens, devicev1.NewInternalServiceClient); err != nil {
		return err
	}
	if clients.Rule, err = dial(a, "rule", c.Rule, tokens, rulev1.NewInternalServiceClient); err != nil {
		return err
	}
	if clients.Notify, err = dial(a, "notify", c.Notify, tokens, notifyv1.NewInternalServiceClient); err != nil {
		return err
	}
	if clients.Scheduler, err = dial(a, "scheduler", c.Scheduler, tokens,
		schedv1.NewInternalServiceClient); err != nil {
		return err
	}
	in.clients = clients
	return nil
}

func (in *infra) elector(ctx context.Context, a *app.App, c leader.Config, key string) (*leader.Elector, error) {
	return leader.New(ctx, in.bus.JetStream(), c, key, in.identity, leader.WithLogger(a.Logger()),
		leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
}
