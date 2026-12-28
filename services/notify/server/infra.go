package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/data"
	"github.com/linxin2429/Starling/services/notify/internal/observe"
)

type infrastructure struct {
	business, platform *db.DB
	conn               *mq.Conn
	publisher          *mq.Publisher
	elector            *leader.Elector
	envelope           *crypto.Envelope
	authority          *data.Authority
	metrics            *observe.Metrics
}

func openInfra(ctx context.Context, a *app.App, cfg *conf.Config) (*infrastructure, error) {
	infra := &infrastructure{metrics: observe.New(a.Metrics())}
	if err := infra.storage(ctx, a, cfg); err != nil {
		return nil, err
	}
	if err := infra.bus(ctx, a, cfg); err != nil {
		return nil, err
	}
	if err := infra.clients(a, cfg); err != nil {
		return nil, err
	}
	return infra, nil
}

func (i *infrastructure) storage(ctx context.Context, a *app.App, cfg *conf.Config) error {
	var dek *db.DB
	for _, p := range []struct {
		name   string
		cfg    *db.Config
		target **db.DB
	}{
		{"notify", &cfg.DB, &i.business},
		{"notify-platform", &cfg.DBPlatform, &i.platform},
		{"notify-dek", &cfg.DEKDB, &dek},
	} {
		pool, err := db.Open(ctx, *p.cfg, db.WithName(p.name), db.WithRegisterer(a.
			Metrics()), db.WithClock(a.Clock()))
		if err != nil {
			return fmt.Errorf("notify: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		a.Health().Register(pool.Checker())
		*p.target = pool
	}
	keys, err := dekstore.New(conf.Name, dek, nil, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	kms, err := crypto.NewKMS(cfg.KMS, nil)
	if err != nil {
		return fmt.Errorf("notify: 创建密钥服务: %w", err)
	}
	i.envelope, err = crypto.NewEnvelope(kms, keys, a.Clock(), cfg.Envelope)
	return err
}

func (i *infrastructure) bus(ctx context.Context, a *app.App, cfg *conf.Config) error {
	conn, err := mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.
		Metrics()), mq.WithClock(a.Clock()))
	if err != nil {
		return fmt.Errorf("notify: 连接消息总线: %w", err)
	}
	i.conn = conn
	a.OnStop("notify-nats", conn.Close)
	a.Health().Register(conn.Checker())
	opts := mq.StreamOptions{}
	if err := mq.VerifyStreams(ctx, conn.JetStream(), mq.DomainStream(opts), mq.
		AuditStream(opts), mq.DLQStream(opts),
		mq.NotifyStream(opts), mq.TimerStream(opts)); err != nil {
		return fmt.Errorf("notify: 校验消息流: %w", err)
	}
	i.publisher = mq.NewPublisher(conn, mq.PublisherOptions{Service: conf.Name})
	i.elector, err = leader.New(ctx, conn.JetStream(), cfg.Leader, "outbox.notify", idgen.NewString(),
		leader.WithClock(a.Clock()), leader.WithLogger(a.Logger()), leader.WithMetrics(leader.
			NewMetrics(a.Metrics())))
	return err
}

func (i *infrastructure) clients(a *app.App, cfg *conf.Config) error {
	keys, err := cfg.ServiceToken.SigningKeys()
	if err != nil {
		return err
	}
	iamTokens, err := iamclient.NewTokenSource(keys, cfg.PrincipalToken.PrincipalTokenConfig,
		conf.Name, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	iam, err := iamclient.Dial(cfg.IAM, iamTokens, grpc.WithDisableRetry())
	if err != nil {
		return fmt.Errorf("notify: IAM 客户端: %w", err)
	}
	a.OnStop("notify-iam", iam.Close)
	signer, err := serviceSigner(cfg, conf.Name, a.Clock())
	if err != nil {
		return err
	}
	rule, err := grpcx.Dial(cfg.Rule, signer, grpc.WithDisableRetry())
	if err != nil {
		return fmt.Errorf("notify: 规则客户端: %w", err)
	}
	a.OnStop("notify-rule", func(context.Context) error { return rule.Close() })
	alarm, err := grpcx.Dial(cfg.Alarm, signer, grpc.WithDisableRetry())
	if err != nil {
		return fmt.Errorf("notify: 告警客户端: %w", err)
	}
	a.OnStop("notify-alarm", func(context.Context) error { return alarm.Close() })
	i.authority = &data.Authority{
		IAM: iam, Grants: iamclient.NewGrantLeases(iam, a.Clock()), Clock: a.Clock(),
		Alarm: alarmv1.NewInternalServiceClient(alarm), Rule: rulev1.NewInternalServiceClient(rule),
	}
	return nil
}
