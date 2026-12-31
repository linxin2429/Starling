package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/data/registry"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type infra struct {
	id         string
	bus        *mq.Conn
	pub        *mq.Publisher
	cache      *cache.Client
	registry   *registry.Registry
	grpc       *grpcx.Server
	authorizer *authz.Authorizer
	iam        iamv1.InternalServiceClient
	pki        pkiv1.InternalServiceClient
	resolver   *deviceclient.Client
	device     devicev1.InternalServiceClient
	products   *productclient.Cache
	metrics    *telemetry.Metrics
	log        *telemetry.Logger
}

// 先比对全部流。不依赖主机名唯一性，同名实例重启后也必须使用全新的节点名。
func openInfra(ctx context.Context, a *app.App, cfg *conf.Config) (*infra, error) {
	in := &infra{
		id:      strings.ToLower(cfg.Node.Name + "-" + rand.Text()[:6]),
		metrics: telemetry.New(a.Metrics()), log: telemetry.NewLogger(a.Logger(), a.Clock()),
	}
	bus, err := connect(ctx, a, in.id, cfg)
	if err != nil {
		return nil, err
	}
	a.OnStop("nats", bus.Close)
	a.Health().Register(bus.Checker())
	in.bus = bus
	if err = mq.VerifyStreams(ctx, bus.JetStream(), streams(cfg.NATS.Partitions)...); err != nil {
		return nil, fmt.Errorf("connector: 校验 UPLINK、TRACE、DOMAIN、DLQ 与 AUDIT: %w", err)
	}
	if cfg.Telemetry.Enabled {
		if err = mq.VerifyStreams(ctx, bus.JetStream(), telemetryStreams(cfg.NATS.Partitions)...); err != nil {
			return nil, fmt.Errorf("connector: 校验遥测日志与 iot_telemetry: %w", err)
		}
	}
	in.pub = mq.NewPublisher(bus, mq.PublisherOptions{Service: conf.Name})
	if err := in.openRegistry(a, cfg); err != nil {
		return nil, err
	}
	if err := in.openClients(a, cfg); err != nil {
		return nil, err
	}
	return in, nil
}

func streams(partitions int) []jetstream.StreamConfig {
	opts := mq.StreamOptions{}
	out := make([]jetstream.StreamConfig, 0, 3+2*partitions)
	out = append(out, mq.DomainStream(opts), mq.DLQStream(opts), mq.AuditStream(opts))
	for p := range partitions {
		out = append(out, mq.UplinkStream(p, opts), mq.TraceStream(p, opts))
	}
	return out
}

// telemetryStreams 返回启用遥测日志后依赖的流。
func telemetryStreams(partitions int) []jetstream.StreamConfig {
	opts := mq.StreamOptions{}
	out := make([]jetstream.StreamConfig, 0, 1+partitions)
	out = append(out, mq.TelemetryStateStream(opts))
	for p := range partitions {
		out = append(out, mq.TelemetryRawStream(p, opts))
	}
	return out
}

func durableConfig(cfg *conf.Config) cache.Config {
	c := cfg.Cache
	c.ReadTimeout += cfg.Registry.WaitAOFTimeout
	return c
}

func (in *infra) openRegistry(a *app.App, cfg *conf.Config) error {
	open := func(name string, c cache.Config) (*cache.Client, error) {
		client, err := cache.Open(c, cache.WithName(name), cache.WithContextTimeout(),
			cache.WithRegisterer(a.Metrics()))
		if err != nil {
			return nil, fmt.Errorf("connector: 初始化 %s: %w", name, err)
		}
		a.OnStop(name, func(context.Context) error { return client.Close() })
		return client, nil
	}
	regular, err := open("registry", cfg.Cache)
	if err != nil {
		return err
	}
	durable, err := open("registry-aof", durableConfig(cfg))
	if err != nil {
		return err
	}
	in.cache = regular
	in.registry = registry.New(regular, durable, cfg.Registry, a.Clock())
	return nil
}

// ResetGenerations 只访问 Valkey，按各主节点等待新代标记持久化。可在消息总线故障期间运行。
func ResetGenerations(ctx context.Context, file string) (err error) {
	cfg, err := conf.LoadConfig(file)
	if err != nil {
		return err
	}
	durable, err := cache.Open(durableConfig(&cfg), cache.WithContextTimeout())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, durable.Close()) }()
	return registry.New(durable, durable, cfg.Registry, clock.Real()).ResetGenerations(ctx)
}
