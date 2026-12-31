package server

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/services/processor/conf"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
	"github.com/linxin2429/Starling/services/processor/internal/data"
)

type wiring struct {
	app                *app.App
	cfg                *conf.Config
	metrics            *data.Metrics
	conn               *mq.Conn
	pub                *mq.Publisher
	cache, controls    *cache.Client
	product, scheduler *grpc.ClientConn
	scripts            *scriptclient.Client
	uplinks            []*biz.Gate
	timer              *biz.Gate
	retries            map[string]*biz.Gate
}

func wire(ctx context.Context, a *app.App, cfg *conf.Config) (*wiring, error) {
	m, err := data.NewMetrics(a.Metrics(), cfg.Script.PoolNames())
	if err != nil {
		return nil, err
	}
	w := &wiring{
		app: a, cfg: cfg, metrics: m,
		timer: new(biz.Gate), retries: make(map[string]*biz.Gate),
	}
	n := 1
	if cfg.Ingest.SourceEpoch != "" {
		n = cfg.NATS.Partitions
	}
	for range n {
		w.uplinks = append(w.uplinks, new(biz.Gate))
	}
	for _, name := range cfg.Script.PoolNames() {
		w.retries[name] = new(biz.Gate)
	}
	if err := w.open(ctx); err != nil {
		return nil, err
	}
	if err := w.clients(ctx); err != nil {
		return nil, err
	}
	if err := w.pipeline(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func requiredStreams(n int, framed bool) []jetstream.StreamConfig {
	opts := mq.StreamOptions{}
	out := make([]jetstream.StreamConfig, 0, 3*n+4)
	for partition := range n {
		out = append(out, mq.UplinkStream(partition, opts), mq.EventsStream(partition,
			opts), mq.TraceStream(partition, opts))
	}
	if framed {
		for partition := range n {
			out = append(out, mq.TelemetryRawStream(partition, opts), mq.TelemetryStream(partition, opts))
		}
		out = append(out, mq.TelemetryStateStream(opts))
	}
	return append(out, mq.TimerStream(opts), mq.ScriptRetryStream(opts), mq.DLQStream(opts), mq.AuditStream(opts))
}

func (w *wiring) open(ctx context.Context) error {
	a, cfg := w.app, w.cfg
	opts := []mq.Option{mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()), mq.WithClock(a.Clock())}
	if cfg.Ingest.SourceEpoch != "" {
		// 断开时交还上游重试，禁止重连缓冲在新连接核验前自动送出。
		opts = append(opts, mq.WithNATSOptions(nats.ReconnectBufSize(-1)))
	}
	conn, err := mq.Connect(ctx, cfg.NATS, opts...)
	if err != nil {
		return fmt.Errorf("processor: 连接 NATS: %w", err)
	}
	a.OnStop("nats", conn.Close)
	a.Health().Register(conn.Checker())
	required := requiredStreams(cfg.NATS.Partitions, cfg.Telemetry.Enabled)
	if err = mq.VerifyStreams(ctx, conn.JetStream(), required...); err != nil {
		return fmt.Errorf("processor: 校验预建流: %w", err)
	}
	w.conn, w.pub = conn, mq.NewPublisher(conn, mq.PublisherOptions{Service: conf.Name})
	if w.cache, err = w.valkey(cfg.Cache, "processor"); err != nil {
		return err
	}
	// 人工干预的写入可能已经生效。禁用网络层自动重试，避免重复递增序号。
	ctl := cfg.Cache
	ctl.ClientName = "processor-control"
	ctl.MaxRetries = -1
	ctl.DialTimeout, ctl.ReadTimeout, ctl.WriteTimeout = 500*time.Millisecond,
		500*time.Millisecond, 500*time.Millisecond
	w.controls, err = w.valkey(ctl, ctl.ClientName)
	return err
}

func (w *wiring) valkey(cfg cache.Config, name string) (*cache.Client, error) {
	client, err := cache.Open(cfg, cache.WithName(name), cache.WithContextTimeout(),
		cache.WithRegisterer(w.app.Metrics()))
	if err != nil {
		return nil, fmt.Errorf("processor: 创建 Valkey 客户端: %w", err)
	}
	w.app.OnStop(name, func(context.Context) error { return client.Close() })
	return client, nil
}

func (w *wiring) clients(ctx context.Context) error {
	a, cfg := w.app, w.cfg
	keys, err := cfg.ServiceToken.SigningKeys()
	if err != nil {
		return err
	}
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return err
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return err
	}
	w.product, err = grpcx.Dial(cfg.Product, tokens)
	if err != nil {
		return fmt.Errorf("processor: 连接 product: %w", err)
	}
	a.OnStop("product", func(context.Context) error { return w.product.Close() })
	w.scheduler, err = grpcx.Dial(cfg.Scheduler, tokens)
	if err != nil {
		return fmt.Errorf("processor: 连接 scheduler: %w", err)
	}
	a.OnStop("scheduler", func(context.Context) error { return w.scheduler.Close() })
	w.scripts, err = scriptclient.NewWithContext(ctx, cfg.ScriptClient(), tokens, a.Metrics(), a.Logger(),
		scriptclient.WithClock(a.Clock()), scriptclient.WithPoolStateHook(func(pool string, available bool) {
			w.retries[pool].Set("pool", !available)
		}))
	if err != nil {
		return fmt.Errorf("processor: 连接脚本池: %w", err)
	}
	a.OnStop("scriptclient", w.scripts.Close)
	return nil
}
