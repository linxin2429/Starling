package server

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/deviceclient"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	framelog "github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/productclient"
	limit "github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
	"github.com/linxin2429/Starling/services/connector/internal/biz/reaper"
	"github.com/linxin2429/Starling/services/connector/internal/biz/security"
	"github.com/linxin2429/Starling/services/connector/internal/biz/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz/tenants"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/data/certificates"
	"github.com/linxin2429/Starling/services/connector/internal/data/deviceauth"
	"github.com/linxin2429/Starling/services/connector/internal/data/nodecontrol"
	"github.com/linxin2429/Starling/services/connector/internal/data/publisher"
	"github.com/linxin2429/Starling/services/connector/internal/data/ratelimit"
	iamstate "github.com/linxin2429/Starling/services/connector/internal/data/tenants"
	"github.com/linxin2429/Starling/services/connector/internal/service/mqtt/engine"
	"github.com/linxin2429/Starling/services/connector/internal/service/mqtt/listener"
)

// node 是接入节点唯一的复合组件。各子任务只通过 Run 获得自己的上下文。
type node struct {
	app          *app.App
	cfg          *conf.Config
	in           *infra
	ready        atomic.Bool
	reaped       atomic.Bool
	issued       int64 // 租约分片最近一次确认的签发时刻，启动后只由续租任务读写
	drain        chan struct{}
	listeners    *listener.Server
	engine       *engine.Engine
	hub          *session.Hub
	control      *nodecontrol.Controller
	certificates *certificates.Cache
	devices      *deviceclient.Cache
	tenants      *tenants.Cache
	broadcasts   []*broadcast.Broadcast
	parts        *uplink.Partitions
	reaper       *reaper.Reaper
	security     *security.Collector
	framing      *publisher.Switch // 未启用遥测日志时为空
}

func newNode(ctx context.Context, a *app.App, cfg *conf.Config, in *infra) (*node, error) {
	n := &node{app: a, cfg: cfg, in: in, drain: make(chan struct{}, 1)}
	if err := n.sessions(); err != nil {
		return nil, err
	}
	if err := n.subscriptions(); err != nil {
		return nil, err
	}
	if err := n.transport(); err != nil {
		return nil, err
	}
	if err := n.reclamation(ctx); err != nil {
		return nil, err
	}
	if err := registerAdmin(adminDeps{
		app: a, grpc: in.grpc, cache: in.cache, device: in.device,
		products: in.products, publisher: in.pub, control: n.control,
	}); err != nil {
		return nil, err
	}
	return n, nil
}

func (n *node) requestDrain() {
	select {
	case n.drain <- struct{}{}:
	default:
	}
}

func (n *node) deviceCache() *deviceclient.Cache {
	c := n.cfg
	opts := deviceclient.DefaultOptions()
	opts.Clock, opts.Registerer = n.app.Clock(), n.app.Metrics()
	opts.MaxEntries = c.MQTT.MaxConnections
	opts.MaxNegativeEntries = c.AuthCache.MaxNegativeEntries
	opts.TTL, opts.NegativeTTL = c.AuthCache.TTL, c.AuthCache.NegativeTTL
	opts.OnChange = func(pk, dn string) { n.hub.DeviceChanged(pk, dn) }
	return deviceclient.NewCache(n.in.resolver, opts)
}

func (n *node) sessions() error {
	in, clk, c := n.in, n.app.Clock(), n.cfg
	m, l := in.metrics, in.log
	limiterMetrics, err := limit.NewMetrics(n.app.Metrics())
	if err != nil {
		return err
	}
	repo, err := ratelimit.New(c, in.cache, clk, l, m, limiterMetrics)
	if err != nil {
		return err
	}
	gate := admission.New(repo, clk)
	if n.control, err = nodecontrol.New(in.id, c.Registry.KickTimeout, in.bus, clk, l, m); err != nil {
		return err
	}
	n.devices = n.deviceCache()
	n.tenants = tenants.New(tenants.Config{
		ResyncInterval: c.TenantState.ResyncInterval,
		MaxVersionJump: c.TenantState.MaxVersionJump,
	}, in.registry, iamstate.New(in.iam),
		func(ctx context.Context, id uuid.UUID, all bool) error { return n.hub.KickTenant(ctx, id, all) }, clk, m, l)
	n.certificates = certificates.New(in.pki, c.X509, c.MQTT.MaxConnections, clk, l, m)
	source := &deviceauth.Source{Products: in.products, Devices: n.devices, Log: l}
	n.security = security.New(clk, deviceauth.SecurityReporter{Client: in.device, Log: l}, m)
	authn := &auth.Service{
		Security: n.security,
		Node:     in.id, Wait: c.MQTT.SessionWait, Clock: clk, Metrics: m, Log: l, Source: source,
		Admission: gate, Tenants: n.tenants, Certificates: n.certificates, Registry: in.registry,
	}
	tasks := biz.NewTasks()
	count := c.NATS.Partitions
	pub := publisher.New(in.pub, count, clk, l)
	n.parts = uplink.NewPartitions(count, c.ConnEvents, c.Uplink.StallAfter, clk, m)
	up := uplink.New(c.Uplink, n.parts, pub, clk, tasks, m, n.telemetryLog(count)...)
	n.hub = session.New(session.Options{
		Node: in.id, LeaseTTL: c.Node.LeaseTTL, KickTimeout: c.Registry.KickTimeout,
		CommitTimeout:     c.Uplink.CommitTimeout,
		ReconcileInterval: c.Registry.ReconcileInterval, RecheckTTL: c.AuthCache.TTL,
		RecheckRate: c.AuthCache.RecheckRate,
		DrainRatio:  c.Drain.RatioPerSecond,
	}, session.Dependencies{
		Security: n.security,
		Registry: in.registry, Auth: authn, Gate: gate, Control: n.control,
		Tasks: tasks, Metrics: m, Log: l, Clock: clk,
		Events:            connevent.New(c.ConnEvents, count, c.Uplink.CommitTimeout, n.parts, pub, clk, tasks, l),
		Traces:            connevent.NewTraces(c.Trace, pub, clk, tasks, m),
		Uplink:            up,
		InvalidateTenants: n.tenants.Invalidate, InvalidateCertificate: n.certificates.Invalidate,
		RefreshCRL: n.certificates.Refresh, RequestDrain: n.requestDrain,
	})
	return nil
}

// telemetryLog 启用常规遥测的攒帧路径，开关在监听设备端口之前首次读取。
func (n *node) telemetryLog(partitions int) []uplink.Option {
	if !n.cfg.Telemetry.Enabled {
		return nil
	}
	in, clk := n.in, n.app.Clock()
	n.framing = publisher.NewSwitch(framelog.NewState(in.bus, uuid.Nil), partitions, n.parts.SetFraming,
		clk, in.log, in.metrics)
	return []uplink.Option{uplink.WithFrames(
		publisher.NewFrames(in.pub, clk, in.log, framelog.NewMetrics(n.app.Metrics())),
	)}
}

func (n *node) subscriptions() error {
	bus, l, reg := n.in.bus, n.app.Logger(), n.app.Metrics()
	permissions, err := iamclient.NewBroadcast(bus, l, []iamclient.Handler{
		iamclient.NewPermissionHandler(n.in.authorizer, nil, iamclient.DefaultMaxVersionJump),
	}, iamclient.WithRegisterer(reg))
	if err != nil {
		return err
	}
	products, err := productclient.NewBroadcast(bus, l, n.in.products, productclient.WithRegisterer(reg))
	if err != nil {
		return err
	}
	devices, err := deviceclient.NewBroadcast(bus, l, n.devices, broadcast.WithRegisterer(reg))
	if err != nil {
		return err
	}
	n.broadcasts = []*broadcast.Broadcast{permissions, products, devices}
	return nil
}

func (n *node) transport() error {
	c, in, clk := n.cfg, n.in, n.app.Clock()
	e, err := engine.New(c.MQTT, c.Downlink.Inflight, n.hub, clk, in.log, in.metrics)
	if err != nil {
		return err
	}
	n.engine = e
	n.listeners = listener.New(c.MQTT, c.Admission, clk, in.log, in.metrics, e)
	if c.App.StrictSecrets() {
		n.listeners.SetSecretPolicy(c.App.DevSecretSHA256.AddTo(conf.SecretPolicy()))
	}
	return nil
}

func (n *node) reclamation(ctx context.Context) error {
	c, in, a := n.cfg, n.in, n.app
	elector, err := leader.New(ctx, in.bus.JetStream(), c.Leader, "reaper.connector", in.id,
		leader.WithLogger(a.Logger()), leader.WithClock(a.Clock()), leader.WithMetrics(leader.NewMetrics(a.Metrics())))
	if err != nil {
		return fmt.Errorf("connector: 初始化会话回收选举: %w", err)
	}
	n.reaper = reaper.New(c.Reaper, c.Node.LeaseTTL, reaper.Dependencies{
		Registry: in.registry, Publisher: publisher.New(in.pub, c.NATS.Partitions, a.Clock(), in.log),
		Elector: elector, Clock: a.Clock(), Metrics: in.metrics, Logger: in.log,
	})
	return nil
}
