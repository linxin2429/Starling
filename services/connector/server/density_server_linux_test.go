package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admission"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
	"github.com/linxin2429/Starling/services/connector/internal/biz/downlink"
	"github.com/linxin2429/Starling/services/connector/internal/biz/session"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
	"github.com/linxin2429/Starling/services/connector/internal/service/mqtt/engine"
	"github.com/linxin2429/Starling/services/connector/internal/service/mqtt/listener"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// 只替换进程外的资料、准入、注册表和消息系统。设备签名仍经过真实认证流程。
type densityBackend struct {
	epoch, connects, published, disconnects atomic.Int64
	round                                   atomic.Int32
	dispatcher                              downlink.Dispatcher
	active                                  prometheus.Gauge
}

func (f *densityBackend) start(b *testing.B, n int) string {
	cfg := conf.DefaultConfig()
	cfg.MQTT.TCPAddr, cfg.MQTT.TLSAddr, cfg.MQTT.WSAddr, cfg.MQTT.WSSAddr = testAddr, "", "", ""
	cfg.MQTT.MaxConnections = n
	clk := clock.Real()
	m := telemetry.New(prometheus.NewRegistry())
	f.active = m.Connections
	log := telemetry.NewLogger(slog.New(slog.DiscardHandler), clk)
	tasks := biz.NewTasks()
	b.Cleanup(tasks.Stop)
	gate := admission.New(f, clk)
	parts := uplink.NewPartitions(8, cfg.ConnEvents, cfg.Uplink.StallAfter, clk, m)
	hub := session.New(session.Options{
		Node: "node-1", LeaseTTL: time.Hour, KickTimeout: 2 * time.Second, CommitTimeout: 5 * time.Second,
		ReconcileInterval: 30 * time.Second, RecheckTTL: 5 * time.Minute, RecheckRate: 500, DrainRatio: 0.01,
	}, session.Dependencies{
		Auth: &auth.Service{
			Node: "node-1", Wait: time.Second, Clock: clk, Metrics: m, Log: log,
			Source: f, Admission: gate, Tenants: f, Certificates: f, Registry: f,
		},
		Registry: f, Gate: gate, Clock: clk, Tasks: tasks, Metrics: m, Log: log, Control: f,
		Events: connevent.New(cfg.ConnEvents, 8, cfg.Uplink.CommitTimeout, parts, f, clk, tasks, log),
		Traces: connevent.NewTraces(cfg.Trace, f, clk, tasks, m),
		Uplink: uplink.New(cfg.Uplink, parts, f, clk, tasks, m),
	})
	hub.Renewed(clk.Now())
	e, err := engine.New(cfg.MQTT, 64, hub, clk, log, m)
	require.NoError(b, err)
	require.NoError(b, e.Start())
	b.Cleanup(func() { require.NoError(b, e.Close()) })
	f.dispatcher = downlink.Dispatcher{Sessions: hub, Subscribers: e, Clock: clk}
	l := listener.New(cfg.MQTT, cfg.Admission, clk, log, m, e)
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() { done <- l.Run(b.Context(), func() { close(ready) }) }()
	select {
	case <-ready:
		b.Cleanup(func() { require.NoError(b, <-done) })
		return l.Addr("tcp")
	case err := <-done:
		b.Fatalf("监听未就绪，%v", err)
		return ""
	}
}

func densityMaterial(id string) []byte {
	v := sha256.Sum256([]byte(id))
	return v[:]
}

func (*densityBackend) Resolve(_ context.Context, k biz.Key, _ auth.Read) (auth.Record, biz.Result) {
	return auth.Record{
		Device: biz.Device{
			Key: k, TenantID: uuid.UUID{1}, ProductID: uuid.UUID{2}, DeviceID: uuid.UUID(densityMaterial(k.ClientID())[:16]),
			Revision: 1, CredentialRevision: 1,
		},
		Direct: true, AllowSecret: true, Secret: densityMaterial(k.ClientID()), PasswordTTL: time.Hour,
	}, biz.Accepted
}

func (f *densityBackend) Claim(context.Context, biz.Session, biz.Generation) (biz.Claim, error) {
	return biz.Claim{Status: biz.Registered, Epoch: f.epoch.Add(1)}, nil
}

func (*densityBackend) Limits() admission.Limits {
	count := admission.Limit{Rate: 30, Burst: 60, Period: time.Second}
	size := admission.Limit{Rate: 262144, Burst: 524288, Period: time.Second}
	return admission.Limits{
		AuthFailures: count, Resolve: count, ResolvePerProduct: count, Uplink: count, UplinkBytes: size,
		GatewayUplink: count, GatewayUplinkBytes: size, Downlink: count,
	}
}

func (*densityBackend) Index(context.Context, string, []biz.Key) error { return nil }
func (*densityBackend) Generation(biz.Key) biz.Generation              { return biz.Generation{} }
func (*densityBackend) LowerWatermark(context.Context, biz.Device, int64) (bool, error) {
	return false, nil
}
func (*densityBackend) Release(context.Context, biz.Session) error { return nil }
func (*densityBackend) Reconcile(context.Context, biz.Session) (biz.Status, error) {
	return biz.Registered, nil
}

func (*densityBackend) Mismatches(context.Context, []biz.Session) ([]biz.Session, error) {
	return nil, nil
}

func (*densityBackend) LookupMany(context.Context, []biz.Key) ([]biz.Lookup, error) { return nil, nil }

func (*densityBackend) Watermark(context.Context, biz.Device) (biz.Session, bool, error) {
	return biz.Session{}, false, nil
}

func (*densityBackend) Nodes(context.Context) ([]string, error) { return []string{"node-1"}, nil }

func (*densityBackend) Cached(biz.Key, auth.Read) bool                         { return true }
func (*densityBackend) Allowed(context.Context, biz.Device, string, bool) bool { return true }

func (*densityBackend) Check(context.Context, uuid.UUID) biz.Result { return biz.Accepted }

func (*densityBackend) Verify(context.Context, biz.Certificate) biz.Result { return biz.Accepted }

func (*densityBackend) AllowIP(context.Context, netip.Addr) bool     { return true }
func (*densityBackend) AllowDevice(context.Context, biz.Device) bool { return true }
func (*densityBackend) AllowTenant(context.Context, biz.Device) bool { return true }
func (*densityBackend) Banned(context.Context, biz.Device) bool      { return false }
func (*densityBackend) Ban(context.Context, biz.Device)              {}
func (*densityBackend) Blocked(biz.Key, netip.Addr) bool             { return false }
func (*densityBackend) Run(ctx context.Context, _ func()) error {
	<-ctx.Done()
	return nil
}

func (*densityBackend) Send(context.Context, string, biz.Control) biz.Outcome { return biz.Done }
func (*densityBackend) Partition(id uuid.UUID) int                            { return int(id[0]) % 8 }

func densityResult(err error) <-chan error {
	ch := make(chan error, 1)
	ch <- err
	return ch
}

func (*densityBackend) Trace(context.Context, *biz.Trace) <-chan error { return densityResult(nil) }

func (f *densityBackend) Publish(ctx context.Context, e *biz.Envelope) <-chan error {
	switch e.Kind {
	case biz.ConnectEvent:
		f.connects.Add(1)
	case biz.DisconnectEvent:
		f.disconnects.Add(1)
	case biz.PublishEvent:
		s := e.Session
		round := int(f.round.Load())
		if e.Message.QoS != 1 || !bytes.Equal(e.Message.Payload, densityBody(s.DeviceName, round)) {
			return densityResult(biz.ErrInvalidEnvelope)
		}
		// 刻意在发布栈内完成定向应答，提交确认立即就绪。
		out := f.dispatcher.Deliver(ctx, &downlink.Message{
			TenantID: s.TenantID, DeviceID: s.DeviceID, Key: s.Key, ConnectionID: s.ConnectionID(),
			Packet: biz.Outbound{
				Topic: e.Message.Topic + "_reply", Payload: densityReply(s.DeviceName, round),
				Expires: time.Now().Add(time.Minute),
			},
		})
		if out.Result != biz.Written {
			return densityResult(fmt.Errorf("下行失败 %s %s", out.Result, out.Detail))
		}
		f.published.Add(1)
	default:
		return densityResult(biz.ErrInvalidEnvelope)
	}
	return densityResult(nil)
}
