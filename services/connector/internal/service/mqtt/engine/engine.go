// Package engine 适配 mochi 的钩子、报文和定向投递。连接状态与消息提交由业务端口维护。
package engine

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	mqtt "github.com/mochi-mqtt/server/v2"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/otelx"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const aliasMaximum = 8

// Engine 在所有传输上共用一个无内部路由、无遗嘱和持久会话的 MQTT 服务端。
type Engine struct {
	mqtt.HookBase
	broker            *mqtt.Server
	cfg               conf.MQTT
	handler           biz.Handler
	metrics           *telemetry.Metrics
	clock             clock.Clock
	reserved, pending atomic.Int64
	outbound          biz.OutboundBudget
}

// New 初始化服务端，不自行打开设备监听端口。
func New(cfg conf.MQTT, maxDownlink int, h biz.Handler, clk clock.Clock, logger *telemetry.Logger,
	m *telemetry.Metrics,
) (*Engine, error) {
	if cfg.MaxPacketBytes < 1 || cfg.MaxPacketBytes > math.MaxUint32 ||
		cfg.WriteQueue < 1 || cfg.WriteQueue > math.MaxInt32 ||
		cfg.ReceiveMaximum < 1 || cfg.ReceiveMaximum > math.MaxUint16 ||
		maxDownlink < 1 || maxDownlink > math.MaxUint16 {
		return nil, errors.New("mqtt: 报文、接收配额或写队列上限非法")
	}
	caps := mqtt.NewDefaultServerCapabilities()
	caps.MaximumMessageExpiryInterval = 0
	m.ConnectionLimit.Set(float64(cfg.MaxConnections))
	caps.MinimumProtocolVersion = 4
	caps.MaximumSessionExpiryInterval = 0
	caps.MaximumPacketSize = uint32(cfg.MaxPacketBytes)
	caps.MaximumClientWritesPending = int32(cfg.WriteQueue)
	caps.ReceiveMaximum = uint16(cfg.ReceiveMaximum)
	caps.MaximumInflight = uint16(maxDownlink)
	caps.TopicAliasMaximum = aliasMaximum
	caps.RetainAvailable = 0
	caps.SharedSubAvailable = 0
	caps.Compatibilities.NoInheritedPropertiesOnAck = true
	broker := mqtt.New(&mqtt.Options{
		Capabilities: caps, DisableSysTopics: true,
		// 容纳 1 KiB 载荷、256 B Topic 和常用 MQTT 头。更大的报文按需继续读取。
		ClientNetReadBufferSize: 1408,
		// 即使下行队列非空也要同步写出确认，摘流依赖 OnPacketProcessed 时已完成这次写入。
		ClientNetWriteBufferSize: 1,
		OnDemandWriteTimeout:     5 * time.Second,
		Logger:                   slog.New(safeLog{next: logger.Handler()}),
	})
	engine := &Engine{broker: broker, cfg: cfg, handler: h, metrics: m, clock: clk}
	if err := broker.AddHook(engine, nil); err != nil {
		return nil, fmt.Errorf("mqtt: 注册接入钩子: %w", err)
	}
	return engine, nil
}

// Start 启动引擎的在途清理协程。
func (e *Engine) Start() error { return e.broker.Serve() }

// Close 在监听与设备连接均已关闭后停止引擎。
func (e *Engine) Close() error { return e.broker.Close() }

// ID 返回本服务唯一注册的 MQTT 钩子名称。
func (*Engine) ID() string { return "starling" }

// Provides 只开启实际适配的钩子。
func (*Engine) Provides(b byte) bool {
	switch b {
	case mqtt.OnConnect, mqtt.OnConnectAuthenticate, mqtt.OnSessionEstablished,
		mqtt.OnPacketRead, mqtt.OnPacketEncode, mqtt.OnPacketProcessed, mqtt.OnPacketSent,
		mqtt.OnDisconnect, mqtt.OnACLCheck,
		mqtt.OnSubscribe, mqtt.OnSubscribed, mqtt.OnPublish, mqtt.OnQosComplete, mqtt.OnQosPublish:
		return true
	}
	return false
}

type receipt struct {
	mid   uuid.UUID
	topic string
}

// peer 与 mochi 的 Client 一一对应。握手和入站处理字段由读循环独占，
// 写通道的回执表则由投递与 PUBACK 接收方共享。
type peer struct {
	net.Conn
	engine                              *Engine
	client                              *mqtt.Client
	deadline, connectStart              time.Time
	chain                               []*x509.Certificate
	measure                             func(time.Duration)
	connect                             func(*biz.SessionSpec) biz.Handshake
	spec                                biz.SessionSpec
	link                                biz.Link
	expiry, recorded, reserved, pending bool
	online                              atomic.Bool
	cause                               atomic.Pointer[biz.Reason]
	disconnect                          sync.Once
	stop                                sync.Once
	subacks                             []byte
	inbound                             *biz.Message
	publishStart                        time.Time
	releaseInput                        func()
	finishPublish                       func()
	send                                sync.Mutex
	receiptsMu                          sync.Mutex
	receipts                            map[uint16]receipt
}

// 写出 CONNACK 之前，读心跳和单包写时限都不能延长握手总时限。
func (p *peer) bound(t time.Time) time.Time {
	if !p.online.Load() && (t.IsZero() || p.deadline.Before(t)) {
		return p.deadline
	}
	return t
}

func (p *peer) SetDeadline(t time.Time) error { return p.Conn.SetDeadline(p.bound(t)) }

func (p *peer) SetReadDeadline(t time.Time) error { return p.Conn.SetReadDeadline(p.bound(t)) }

func (p *peer) SetWriteDeadline(t time.Time) error { return p.Conn.SetWriteDeadline(p.bound(t)) }

func state(cl *mqtt.Client) *peer { p, _ := cl.Net.Conn.(*peer); return p }

// ServeConnection 接管通过传输检查的连接。即使 mochi 未调用断开钩子，也要补发已登记会话的离线事件。
func (e *Engine) ServeConnection(ctx context.Context, conn net.Conn, transport string, chain []*x509.Certificate,
	started time.Time,
) error {
	p := &peer{Conn: conn, engine: e, chain: chain}
	if err := p.prepare(ctx, started); err != nil {
		return err
	}
	return p.finish(e.broker.EstablishConnection(transport, p))
}

func (p *peer) prepare(ctx context.Context, started time.Time) error {
	e := p.engine
	p.deadline = started.Add(e.cfg.ConnectTimeout)
	ctx, span := otelx.Tracer("connector").Start(ctx, "mqtt.connect")
	p.measure = func(duration time.Duration) {
		if !p.connectStart.IsZero() {
			metrics.ObserveCtx(ctx, e.metrics.ConnectDuration, duration.Seconds())
		}
		span.End()
	}
	p.connect = func(spec *biz.SessionSpec) biz.Handshake {
		call, cancel := context.WithDeadline(ctx, p.deadline)
		defer cancel()
		return e.handler.Connect(call, spec, p)
	}
	if err := p.SetDeadline(p.deadline); err != nil {
		span.End()
		return fmt.Errorf("mqtt: 设置握手时限: %w", err)
	}
	return nil
}

func (p *peer) finish(err error) error {
	if !p.recorded {
		result := biz.BadProtocol
		if p.link != nil || errors.Is(err, net.ErrClosed) || errors.Is(err, context.DeadlineExceeded) {
			result = biz.Aborted
		}
		p.record(result)
	}
	if p.link != nil {
		p.detach(err)
		if !p.online.Load() {
			// 写 CONNACK 失败时 mochi 已 Add，却在常规清理分支之前返回。
			p.engine.broker.Clients.Delete(p.client.ID)
		}
	}
	if p.reserved {
		p.engine.reserved.Add(-1)
	}
	return err
}

func (p *peer) record(result biz.Result) {
	p.recorded = true
	if p.pending {
		p.engine.pending.Add(-1)
		p.pending = false
	}
	p.engine.metrics.Connects.WithLabelValues(string(result)).Inc()
	if p.measure != nil {
		p.measure(p.engine.clock.Since(p.connectStart))
		p.measure = nil
	}
}

// safeLog 丢弃引擎附带的原始报文、口令及其他动态字段。业务故障由对应边界独立记录。
type safeLog struct{ next slog.Handler }

func (l safeLog) Enabled(ctx context.Context, _ slog.Level) bool {
	return l.next.Enabled(ctx, slog.LevelDebug)
}

func (l safeLog) Handle(ctx context.Context, r slog.Record) error {
	return l.next.Handle(ctx, slog.NewRecord(r.Time, slog.LevelDebug, r.Message, r.PC))
}
func (l safeLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l safeLog) WithGroup(name string) slog.Handler { return safeLog{next: l.next.WithGroup(name)} }
