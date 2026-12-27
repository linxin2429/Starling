package sdkdevice

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base32"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/fleet"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/apps/simulator/internal/data/netsim"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/tsl"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

// Pairs 限定设备证书的读取入口。
type Pairs interface {
	Pair(d *provision.Credential) (tls.Certificate, error)
}

// Factory 在同类设备间共享属性模板、TLS 信任根和源地址池。
type Factory struct {
	base       device.Config
	pool       *netsim.Pool
	clk        clock.Clock
	loops      int
	pairs      Pairs
	keys       [32]string
	properties [33]sync.Pool
}

// NewFactory 在任何网络操作前检查证书和物模型格式。
func NewFactory(sc *scenario.Scenario, c *config.Config, pairs Pairs, clk clock.Clock, loops int) (*Factory, error) {
	pool, err := netsim.NewPool(sc.Targets, c.Source.CIDR, clk)
	if err != nil {
		return nil, err
	}
	factory := &Factory{pool: pool, clk: clk, loops: loops, pairs: pairs}
	factory.base.Endpoints = sc.Targets
	factory.base.AllowInsecureTransport = c.MQTT.AllowInsecureTransport
	if c.MQTT.CAPath != "" || c.MQTT.ServerName != "" {
		cfg := &tls.Config{ServerName: c.MQTT.ServerName, MinVersion: tls.VersionTLS12}
		if c.MQTT.CAPath != "" {
			roots, e := os.ReadFile(filepath.Clean(c.MQTT.CAPath))
			if e != nil {
				return nil, e
			}
			cfg.RootCAs = x509.NewCertPool()
			if !cfg.RootCAs.AppendCertsFromPEM(roots) {
				return nil, errors.New("接入节点 CA 无法解析")
			}
		}
		factory.base.TLS = cfg
	}
	for i := 1; i < len(factory.keys); i++ {
		factory.keys[i] = "v" + strconv.Itoa(i)
	}
	if err := validateModels(sc); err != nil {
		return nil, err
	}
	return factory, nil
}

func validateModels(sc *scenario.Scenario) error {
	// 每个固定模板只做一次发布校验，逐条报文由平台的严格模式校验。
	validated := map[string]bool{}
	for i := range sc.Groups {
		profile := sc.Groups[i].Profile
		if validated[profile] {
			continue
		}
		b, e := assets.Model(profile)
		if e != nil {
			return e
		}
		model, e := tsl.Parse(b)
		if e != nil {
			return e
		}
		_, e = tsl.Compile(model)
		if e != nil {
			return e
		}
		validated[profile] = true
	}
	return nil
}

// Open 装配单台设备。按协议选择 SDK 处理器，ID 序列和下行去重状态随设备跨连接保留。
func (f *Factory) Open(s *fleet.Slot) (fleet.Driver, error) {
	c := f.base
	c.ProductKey = s.Product.ProductKey
	c.DeviceName = s.Credential.DeviceName
	c.Credential = device.DeviceSecret(s.Credential.Secret)
	if s.Credential.Auth == "x509" {
		if f.pairs == nil {
			return nil, errors.New("没有证书来源")
		}
		pair, err := f.pairs.Pair(s.Credential)
		if err != nil {
			return nil, err
		}
		c.Credential = device.Certificate(pair)
	}
	c.ProtocolVersion = device.MQTT5
	if s.Group.MQTT == "3.1.1" {
		c.ProtocolVersion = device.MQTT311
	}

	d := &driver{slot: s, factory: f, link: f.pool.Link()}
	if s.Group.Profile == "raw4" {
		var seed [7]byte
		rand.Read(seed[:])
		d.prefix = base32.StdEncoding.EncodeToString(seed[:])[:10] + "-"
		d.raw = &ledger.RawBook{}
	}
	client, err := device.New(c, device.WithWallClock(f.clk.Now), device.WithDialer(d.link.Dial),
		device.WithHooks(d.hooks()))
	if err != nil {
		return nil, err
	}
	d.client = client
	if err := d.register(); err != nil {
		return nil, err
	}
	return d, nil
}

type driver struct {
	client   *device.Client
	slot     *fleet.Slot
	factory  *Factory
	link     *netsim.Link
	prefix   string
	serial   uint64
	handlers atomic.Int64
	mu       sync.Mutex
	raw      *ledger.RawBook
	attempts []attempt
	wg       sync.WaitGroup
}

func (d *driver) Run(ctx context.Context) error { return d.client.Run(ctx) }
func (d *driver) Reset() error                  { return d.link.Reset() }
func (d *driver) Mute() bool                    { return d.link.Mute() }
func (d *driver) Pending() bool {
	if d.client.Pending() > 0 || d.slot.Book.Working() {
		return true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.raw != nil && d.raw.Pending() > 0
}

func (d *driver) Wait() {
	d.wg.Wait()
	d.flushRaw()
}

func (d *driver) hooks() device.Hooks {
	return device.Hooks{
		Connected: func(endpoint string, _ time.Duration, at time.Time) {
			d.slot.Connected(endpoint, at.UnixMilli())
		},
		Disconnected: d.disconnected, UplinkSending: d.sending, UplinkAttempt: d.attempt,
		DownlinkReceived: func(e device.Downlink) {
			d.slot.Book.Receive(e.Method, e.ID, d.slot.ClockMS())
			if e.Duplicate {
				d.slot.Metrics().Downlink(d.slot.Group.Name, "duplicate")
			}
		},
		DownlinkDone: func(e device.DownlinkResult) {
			d.slot.Book.Done(e.ID, e.Code, e.Executed, e.Replied, d.slot.ClockMS())
			switch {
			case e.Executed:
				d.slot.Metrics().Downlink(d.slot.Group.Name, "executed")
			case e.Code != 200:
				d.slot.Metrics().Downlink(d.slot.Group.Name, "rejected")
			}
			if e.Replied {
				d.slot.Replied()
			}
		},
	}
}

func (d *driver) disconnected(e device.Disconnect) {
	endpoint, ms, closedBy := d.link.Closed()
	if ms <= 0 {
		ms = d.slot.ClockMS()
	}
	var accepted int64
	if !e.AcceptedAt.IsZero() {
		accepted = e.AcceptedAt.UnixMilli()
	}
	if !e.Online && e.By != "local" {
		result := "network_error"
		if e.Code != 0 || e.By == "server" {
			result = "rejected"
		} else if errors.Is(e.Err, context.DeadlineExceeded) {
			result = "timeout"
		}
		d.slot.Failed(result)
	}
	d.flushRaw()
	d.slot.Disconnected(ledger.Connection{
		MS: ms, Target: endpoint, By: e.By, Code: e.Code,
		ClosedBy: closedBy,
	}, accepted)
}

func (d *driver) flushRaw() {
	if d.raw == nil {
		return
	}
	d.mu.Lock()
	complete := d.raw.Disconnect()
	d.mu.Unlock()
	for _, p := range complete {
		d.slot.Complete(p)
	}
}
