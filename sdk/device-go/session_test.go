package device

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/sdk/device-go/internal/peertest"
)

const (
	testKey   = "a1B2c3D4e5F"
	testName  = "dev-0001"
	system    = "/sys/" + testKey + "/" + testName + "/"
	broadcast = "/broadcast/" + testKey + "/"
	custom    = "/" + testKey + "/" + testName + "/user/"
)

func config(protocol string) Config {
	return Config{ProductKey: testKey, DeviceName: testName, ProtocolVersion: protocol, Credential: DeviceSecret("DocsOnlyDeviceSecretNotReal00001"), Endpoints: []string{"tcp://127.0.0.1"}}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type fixture struct {
	*Client
	t      *testing.T
	pipes  chan net.Conn
	cancel context.CancelFunc
	done   chan error
}

func setup(t *testing.T, cfg Config, opts ...Option) *fixture {
	t.Helper()
	f := &fixture{t: t, pipes: make(chan net.Conn, 1)}
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		c, p := net.Pipe()
		select {
		case f.pipes <- p:
			return c, nil
		case <-ctx.Done():
			_ = c.Close()
			_ = p.Close()
			return nil, ctx.Err()
		}
	}
	c, err := New(cfg, append(opts, WithDialer(dial))...)
	must(t, err)
	f.Client = c
	t.Cleanup(func() {
		if f.cancel != nil {
			f.cancel()
		}
	})
	return f
}

func (f *fixture) start() {
	f.t.Helper()
	ctx, cancel := context.WithCancel(f.t.Context())
	f.cancel = cancel
	done := make(chan error, 1)
	f.done = done
	go func() { done <- f.Run(ctx) }()
}

func (f *fixture) peer() *peertest.Peer {
	f.t.Helper()
	select {
	case p := <-f.pipes:
		return peertest.New(f.t, p)
	case err := <-f.done:
		f.t.Fatalf("等待拨号时已退出 %v", err)
	case <-time.After(8 * time.Minute):
		f.t.Fatal("未拨号")
	}
	return nil
}

func (f *fixture) online() *peertest.Peer {
	f.t.Helper()
	p := f.peer()
	p.Handshake()
	p.Accept(system + "#")
	must(f.t, f.WaitOnline(f.t.Context()))
	return p
}

func (f *fixture) stopped(expected error) {
	f.t.Helper()
	select {
	case err := <-f.done:
		if !errors.Is(err, expected) || f.State() != StateStopped {
			f.t.Fatalf("Run 退出 %v, 状态 %v", err, f.State())
		}
	case <-time.After(2 * time.Minute):
		f.t.Fatalf("Run 未退出 %v", f.State())
	}
}

func (f *fixture) stop(p *peertest.Peer) {
	f.t.Helper()
	f.cancel()
	if p != nil {
		b := p.Read(0xe0)
		if len(b) > 0 && b[0] != 0 {
			f.t.Fatalf("异常退出 %x", b)
		}
	}
	f.stopped(context.Canceled)
}

func both(t *testing.T, run func(*testing.T, string)) {
	t.Helper()
	for _, proto := range []string{MQTT5, MQTT311} {
		t.Run(proto, func(t *testing.T) { synctest.Test(t, func(t *testing.T) { run(t, proto) }) })
	}
}

func TestProtocolVectors(t *testing.T) {
	for _, tv := range []struct {
		name, secret string
		et           int64
		sig          string
	}{
		{testName, "DocsOnlyDeviceSecretNotReal00001", 1893456000, "4f8128cec62cfcc67da5c1053b763d83776d3520bb30c08744b5c861a8747275"},
		{"meter_07@floor:3", "DocsOnlyDeviceSecretNotReal00002", 1767225600, "6c93b8637de8e052f8ddc97fa7cf930077cd42f225e11fd06e23dbff84e319cb"},
	} {
		t.Run(tv.name, func(t *testing.T) {
			both(t, func(t *testing.T, proto string) {
				cfg := config(proto)
				cfg.DeviceName = tv.name
				cfg.KeepAlive = 90 * time.Second
				cfg.Credential = DeviceSecret(tv.secret)
				f := setup(t, cfg, WithWallClock(func() time.Time { return time.Unix(tv.et, 0).Add(-24 * time.Hour) }))
				f.start()
				p := f.peer()
				h := p.Handshake()
				id := testKey + "." + tv.name
				pass := fmt.Sprintf("v=1&et=%d&m=hmacsha256&s=%s", tv.et, tv.sig)
				if h.Legacy != (proto == MQTT311) || h.ClientID != id || h.Username != id || h.Password != pass || h.KeepAlive != cfg.KeepAlive {
					t.Fatal("签名或 MQTT 连接参数不匹配")
				}
				if !h.Legacy && (!bytes.Contains(h.Properties, []byte{0x27, 0, 4, 0, 0}) || !bytes.Contains(h.Properties, []byte{0x21, 0, 32})) {
					t.Fatalf("CONNECT 属性不符 %x", h.Properties)
				}
				p.Accept("/sys/" + testKey + "/" + tv.name + "/#")
				must(t, f.WaitOnline(t.Context()))
				if !errors.Is(f.Run(t.Context()), ErrRunning) {
					t.Fatal("允许并发运行")
				}
				if !errors.Is(f.HandleRaw(nil), ErrRunning) {
					t.Fatal("允许运行中注册")
				}
				f.stop(p)
			})
		})
	}
}

func TestWillReconnect(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		params := Properties{"n": 1}
		f := setup(t, config(proto), WithWillEvent("gone", params))
		params["n"] = 2
		f.start()
		var prev string
		for i := range 2 {
			p := f.peer()
			c := p.Handshake()
			req, err := alink.ParseRequest(c.WillPayload)
			must(t, err)
			if c.WillTopic != system+"thing/event/gone/post" || !req.NoReply || string(req.Params) != `{"value":{"n":1}}` || prev == req.ID {
				t.Fatalf("遗嘱 %s %s", c.WillTopic, c.WillPayload)
			}
			prev = req.ID
			p.Accept(system + "#")
			must(t, f.WaitOnline(t.Context()))
			if i == 0 {
				p.Close()
			} else {
				f.stop(p)
			}
		}
	})
}

func TestSubscribeTimeout(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		lost := make(chan Disconnect, 4)
		f := setup(t, config(proto), WithHooks(Hooks{Disconnected: func(d Disconnect) { lost <- d }}))
		f.start()
		p := f.peer()
		p.Handshake()
		p.Connack(0)
		p.Subscribe()
		if f.State() != StateSubscribing {
			t.Fatal(f.State())
		}
		then := time.Now()
		d := <-lost
		if d.Class != "normal" || d.Online || time.Since(then) != 5*time.Second {
			t.Fatalf("订阅超时 %+v，耗时 %v", d, time.Since(then))
		}
		f.stop(f.online())
	})
}

func TestSubscriptionAndCredential(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		alerts := make(chan Alert, 4)
		bad := make(chan string, 4)
		f := setup(t, config(proto), WithHooks(Hooks{
			Alert:                func(a Alert) { alerts <- a },
			SubscriptionRejected: func(filter string, _ byte) { bad <- filter },
		}))
		must(t, f.HandleBroadcast(func(context.Context, string, []byte) {}))
		f.start()
		p := f.peer()
		c := p.Handshake()
		p.Accept(system+"#", system+"#")
		if a := <-alerts; a.Class != "long" || f.State() != StateBackoff {
			t.Fatal(a)
		}
		if f.UpdateCredential(Credential{}) == nil {
			t.Fatal("接受无效凭证")
		}
		then := time.Now()
		must(t, f.UpdateCredential(DeviceSecret("DocsOnlyDeviceSecretNotReal00002")))
		p = f.peer()
		next := p.Handshake()
		if time.Since(then) != 0 || c.Password == next.Password {
			t.Fatal("未立即换密重连")
		}
		p.Accept(system+"#", broadcast+"#")
		must(t, f.WaitOnline(t.Context()))
		if filter := <-bad; filter != broadcast+"#" {
			t.Fatal(filter)
		}
		f.stop(p)
	})
}

func TestAbandonedConnection(t *testing.T) {
	for _, tm := range []time.Duration{time.Second, time.Minute} {
		t.Run(tm.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := config(MQTT5)
				cfg.ConnectTimeout = tm
				f := setup(t, cfg)
				f.start()
				then := time.Now()
				f.peer().Handshake()
				p := f.online()
				if d := time.Since(then); d < tm || d >= tm+time.Second {
					t.Fatal(d)
				}
				p.Kick(0x8e)
				p = f.online()
				p.Kick(0x8e)
				f.stopped(ErrSessionTakenOver)
			})
		})
	}
}

func TestTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, g := setup(t, config(MQTT5)), setup(t, config(MQTT5))
		f.start()
		p := f.online()
		g.start()
		q := g.online()
		p.Kick(0x8e)
		f.stopped(ErrSessionTakenOver)
		g.stop(q)
	})
}
