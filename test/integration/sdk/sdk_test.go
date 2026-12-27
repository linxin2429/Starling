//go:build integration

package sdk_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	randv2 "math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/protocol/alink"
	device "github.com/linxin2429/Starling/sdk/device-go"
)

func TestProtocolsAndTransports(t *testing.T) {
	for _, scheme := range []string{"tcp", "tls", "ws", "wss"} {
		for _, protocol := range []string{device.MQTT5, device.MQTT311} {
			t.Run(scheme+"/"+protocol, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
				defer cancel()
				up := make(chan packets.Packet, 4)
				h := &hook{version: 5, receive: func(_ *mqtt.Client, p packets.Packet) error { up <- p; return nil }}
				if protocol == device.MQTT311 {
					h.version = 4
				}
				var tlsServer *tls.Config
				cfg := device.Config{ProductKey: key, DeviceName: name, ProtocolVersion: protocol}
				if scheme == "tls" || scheme == "wss" {
					creds := certificates(t)
					tlsServer = creds.server
					cfg.TLS = creds.client
					cfg.Credential = device.Certificate(creds.leaf)
				} else {
					h.secret = rand.Text()[:16] + rand.Text()[:16]
					cfg.Credential = device.DeviceSecret(h.secret)
				}
				s, endpoint := startBroker(t, scheme, tlsServer, h)
				cfg.Endpoints = []string{endpoint}
				c := run(ctx, t, cfg, func(c *device.Client) {
					must(t, c.HandleService("echo", func(_ context.Context, r device.ServiceCall) (any, error) { return r.Params, nil }))
				})
				receipt, err := c.ReportProperties(ctx, device.Properties{"seq": 42}, device.WithoutReply())
				must(t, err)
				m := <-up
				req, err := alink.ParseRequest(m.Payload)
				must(t, err)
				if !receipt.Committed || receipt.Attempts != 1 || receipt.ID != req.ID || m.TopicName != topic+"property/post" || !req.NoReply {
					t.Fatalf("上报未得到确认 %+v", receipt)
				}
				must(t, s.Publish(topic+"service/echo", []byte(`{"id":"call","version":"1.0","params":{"n":9}}`), false, 1))
				select {
				case m = <-up:
					reply, err := alink.ParseReply(m.Payload)
					must(t, err)
					if m.TopicName != topic+"service/echo_reply" || reply.ID != "call" || reply.Code != 200 || string(reply.Data) != `{"n":9}` {
						t.Fatalf("服务调用结果 %s %s", m.TopicName, m.Payload)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			})
		}
	}
}

type injection uint8

const (
	disconnect injection = iota + 1
	negativeAck
	lostAck
)

type failures struct {
	mu             sync.Mutex
	plan           map[int]injection
	seen, accepted map[string]string
	nodes          map[string]bool
	retried        int
	err            error
}

func (f *failures) receive(cl *mqtt.Client, p packets.Packet) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, err := alink.ParseRequest(p.Payload)
	if err != nil {
		f.err = err
		return packets.ErrPayloadFormatInvalid
	}
	var params struct {
		Seq int `json:"seq"`
	}
	if err = json.Unmarshal(r.Params, &params); err != nil {
		f.err = err
		return packets.ErrPayloadFormatInvalid
	}
	if p.FixedHeader.Dup || p.FixedHeader.Qos != 1 || p.PacketID == 0 || r.ID == "" {
		f.err = errors.New("上行未使用 DUP=0 的 QoS1")
	}
	if prev, ok := f.seen[r.ID]; ok {
		f.retried++
		if prev != string(p.Payload) {
			f.err = fmt.Errorf("重发字节变化: %s", r.ID)
		}
	}
	f.seen[r.ID] = string(p.Payload)
	f.nodes[cl.Net.Conn.LocalAddr().String()] = true
	action := f.plan[params.Seq]
	delete(f.plan, params.Seq)
	switch action {
	case negativeAck:
		return packets.ErrImplementationSpecificError
	case disconnect:
		cl.Stop(errors.New("模拟接入节点中断"))
		return packets.ErrRejectPacket
	case lostAck:
		f.accepted[r.ID] = string(p.Payload)
		return packets.ErrRejectPacket
	default:
		f.accepted[r.ID] = string(p.Payload)
		return nil
	}
}

func TestFiveThousandQoS1(t *testing.T) {
	const count = 5000
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	// 以可重现的随机位置注入两次连接中断、两次 0x83 和一次提交后丢失 PUBACK。
	rng := randv2.New(randv2.NewPCG(30, 73))
	f := &failures{
		seen: make(map[string]string), accepted: make(map[string]string), nodes: make(map[string]bool),
		plan: map[int]injection{
			100 + rng.IntN(300): negativeAck, 1000 + rng.IntN(300): disconnect, 2000 + rng.IntN(300): lostAck,
			3000 + rng.IntN(300): negativeAck, 4000 + rng.IntN(300): disconnect,
		},
	}
	secret := rand.Text()[:16] + rand.Text()[:16]
	cfg := device.Config{
		ProductKey: key, DeviceName: name, Credential: device.DeviceSecret(secret),
		SendRate: 500, SendBurst: 100, MaxInflight: 32, PubackTimeout: 6 * time.Second,
		OutboxMaxMessages: count, OutboxMaxBytes: 8 << 20,
	}
	for range 2 {
		_, endpoint := startBroker(t, "tcp", nil, &hook{version: 5, secret: secret, receive: f.receive})
		cfg.Endpoints = append(cfg.Endpoints, endpoint)
	}
	c := run(ctx, t, cfg, nil)
	type result struct {
		receipt *device.Receipt
		err     error
	}
	done := make(chan result, count)
	finish := device.WithCompletion(func(r *device.Receipt, err error) { done <- result{r, err} })
	ids := make(map[string]bool, count)
	for i := range count {
		r, err := c.ReportProperties(ctx, device.Properties{"seq": i}, device.WithoutReply(), finish)
		must(t, err)
		if _, ok := ids[r.ID]; ok {
			t.Fatalf("分配重复 ID %s", r.ID)
		}
		ids[r.ID] = false
	}
	for range count {
		select {
		case r := <-done:
			must(t, r.err)
			if seen, ok := ids[r.receipt.ID]; !ok || seen || !r.receipt.Committed {
				t.Fatalf("回执错误 %+v", r.receipt)
			}
			ids[r.receipt.ID] = true
		case <-ctx.Done():
			t.Fatalf("剩余 %d 条: %v", c.Pending(), ctx.Err())
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	must(t, f.err)
	if len(f.plan) != 0 || len(f.nodes) != 2 || f.retried < 5 || len(f.accepted) != count || c.Pending() != 0 {
		t.Fatalf("未注入 %v，实际节点 %d，重发 %d，已提交 %d，待发送 %d", f.plan, len(f.nodes), f.retried, len(f.accepted), c.Pending())
	}
	for id := range ids {
		if f.accepted[id] == "" {
			t.Fatalf("丢失 ID %s", id)
		}
	}
}

func TestLegacySocketReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	secret := rand.Text()[:16] + rand.Text()[:16]
	_, endpoint := startBroker(t, "tcp", nil, &hook{version: 4, secret: secret, receive: func(*mqtt.Client, packets.Packet) error { return nil }})
	links := make(chan net.Conn, 4)
	lost := make(chan device.Disconnect, 4)
	cfg := device.Config{ProductKey: key, DeviceName: name, ProtocolVersion: device.MQTT311, Credential: device.DeviceSecret(secret), Endpoints: []string{endpoint}}
	c, err := device.New(cfg, device.WithDialer(func(ctx context.Context, network, address string) (net.Conn, error) {
		link, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err == nil {
			links <- link
		}
		return link, err
	}), device.WithHooks(device.Hooks{Disconnected: func(d device.Disconnect) { lost <- d }}))
	must(t, err)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	must(t, c.WaitOnline(ctx))
	link, ok := (<-links).(*net.TCPConn)
	if !ok {
		t.Fatal("期望 TCP 连接")
	}
	must(t, link.SetLinger(0))
	must(t, link.Close())
	select {
	case d := <-lost:
		if !d.Online || d.By != "network" {
			t.Fatalf("未识别 TCP 复位 %+v", d)
		}
	case <-ctx.Done():
		t.Fatal("主动复位没有触发重连")
	}
	receipt, err := c.ReportProperties(ctx, device.Properties{"seq": 1}, device.WithoutReply())
	must(t, err)
	if !receipt.Committed || len(links) != 1 {
		t.Fatal("重连后未确认积压上报")
	}
}
