//go:build integration || e2e

// Package interop 使用独立的 Paho 客户端验证接入层协议互通与 ADR-0020 确认顺序。
package interop

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Endpoints 给出同一个 MQTT 接入节点的四个监听地址与可信根。
type Endpoints struct {
	TCP, TLS, WS, WSS string
	Trust             *tls.Config
}

// Device 是已注册的设备与独立下行通道。Send 在订阅后下发 QoS1，并返回回执状态断言。
type Device struct {
	ID, Password, Topic string
	Send                func(*testing.T, []byte) (check func(t *testing.T, acked bool))
}

// Run 在每个传输上分别连接 Go 3.1.1、Go 5.0 和 Embedded C 3.1.1。
// 每条连接独占凭据。控制接口与 MQTT 独立，避免设备侧确认被误用作平台侧投递证据。
func Run(t *testing.T, endpoints Endpoints, register func(t *testing.T, name string) Device) {
	t.Helper()
	binary := compileEmbedded(t)
	for _, scheme := range []string{"tcp", "tls", "ws", "wss"} {
		for _, name := range []string{"go311", "go5", "c311"} {
			t.Run(scheme+"/"+name, func(t *testing.T) {
				d := register(t, "interop-"+scheme+"-"+name)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				relay := startRelay(ctx, t, scheme, endpoints)
				var c client
				switch name {
				case "go311":
					c = connect311(ctx, t, relay.addr, d)
				case "go5":
					c = connect5(ctx, t, relay.addr, d)
				case "c311":
					c = connectEmbedded(ctx, t, binary, relay.addr, d)
				}
				verify(ctx, t, relay, d, c)
			})
		}
	}
}

type client struct {
	receive    func()
	publish    func(qos byte)
	disconnect func()
}

const (
	request       = "down"
	response      = "up"
	ackDelay      = 120 * time.Millisecond
	packetTimeout = 12 * time.Second
)

func verify(ctx context.Context, t *testing.T, relay *relay, d Device, c client) {
	t.Helper()
	check := d.Send(t, []byte(request))
	c.receive()
	// 截留下行 PUBACK，随后让客户端复用该编号上报，直到两个方向的确认均处理完毕。
	var held []byte
	select {
	case held = <-relay.held:
	case err := <-relay.err:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	start := time.Now()
	c.publish(1)
	require.GreaterOrEqual(t, time.Since(start), ackDelay, "客户端没有等待延迟 PUBACK")
	require.True(t, relay.collided.Load(), "没有制造双向同编号冲突")
	c.publish(2)
	c.publish(0)
	check(t, false)
	require.NoError(t, relay.send(held))
	check(t, true)
	c.disconnect()
	select {
	case <-relay.graceful:
	case <-ctx.Done():
		t.Fatalf("未观察到 DISCONNECT: %v", ctx.Err())
	}
	require.Equal(t, uint32(7), relay.seen.Load(), "三个 QoS 等级均应到达上行连接")
}

func dialLoopback(ctx context.Context, t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
