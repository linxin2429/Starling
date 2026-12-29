package transport

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
)

// 在途 QoS1 发布遇到断线时须返回 ErrLost，由应用出站队列重发。会话过期时间为零时 Paho 以零值响应结束在途表，
// 服务端在 CONNACK 中延长它时没有响应，只能由连接结束得知。
func TestPublishAwait(t *testing.T) {
	for _, tt := range []struct {
		name   string
		expiry *uint32
		ack    *packets.Puback
		code   byte
		err    error
	}{
		{name: "确认", ack: &packets.Puback{Properties: &packets.Properties{}}},
		{name: "否定确认", ack: &packets.Puback{ReasonCode: 0x83, Properties: &packets.Properties{}}, code: 0x83},
		{name: "断线", err: ErrLost},
		{name: "断线且服务端延长会话", expiry: new(uint32(3600)), err: ErrLost},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			local, remote := net.Pipe()
			served := make(chan error, 1)
			go func() {
				defer remote.Close()
				served <- serveOnePublish(remote, tt.expiry, tt.ack)
			}()
			conn, _, err := Open(ctx, Config{
				Endpoint: "tcp://broker", ClientID: "d", KeepAlive: time.Minute,
				ConnectTimeout: 10 * time.Second, PubackTimeout: 10 * time.Second, ReceiveMaximum: 1,
				Dial:    func(context.Context, string, string) (net.Conn, error) { return local, nil },
				Receive: func(string, []byte) {},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close(false) }()
			wait, err := conn.Publish(ctx, "t", []byte("x"), 1)
			if err != nil {
				t.Fatal(err)
			}
			if code, err := wait(ctx); code != tt.code || !errors.Is(err, tt.err) {
				t.Fatalf("得到 0x%02X %v，期望 0x%02X %v", code, err, tt.code, tt.err)
			}
			if err := <-served; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// serveOnePublish 接受连接并读取一个 PUBLISH。ack 为 nil 时不确认，返回后由调用方断开。
func serveOnePublish(c net.Conn, expiry *uint32, ack *packets.Puback) error {
	if _, err := packets.ReadPacket(c); err != nil {
		return err
	}
	connack := &packets.Connack{Properties: &packets.Properties{SessionExpiryInterval: expiry}}
	if _, err := connack.WriteTo(c); err != nil {
		return err
	}
	p, err := packets.ReadPacket(c)
	if err != nil || ack == nil {
		return err
	}
	ack.PacketID = p.PacketID()
	_, err = ack.WriteTo(c)
	return err
}
