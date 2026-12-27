package connector

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/devicesign"
)

func serveProbe(w net.Conn, d Device, code byte) error {
	defer w.Close()
	if err := w.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	cp, err := packets.ReadPacket(w)
	if err != nil {
		return err
	}
	p, ok := cp.Content.(*packets.Connect)
	if !ok || p.Username != d.ID() || p.ClientID != d.ID() || !p.CleanStart {
		return errors.New("无效的 CONNECT")
	}
	password, err := devicesign.Parse(string(p.Password))
	if err != nil || !devicesign.Verify(password, p.ClientID, p.Username, []byte(d.secret)) {
		return errors.New("MQTT 登录签名不匹配")
	}
	if _, err := (&packets.Connack{Properties: &packets.Properties{}, ReasonCode: code}).WriteTo(w); err != nil || code != 0 {
		return err
	}
	for {
		cp, err := packets.ReadPacket(w)
		if err != nil {
			return err
		}
		switch p := cp.Content.(type) {
		case *packets.Pingreq:
			_, err = (&packets.Pingresp{}).WriteTo(w)
		case *packets.Publish:
			body, e := alink.ParseRequest(p.Payload)
			if e != nil || !body.NoReply || body.ID == "" || !bytes.Contains(body.Params, []byte("seq")) {
				return errors.New("未收到期望的免应答属性")
			}
			if p.QoS == 0 {
				continue
			}
			ack := &packets.Puback{PacketID: p.PacketID, Properties: &packets.Properties{}}
			if p.PacketID == 2 {
				ack.ReasonCode = 0x83
			}
			_, err = ack.WriteTo(w)
		case *packets.Disconnect:
			return nil
		default:
			return fmt.Errorf("意外的报文 %T", p)
		}
		if err != nil {
			return err
		}
	}
}

func TestProbe(t *testing.T) {
	ctx := t.Context()
	pool, err := NewPool()
	require.NoError(t, err)
	d := Device{ProductKey: "a1B2c3D4e5F", Name: "test-1", secret: rand.Text()}
	require.NotContains(t, fmt.Sprintf("%#v %v", d, d), d.secret)
	_, err = pool.Connect(ctx, "192.0.2.1:1", d, 0)
	require.Error(t, err)
	for _, code := range []byte{0, 0x89} {
		t.Run(fmt.Sprintf("CONNACK_%x", code), func(t *testing.T) {
			listen, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer listen.Close()
			done := make(chan error, 1)
			go func() {
				w, e := listen.Accept()
				if e == nil {
					e = serveProbe(w, d, code)
				}
				done <- e
			}()
			c, err := pool.Connect(ctx, listen.Addr().String(), d, 67)
			if code == 0 {
				require.NoError(t, err)
				require.NoError(t, c.Ping(ctx))
				for i := uint16(0); i <= 3; i++ {
					require.NoError(t, c.Publish(ctx, i))
				}
				require.NoError(t, c.Ack(ctx, 1))
				require.EqualError(t, c.Ack(ctx, 2), "PUBACK 原因码 0x83")
				require.ErrorContains(t, c.Ack(ctx, 4), "标识符")
				require.NoError(t, c.Close(ctx, false))
			} else {
				require.EqualError(t, err, "CONNACK 原因码 0x89")
			}
			require.NoError(t, <-done)
		})
	}
}

func TestProbeDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	w, peer := net.Pipe()
	c := Client{wire: w}
	t.Cleanup(func() { _ = c.Close(t.Context(), true) })
	done := make(chan error, 1)
	go func() {
		defer peer.Close()
		_, err := (&packets.Disconnect{ReasonCode: 0x96, Properties: &packets.Properties{}}).WriteTo(peer)
		done <- err
	}()
	require.EqualError(t, c.Ack(ctx, 1), "DISCONNECT 原因码 0x96")
	require.NoError(t, <-done)
	cancel()
	require.ErrorIs(t, c.Ack(ctx, 1), context.Canceled)
	require.ErrorIs(t, c.Ping(ctx), context.Canceled)
}

func TestWaitDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	w, peer := net.Pipe()
	c := Client{wire: w}
	defer c.Close(ctx, true)
	done := make(chan error, 1)
	go func() {
		defer peer.Close()
		if _, err := (&packets.Pingresp{}).WriteTo(peer); err != nil {
			done <- err
			return
		}
		_, err := (&packets.Disconnect{ReasonCode: 0x8b, Properties: &packets.Properties{}}).WriteTo(peer)
		done <- err
	}()
	_, err := c.WaitDisconnect(ctx)
	require.Error(t, err)
	got, err := c.WaitDisconnect(ctx)
	require.NoError(t, err)
	require.Equal(t, byte(0x8b), got)
	require.NoError(t, <-done)
}
