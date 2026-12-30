package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"slices"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/protocol/devicesign"
)

const (
	densityRounds = 3
	densityPing   = densityRounds + 1
	densityClose  = densityPing + 1
)

func densityBody(name string, round int) []byte {
	return fmt.Appendf(nil, "{\"id\":\"%s-%d\",\"version\":\"1.0\",\"params\":{\"seq\":%d}}", name, round, round)
}

func densityReply(name string, round int) []byte {
	return fmt.Appendf(nil, "{\"id\":\"%s-%d\",\"code\":200,\"data\":{}}", name, round)
}

type densitySample struct {
	Elapsed, Late99, Reply99, Full99 time.Duration
	ClientMiB                        int64
}

func densityDevices(b *testing.B, addr string, n int) {
	dst, err := netip.ParseAddrPort(addr)
	require.NoError(b, err)
	require.Equal(b, "127.0.0.1", dst.Addr().String())
	results := os.NewFile(3, "results")
	defer results.Close()
	broker := mqtt.New(&mqtt.Options{
		Logger: slog.New(slog.DiscardHandler), ClientNetReadBufferSize: 256, OnDemandWriteTimeout: 12 * time.Second,
	})
	defer broker.Close()
	clients := make([]*mqtt.Client, n)
	defer func() {
		for _, c := range clients {
			if c != nil {
				c.Stop(nil)
			}
		}
	}()
	for round := 0; round <= densityClose; round++ {
		sample, err := densityRound(b.Context(), broker, clients, addr, round)
		require.NoError(b, err)
		if round == densityClose {
			return
		}
		sample.ClientMiB, err = densityMiB("/proc/self/status", "VmRSS")
		require.NoError(b, err)
		require.NoError(b, binary.Write(results, binary.LittleEndian, sample))
		var next [1]byte
		_, err = io.ReadFull(os.Stdin, next[:])
		require.NoError(b, err)
	}
}

func densityRound(ctx context.Context, broker *mqtt.Server, clients []*mqtt.Client, addr string, round int) (densitySample, error) {
	const offered = 21_000
	workers := 128
	var limiter *rate.Limiter
	switch round {
	case 0:
		workers, limiter = 32, rate.NewLimiter(1500, 32)
	case densityClose:
		workers, limiter = 32, rate.NewLimiter(1450, 32)
	}
	n := len(clients)
	late, reply, full := make([]time.Duration, n), make([]time.Duration, n), make([]time.Duration, n)
	g, ctx := errgroup.WithContext(ctx)
	start := time.Now()
	for worker := range workers {
		g.Go(func() error {
			for i := worker; i < n; i += workers {
				if err := ctx.Err(); err != nil {
					return err
				}
				// 按整轮计划时刻发包。某个工作者被上个应答拖慢时，延误不会从统计中消失。
				due := start.Add(time.Duration(i) * time.Second / offered)
				if limiter != nil {
					if err := limiter.Wait(ctx); err != nil {
						return err
					}
					due = time.Now()
				} else if wait := time.Until(due); wait > 0 {
					select {
					case <-time.After(wait):
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				at := time.Now()
				if err := densityExchange(ctx, broker, clients, addr, i, round); err != nil {
					return fmt.Errorf("阶段 %d 设备 %d，%w", round, i, err)
				}
				late[i], reply[i] = at.Sub(due), time.Since(at)
				full[i] = late[i] + reply[i]
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return densitySample{}, err
	}
	elapsed := time.Since(start)
	slices.Sort(late)
	slices.Sort(reply)
	slices.Sort(full)
	p := (n*99+99)/100 - 1
	return densitySample{Elapsed: elapsed, Late99: late[p], Reply99: reply[p], Full99: full[p]}, nil
}

func densityExchange(ctx context.Context, broker *mqtt.Server, clients []*mqtt.Client, addr string, i, round int) error {
	name := fmt.Sprintf("dev-%06d", i)
	topic := "/sys/a1B2c3D4e5F/" + name + "/thing/event/property/post"
	c := clients[i]
	if round == 0 {
		d := net.Dialer{
			Timeout: 10 * time.Second, LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 64, byte(i%62+1))},
		}
		conn, err := d.DialContext(ctx, "tcp4", addr)
		if err != nil {
			return err
		}
		c = broker.NewClient(conn, "test", "", false)
		c.Properties.ProtocolVersion = 5
		clients[i] = c
	}
	if err := c.Net.Conn.SetReadDeadline(time.Now().Add(12 * time.Second)); err != nil {
		return err
	}
	switch round {
	case 0:
		return densityConnect(c, "a1B2c3D4e5F."+name, topic)
	case densityPing:
		if err := c.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}}); err != nil {
			return err
		}
		p, err := densityRead(c)
		if err != nil {
			return err
		}
		if p.FixedHeader.Type != packets.Pingresp || p.FixedHeader.Remaining != 0 {
			return errors.New("PINGRESP 不匹配")
		}
	case densityClose:
		c.Stop(nil)
		clients[i] = nil
	default:
		return densityUpload(c, name, topic, round)
	}
	return nil
}

func densityRead(c *mqtt.Client) (packets.Packet, error) {
	var fh packets.FixedHeader
	if err := c.ReadFixedHeader(&fh); err != nil {
		return packets.Packet{}, err
	}
	return c.ReadPacket(&fh)
}

func densityConnect(c *mqtt.Client, id, topic string) error {
	err := c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Connect},
		Connect: packets.ConnectParams{
			ProtocolName: []byte("MQTT"), Clean: true, Keepalive: 1200,
			ClientIdentifier: id, Username: []byte(id), UsernameFlag: true, PasswordFlag: true,
			Password: []byte(devicesign.NewPassword(id, id, time.Now().Unix()+600, densityMaterial(id))),
		},
	})
	if err != nil {
		return err
	}
	p, err := densityRead(c)
	if err != nil {
		return err
	}
	if p.FixedHeader.Type != packets.Connack || p.ReasonCode != 0 || p.SessionPresent {
		return fmt.Errorf("CONNACK 不匹配，原因码 %d", p.ReasonCode)
	}
	err = c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: 1,
		Filters: packets.Subscriptions{{Filter: topic + "_reply"}},
	})
	if err != nil {
		return err
	}
	p, err = densityRead(c)
	if err != nil {
		return err
	}
	if p.FixedHeader.Type != packets.Suback || p.PacketID != 1 || !bytes.Equal(p.ReasonCodes, []byte{0}) {
		return errors.New("SUBACK 不匹配")
	}
	return nil
}

func densityUpload(c *mqtt.Client, name, topic string, round int) error {
	id := uint16(round + 1)
	if err := c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: id,
		TopicName: topic, Payload: densityBody(name, round),
	}); err != nil {
		return err
	}
	var ack, reply bool
	for range 2 {
		p, err := densityRead(c)
		if err != nil {
			return err
		}
		switch p.FixedHeader.Type {
		case packets.Puback:
			ack = p.PacketID == id && p.ReasonCode == 0
		case packets.Publish:
			reply = p.FixedHeader.Qos == 0 && p.TopicName == topic+"_reply" && bytes.Equal(p.Payload, densityReply(name, round))
		}
	}
	if !ack || !reply {
		return fmt.Errorf("上报未完成，PUBACK 匹配 %t，应答匹配 %t", ack, reply)
	}
	return nil
}
