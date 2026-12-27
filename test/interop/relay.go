//go:build integration || e2e

package interop

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
)

// relay 只在本机回环接口接受一个客户端。TLS 与 WS 在此处适配，
// 三种客户端与目标接入层都运行完整 MQTT 协议栈。
type relay struct {
	addr         string
	upstream     net.Conn
	write        sync.Mutex
	held         chan []byte
	err          chan error
	graceful     chan struct{}
	downstreamID atomic.Uint32
	originalID   atomic.Uint32
	collided     atomic.Bool
	seen         atomic.Uint32
}

func startRelay(ctx context.Context, t *testing.T, scheme string, ep Endpoints) *relay {
	t.Helper()
	server, err := ep.dial(ctx, scheme)
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	listen, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r := &relay{
		addr: listen.Addr().String(), upstream: server, held: make(chan []byte, 1),
		err: make(chan error, 2), graceful: make(chan struct{}),
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		defer listen.Close()
		local, err := listen.Accept()
		if err != nil {
			r.err <- err
			return
		}
		defer local.Close()
		stop := context.AfterFunc(ctx, func() { _ = local.Close() })
		defer stop()
		wg.Go(func() { r.err <- r.fromServer(ctx, local) })
		r.err <- r.fromClient(local)
	})
	t.Cleanup(func() {
		_ = listen.Close()
		_ = server.Close()
		wg.Wait()
	})
	return r
}

func (e Endpoints) dial(ctx context.Context, scheme string) (net.Conn, error) {
	switch scheme {
	case "tcp":
		return new(net.Dialer).DialContext(ctx, "tcp", e.TCP)
	case "tls":
		return (&tls.Dialer{Config: e.Trust}).DialContext(ctx, "tcp", e.TLS)
	}
	addr := e.WS
	if scheme == "wss" {
		addr = e.WSS
	}
	//nolint:bodyclose // websocket.Dial 接管响应体，失败路径由库回收。
	c, _, err := websocket.Dial(ctx, scheme+"://"+addr+"/mqtt", &websocket.DialOptions{
		HTTPClient:   &http.Client{Transport: &http.Transport{TLSClientConfig: e.Trust}},
		Subprotocols: []string{"mqtt"},
	})
	if err != nil {
		return nil, err
	}
	if c.Subprotocol() != "mqtt" {
		_ = c.CloseNow()
		return nil, errors.New("WS 未协商 mqtt")
	}
	return websocket.NetConn(ctx, c, websocket.MessageBinary), nil
}

func loadID(id *atomic.Uint32) uint16 {
	return uint16(id.Load() & 0xffff)
}

func (r *relay) send(wire []byte) error {
	r.write.Lock()
	defer r.write.Unlock()
	_, err := r.upstream.Write(wire)
	return err
}

func (r *relay) fromClient(c net.Conn) error {
	reader := bufio.NewReader(c)
	for {
		p, err := readPacket(reader)
		if err != nil {
			return err
		}
		switch p.kind {
		case publish:
			r.seen.Or(1 << p.qos)
			if p.qos == 1 {
				r.originalID.Store(uint32(binary.BigEndian.Uint16(p.id)))
				binary.BigEndian.PutUint16(p.id, loadID(&r.downstreamID))
			}
		case puback:
			if uint32(binary.BigEndian.Uint16(p.id)) != r.downstreamID.Load() {
				return errors.New("客户端确认了非预期的下行")
			}
			select {
			case r.held <- p.wire:
			default:
				return errors.New("重复的下行确认")
			}
			continue
		}
		if err := r.send(p.wire); err != nil {
			return err
		}
		if p.kind == disconnect {
			close(r.graceful)
			return nil
		}
	}
}

func (r *relay) fromServer(ctx context.Context, c net.Conn) error {
	reader := bufio.NewReader(r.upstream)
	for {
		p, err := readPacket(reader)
		if err != nil {
			return err
		}
		switch p.kind {
		case publish:
			if p.qos != 1 {
				return fmt.Errorf("下行 QoS = %d", p.qos)
			}
			r.downstreamID.Store(uint32(binary.BigEndian.Uint16(p.id)))
		case puback:
			if uint32(binary.BigEndian.Uint16(p.id)) != r.downstreamID.Load() || r.originalID.Load() == 0 {
				return errors.New("服务端未按冲突编号确认上行")
			}
			binary.BigEndian.PutUint16(p.id, loadID(&r.originalID))
			r.collided.Store(true)
			select {
			case <-time.After(ackDelay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if _, err = c.Write(p.wire); err != nil {
			return err
		}
	}
}

const (
	publish    = 3
	puback     = 4
	disconnect = 14
)

type packet struct {
	kind, qos byte
	id, wire  []byte
}

// readPacket 只定位 PUBLISH 和 PUBACK 的编号，其他内容（含 MQTT 5 属性）原样传递。
func readPacket(reader *bufio.Reader) (packet, error) {
	header, err := reader.ReadByte()
	if err != nil {
		return packet{}, err
	}
	n, err := binary.ReadUvarint(reader)
	if err != nil {
		return packet{}, err
	}
	if n > 256<<10 {
		return packet{}, errors.New("MQTT 测试帧超过 256 KiB")
	}
	p := packet{kind: header >> 4, qos: (header >> 1) & 3}
	prefix := binary.AppendUvarint([]byte{header}, n)
	p.wire = make([]byte, len(prefix)+int(n))
	copy(p.wire, prefix)
	body := p.wire[len(prefix):]
	if _, err = io.ReadFull(reader, body); err != nil {
		return packet{}, err
	}
	switch {
	case p.kind == puback:
		if len(body) < 2 || len(body) > 2 && body[2] >= 0x80 {
			return packet{}, errors.New("无效或否定的 PUBACK")
		}
		p.id = body[:2]
	case p.kind == publish && p.qos != 0:
		if len(body) < 2 {
			return packet{}, io.ErrUnexpectedEOF
		}
		offset := 2 + int(binary.BigEndian.Uint16(body))
		if len(body) < offset+2 {
			return packet{}, io.ErrUnexpectedEOF
		}
		p.id = body[offset : offset+2]
	}
	return p, nil
}
