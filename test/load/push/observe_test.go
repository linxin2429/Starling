package push

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	chaos "github.com/linxin2429/Starling/test/chaos/push"
)

func TestTimeIndex(t *testing.T) {
	var x timeIndex
	now := time.Unix(1800000000, 0)
	x.arrival("cold", now)
	x.source("cold", now, now)
	x.start()
	x.arrival("a", now.Add(3*time.Second))
	x.arrival("a", now.Add(20*time.Millisecond))
	x.source("a", now, now)
	for i := range 98 {
		id := strconv.Itoa(i)
		x.source(id, now, now)
		x.arrival(id, now.Add(time.Duration(i)*time.Millisecond+time.Nanosecond))
	}
	x.expire(now.Add(14 * time.Second))
	require.Empty(t, x.byID)
	n, lost, p99, err := x.finish()
	require.NoError(t, err)
	require.EqualValues(t, 100, n)
	require.Zero(t, lost)
	require.Equal(t, 98*time.Millisecond, p99)
	var missing timeIndex
	missing.start()
	missing.arrival("bad", now)
	_, lost, _, err = missing.finish()
	require.NoError(t, err)
	require.EqualValues(t, 1, lost)
}

func TestPageObservation(t *testing.T) {
	var o observation
	start := time.Unix(1800000000, 0)
	o.ready(start)
	o.interrupted(start.Add(time.Second), false)
	o.interrupted(start.Add(3*time.Second), true)
	o.ready(start.Add(10 * time.Second))
	o.ready(start.Add(11 * time.Second))
	for _, raw := range []string{
		`{"session":{"state":"STATE_SUSPENDED"}}`,
		`{"property":{"device":"a"}}`,
		`{"status":{"state":"STATE_OFFLINE","reason":"node_down"}}`,
		`{"command":{"revision":"2"}}`,
		`{"dataLoss":{"cause":"CAUSE_QUEUE_OVERFLOW"}}`,
		`{"error":{"reason":"PUSH_CONSUMER_TOO_SLOW"}}`,
	} {
		f := new(pushv1.ServerFrame)
		require.NoError(t, protojson.Unmarshal([]byte(raw), f))
		o.updated(f, start)
	}
	o.baseline(nil)
	o.baseline(errors.New("read"))
	o.stop(start.Add(12*time.Second), "SESSION_REVOKED")
	c := o.snapshot()
	require.Equal(t, start, c.firstReady)
	require.True(t, c.active)
	require.Equal(t, 9*time.Second, c.maxReconnect)
	require.Equal(t, 1, c.interruptions)
	require.True(t, c.suspended)
	require.True(t, c.loss)
	require.True(t, c.slow)
	require.EqualValues(t, 1, c.updates)
	require.EqualValues(t, 1, c.commands)
	require.EqualValues(t, 1, c.status)
	require.EqualValues(t, 1, c.offline)
	require.EqualValues(t, 1, c.baselineErrors)
	require.Equal(t, "SESSION_REVOKED", c.terminal)
}

func TestLocalDial(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.RemoteAddr, "127.0.64.1:") {
			t.Errorf("客户端来源地址 %q", r.RemoteAddr)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	host := s.Listener.Addr().String()
	ports := chaos.Ports{HTTP: s.Listener.Addr().(*net.TCPAddr).Port, Proxy: s.Listener.Addr().(*net.TCPAddr).Port}
	for _, pace := range []pace{normal, limited} {
		w := wire{page: page{pace: pace}, clk: clock.Real(), targets: newTargets(ports)}
		w.targets.active[0].Store(true)
		client := w.client()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.URL, http.NoBody)
		require.NoError(t, err)
		res, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		require.Equal(t, 204, res.StatusCode)
		client.CloseIdleConnections()
		_, err = w.dial(t.Context(), "tcp", "example.com:80")
		require.Error(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w.proxy.Store(true)
		_, err = w.dial(ctx, "tcp", host)
		require.ErrorIs(t, err, context.Canceled)
	}
}

// 同时建连达到上限时，后来者等待名额，等待期间服从 ctx。
func TestDialLimit(t *testing.T) {
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	w := wire{clk: clock.Real(), targets: newTargets(chaos.Ports{HTTP: port, Proxy: port})}
	w.targets.active[0].Store(true)
	for range maxDials {
		w.targets.dials <- struct{}{}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = w.dial(ctx, "tcp", ln.Addr().String())
	require.ErrorIs(t, err, context.Canceled)
	<-w.targets.dials
	c, err := w.dial(t.Context(), "tcp", ln.Addr().String())
	require.NoError(t, err)
	require.NoError(t, c.Close())
	require.Len(t, w.targets.dials, maxDials-1, "建连结束后归还名额")
}

// 断网的客户端放弃连接后，服务端不能收到关闭，直到场景结束才释放套接字。
func TestLostConnectionStaysOpen(t *testing.T) {
	ln, err := new(net.ListenConfig).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	w := wire{clk: clock.Real(), targets: newTargets(chaos.Ports{HTTP: port, Proxy: port})}
	w.targets.active[0].Store(true)
	w.proxy.Store(true)
	c, err := w.dial(t.Context(), "tcp", ln.Addr().String())
	require.NoError(t, err)
	peer, err := ln.Accept()
	require.NoError(t, err)
	defer peer.Close()
	require.NoError(t, c.Close())
	_, err = c.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(50*time.Millisecond)))
	_, err = peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	w.release()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

func TestPace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, r := net.Pipe()
		defer r.Close()
		w := wire{page: page{pace: limited}, clk: clock.Real()}
		w.reduce.Store(true)
		c := &limitedConn{Conn: l, w: &w, done: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			_, err := r.Write(make([]byte, 30000))
			done <- err
		}()
		start := w.clk.Now()
		n, err := io.ReadFull(c, make([]byte, 30000))
		require.NoError(t, err)
		require.Equal(t, 30000, n)
		require.NoError(t, <-done)
		require.Equal(t, time.Second, w.clk.Since(start))
		w.page.pace = stopped
		go func() { _, err := c.Read(make([]byte, 1)); done <- err }()
		synctest.Wait()
		require.NoError(t, c.Close())
		require.ErrorIs(t, <-done, net.ErrClosed)
	})
}

func TestActiveTargets(t *testing.T) {
	ports := chaos.Ports{HTTP: 24479, Admin: 24482, Control: 24485, Proxy: 24486}
	slots := newTargets(ports)
	_, err := slots.address(ports.HTTPAddr(0), false, false)
	require.ErrorIs(t, err, syscall.ECONNREFUSED)
	slots.active[0].Store(true)
	slots.active[1].Store(true)
	require.Equal(t, []string{"http://127.0.0.1:24479", "http://127.0.0.1:24480", "http://127.0.0.1:24481"}, slots.endpoints)
	_, err = slots.address("127.0.0.1:18083", false, false)
	require.Error(t, err)
	_, err = slots.address(ports.HTTPAddr(2), false, false)
	require.ErrorIs(t, err, syscall.ECONNREFUSED)
	got, err := slots.address(ports.HTTPAddr(0), true, true)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:24486", got)
	got, err = slots.address(ports.HTTPAddr(0), false, true)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:24480", got)
	slots.active[2].Store(true)
	slots.active[0].Store(false)
	_, err = slots.address(ports.HTTPAddr(0), false, false)
	require.ErrorIs(t, err, syscall.ECONNREFUSED)
	got, err = slots.address(ports.HTTPAddr(2), false, false)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:24481", got)
}
