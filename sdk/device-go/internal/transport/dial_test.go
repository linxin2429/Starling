package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestDialWebSocket(t *testing.T) {
	up := websocket.Upgrader{Subprotocols: []string{"mqtt"}}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mqtt" {
			t.Errorf("路径 %q", r.URL.Path)
		}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		kind, b, err := conn.ReadMessage()
		if err != nil || kind != websocket.BinaryMessage || !bytes.Equal(b, []byte{0xc0, 0}) {
			t.Errorf("请求类型或内容 %x %v", b, err)
			return
		}
		for _, v := range []byte{0xd0, 0} {
			if err := conn.WriteMessage(websocket.BinaryMessage, []byte{v}); err != nil {
				t.Error(err)
				return
			}
		}
		if err := conn.WriteMessage(websocket.TextMessage, []byte("invalid")); err != nil {
			t.Error(err)
		}
	})
	s := httptest.NewTLSServer(h)
	defer s.Close()
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	var dialer net.Dialer
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := Config{Endpoint: "wss" + strings.TrimPrefix(s.URL, "https"), Dial: dialer.DialContext, TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	c, err := dial(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if n, err := c.Write(nil); err != nil || n != 0 {
		t.Fatal(err)
	}
	if err = c.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Write([]byte{0xc0, 0}); err != nil {
		t.Fatal(err)
	}
	var result [2]byte
	if _, err = io.ReadFull(c, result[:]); err != nil || result != [2]byte{0xd0, 0} {
		t.Fatalf("未合并 WS 分帧 %x %v", result, err)
	}
	if _, err = c.Read(result[:]); !errors.Is(err, ErrFrame) {
		t.Fatal(err)
	}
}

func TestHandshakeErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	noMQTT := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var up websocket.Upgrader
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		_ = c.Close()
	}))
	defer noMQTT.Close()
	addr := "ws" + strings.TrimPrefix(noMQTT.URL, "http")
	if _, err := dial(ctx, Config{Endpoint: addr}); err == nil {
		t.Fatal("未协商子协议")
	}
	s := httptest.NewTLSServer(http.NotFoundHandler())
	defer s.Close()
	for _, scheme := range []string{"tls", "wss"} {
		endpoint := scheme + strings.TrimPrefix(s.URL, "https")
		cfg := Config{Endpoint: endpoint, ConnectTimeout: 5 * time.Second, TLS: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool(), ServerName: "127.0.0.1"}}
		if _, abandoned, err := Open(ctx, cfg); !errors.Is(err, ErrTLS) || abandoned {
			t.Fatalf("%s 错误的证书结果 %v %v", scheme, err, abandoned)
		}
	}
	if _, err := dial(ctx, Config{Endpoint: "tls://%"}); err == nil {
		t.Fatal("无效 URL")
	}
	if !errors.Is(networkError(errors.New("remote error: tls: bad certificate")), ErrTLS) {
		t.Fatal("TLS 告警未分类")
	}
	if !errors.Is(networkError(errors.New("sensitive")), ErrLost) {
		t.Fatal("未知错误未过滤")
	}
	if !strings.Contains((&Refused{Code: 0x86}).Error(), "86") {
		t.Fatal("缺少拒绝码")
	}
}

func TestReadHeaderBeforeAlloc(t *testing.T) {
	for _, b := range [][]byte{
		{0x30, 0xff, 0xff, 0xff, 0x80},
		{0x30, 0x80, 0x80, 0x10},
		{0, 0},
		{0x90, 4},
	} {
		a, z := net.Pipe()
		w := &wire{Conn: a, legacy: true, filters: 1}
		done := make(chan struct{})
		go func() { defer close(done); _, _ = z.Write(b); _ = z.Close() }()
		_, err := io.ReadAll(w)
		_ = a.Close()
		<-done
		if !errors.Is(err, ErrFrame) {
			t.Fatalf("%x 未拒绝 %v", b, err)
		}
	}
}

func TestPacketBytes(t *testing.T) {
	for _, tc := range []struct{ n, width int }{{127, 1}, {128, 2}, {16383, 2}, {16384, 3}, {math.MaxUint16, 3}} {
		for _, old := range []bool{true, false} {
			for _, qos0 := range []bool{true, false} {
				overhead := 3
				if !old {
					overhead++
				}
				if !qos0 {
					overhead += 2
				}
				if got := PacketBytes("a", tc.n-overhead, old, qos0); got != 1+tc.width+tc.n {
					t.Fatalf("长度 %d", got)
				}
			}
		}
	}
}
