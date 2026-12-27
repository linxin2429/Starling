package device

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

func TestHeartbeatReceiveOnly(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		f := setup(t, config(proto))
		got := make(chan string, 1)
		must(t, f.HandleBroadcast(func(_ context.Context, path string, _ []byte) { got <- path }))
		f.start()
		p := f.online()
		start := time.Now()
		<-time.After(40 * time.Second)
		p.Down(broadcast+"hi", []byte("hello"), 0)
		if path := <-got; path != "hi" {
			t.Fatal(path)
		}
		p.Read(0xc0)
		if elapsed := time.Since(start); elapsed < time.Minute || elapsed > 65*time.Second {
			t.Fatal(elapsed)
		}
		p.Send([]byte{0xd0, 0})
		synctest.Wait()
		if f.State() != StateOnline {
			t.Fatal(f.State())
		}
		f.stop(p)
	})
}

func TestHeartbeatSendOnly(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		lost := make(chan Disconnect, 3)
		f := setup(t, config(proto), WithHooks(Hooks{Disconnected: func(d Disconnect) { lost <- d }}))
		f.start()
		p := f.online()
		start := time.Now()
		send := func() {
			<-time.After(17 * time.Second)
			done := make(chan error, 1)
			go func() {
				_, err := f.ReportProperties(t.Context(), Properties{"v": 1}, WithQoS0())
				done <- err
			}()
			p.Published(0)
			must(t, <-done)
		}
		for range 3 {
			send()
		}
		p.Read(0xc0)
		if d := time.Since(start); d < time.Minute || d > 65*time.Second {
			t.Fatal(d)
		}
		for range 3 {
			send()
		}
		d := <-lost
		if elapsed := time.Since(start); elapsed < 2*time.Minute || elapsed > 130*time.Second ||
			d.Class != "immediate" || !errors.Is(d.Err, transport.ErrPing) {
			t.Fatalf("心跳未及时断开 %+v, %v", d, elapsed)
		}
		f.stop(nil)
	})
}

func TestReceiveLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		keep := make(chan time.Duration, 1)
		f := setup(t, config(MQTT5), WithHooks(Hooks{Connected: func(_ string, d time.Duration, _ time.Time) { keep <- d }}))
		f.start()
		p := f.peer()
		p.Handshake()
		p.Connack(0, 0x13, 0, 35, 0x21, 0, 1, 0x27, 0, 0, 2, 0)
		id, _ := p.Subscribe()
		p.Suback(id, 1)
		if d := <-keep; d != 35*time.Second {
			t.Fatal(d)
		}
		if _, err := f.PublishRaw(t.Context(), make([]byte, 512)); !errors.Is(err, ErrPayloadTooLarge) {
			t.Fatal(err)
		}
		then := time.Now()
		p.Read(0xc0)
		if elapsed := time.Since(then); elapsed != 35*time.Second {
			t.Fatal(elapsed)
		}
		p.Send([]byte{0xd0, 0})
		f.stop(p)
	})
}

func TestOversizedFrame(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		lost := make(chan Disconnect, 3)
		f := setup(t, config(proto), WithHooks(Hooks{Disconnected: func(d Disconnect) { lost <- d }}))
		f.start()
		p := f.online()
		then := time.Now()
		p.Send([]byte{0x30, 0x80, 0x80, 0x10})
		if d := <-lost; !d.Online || time.Since(then) != 0 {
			t.Fatalf("未立即断开 %+v", d)
		}
		f.stop(nil)
	})
}

func TestConnackRefused(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		lost := make(chan Disconnect, 3)
		f := setup(t, config(proto), WithHooks(Hooks{Disconnected: func(d Disconnect) { lost <- d }}))
		f.start()
		code := byte(0x89)
		if proto == MQTT311 {
			code = 3
		}
		p := f.peer()
		p.Handshake()
		p.Connack(code)
		if d := <-lost; d.Online || d.Code != code || d.By != "server" || d.Class != "busy" {
			t.Fatalf("分类错误 %+v", d)
		}
		f.stop(f.online())
	})
}
