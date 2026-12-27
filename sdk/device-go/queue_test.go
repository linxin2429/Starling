package device

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/internal/peertest"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

func TestBacklog(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		f := setup(t, config(proto))
		done := make(completion, 260)
		for i := range 256 {
			data := []byte{byte(i)}
			if i == 63 {
				data = bytes.Repeat(data, (256<<10)-128)
			}
			_, err := f.PublishRaw(t.Context(), data, done.option())
			must(t, err)
		}
		if _, err := f.PublishUser(t.Context(), "test", nil, done.option()); !errors.Is(err, ErrOutboxFull) {
			t.Fatal(err)
		}
		f.start()
		p := f.online()
		then := time.Now()
		count, size := 60., float64(512<<10)
		for i := range 256 {
			m := p.Published(1)
			dt := time.Since(then).Seconds()
			then = time.Now()
			count = min(60, count+30*dt) - 1
			size = min(512<<10, size+(256<<10)*dt) - float64(transport.PacketBytes(m.Topic, len(m.Payload), proto == MQTT311, false))
			if count < 0 || size < 0 || int(m.Payload[0]) != i {
				t.Fatalf("第 %d 条触发限流或乱序 %v %v", i, count, size)
			}
			p.Ack(m, 0)
		}
		for range 256 {
			v := done.wait(t)
			must(t, v.err)
			if !v.receipt.Committed || v.receipt.Attempts != 1 {
				t.Fatal(v.receipt)
			}
		}
		if f.Pending() != 0 {
			t.Fatal(f.Pending())
		}
		f.stop(p)
		done.checkEmpty(t)
	})
}

func TestQoS0(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		cfg := config(proto)
		cfg.SendBurst = 1
		attempts := make(chan UplinkAttempt, 3)
		results := make(chan UplinkResult, 3)
		sending := make(chan string, 3)
		f := setup(t, cfg, WithHooks(Hooks{
			UplinkSending: func(id string, _ time.Time) { sending <- id },
			UplinkAttempt: func(a UplinkAttempt) { attempts <- a }, UplinkDone: func(v UplinkResult) { results <- v },
		}))
		props := Properties{"v": 1}
		send := func() error { _, err := f.ReportProperties(t.Context(), props, WithQoS0()); return err }
		if err := send(); !errors.Is(err, ErrNotConnected) {
			t.Fatal(err)
		}
		f.start()
		p := f.online()
		done := make(chan error, 1)
		go func() { done <- send() }()
		pub := p.Published(0)
		must(t, <-done)
		if !bytes.Contains(pub.Payload, []byte(`"ack":0`)) {
			t.Fatalf("未关闭应答 %s", pub.Payload)
		}
		if err := send(); !errors.Is(err, ErrSendRateLimited) {
			t.Fatal(err)
		}
		a, v := <-attempts, <-results
		if a.ID == "" || a.ID != v.ID || a.SentAt != time.Now() || v.Receipt.Committed || f.Pending() != 0 || len(sending) != 1 || <-sending != a.ID {
			t.Fatalf("%+v %+v", a, v)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := f.ReportProperties(ctx, props, WithQoS0()); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		f.stop(p)
	})
}

func TestLegacyIsolation(t *testing.T) {
	for _, position := range []int{0, 3} {
		t.Run(fmt.Sprint(position), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t, config(MQTT311))
				done := make(completion, 16)
				for i := range 10 {
					_, err := f.PublishUser(t.Context(), "test", []byte{byte(i)}, WithPublicationID(fmt.Sprint(i)), done.option())
					must(t, err)
				}
				f.start()
				var p *peertest.Peer
				seen := map[int]bool{}
				failures := 0
				for len(seen) < 9 {
					if p == nil {
						p = f.online()
					}
					m := p.Published(1)
					i := int(m.Payload[0])
					if i == position {
						p.Close()
						p = nil
						failures++
						if failures > 12 {
							t.Fatal("无法隔离")
						}
						continue
					}
					p.Ack(m, 0)
					synctest.Wait()
					seen[i] = true
				}
				if len(seen) != 9 || failures < 7 {
					t.Fatalf("隔离错误 %v %v", seen, failures)
				}
				for range 10 {
					v := done.wait(t)
					if v.receipt.ID == fmt.Sprint(position) {
						if re, ok := errors.AsType[*RejectedError](v.err); !ok || re.Code != 0 || v.receipt.Committed {
							t.Fatal(v.err)
						}
					} else {
						must(t, v.err)
					}
				}
				f.stop(p)
				done.checkEmpty(t)
			})
		})
	}
}

func TestLegacyUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t, config(MQTT311))
		done := make(completion, 10)
		for i := range 4 {
			_, err := f.PublishUser(t.Context(), "test", []byte{byte(i)}, done.option())
			must(t, err)
		}
		f.start()
		for range 11 {
			p := f.online()
			p.Published(1)
			p.Close()
			synctest.Wait()
			if f.Pending() != 4 {
				t.Fatal("全局故障时丢弃消息")
			}
			done.checkEmpty(t)
		}
		p := f.online()
		for range 4 {
			m := p.Published(1)
			p.Ack(m, 0)
			must(t, done.wait(t).err)
		}
		f.stop(p)
	})
}

func TestQueueBytesAndTopic(t *testing.T) {
	cfg := config(MQTT5)
	cfg.OutboxMaxBytes = 256 << 10
	c, err := New(cfg)
	must(t, err)
	done := make(completion, 4)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, topic := range []string{system + "thing/service/test", "/sys/other/dev/thing/event/temp/post", system + "#", "", custom + "+"} {
		if _, err = c.Publish(ctx, topic, nil, done.option()); !errors.Is(err, ErrTopicNotAllowed) {
			t.Fatalf("允许 %q: %v", topic, err)
		}
	}
	for _, n := range []int{256 << 10, (256 << 10) + 1} {
		if _, err = c.PublishRaw(ctx, make([]byte, n), done.option()); !errors.Is(err, ErrPayloadTooLarge) {
			t.Fatal(err)
		}
	}
	_, err = c.PublishRaw(ctx, make([]byte, 200<<10), done.option())
	must(t, err)
	if _, err = c.PublishRaw(ctx, make([]byte, 64<<10), done.option()); !errors.Is(err, ErrOutboxFull) {
		t.Fatal(err)
	}
	cancel()
	if v := done.wait(t); !errors.Is(v.err, context.Canceled) {
		t.Fatal(v.err)
	}
	if len(done) != 0 || c.Pending() != 0 {
		t.Fatal("失败上报触发回调")
	}
}
