package device

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/peertest"
)

func TestReplySlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config(MQTT5)
		cfg.ServiceConcurrency, cfg.DownlinkQueue = 1, 1
		ignored := make(chan Ignored, 3)
		f := setup(t, cfg, WithHooks(Hooks{DownlinkIgnored: func(v Ignored) { ignored <- v }}))
		var n atomic.Int32
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { n.Add(1); return nil, nil }))
		f.start()
		p := f.online()
		var publications [4]peertest.Publication
		for i := range publications {
			command(t, p, echoTopic, fmt.Sprint(i), "{}")
			publications[i] = p.Published(1)
		}
		command(t, p, echoTopic, "retry", "{}")
		if v := <-ignored; v.Reason != "no_reply_slot" || n.Load() != 4 || f.Pending() != 4 {
			t.Fatalf("名额 %+v %d %d", v, n.Load(), f.Pending())
		}
		p.Ack(publications[0], 0)
		synctest.Wait()
		command(t, p, echoTopic, "1", "{}")
		synctest.Wait()
		if n.Load() != 4 || f.Pending() != 3 {
			t.Fatal("重复应答入队")
		}
		command(t, p, echoTopic, "retry", "{}")
		answer(t, p, echoTopic, "retry", 200)
		if n.Load() != 5 {
			t.Fatal(n.Load())
		}
		for _, m := range publications[1:] {
			p.Ack(m, 0)
		}
		f.stop(p)
		if f.Pending() != 0 {
			t.Fatal(f.Pending())
		}
	})
}

func TestPausedOutboxPrioritizesResponses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config(MQTT5)
		cfg.OutboxMaxMessages = 1
		paused := make(chan time.Duration, 1)
		f := setup(t, cfg, WithHooks(Hooks{UplinkPaused: func(_ byte, d time.Duration) { paused <- d }}))
		executed := make(chan struct{}, 1)
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { executed <- struct{}{}; return nil, nil }))
		f.start()
		p := f.online()
		done := make(completion, 3)
		_, err := f.PublishRaw(t.Context(), []byte{1}, done.option())
		must(t, err)
		then := time.Now()
		p.Ack(p.Published(1), 0x97)
		d := <-paused
		if _, err = f.PublishRaw(t.Context(), nil, done.option()); !errors.Is(err, ErrOutboxFull) {
			t.Fatal(err)
		}
		command(t, p, echoTopic, "req", "{}")
		<-executed
		if !time.Now().Equal(then) {
			t.Fatal("下行受暂停影响")
		}
		answer(t, p, echoTopic, "req", 200)
		if time.Since(then) != d {
			t.Fatal("应答绕过暂停")
		}
		p.Ack(p.Published(1), 0)
		must(t, done.wait(t).err)
		f.stop(p)
	})
}

func TestRejectedResponse(t *testing.T) {
	for _, code := range []byte{0x87, 0x90, 0x99} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				results := make(chan UplinkResult, 4)
				f := setup(t, config(MQTT5), WithHooks(Hooks{UplinkDone: func(v UplinkResult) { results <- v }}))
				var n atomic.Int32
				must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { n.Add(1); return nil, nil }))
				f.start()
				p := f.online()
				command(t, p, echoTopic, "r", "{}")
				p.Ack(p.Published(1), code)
				result := <-results
				if e, ok := errors.AsType[*RejectedError](result.Err); !ok || e.Code != code || f.Pending() != 0 {
					t.Fatalf("%+v", result)
				}
				command(t, p, echoTopic, "r", "{}")
				answer(t, p, echoTopic, "r", 200)
				if n.Load() != 1 {
					t.Fatal("重复执行")
				}
				f.stop(p)
			})
		})
	}
}

func TestStopWithHandlers(t *testing.T) {
	for _, step := range []string{"online", "backoff", "kicked"} {
		t.Run(step, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := config(MQTT5)
				cfg.ServiceConcurrency = 1
				f := setup(t, cfg)
				gate := make(chan struct{})
				canceled := make(chan struct{}, 3)
				called := make(chan string, 4)
				must(t, f.HandleService("echo", func(ctx context.Context, r ServiceCall) (any, error) {
					called <- r.ID
					<-ctx.Done()
					canceled <- struct{}{}
					<-gate
					return nil, Error(10155, "stopped")
				}))
				f.start()
				p := f.online()
				command(t, p, echoTopic, "active", "{}")
				if id := <-called; id != "active" {
					t.Fatal(id)
				}
				start := time.Now()
				expected := context.Canceled
				switch step {
				case "online":
					command(t, p, echoTopic, "queued", "{}")
					synctest.Wait()
					f.cancel()
					p.Read(0xe0)
				case "backoff":
					p.Close()
					synctest.Wait()
					if f.State() != StateBackoff {
						t.Fatal(f.State())
					}
					f.cancel()
				case "kicked":
					expected = ErrSessionTakenOver
					p.Kick(0x8e)
				}
				<-canceled
				synctest.Wait()
				if len(f.done) > 0 || len(called) > 0 || time.Since(start) != 5*time.Second {
					t.Fatalf("收尾错误 %v %v", f.State(), time.Since(start))
				}
				close(gate)
				f.stopped(expected)
				f.start()
				p = f.online()
				for i := range 2 {
					if i > 0 {
						command(t, p, echoTopic, "active", "{}")
					}
					answer(t, p, echoTopic, "active", 10155)
					if step == "online" {
						if i > 0 {
							command(t, p, echoTopic, "queued", "{}")
						}
						answer(t, p, echoTopic, "queued", 429)
					}
				}
				if len(called) != 0 || f.Pending() != 0 {
					t.Fatal("跨 Run 重复执行或未归还名额")
				}
				f.stop(p)
			})
		})
	}
}

// failWrite 让底层存储在内存状态修改后、写盘前收到取消。
type failWrite struct {
	dedup.Store
	begin bool
}

func (s failWrite) Begin(ctx context.Context, key dedup.Key, durable bool) (dedup.Entry, error) {
	if s.begin {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		return s.Store.Begin(ctx, key, durable)
	}
	return s.Store.Begin(ctx, key, durable)
}

func (s failWrite) Complete(ctx context.Context, key dedup.Key, b []byte, durable bool) ([]dedup.Key, error) {
	if !s.begin {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		return s.Store.Complete(ctx, key, b, durable)
	}
	return s.Store.Complete(ctx, key, b, durable)
}

func TestPersistFailureAndRestart(t *testing.T) {
	for _, tc := range []struct {
		stage        string
		code, replay alink.Code
		calls        int32
	}{
		{"begin", 10000, 10000, 0}, {"done", 200, 10001, 1},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				name := filepath.Join(t.TempDir(), "dedup")
				var calls, fails atomic.Int32
				for run := range 2 {
					c, err := dedup.OpenFile(name)
					must(t, err)
					var store dedup.Store = c
					code := tc.replay
					if run == 0 {
						store = failWrite{Store: c, begin: tc.stage == "begin"}
						code = tc.code
					}
					f := setup(t, config(MQTT5), WithDedupStore(store), WithHooks(Hooks{
						DedupFailed: func(string, string, error) { fails.Add(1) },
					}))
					must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { calls.Add(1); return nil, nil }))
					f.start()
					p := f.online()
					for range 2 {
						command(t, p, echoTopic, "cmd", "{}")
						answer(t, p, echoTopic, "cmd", code)
					}
					f.stop(p)
					must(t, c.Close())
				}
				if fails.Load() != 1 || calls.Load() != tc.calls {
					t.Fatalf("错误数 %d 执行数 %d", fails.Load(), calls.Load())
				}
			})
		})
	}
}

func TestLegacyResponseIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		results := make(chan UplinkResult, 16)
		f := setup(t, config(MQTT311), WithHooks(Hooks{UplinkDone: func(v UplinkResult) { results <- v }}))
		var calls atomic.Int32
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { calls.Add(1); return nil, nil }))
		f.start()
		p := f.online()
		command(t, p, echoTopic, "bad", "{}")
		first := p.Published(1)
		if first.Topic != echoTopic+"_reply" {
			t.Fatal(first.Topic)
		}
		p.Close()
		synctest.Wait()
		done := make(completion, 8)
		for i := range 5 {
			_, err := f.PublishUser(t.Context(), "other", []byte{byte(i)}, done.option())
			must(t, err)
		}
		p = nil
		for i := 0; i < 20 && len(results) < 6; i++ {
			if p == nil {
				p = f.online()
			}
			m := p.Published(1)
			if m.Topic == echoTopic+"_reply" {
				p.Close()
				p = nil
			} else {
				p.Ack(m, 0)
			}
			synctest.Wait()
		}
		if len(results) != 6 || f.Pending() != 0 || len(done) != 5 {
			t.Fatalf("未隔离 %d %d", len(results), f.Pending())
		}
		for range 6 {
			v := <-results
			if v.ID == "bad" {
				if re, ok := errors.AsType[*RejectedError](v.Err); !ok || re.Code != 0 {
					t.Fatal(v.Err)
				}
			} else {
				must(t, v.Err)
			}
		}
		if p == nil {
			p = f.online()
		}
		command(t, p, echoTopic, "bad", "{}")
		answer(t, p, echoTopic, "bad", 200)
		command(t, p, echoTopic, "good", "{}")
		answer(t, p, echoTopic, "good", 200)
		if calls.Load() != 2 {
			t.Fatal(calls.Load())
		}
		f.stop(p)
	})
}

func TestStopWithStalledNetwork(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		cfg := config(proto)
		cfg.DrainTimeout = 3 * time.Second
		f := setup(t, cfg)
		f.start()
		p := f.online()
		done := make(completion, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err := f.PublishRaw(ctx, make([]byte, 4096), done.option())
		must(t, err)
		synctest.Wait()
		start := time.Now()
		f.stop(nil)
		if elapsed := time.Since(start); elapsed > cfg.DrainTimeout+time.Second {
			t.Fatalf("连接停机超出预算 %v", elapsed)
		}
		p.Close()
		cancel()
		if v := done.wait(t); !errors.Is(v.err, ErrOutcomeUnknown) {
			t.Fatalf("未确认的上报错误 %v", v.err)
		}
	})
}

// 在成功 SUBACK 已经到达、Run 尚未把连接交给上行队列时，取消回调可能先进入收尾。
// 用独立的收尾动作固定这一顺序，避免依赖 goroutine 竞争来复现。
func TestDrainBeforeAttach(t *testing.T) {
	both(t, func(t *testing.T, protocol string) {
		f := setup(t, config(protocol))
		done := make(completion, 1)
		_, err := f.PublishRaw(t.Context(), []byte("queued"), done.option())
		must(t, err)
		f.start()
		p := f.peer()
		p.Handshake()
		p.Connack(0)
		id, _ := p.Subscribe()
		f.out.Drain()
		p.Suback(id, 1)
		must(t, f.WaitOnline(t.Context()))
		synctest.Wait()
		f.stop(p)
		if f.Pending() != 1 {
			t.Fatal("收尾期间发送了仍在排队的上报")
		}
		done.checkEmpty(t)
		f.start()
		p = f.online()
		p.Ack(p.Published(1), 0)
		result := done.wait(t)
		must(t, result.err)
		if result.receipt.Attempts != 1 {
			t.Fatal("跨 Run 发生多余发送", result.receipt)
		}
		f.stop(p)
	})
}
