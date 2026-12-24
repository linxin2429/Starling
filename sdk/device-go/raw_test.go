package device

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
)

func TestRawCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan DownlinkResult, 32)
		ignored := make(chan Ignored, 2)
		f := setup(t, config(MQTT5), WithHooks(Hooks{
			DownlinkDone: func(v DownlinkResult) { done <- v }, DownlinkIgnored: func(v Ignored) { ignored <- v },
		}))
		var calls atomic.Int32
		must(t, f.HandleRaw(func(ctx context.Context, b []byte) ([]byte, error) {
			calls.Add(1)
			switch string(b) {
			case "ok":
				return []byte{1, 2}, nil
			case "nil":
				return nil, nil
			case "fail":
				return nil, errors.New("failure")
			case "timeout":
				<-ctx.Done()
				return nil, ctx.Err()
			case "large", "twice":
				return make([]byte, 262144), nil
			default:
				return nil, Error(11234, "hardware")
			}
		}, WithRawID(func(b []byte) (string, bool) { return string(b), true }),
			WithRawErrorEncoder(func(b []byte, code int) ([]byte, bool) {
				if string(b) == "twice" {
					return make([]byte, 262144), true
				}
				return []byte(fmt.Sprint(code)), true
			})))
		f.start()
		p := f.online()
		for _, tc := range []struct {
			id    string
			code  int
			reply string
		}{
			{"ok", 200, "\x01\x02"},
			{"nil", 200, ""},
			{"fail", 10000, "10000"},
			{"other", 11234, "11234"},
			{"timeout", 504, "504"},
			{"large", 10002, "10002"},
			{"twice", 10002, ""},
		} {
			for i := range 2 {
				p.Down(rawTopic, []byte(tc.id), 0)
				v := <-done
				if v.Executed != (i == 0) || v.ID != tc.id || v.Replied != (tc.reply != "") || (i == 0 && v.Code != tc.code) {
					t.Fatalf("%s %+v", tc.id, v)
				}
				if tc.reply != "" {
					m := p.Published(1)
					if m.Topic != rawTopic+"_reply" || string(m.Payload) != tc.reply {
						t.Fatalf("收到 %s %x", m.Topic, m.Payload)
					}
					p.Ack(m, 0)
					synctest.Wait()
				}
			}
		}
		p.Down(rawTopic, []byte("bad\nid"), 0)
		if v := <-ignored; v.Reason != "malformed" {
			t.Fatal(v)
		}
		if calls.Load() != 7 || f.Pending() != 0 {
			t.Fatal(calls.Load())
		}
		f.stop(p)
	})
}

func TestRawWithoutID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan DownlinkResult, 4)
		f := setup(t, config(MQTT5), WithHooks(Hooks{DownlinkDone: func(v DownlinkResult) { done <- v }}))
		rawReply := make(chan []byte, 1)
		must(t, f.HandleRawReply(func(_ context.Context, b []byte) { rawReply <- b }))
		must(t, f.HandleRaw(func(context.Context, []byte) ([]byte, error) { return nil, errors.New("error") }))
		f.start()
		p := f.online()
		for range 2 {
			p.Down(rawTopic, []byte{1}, 0)
			if d := <-done; !d.Executed || d.Code != 10000 || d.Replied {
				t.Fatal(d)
			}
		}
		p.Down(system+"thing/model/up_raw_reply", []byte{0xff, 0, 0}, 0)
		if b := <-rawReply; !bytes.Equal(b, []byte{0xff, 0, 0}) {
			t.Fatal(b)
		}
		f.stop(p)
	})
}

func TestOversizedJSONReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t, config(MQTT5))
		var called atomic.Int32
		must(t, f.HandleService("echo", func(_ context.Context, r ServiceCall) (any, error) {
			called.Add(1)
			if r.ID == "huge" {
				return Properties{"value": strings.Repeat("X", 262144)}, nil
			}
			return nil, nil
		}))
		f.start()
		p := f.online()
		for range 2 {
			command(t, p, echoTopic, "huge", "{}")
			r := answer(t, p, echoTopic, "huge", 10002)
			if string(r.Data) != "{}" || r.Msg != "" {
				t.Fatalf("超大应答未清空 %+v", r)
			}
		}
		command(t, p, echoTopic, "ok", "{}")
		answer(t, p, echoTopic, "ok", 200)
		if called.Load() != 2 {
			t.Fatal(called.Load())
		}
		f.stop(p)
	})
}

func TestHandlerReports(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		f := setup(t, config(proto))
		errC := make(chan error, 1)
		must(t, f.HandleUser(custom+"zone/+", func(ctx context.Context, name string, data []byte) {
			if name != custom+"zone/a" || string(data) != "first" {
				t.Error("错误的回调参数")
			}
			_, err := f.ReportProperties(ctx, Properties{"v": 1})
			errC <- err
		}))
		f.start()
		p := f.online()
		p.Down(custom+"zone/a", []byte("first"), 0)
		m := p.Published(1)
		p.Ack(m, 0)
		req, err := alink.ParseRequest(m.Payload)
		must(t, err)
		sendReply(t, p, m, req.ID, 200)
		must(t, <-errC)
		f.stop(p)
	})
}

func TestStalledUserHandler(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		cfg := config(proto)
		cfg.DownlinkQueue = 1
		ignored := make(chan Ignored, 4)
		f := setup(t, cfg, WithHooks(Hooks{DownlinkIgnored: func(i Ignored) { ignored <- i }}))
		started := make(chan struct{}, 2)
		must(t, f.HandleUser("zone/+", func(ctx context.Context, _ string, _ []byte) {
			started <- struct{}{}
			<-ctx.Done()
		}))
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { return nil, nil }))
		f.start()
		p := f.online()
		p.Down(custom+"zone/a", nil, 0)
		<-started
		p.Down(custom+"zone/b", nil, 0)
		p.Down(custom+"zone/c", nil, 0)
		if v := <-ignored; v.Reason != "queue_full" {
			t.Fatal(v)
		}
		command(t, p, echoTopic, "one", "{}")
		answer(t, p, echoTopic, "one", 200)
		f.stop(p)
		if v := <-ignored; v.Reason != "stopped" {
			t.Fatal(v)
		}
		if len(started) != 0 {
			t.Fatal("未丢弃等待中的通知")
		}
	})
}

func TestServiceTimeoutOverride(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config(MQTT5)
		cfg.HandlerTimeout = time.Second
		f := setup(t, cfg)
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) {
			<-time.After(2 * time.Second)
			return nil, nil
		}, WithHandlerTimeout(3*time.Second)))
		f.start()
		p := f.online()
		command(t, p, echoTopic, "a", "{}")
		answer(t, p, echoTopic, "a", 200)
		f.stop(p)
	})
}
