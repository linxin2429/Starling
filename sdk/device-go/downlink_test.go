package device

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/peertest"
)

const (
	getTopic  = system + "thing/property/get"
	setTopic  = system + "thing/property/set"
	echoTopic = system + "thing/service/echo"
	rawTopic  = system + "thing/model/down_raw"
)

func command(t *testing.T, p *peertest.Peer, name, id, params string) {
	t.Helper()
	b, err := alink.EncodeRequest(alink.Request{ID: id, Params: []byte(params), Timestamp: alink.NewTimestamp(time.UnixMilli(123))})
	must(t, err)
	p.Down(name, b, 0)
}

func answer(t *testing.T, p *peertest.Peer, name, id string, code alink.Code) alink.Reply {
	t.Helper()
	m := p.Published(1)
	r, err := alink.ParseReply(m.Payload)
	must(t, err)
	if m.Topic != name+"_reply" || r.ID != id || r.Code != code {
		t.Fatalf("收到 %s %s，希望 %s %s %d", m.Topic, m.Payload, name, id, code)
	}
	p.Ack(m, 0)
	synctest.Wait()
	return r
}

func TestJSONCommands(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		cfg := config(proto)
		cfg.ThingModel = validator(t)
		var logs bytes.Buffer
		ign := make(chan Ignored, 4)
		f := setup(t, cfg, WithHooks(Hooks{DownlinkIgnored: func(i Ignored) { ign <- i }}), WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
		var calls atomic.Int32
		must(t, f.HandlePropertySet(func(_ context.Context, r PropertySet) error {
			calls.Add(1)
			if r.Time.UnixMilli() != 123 || string(r.Params["v"]) != "3" {
				t.Error(r)
			}
			return nil
		}))
		must(t, f.HandlePropertyGet(func(_ context.Context, ids []string) (map[string]any, error) {
			calls.Add(1)
			if !slices.Equal(ids, []string{"v"}) {
				t.Error(ids)
			}
			return map[string]any{"v": 3}, nil
		}))
		must(t, f.HandleService("echo", func(_ context.Context, r ServiceCall) (any, error) {
			calls.Add(1)
			if r.Service != "echo" || r.Time.UnixMilli() != 123 {
				t.Error(r)
			}
			switch r.ID {
			case "ok":
				return r.Params, nil
			case "err":
				return nil, errors.New("sensitive")
			case "custom":
				return nil, Error(10101, "bad")
			case "invalid":
				return nil, Error(10003, "reserved")
			case "unencodable":
				return make(chan int), nil
			default:
				return nil, Error(400, "bad")
			}
		}))
		f.start()
		p := f.online()
		for _, row := range []struct {
			name, id, params string
			code             alink.Code
			data             string
		}{
			{setTopic, "set", `{"v":3}`, 200, "{}"},
			{getTopic, "get", `["v"]`, 200, `{"v":3}`},
			{setTopic, "ro", `{"seq":1}`, 460, "{}"},
			{setTopic, "bad", `[]`, 460, "{}"},
			{getTopic, "unknown", `["bad"]`, 460, "{}"},
			{getTopic, "obj", `{}`, 460, "{}"},
			{echoTopic, "ok", `{"n":5}`, 200, `{"n":5}`},
			{echoTopic, "arg", `{"n":"oops"}`, 460, "{}"},
			{echoTopic, "err", "{}", 10000, "{}"},
			{echoTopic, "custom", "{}", 10101, "{}"},
			{echoTopic, "invalid", "{}", 10000, "{}"},
			{echoTopic, "unencodable", "{}", 10000, "{}"},
			{echoTopic, "bad", "{}", 400, "{}"},
			{echoTopic, "array", "[]", 460, "{}"},
			{system + "thing/service/missing", "id", "{}", 501, "{}"},
			{system + "thing/unreleased/test", "id", "{}", 501, "{}"},
		} {
			command(t, p, row.name, row.id, row.params)
			got := answer(t, p, row.name, row.id, row.code)
			if string(got.Data) != row.data {
				t.Fatal(got)
			}
		}
		p.Down(echoTopic, []byte(`{"id":"bad-json","version":"2.0","params":{}}`), 0)
		answer(t, p, echoTopic, "bad-json", 400)
		p.Down(echoTopic, []byte(`{"id":"wrong","method":"unknown","params":{}}`), 0)
		answer(t, p, echoTopic, "wrong", 501)
		p.Down(echoTopic, []byte("?"), 0)
		if v := <-ign; v.Reason != "malformed" {
			t.Fatal(v)
		}
		if calls.Load() != 8 || strings.Contains(logs.String(), "sensitive") {
			t.Fatalf("调用次数 %v", calls.Load())
		}
		f.stop(p)
	})
}

func TestUnknownAndIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ign := make(chan Ignored, 10)
		f := setup(t, config(MQTT5), WithHooks(Hooks{DownlinkIgnored: func(i Ignored) { ign <- i }}))
		f.start()
		p := f.online()
		for _, name := range []string{setTopic, getTopic, echoTopic} {
			command(t, p, name, "1", "{}")
			answer(t, p, name, "1", 501)
		}
		for _, tc := range []struct{ name, reason string }{
			{system + "thing/disable", "notification"},
			{system + "thing/config/push", "notification"},
			{custom + "t", "no_handler"},
			{broadcast + "all", "no_handler"},
			{rawTopic, "no_handler"},
			{system + "thing/property/post", "malformed"},
			{"/sys/other/dn/thing/property/set", "malformed"},
			{"not-a-topic", "malformed"},
		} {
			p.Down(tc.name, []byte("{}"), 0)
			if v := <-ign; v.Reason != tc.reason || v.Topic != tc.name {
				t.Fatal(v)
			}
		}
		f.stop(p)
	})
}

func TestRegistration(t *testing.T) {
	c, err := New(config(MQTT5))
	must(t, err)
	h := func(context.Context, string, []byte) {}
	for _, register := range []func() error{
		func() error {
			return c.HandlePropertyGet(func(context.Context, []string) (map[string]any, error) { return nil, nil })
		},
		func() error { return c.HandlePropertySet(func(context.Context, PropertySet) error { return nil }) },
		func() error {
			return c.HandleService("test", func(context.Context, ServiceCall) (any, error) { return nil, nil })
		},
		func() error { return c.HandleRaw(func(context.Context, []byte) ([]byte, error) { return nil, nil }) },
		func() error { return c.HandleRawReply(func(context.Context, []byte) {}) },
		func() error { return c.HandleBroadcast(h) },
		func() error { return c.HandleUser("test/+", h) },
	} {
		must(t, register())
		if register() == nil {
			t.Fatal("重复登记")
		}
	}
	if c.HandleUser("a/#/b", h) == nil || c.HandleUser("a", nil) == nil {
		t.Fatal("非法自定义订阅")
	}
	srv := func(context.Context, ServiceCall) (any, error) { return nil, nil }
	if c.HandleService("x", srv, WithHandlerTimeout(time.Millisecond)) == nil || c.HandleService("bad/name", srv) == nil {
		t.Fatal("非法服务配置")
	}
	if Error(10100, "msg").Error() != "msg" {
		t.Fatal("错误信息")
	}
}

func TestSerialTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config(MQTT5)
		cfg.HandlerTimeout = time.Second
		f := setup(t, cfg)
		unblock := make(chan struct{})
		entered := make(chan string, 2)
		must(t, f.HandlePropertySet(func(ctx context.Context, r PropertySet) error {
			entered <- r.ID
			<-ctx.Done()
			<-unblock
			return nil
		}))
		must(t, f.HandlePropertyGet(func(context.Context, []string) (map[string]any, error) {
			entered <- "get"
			return nil, nil
		}))
		f.start()
		p := f.online()
		command(t, p, setTopic, "first", "{}")
		if id := <-entered; id != "first" {
			t.Fatal(id)
		}
		command(t, p, getTopic, "second", "[]")
		answer(t, p, setTopic, "first", 504)
		if len(entered) > 0 {
			t.Fatal("串行处理函数交错")
		}
		close(unblock)
		answer(t, p, getTopic, "second", 200)
		if id := <-entered; id != "get" {
			t.Fatal(id)
		}
		f.stop(p)
	})
}

func TestDedupAndOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config(MQTT5)
		cfg.ServiceConcurrency, cfg.DownlinkQueue = 1, 1
		f := setup(t, cfg)
		started := make(chan string, 8)
		gate := make(chan struct{})
		must(t, f.HandleService("echo", func(_ context.Context, c ServiceCall) (any, error) {
			started <- c.ID
			if c.ID == "slow" {
				<-gate
			}
			return nil, nil
		}))
		f.start()
		p := f.online()
		send := func(id string) { command(t, p, echoTopic, id, "{}"); synctest.Wait() }
		send("done")
		answer(t, p, echoTopic, "done", 200)
		send("slow")
		send("queued")
		send("slow")
		send("done")
		answer(t, p, echoTopic, "done", 200)
		send("full")
		answer(t, p, echoTopic, "full", 429)
		close(gate)
		answer(t, p, echoTopic, "slow", 200)
		answer(t, p, echoTopic, "queued", 200)
		send("full")
		answer(t, p, echoTopic, "full", 429)
		if len(started) != 3 || <-started != "done" || <-started != "slow" || <-started != "queued" {
			t.Fatal("去重或顺序错误")
		}
		f.stop(p)
	})
}

func TestDedupEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		evicted := make(chan string, 8)
		f := setup(t, config(MQTT5), WithDedupStore(dedup.NewMemory(dedup.WithLimits(10, 70))),
			WithHooks(Hooks{DedupEvicted: func(method, id string) { evicted <- method + "/" + id }}))
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { return nil, nil }))
		f.start()
		p := f.online()
		for i := range 2 {
			id := fmt.Sprint(i)
			command(t, p, echoTopic, id, "{}")
			answer(t, p, echoTopic, id, 200)
		}
		if len(evicted) != 1 || <-evicted != "thing.service.echo/0" {
			t.Fatal("淘汰错误")
		}
		f.stop(p)
	})
}
