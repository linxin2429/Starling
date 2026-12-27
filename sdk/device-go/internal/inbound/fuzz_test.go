package inbound

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
)

type discard struct{ slots atomic.Int32 }

func (d *discard) Reserve() bool                         { d.slots.Add(1); return true }
func (d *discard) Release()                              { d.slots.Add(-1) }
func (*discard) Fits(_ string, data []byte) bool         { return len(data) < 262144 }
func (d *discard) Respond(_, _, _ string, _ []byte) bool { d.Release(); return true }
func (*discard) Reply(_ string, _ alink.Reply) bool      { return false }

const prefix = "/sys/a1B2c3D4e5F/device/thing/"

func FuzzDispatch(f *testing.F) {
	for _, s := range []string{"property/set", "property/get", "service/echo", "unknown", "event/x/post_reply", "model/down_raw"} {
		f.Add(prefix+s, []byte(`{"id":"1","version":"1.0","params":{"n":1}}`))
	}
	f.Add(prefix+"property/get", []byte(`{"id":"get","params":[]}`))
	f.Add(prefix+"service/echo", []byte(`{"id":"1","params":{},"params":{}}`))
	f.Add(prefix+"property/set", []byte(`{"id":"1","version":"0","params":[]}`))
	f.Add("", []byte{0xff})
	f.Fuzz(func(t *testing.T, name string, data []byte) {
		var executed atomic.Int32
		out := new(discard)
		r := Router{Config: Config{
			ProductKey: "a1B2c3D4e5F", DeviceName: "device", Queue: 1, Concurrency: 1, Timeout: time.Minute,
			Store: dedup.NewMemory(), Out: out, Hooks: &events.Hooks{},
			Handlers: &Handlers{
				Set:      func(context.Context, PropertySet) error { executed.Add(1); return nil },
				Get:      func(context.Context, []string) (map[string]any, error) { executed.Add(1); return nil, nil },
				Services: map[string]Service{"echo": {Handle: func(context.Context, ServiceCall) (any, error) { executed.Add(1); return nil, nil }, Timeout: time.Minute}},
			},
		}}
		r.Receive(t.Context(), name, data)
		r.Wait()
		if out.slots.Load() != 0 {
			t.Fatal("未归还应答名额")
		}
		if executed.Load() == 0 {
			return
		}
		req, err := alink.ParseRequest(data)
		info, e := topic.Classify(name)
		if err != nil || e != nil || req.ID == "" || executed.Load() != 1 || info.Reply || info.Direction != topic.DirectionDown ||
			info.ProductKey != r.ProductKey || info.DeviceName != r.DeviceName || (req.Method != "" && req.Method != info.Method) {
			t.Fatal("非法请求调用了处理函数")
		}
		switch name {
		case prefix + "property/set", prefix + "service/echo":
			if req.Params.Kind() != '{' {
				t.Fatal("应为对象")
			}
		case prefix + "property/get":
			if req.Params.Kind() != '[' {
				t.Fatal("应为数组")
			}
		default:
			t.Fatal("未注册处理函数")
		}
	})
}
