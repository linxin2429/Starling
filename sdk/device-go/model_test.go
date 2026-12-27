package device

import (
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

func validator(t *testing.T) *tsl.Validator {
	t.Helper()
	dt := tsl.DataType{Type: tsl.TypeInt}
	n := tsl.Field{Identifier: "n", Name: "n", DataType: dt}
	v, err := tsl.Compile(&tsl.Model{
		Properties: []tsl.Property{
			{Identifier: "v", Name: "value", AccessMode: tsl.ReadWrite, DataType: dt},
			{Identifier: "seq", Name: "counter", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeLong}},
		},
		Events:   []tsl.Event{{Identifier: "motion", Name: "motion", Level: tsl.LevelInfo, Outputs: []tsl.Field{n}}},
		Services: []tsl.Service{{Identifier: "echo", Name: "echo", CallType: tsl.CallSync, Inputs: []tsl.Field{n}, Outputs: []tsl.Field{n}}},
	})
	must(t, err)
	return v
}

func TestValidateUplink(t *testing.T) {
	cfg := config(MQTT5)
	cfg.ThingModel = validator(t)
	c, err := New(cfg)
	must(t, err)
	check := func(code int, err error) {
		t.Helper()
		if v, ok := errors.AsType[*tsl.ValueError](err); !ok || int(v.Code) != code {
			t.Fatalf("希望 %d, 得到 %v", code, err)
		}
	}
	_, err = c.ReportProperties(t.Context(), Properties{"bad": 1})
	check(6101, err)
	_, err = c.ReportProperties(t.Context(), Properties{"v": "bad"})
	check(6102, err)
	_, err = c.ReportEvent(t.Context(), "unknown", nil)
	check(6105, err)
	_, err = c.ReportEvent(t.Context(), "motion", Properties{"n": "?"})
	check(6106, err)
	_, err = c.ReportBatch(t.Context(), NewBatch().AddProperties(time.Now(), Properties{"v": "?"}))
	check(6102, err)
	_, err = c.ReportBatch(t.Context(), NewBatch().AddEvent(time.Now(), "missing", nil))
	check(6105, err)
	if c.Pending() != 0 {
		t.Fatal("无效上报进入队列")
	}
}

func TestReportLimits(t *testing.T) {
	c, err := New(config(MQTT5))
	must(t, err)
	now := time.Now()
	props := make(Properties)
	for i := range 201 {
		props[fmt.Sprintf("v%d", i)] = i
	}
	if _, err = c.ReportProperties(t.Context(), props); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatal(err)
	}
	b := NewBatch()
	for range 501 {
		b.AddEvent(now, "test", nil)
	}
	if _, err = c.ReportBatch(t.Context(), b); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatal(err)
	}
	for _, bad := range []*Batch{nil, NewBatch().AddEvent(time.Time{}, "test", nil), NewBatch().AddProperties(now, Properties{"v": PropertyValue{Time: now, Value: 1}})} {
		if _, err = c.ReportBatch(t.Context(), bad); err == nil {
			t.Fatal("非法批次")
		}
	}
	for _, bad := range []any{make(chan int), PropertyValue{Value: 1}, &PropertyValue{Value: 1}, PropertyValue{Value: PropertyValue{}, Time: now}} {
		if _, err = c.ReportProperties(t.Context(), Properties{"v": bad}); err == nil {
			t.Fatal("非法属性")
		}
	}
	if _, err = c.ReportEvent(t.Context(), "bad/topic", nil); !errors.Is(err, ErrTopicNotAllowed) {
		t.Fatal(err)
	}
	if _, err = c.ReportProperties(t.Context(), Properties{"v": 1}, WithTimestamp(time.Time{})); !errors.Is(err, alink.ErrInvalidTimestamp) {
		t.Fatal(err)
	}
	done := make(completion, 1)
	for _, opts := range [][]ReportOption{{WithCompletion(nil)}, {done.option(), done.option()}, {nil}, {done.option(), WithQoS0()}, {WithPublicationID("x")}} {
		if _, err = c.ReportProperties(t.Context(), Properties{"v": 1}, opts...); !errors.Is(err, errReportOption) {
			t.Fatal(err)
		}
	}
	for _, bad := range []ReportOption{WithTimestamp(now), WithoutReply(), WithQoS0(), WithPublicationID("")} {
		if _, err = c.PublishUser(t.Context(), "test", nil, bad); !errors.Is(err, errReportOption) {
			t.Fatal(err)
		}
	}
}

func TestEncodeBatchAndPropertyTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config(MQTT5)
		cfg.ThingModel = validator(t)
		f := setup(t, cfg)
		done := make(completion, 6)
		stamp := time.UnixMilli(500)
		_, err := f.ReportProperties(t.Context(), Properties{
			"v": PropertyValue{Value: 10, Time: stamp}, "seq": int64(9007199254740993),
		}, WithTimestamp(stamp), WithoutReply(), done.option())
		must(t, err)
		b := NewBatch().AddProperties(stamp, Properties{"v": 1}).AddEvent(stamp, "motion", Properties{"n": 3})
		b.AddProperties(time.UnixMilli(501), Properties{"v": 2})
		_, err = f.ReportBatch(t.Context(), b, WithTimestamp(stamp), WithoutReply(), done.option())
		must(t, err)
		f.start()
		p := f.online()
		for _, want := range []string{
			`{"seq":"9007199254740993","v":{"value":10,"time":500}}`,
			`{"properties":{"v":[{"value":1,"time":500},{"value":2,"time":501}]},"events":{"motion":[{"value":{"n":3},"time":500}]}}`,
		} {
			m := p.Published(1)
			req, err := alink.ParseRequest(m.Payload)
			must(t, err)
			ts, err := req.Timestamp.Millis()
			must(t, err)
			if !req.NoReply || string(req.Params) != want || ts != 500 {
				t.Fatalf("编码 %s", m.Payload)
			}
			p.Ack(m, 0)
			must(t, done.wait(t).err)
		}
		f.stop(p)
	})
}

func TestPropertiesWithoutModel(t *testing.T) {
	c, err := New(config(MQTT5))
	must(t, err)
	for _, tc := range []struct {
		props Properties
		want  string
	}{
		{nil, `{}`},
		{Properties{"seq": int64(9007199254740993), "active": true}, `{"active":true,"seq":9007199254740993}`},
		{Properties{"v": PropertyValue{Value: 19, Time: time.UnixMilli(500)}}, `{"v":{"value":19,"time":500}}`},
	} {
		got, err := c.propertyParams(tc.props)
		must(t, err)
		if string(got) != tc.want {
			t.Fatalf("属性报文 %s，期望 %s", got, tc.want)
		}
	}
	for _, bad := range []any{make(chan int), PropertyValue{}, &PropertyValue{Time: time.UnixMilli(42)}} {
		if _, err := c.propertyParams(Properties{"v": bad}); err == nil {
			t.Fatal("无物模型时放行了非法采样")
		}
	}
}

func BenchmarkPropertiesWithoutModel(b *testing.B) {
	c, err := New(config(MQTT5))
	if err != nil {
		b.Fatal(err)
	}
	props := Properties{"seq": int64(9007199254740993)}
	for i := 1; i < 16; i++ {
		props[fmt.Sprintf("v%d", i)] = float64(i)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.propertyParams(props); err != nil {
			b.Fatal(err)
		}
	}
}
