package data

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// fuzzPorts 将任意输入送入完整纯函数判定和生产序列化代码。断言由主测试协程执行。
type fuzzPorts struct {
	biz.Metrics
	product biz.Product
	events  []biz.Event
	traces  []biz.MessageTrace
	replies []biz.Reply
	body    []byte
}

func (p *fuzzPorts) Resolve(context.Context, []string) (map[string]biz.Product, map[string]error) {
	return map[string]biz.Product{"Product1": p.product}, nil
}

func (*fuzzPorts) Recheck(context.Context, string) (biz.Product, bool, error) {
	return biz.Product{}, false, nil
}

func (*fuzzPorts) Lookup(_ context.Context, keys []biz.DedupKey) ([]biz.DedupHit, error) {
	return make([]biz.DedupHit, len(keys)), nil
}
func (*fuzzPorts) Record(context.Context, []biz.DedupEntry) error { return nil }
func (p *fuzzPorts) PublishEvents(_ context.Context, events []biz.Event) []biz.Published {
	p.events = append(p.events, events...)
	return make([]biz.Published, len(events))
}
func (*fuzzPorts) Defer(context.Context, []biz.Envelope, string) []error { return nil }
func (*fuzzPorts) Pool(uuid.UUID) string                                 { return "p0" }
func (*fuzzPorts) PoolAvailable(string) bool                             { return true }
func (p *fuzzPorts) Decode(context.Context, biz.ScriptRef, []biz.ScriptInput) ([]biz.ScriptOutput, error) {
	return []biz.ScriptOutput{{Code: 200, Data: p.body}}, nil
}

func (*fuzzPorts) Encode(context.Context, biz.ScriptRef, []biz.ScriptInput) ([]biz.ScriptOutput, error) {
	return []biz.ScriptOutput{{Code: 200, Data: []byte{0, 1}}}, nil
}

func (*fuzzPorts) Transform(context.Context, biz.ScriptRef, []biz.ScriptInput) ([]biz.ScriptOutput, error) {
	return nil, biz.ErrScriptCorrupted
}

func (p *fuzzPorts) Trace(_ context.Context, traces []biz.MessageTrace) {
	p.traces = append(p.traces, traces...)
}
func (*fuzzPorts) Realtime(context.Context, biz.Event, []byte)                        {}
func (p *fuzzPorts) Reply(_ context.Context, r biz.Reply)                             { p.replies = append(p.replies, r) }
func (*fuzzPorts) Stage(context.Context, string, time.Duration)                       {}
func (*fuzzPorts) Latency(context.Context, string, *trace.SpanContext, time.Duration) {}
func (*fuzzPorts) Points(string, string, int)                                         {}
func (*fuzzPorts) Dedup(bool)                                                         {}

// fuzzProduct 开启调试，使成功的报文也留下追踪，每个输入都能核对追踪的内容与序列化。
func fuzzProduct(t testing.TB) biz.Product {
	t.Helper()
	v, err := tsl.Compile(&tsl.Model{Properties: []tsl.Property{
		{Identifier: "power", Name: "电量", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
			Type: tsl.TypeInt, Int: &tsl.IntSpecs{Min: new(int64(0)), Max: new(int64(100))},
		}},
	}})
	require.NoError(t, err)
	return biz.Product{Config: biz.ProductConfig{
		TenantID: idgen.New(), ProductID: idgen.New(), ModelVersion: 1, ScriptVersion: 1, Debug: true,
	}, Model: biz.Model{Validator: v}}
}

func checkNormalization(t *testing.T, p biz.Product, path string, body []byte) {
	t.Helper()
	ports := &fuzzPorts{product: p, body: body}
	clk := clock.NewFake(time.Unix(1700000000, 0).UTC())
	pipe := biz.NewPipeline(biz.Dependencies{
		Clock: clk, Products: ports, Scripts: ports, Publisher: ports, Notify: ports, Window: ports, Metrics: ports,
	}, 2, 32)
	e := biz.Envelope{
		TenantID: p.Config.TenantID, ProductID: p.Config.ProductID, DeviceID: idgen.New(), MID: idgen.New(),
		Kind: biz.Publish, ProductKey: "Product1", DeviceName: "meter1", Topic: "/sys/Product1/meter1/thing/" + path,
		ReceiveTime: clk.Now(), Node: "node-1", ConnectionID: "meter#3", Payload: body,
	}
	result := pipe.HandleBatch(t.Context(), []biz.Envelope{e})
	require.NoError(t, result[0].Err)
	require.LessOrEqual(t, len(ports.events), 500)
	for i := range ports.events {
		ev := &ports.events[i]
		require.Equal(t, idgen.Derive(e.MID, uint32(i)), ev.MID)
		_, err := encodeDeviceEvent(ev, 0)
		require.NoError(t, err)
	}
	require.Len(t, ports.traces, 1)
	tr := &ports.traces[0]
	require.Greater(t, int(tr.Code), 0)
	require.Equal(t, len(ports.events), tr.EventCount)
	_, err := proto.Marshal(traceMessage(tr))
	require.NoError(t, err)
}

func FuzzNormalize(f *testing.F) {
	p := fuzzProduct(f)
	f.Add(byte(0), []byte(`{"id":"7","params":{"power":46}}`))
	f.Add(byte(0), []byte("{\"id\":2,\"params\":{\"power\":\"\xc4\xe3\"}}"))
	f.Add(byte(1), []byte("{\"id\":2,\"code\":200,\"message\":\"\xc4\xe3\"}"))
	f.Add(byte(2), []byte(`{"id":"7","params":{"properties":{"power":[{"value":3,"time":1700000000000}]}}}`))
	f.Add(byte(3), []byte(`{"id":"7","params":{"value":{}}}`))
	f.Fuzz(func(t *testing.T, idx byte, body []byte) {
		paths := []string{"property/post", "property/get_reply", "batch/post", "event/warn/post"}
		checkNormalization(t, p, paths[int(idx)%len(paths)], body)
	})
}

func FuzzRawElements(f *testing.F) {
	p := fuzzProduct(f)
	f.Add([]byte(`[{"id":"1","method":"thing.property.post","params":{"power":2}}]`))
	f.Add([]byte(`{"id":"1","method":"thing.property.get","code":200,"data":{"power":8}}`))
	f.Add([]byte(`[{},null,1,"x"]`))
	f.Fuzz(func(t *testing.T, body []byte) { checkNormalization(t, p, "model/up_raw", body) })
}
