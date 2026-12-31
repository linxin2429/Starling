package data

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// chainPorts 记录一条链路的全部可见结果。去重窗口按生产实现只保留首次结论。
type chainPorts struct {
	fuzzPorts
	window map[biz.DedupKey]biz.DedupEntry
	live   []uuid.UUID
}

func windowKey(k biz.DedupKey) biz.DedupKey {
	k.Source, k.Bucket = [2]byte{}, 0
	return k
}

func (p *chainPorts) Lookup(_ context.Context, keys []biz.DedupKey) ([]biz.DedupHit, error) {
	out := make([]biz.DedupHit, len(keys))
	for i, k := range keys {
		if e, ok := p.window[windowKey(k)]; ok {
			out[i] = biz.DedupHit{Found: true, Own: e.Key.Source == k.Source, Code: e.Code}
		}
	}
	return out, nil
}

func (p *chainPorts) Record(_ context.Context, entries []biz.DedupEntry) error {
	for _, e := range entries {
		if _, ok := p.window[windowKey(e.Key)]; !ok {
			p.window[windowKey(e.Key)] = e
		}
	}
	return nil
}

func (p *chainPorts) Realtime(_ context.Context, e biz.Event, _ []byte) {
	p.live = append(p.live, e.MID)
}

type chain struct {
	ports *chainPorts
	pipe  *biz.Pipeline
}

func newChain(p biz.Product, clk clock.Clock) *chain {
	ports := &chainPorts{fuzzPorts: fuzzPorts{product: p}, window: map[biz.DedupKey]biz.DedupEntry{}}
	return &chain{ports: ports, pipe: biz.NewPipeline(biz.Dependencies{
		Clock: clk, Products: ports, Scripts: ports, Publisher: ports, Notify: ports, Window: ports,
		Metrics: ports, Codec: EventCodec{},
	}, 2, 32)}
}

// compareChains 对同一批上报分别执行现有链路与遥测链路，逐项核对设备和下游能观察到的结果。
func compareChains(t *testing.T, p biz.Product, batches ...[]biz.Envelope) {
	t.Helper()
	const partition, sequence = 11, 42
	clk := clock.NewFake(time.Unix(1700000000, 0).UTC())
	old, framed := newChain(p, clk), newChain(p, clk)
	epoch := idgen.NewString()
	source := biz.SourcePosition{Epoch: epoch, Partition: partition, Sequence: sequence}
	var records [][]byte
	for _, envs := range batches {
		for i, r := range old.pipe.HandleBatch(t.Context(), envs) {
			require.NoError(t, r.Err, "现有链路第 %d 条", i)
		}
		input := make([]biz.Envelope, len(envs))
		copy(input, envs)
		for i := range input {
			input[i].Delivery = &biz.InputPosition{SourcePosition: source, PhysicalSequence: sequence}
		}
		results, err := framed.pipe.Assess(t.Context(), input)
		require.NoError(t, err)
		items := make([]biz.Settlement, len(input))
		for i := range results {
			a := &results[i]
			require.NotEqual(t, biz.Isolated, a.Conclusion, a.Reason)
			records = append(records, a.Records...)
			items[i] = biz.Settlement{Envelope: input[i], Assessment: *a}
			for _, body := range a.Records {
				items[i].Outputs = append(items[i].Outputs, biz.Output{Property: true, Body: body})
			}
		}
		framed.pipe.Settle(t.Context(), items)
	}
	require.Len(t, records, len(old.ports.events), "事件数")
	for i := range old.ports.events {
		ev := old.ports.events[i]
		ev.Source = source
		want, err := encodeDeviceEvent(&ev, 0)
		require.NoError(t, err)
		require.Equal(t, want.Data, records[i], "第 %d 条事件须逐字节一致，含 mid、属性与规则资格", i)
	}
	require.Equal(t, old.ports.replies, framed.ports.replies, "应答")
	require.Equal(t, old.ports.window, framed.ports.window, "去重记录")
	require.Equal(t, old.ports.traces, framed.ports.traces, "追踪")
}

func telemetryEnv(p biz.Product, path, body string) biz.Envelope {
	return biz.Envelope{
		TenantID: p.Config.TenantID, ProductID: p.Config.ProductID, DeviceID: idgen.New(), MID: idgen.New(),
		Kind: biz.Publish, ProductKey: "Product1", DeviceName: "meter1", Topic: "/sys/Product1/meter1/thing/" + path,
		ReceiveTime: time.Unix(1699999999, 0).UTC(), Node: "node-1", ConnectionID: "meter#3", Payload: []byte(body),
		Protocol: 1, QoS: 1,
	}
}

func TestTelemetryMatchesUplink(t *testing.T) {
	t.Parallel()
	cases := map[string][2]string{
		"属性":       {"property/post", `{"id":"1","params":{"power":4}}`},
		"不要应答":     {"property/post", `{"id":"2","sys":{"ack":0},"params":{"power":4}}`},
		"不要应答且被拒绝": {"property/post", `{"id":"2b","sys":{"ack":0},"params":{"power":400}}`},
		"迟到":       {"property/post", `{"id":"3","timestamp":1699990000000,"params":{"power":4}}`},
		"超前":       {"property/post", `{"id":"4","timestamp":1700000090000,"params":{"power":4}}`},
		"时间非法":     {"property/post", `{"id":"5","timestamp":-1,"params":{"power":4}}`},
		"越界":       {"property/post", `{"id":"6","params":{"power":400}}`},
		"未知属性":     {"property/post", `{"id":"7","params":{"power":4,"other":1}}`},
		"空属性":      {"property/post", `{"id":"8","params":{}}`},
		"缺少编号":     {"property/post", `{"params":{"power":4}}`},
		"不是 JSON":  {"property/post", `{"id":`},
		"方法不符":     {"property/post", `{"id":"9","method":"thing.event.x.post","params":{"power":4}}`},
		"事件":       {"event/warn/post", `{"id":"10","params":{"value":{}}}`},
		"未知事件":     {"event/none/post", `{"id":"11","params":{"value":{}}}`},
		"批量": {"batch/post", `{"id":"12","params":{"properties":{"power":[{"value":1,"time":1699999990000},` +
			`{"value":2,"time":1699999995000}],"other":[{"value":3}]}}}`},
	}
	for _, lenient := range []bool{false, true} {
		for _, debug := range []bool{false, true} {
			p := fuzzProduct(t)
			p.Config.Lenient, p.Config.Debug = lenient, debug
			all := make([]biz.Envelope, 0, len(cases))
			for name, tc := range cases {
				e := telemetryEnv(p, tc[0], tc[1])
				all = append(all, e)
				t.Run(fmt.Sprintf("%s/宽松%t/调试%t", name, lenient, debug), func(t *testing.T) {
					t.Parallel()
					again := e
					again.MID = idgen.New()
					// 同批重发、跨批重发和同一信封重复出现，都只产出一次事件。
					compareChains(t, p, []biz.Envelope{e, again}, []biz.Envelope{again})
				})
			}
			t.Run(fmt.Sprintf("合批/宽松%t/调试%t", lenient, debug), func(t *testing.T) {
				t.Parallel()
				compareChains(t, p, all, all)
			})
		}
	}
}

func FuzzTelemetryMatchesUplink(f *testing.F) {
	for _, body := range []string{
		`{"id":"1","params":{"power":4}}`, `{"id":"1","params":{"properties":{"power":[{"value":1},{"value":2}]}}}`,
		`{"id":"1","sys":{"ack":0},"params":{"other":4}}`, `[]`, "", `{"id":"` + strings.Repeat("7", 65) + `"}`,
	} {
		for kind := range uint8(3) {
			f.Add(kind, true, []byte(body))
			f.Add(kind, false, []byte(body))
		}
	}
	p := fuzzProduct(f)
	f.Fuzz(func(t *testing.T, kind uint8, lenient bool, body []byte) {
		p := p
		p.Config.Lenient = lenient
		e := telemetryEnv(p, []string{"property/post", "event/warn/post", "batch/post"}[kind%3], string(body))
		compareChains(t, p, []biz.Envelope{e})
	})
}
