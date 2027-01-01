package data

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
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
// 物模型覆盖标量、含浮点字段的结构体、结构体数组与 16 个 512 元整数数组，用于核对规则服务的接收条件。
func fuzzProduct(t testing.TB) biz.Product {
	t.Helper()
	integer := tsl.DataType{Type: tsl.TypeInt}
	bounded := tsl.DataType{Type: tsl.TypeInt, Int: &tsl.IntSpecs{Min: new(int64(0)), Max: new(int64(100))}}
	meter := tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{
		{Identifier: "x", Name: "读数", DataType: integer},
		{Identifier: "note", Name: "备注", DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 64}}},
		{Identifier: "ratio", Name: "倍率", DataType: tsl.DataType{Type: tsl.TypeDouble}},
	}}}
	array := func(item tsl.DataType, size int) tsl.DataType {
		return tsl.DataType{Type: tsl.TypeArray, Array: &tsl.ArraySpecs{Item: item, MaxSize: size}}
	}
	model := &tsl.Model{
		Properties: []tsl.Property{
			{Identifier: "power", Name: "电量", AccessMode: tsl.ReadOnly, DataType: bounded},
			{Identifier: "meter", Name: "读数", AccessMode: tsl.ReadOnly, DataType: meter},
			{Identifier: "meters", Name: "读数组", AccessMode: tsl.ReadOnly, DataType: array(meter, 2)},
		},
		Events: []tsl.Event{{Identifier: "warn", Name: "告警", Level: tsl.LevelAlert, Outputs: []tsl.Field{
			{Identifier: "value", Name: "结果", DataType: bounded},
			{Identifier: "ratio", Name: "倍率", DataType: tsl.DataType{Type: tsl.TypeDouble}},
		}}},
	}
	for i := range 16 {
		model.Properties = append(model.Properties, tsl.Property{
			Identifier: "a" + strconv.Itoa(i), Name: "数组" + strconv.Itoa(i),
			AccessMode: tsl.ReadOnly, DataType: array(integer, 512),
		})
	}
	v, err := tsl.Compile(model)
	require.NoError(t, err)
	return biz.Product{Config: biz.ProductConfig{
		TenantID: idgen.New(), ProductID: idgen.New(), ModelVersion: 1, ScriptVersion: 1, Debug: true,
	}, Model: biz.Model{Validator: v}}
}

type samplePropKey struct {
	property string
	ms       int64
}

func checkNormalization(t *testing.T, p biz.Product, path string, body []byte) {
	t.Helper()
	ports := &fuzzPorts{product: p, body: body}
	// 接收时刻保留亚毫秒偏移，确保校时合并与显式毫秒边界同样进入核对。
	clk := clock.NewFake(time.Unix(1700000000, 500_000).UTC())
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
	var batchSeen map[samplePropKey]bool
	if path == "batch/post" {
		batchSeen = make(map[samplePropKey]bool)
	}
	for i := range ports.events {
		ev := &ports.events[i]
		require.Equal(t, idgen.Derive(e.MID, uint32(i)), ev.MID)
		encoded, err := encodeDeviceEvent(ev, 0)
		require.NoError(t, err)
		var wire eventv1.DeviceEvent
		require.NoError(t, proto.Unmarshal(encoded.Data, &wire))
		checkRuleAcceptance(t, &wire, batchSeen)
	}
	require.Len(t, ports.traces, 1)
	tr := &ports.traces[0]
	require.Greater(t, int(tr.Code), 0)
	require.Equal(t, len(ports.events), tr.EventCount)
	_, err := proto.Marshal(traceMessage(tr))
	require.NoError(t, err)
}

// checkRuleAcceptance 核对 processor 产出的事件满足规则服务的接收条件：
// 1. 同一属性在同一事件及同一批量上报的同一毫秒内不重复；
// 2. 结构化属性值与事件参数均为合法且可展开的 JSON；
// 3. 单条属性事件展开后的总字段数不超过 alink.MaxExpandedFields（8,192）。
func checkRuleAcceptance(t *testing.T, msg *eventv1.DeviceEvent, batchSeen map[samplePropKey]bool) {
	t.Helper()
	switch msg.GetType() {
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY:
		checkRulePropertyReport(t, msg.GetProperty(), batchSeen)
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT:
		params := msg.GetEvent().GetParamsJson()
		if params != "" {
			n, ok := countRuleFields("", []byte(params))
			require.True(t, ok, "事件参数 JSON 非法或超出规则展开限制")
			require.LessOrEqual(t, n, alink.MaxExpandedFields)
		}
	default:
	}
}

func checkRulePropertyReport(t *testing.T, report *eventv1.PropertyReport, batchSeen map[samplePropKey]bool) {
	t.Helper()
	require.NotEmpty(t, report.GetPoints())
	seen := make(map[string]bool, len(report.GetPoints()))
	expanded := 0
	for _, pt := range report.GetPoints() {
		id := pt.GetPropertyId()
		require.NotEmpty(t, id)
		require.False(t, strings.ContainsAny(id, ".[]"))
		require.False(t, seen[id], "同一属性事件中出现重复属性 %q", id)
		seen[id] = true
		require.True(t, pt.GetSampleTime().IsValid())
		if batchSeen != nil {
			key := samplePropKey{property: id, ms: pt.GetSampleTime().AsTime().UnixMilli()}
			require.False(t, batchSeen[key], "同一批量上报的同一毫秒出现重复属性 %q@%d", id, key.ms)
			batchSeen[key] = true
		}
		if j, ok := pt.GetValue().GetValue().(*eventv1.PropertyValue_JsonValue); ok {
			sub, valid := countRuleFields(id, []byte(j.JsonValue))
			require.True(t, valid, "属性 %q 的结构化取值无法被规则服务展开: %q", id, j.JsonValue)
			require.Less(t, sub, alink.MaxExpandedFields, "单个结构化属性 %q 展开字段数越界", id)
			expanded += sub
		}
		expanded++
		require.LessOrEqual(t, expanded, alink.MaxExpandedFields,
			"属性事件展开字段数 %d 超过上限 %d", expanded, alink.MaxExpandedFields)
	}
}

// countRuleFields 对齐 rule 的 ParseFields 校验结构化 JSON 的合法性、深度与展开字段数。
func countRuleFields(root string, data []byte) (int, bool) {
	if len(root) > 128 || strings.ContainsAny(root, ".[]") ||
		len(data) > alink.MaxPayloadBytes || !jsontext.Value(data).IsValid() {
		return 0, false
	}
	count := 0
	if !walkRuleField(root, jsontext.Value(data), 0, &count) {
		return 0, false
	}
	return count, true
}

func walkRuleField(key string, raw jsontext.Value, depth int, count *int) bool {
	if depth > 8 || len(key) > 512 || *count >= alink.MaxExpandedFields {
		return false
	}
	switch raw.Kind() {
	case '{':
		var obj map[string]jsontext.Value
		if json.Unmarshal(raw, &obj) != nil {
			return false
		}
		for name, val := range obj {
			if name == "" || len(name) > 128 || strings.ContainsAny(name, ".[]") {
				return false
			}
			next := name
			if key != "" {
				next = key + "." + name
			}
			if !walkRuleField(next, val, depth+1, count) {
				return false
			}
		}
		return true
	case '[':
		var arr []jsontext.Value
		if key == "" || json.Unmarshal(raw, &arr) != nil {
			return false
		}
		for i, val := range arr {
			if !walkRuleField(key+"["+strconv.Itoa(i)+"]", val, depth+1, count) {
				return false
			}
		}
		return true
	default:
		if key == "" || !validRuleScalar(raw) {
			return false
		}
		*count++
		return true
	}
}

// 规则服务把超出 int64 的整数按浮点数接收，因此数值只要求在 float64 范围内。文本不超过 4,096 字节。
func validRuleScalar(raw jsontext.Value) bool {
	switch raw.Kind() {
	case 't', 'f':
		return true
	case '"':
		var s string
		return json.Unmarshal(raw, &s) == nil && len(s) <= 4096
	case '0':
		_, err := strconv.ParseFloat(string(raw), 64)
		return err == nil
	default:
		return false
	}
}

func oversizedArraysObject(extra string) string {
	arr := "[" + strings.Repeat("0,", 511) + "0]"
	var b strings.Builder
	b.WriteByte('{')
	for i := range 16 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"a%d":%s`, i, arr)
	}
	b.WriteString(extra)
	b.WriteByte('}')
	return b.String()
}

func oversizedBatchPayload() string {
	sample := `[{"value":[` + strings.Repeat("0,", 511) + `0],"time":1700000000000}]`
	var b strings.Builder
	b.WriteString(`{"id":"over-batch","method":"thing.batch.post","params":{"properties":{`)
	for i := range 16 {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"a%d":%s`, i, sample)
	}
	b.WriteString(`}}}`)
	return b.String()
}

func FuzzNormalize(f *testing.F) {
	p := fuzzProduct(f)
	overPost := `{"id":"over-post","method":"thing.property.post","params":` + oversizedArraysObject("") + `}`
	overPostLenient := `{"id":"over-post-l","method":"thing.property.post","params":` +
		oversizedArraysObject(`,"missing":1`) + `}`
	overGet := `{"id":"over-get","method":"thing.property.get","code":200,"data":` + oversizedArraysObject("") + `}`
	overBatch := oversizedBatchPayload()
	f.Add(byte(0), []byte(`{"id":"7","params":{"power":46}}`))
	f.Add(byte(0), []byte("{\"id\":2,\"params\":{\"power\":\"\xc4\xe3\"}}"))
	f.Add(byte(1), []byte("{\"id\":2,\"code\":200,\"message\":\"\xc4\xe3\"}"))
	f.Add(byte(2), []byte(`{"id":"7","params":{"properties":{"power":[{"value":3,"time":1700000000000}]}}}`))
	f.Add(byte(3), []byte(`{"id":"7","params":{"value":{"value":7}}}`))
	// 边界种子：空结构体合并、校时同毫秒合组，以及超过 8,192 展开字段的三种属性入口。
	f.Add(byte(2), []byte(`{"id":"empty-struct","params":{"properties":{"meter":[{"value":{},"time":1700000000000},{"value":{},"time":1700000000000}]}}}`))
	f.Add(byte(2), []byte(`{"id":"corr-ms","params":{"properties":{"power":[{"value":1,"time":1700000000000},{"value":2,"time":1700000300001}]}}}`))
	f.Add(byte(2), []byte(overBatch))
	f.Add(byte(0), []byte(overPost))
	f.Add(byte(0x80), []byte(overPostLenient))
	f.Add(byte(1), []byte(overGet))
	// 小于 1e21 的浮点数编码成不带小数点的整数，可以超出 int64。
	f.Add(byte(0), []byte(`{"id":"large","params":{"meter":{"ratio":1e20}}}`))
	f.Add(byte(3), []byte(`{"id":"large","params":{"value":{"value":7,"ratio":-1e20}}}`))
	f.Fuzz(func(t *testing.T, idx byte, body []byte) {
		paths := []string{"property/post", "property/get_reply", "batch/post", "event/warn/post"}
		product := p
		product.Config.Lenient = idx&0x80 != 0
		checkNormalization(t, product, paths[int(idx&0x7f)%len(paths)], body)
	})
}

func FuzzRawElements(f *testing.F) {
	p := fuzzProduct(f)
	overPost := `{"id":"over-post","method":"thing.property.post","params":` + oversizedArraysObject("") + `}`
	overGet := `{"id":"over-get","method":"thing.property.get","code":200,"data":` + oversizedArraysObject("") + `}`
	overBatch := oversizedBatchPayload()
	f.Add([]byte(`[{"id":"1","method":"thing.property.post","params":{"power":2}}]`))
	f.Add([]byte(`{"id":"1","method":"thing.property.get","code":200,"data":{"power":8}}`))
	f.Add([]byte(`[{},null,1,"x"]`))
	f.Add([]byte(overBatch))
	f.Add([]byte(overPost))
	f.Add([]byte(overGet))
	f.Fuzz(func(t *testing.T, body []byte) { checkNormalization(t, p, "model/up_raw", body) })
}
