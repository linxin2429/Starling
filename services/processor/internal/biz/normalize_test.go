package biz

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

const sys = "/sys/Product1/meter1/"

func sampleProduct(t testing.TB) Product {
	t.Helper()
	integer := tsl.DataType{Type: tsl.TypeInt, Int: &tsl.IntSpecs{Min: new(int64(0)), Max: new(int64(100))}}
	v, err := tsl.Compile(&tsl.Model{
		Properties: []tsl.Property{
			{Identifier: "power", Name: "电量", AccessMode: tsl.ReadOnly, DataType: integer},
			{Identifier: "active", Name: "启用", AccessMode: tsl.ReadWrite, DataType: tsl.DataType{Type: tsl.TypeBool}},
			{Identifier: "count", Name: "总数", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeLong}},
			{Identifier: "meter", Name: "读数", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
				Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{
					{Identifier: "voltage", Name: "电压", DataType: tsl.DataType{Type: tsl.TypeInt}},
					{Identifier: "current", Name: "电流", DataType: tsl.DataType{Type: tsl.TypeInt}},
					{Identifier: "phase", Name: "相序", DataType: tsl.DataType{Type: tsl.TypeInt}},
				}},
			}},
			{Identifier: "levels", Name: "档位", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
				Type: tsl.TypeArray, Array: &tsl.ArraySpecs{MaxSize: 4, Item: tsl.DataType{Type: tsl.TypeInt}},
			}},
		},
		Events: []tsl.Event{{Identifier: "warn", Name: "告警", Level: tsl.LevelAlert, Outputs: []tsl.Field{
			{Identifier: "value", Name: "结果", DataType: integer},
		}}},
	})
	require.NoError(t, err)
	return Product{Config: ProductConfig{
		TenantID: idgen.New(), ProductID: idgen.New(), ModelVersion: 3,
		ScriptVersion: 2, Debounce: 5 * time.Second, LateThreshold: time.Minute,
	}, Model: Model{Validator: v}}
}

func sampleEnv(p Product, path, body string) Envelope {
	return Envelope{
		TenantID: p.Config.TenantID, ProductID: p.Config.ProductID, DeviceID: idgen.New(), MID: idgen.New(),
		ProductKey: "Product1", DeviceName: "meter1", Node: "node-1", ConnectionID: "meter1#123",
		ReceiveTime: time.UnixMilli(1700000000000).UTC(), Kind: Publish, Protocol: 1, Epoch: 123,
		Topic: sys + path, Payload: []byte(body),
	}
}

func evaluate(e Envelope, p Product) outcome {
	ms := prepare(e, classify(e).permitted(p, e.Simulated), p, false, ScriptOutput{})
	return ms.decide(e, p)
}

func manyKeys(field string, n int) string {
	var body strings.Builder
	fmt.Fprintf(&body, `{"id":1,"code":200,"%s":{"power":1`, field)
	for i := 1; i < n; i++ {
		fmt.Fprintf(&body, `,"hidden%d":1`, i)
	}
	return body.String() + "}}"
}

func batchPayload(n int) string {
	var body strings.Builder
	body.WriteString(`{"id":"1","method":"thing.batch.post","params":{"properties":{"power":[`)
	for i := range n {
		if i > 0 {
			body.WriteByte(',')
		}
		fmt.Fprintf(&body, `{"value":%d,"time":%d}`, i%100, 1699999999000+i)
	}
	return body.String() + `]}}}`
}

func TestNormalization(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		name, path, body string
		want             alink.Code
		events           int
		recheck          bool
	}{
		{"合法", "property/post", `{"id":42,"params":{"power":80,"active":1}}`, 200, 1, false},
		{"空属性", "property/post", `{"id":42,"params":{}}`, 200, 0, false},
		{"空批次", "batch/post", `{"id":42,"params":{}}`, 200, 0, false},
		{"成功事件", "event/warn/post", `{"id":"123","params":{"value":{"value":7}}}`, 200, 1, false},
		{"非法编码", "property/post", "{\"id\":\"a\",\"params\":{\"power\":\"\xc4\xe3\"}}", 400, 0, false},
		{"非法应答编码", "property/get_reply", "{\"id\":\"a\",\"code\":200,\"data\":\"\xc4\xe3\"}", 400, 0, false},
		{"同名键", "property/post", `{"id":1,"id":2,"params":{}}`, 400, 0, false},
		{"版本不匹配", "property/post", `{"id":"a","version":"2.0","params":{}}`, 400, 0, false},
		{"方法不匹配", "property/post", `{"id":"a","method":"thing.batch.post","params":{}}`, 400, 0, false},
		{"应答方法不匹配", "property/set_reply", `{"id":"a","method":"thing.property.get","code":200}`, 400, 0, false},
		{"ID 过大", "property/post", `{"id":"` + strings.Repeat("a", 65) + `","params":{}}`, 413, 0, false},
		{"ID 为空", "property/set_reply", `{"id":"","code":200}`, 400, 0, false},
		{"缺 code", "property/get_reply", `{"id":"1"}`, 400, 0, false},
		{"方法过长", "property/post", `{"id":"a","method":"` + strings.Repeat("x", 129) + `","params":{}}`, 413, 0, false},
		{"嵌套过深", "property/post", `{"id":"a","params":` + strings.Repeat("[", 17) + strings.Repeat("]", 17) + `}`, 413, 0, false},
		{"无 ID", "property/post", `{"params":{"power":2}}`, 400, 0, false},
		{"无参数", "property/post", `{"id":"a"}`, 400, 0, false},
		{"非对象", "property/post", `{"id":"a","params":null}`, 460, 0, false},
		{"事件无值", "event/warn/post", `{"id":1,"params":{"time":1700000000000}}`, 460, 0, false},
		{"错误属性名", "property/post", `{"id":1,"params":{"power":1,"foo":false}}`, 6101, 0, true},
		{"首错", "property/post", `{"id":1,"params":{"power":false,"foo":10}}`, 6102, 0, false},
		{"属性越界", "property/post", `{"id":1,"params":{"power":101}}`, 6103, 0, false},
		{"未知事件", "event/unknown/post", `{"id":1,"params":{"value":{}}}`, 6105, 0, true},
		{"错误事件内容", "event/warn/post", `{"id":1,"params":{"value":false}}`, 6106, 0, false},
		{"错误 ts", "event/warn/post", `{"id":1,"ts":"bad","params":{"time":1700000000000,"value":{"value":1}}}`, 6109, 0, false},
		{"错误 time", "property/post", `{"id":1,"params":{"power":{"value":1,"time":0}}}`, 6109, 0, false},
		{"批次缺 time", "batch/post", `{"id":1,"params":{"properties":{"x":[{"value":1}]}}}`, 460, 0, false},
		{"批次缺 value", "batch/post", `{"id":1,"params":{"events":{"x":[{"time":1}]}}}`, 460, 0, false},
		{"批次属性非对象", "batch/post", `{"id":1,"params":{"properties":[]}}`, 460, 0, false},
		{"批次非数组", "batch/post", `{"id":1,"params":{"events":{"a":1}}}`, 460, 0, false},
		{"批次数量", "batch/post", batchPayload(501), 413, 0, false},
		{"属性数量", "property/post", manyKeys("params", 201), 413, 0, false},
		{"服务应答", "service/open_reply", `{"id":1,"code":400,"data":{"foo":1}}`, 200, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := evaluate(sampleEnv(p, "thing/"+tc.path, tc.body), p)
			require.Equal(t, tc.want, v.code)
			require.Equal(t, tc.events, len(v.events))
			require.Equal(t, tc.recheck, v.recheck)
			if tc.want != 200 {
				require.NotEmpty(t, v.reason)
			}
		})
	}
}

func TestTimesAndLeniency(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		path, params  string
		strict, loose alink.Code
		produced      bool
	}{
		{"property/post", `{"power":1}`, 6109, 200, false},
		{"property/post", `{"power":{"value":1,"time":1700000000000}}`, 200, 200, true},
		{"event/warn/post", `{"value":{"value":1}}`, 6109, 6109, false},
		{"event/warn/post", `{"value":{"value":1},"time":1700000000000}`, 200, 200, true},
		{"batch/post", `{"properties":{"power":[{"value":1}]}}`, 460, 460, false},
		{"batch/post", `{"properties":{"power":[{"value":1,"time":1700000000000}]}}`, 200, 200, true},
	} {
		for _, loose := range []bool{false, true} {
			t.Run(tc.path+strconv.FormatBool(loose), func(t *testing.T) {
				p.Config.Lenient = loose
				e := sampleEnv(p, "thing/"+tc.path, `{"id":"a","ts":0,"params":`+tc.params+"}")
				v := evaluate(e, p)
				code := tc.strict
				if loose {
					code = tc.loose
				}
				require.Equal(t, code, v.code)
				if !tc.produced {
					require.Empty(t, v.events)
					return
				}
				require.Len(t, v.events, 1)
				require.Equal(t, e.ReceiveTime, v.events[0].EventTime)
				require.Equal(t, tc.path == "property/post", v.events[0].Corrected)
			})
		}
	}
	e := sampleEnv(p, "thing/property/post", `{"id":3,"ts":1699999900000,"params":{"power":{"value":2,"time":"1700000300001"},"active":true,"count":"9007199254740993","unknown":7,"":2}}`)
	v := evaluate(e, p)
	require.Equal(t, alink.CodeOK, v.code)
	require.True(t, v.recheck)
	require.Equal(t, []string{"unknown", "(empty)"}, v.dropped)
	ev := v.events[0]
	require.True(t, ev.Backfill)
	require.True(t, ev.Corrected)
	require.Equal(t, e.ReceiveTime, ev.Points[0].Time)
	require.True(t, ev.Points[1].Value.Bool)
	require.Equal(t, int64(9007199254740993), ev.Points[2].Value.Int)
	require.Equal(t, int64(3), ev.ModelVersion)
}

func TestBatchOrder(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	e := sampleEnv(p, "thing/batch/post", `{"id":1,"params":{
		"events":{"warn":[{"value":{"value":2},"time":1699999900000}],"missing":[{"value":{},"time":"1699999922222"}]},
		"properties":{"power":[{"value":1,"time":1699999999999},{"value":2,"time":1699999900000}],"active":[{"value":1,"time":1699999999999},{"value":1,"time":0}]}}}`)
	require.Equal(t, alink.CodeEventNotFound, evaluate(e, p).code)
	p.Config.Lenient = true
	v := evaluate(e, p)
	require.Len(t, v.events, 3)
	for i := range v.events {
		require.Equal(t, idgen.Derive(e.MID, uint32(i)), v.events[i].MID)
		require.Equal(t, i > 0, v.events[i].Backfill)
	}
	require.Len(t, v.events[0].Points, 2)
	require.Equal(t, []string{`missing@"1699999922222"`, "active@0"}, v.events[0].Dropped)
	require.Empty(t, v.events[1].Dropped)
	require.Equal(t, &Report{ID: "warn", Level: "alert", ParamsJSON: `{"value":2}`}, v.events[2].Report)
	require.Equal(t, v, evaluate(e, p))
}

// 两个属性都在迟到组之后再次写入首组。首组只有中间的 active 点经过校时，被覆盖后仍须保留校时标记。
func TestBatchInterleavedTimes(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	e := sampleEnv(p, "thing/batch/post", `{"id":1,"params":{"properties":{
		"power":[{"value":1,"time":1700000000000},{"value":2,"time":1699999939999},{"value":3,"time":1700000000000}],
		"active":[{"value":true,"time":1700000300001},{"value":true,"time":1699999939999},{"value":false,"time":1700000000000}]}}}`)
	v := evaluate(e, p)
	require.Equal(t, alink.CodeOK, v.code)
	require.Len(t, v.events, 2)
	first, second := v.events[0], v.events[1]
	require.Equal(t, e.ReceiveTime, first.EventTime)
	require.True(t, first.Corrected)
	require.False(t, first.Backfill)
	require.ElementsMatch(t, []Point{
		{Identifier: "power", Time: e.ReceiveTime, Value: tsl.Value{Type: tsl.TypeInt, Int: 3}, RuleEligible: true},
		{Identifier: "active", Time: e.ReceiveTime, Value: tsl.Value{Type: tsl.TypeBool, Bool: false}, RuleEligible: true},
	}, first.Points)
	late := time.UnixMilli(1699999939999).UTC()
	require.Equal(t, late, second.EventTime)
	require.False(t, second.Corrected)
	require.True(t, second.Backfill)
	require.ElementsMatch(t, []Point{
		{Identifier: "power", Time: late, Value: tsl.Value{Type: tsl.TypeInt, Int: 2}},
		{Identifier: "active", Time: late, Value: tsl.Value{Type: tsl.TypeBool, Bool: true}},
	}, second.Points)
}

// 规则运行时把同一事件内重复的标识符判为永久错误，并冻结该分区的窗口规则，因此同一时刻只能输出一个点。
func TestBatchMergesSameTime(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	for _, tc := range []struct {
		name, properties string
		lenient          bool
		want             map[string]string
		dropped          []string
		corrected        bool
	}{
		{
			"超前的点都改为接收时间",
			`"power":[{"value":1,"time":1700000600000},{"value":2,"time":1700000660000}]`,
			false,
			map[string]string{"power": "2"},
			nil, true,
		},
		{
			"时间写法不同但相同",
			`"power":[{"value":3,"time":1700000000000},{"value":4,"time":"1700000000000"}],"active":[{"value":1,"time":1700000000000}]`,
			false,
			map[string]string{"power": "4", "active": "true"},
			nil, false,
		},
		{
			"struct 按字段合并",
			`"meter":[{"value":{"voltage":220,"phase":1},"time":1700000600000},{"value":{"phase":2,"current":3},"time":1700000660000}]`,
			false,
			map[string]string{"meter": `{"voltage":220,"phase":2,"current":3}`},
			nil, true,
		},
		{
			"数组整体取靠后的值",
			`"levels":[{"value":[1,2],"time":1700000000000},{"value":[3],"time":1700000000000}]`,
			false,
			map[string]string{"levels": "[3]"},
			nil, false,
		},
		{
			"靠后的点不合法时保留靠前的点",
			`"power":[{"value":5,"time":1700000000000},{"value":101,"time":1700000000000}]`,
			true,
			map[string]string{"power": "5"},
			[]string{"power@1700000000000"},
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			product := p
			product.Config.Lenient = tc.lenient
			e := sampleEnv(product, "thing/batch/post", `{"id":1,"params":{"properties":{`+tc.properties+`}}}`)
			v := evaluate(e, product)
			require.Equal(t, alink.CodeOK, v.code)
			require.Len(t, v.events, 1)
			require.Equal(t, tc.corrected, v.events[0].Corrected)
			require.Equal(t, tc.dropped, v.events[0].Dropped)
			require.Len(t, v.events[0].Points, len(tc.want))
			for _, pt := range v.events[0].Points {
				require.Equal(t, tc.want[pt.Identifier], string(pt.Value.AppendJSON(nil)), pt.Identifier)
				require.Equal(t, e.ReceiveTime, pt.Time)
				require.True(t, pt.RuleEligible)
			}
			require.Equal(t, v, evaluate(e, product))
		})
	}
}

func TestRepliesAndModels(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	e := sampleEnv(p, "thing/property/get_reply", `{"id":42,"ts":"invalid","code":200,"msg":"ok","data":{"power":{"value":1,"time":1},"active":1,"foo":1}}`)
	v := evaluate(e, p)
	require.Len(t, v.events, 2)
	require.Equal(t, "42", v.events[0].Command.CommandMID)
	require.Equal(t, "thing.property.get", v.events[0].Command.Method)
	require.Equal(t, []string{"power", "foo"}, v.events[1].Dropped)
	require.Equal(t, e.ReceiveTime, v.events[1].Points[0].Time)
	require.False(t, v.events[1].Corrected || v.events[1].Backfill)
	require.True(t, v.recheck)
	p.Config.NumericID = true
	e.Payload = []byte(manyKeys("data", 1002))
	v = evaluate(e, p)
	require.Empty(t, v.events[0].Command.CommandMID)
	require.Len(t, v.dropped, 500)
	p.Model = Model{}
	require.Len(t, evaluate(e, p).events, 1)
	require.Equal(t, alink.CodeTSLNotPublished, evaluate(sampleEnv(p, "thing/property/post", `{"id":1,"params":{"power":1}}`), p).code)
	p.Model.Err = ErrProductCorrupted
	v = evaluate(e, p)
	require.ErrorIs(t, v.err, ErrProductCorrupted)
	require.Len(t, v.events, 1)
	e.Payload = []byte(`{"id":"abc","code":401,"data":{}}`)
	require.NoError(t, evaluate(e, p).err)
}

func BenchmarkNormalize(b *testing.B) {
	p := sampleProduct(b)
	for _, tc := range []struct {
		path, body string
		count      int
	}{
		{"property/post", `{"id":1,"params":{"power":5,"active":true}}`, 1},
		{"batch/post", batchPayload(500), 500},
	} {
		b.Run(tc.path, func(b *testing.B) {
			e := sampleEnv(p, "thing/"+tc.path, tc.body)
			b.ReportAllocs()
			b.SetBytes(int64(len(e.Payload)))
			for b.Loop() {
				if got := evaluate(e, p); len(got.events) != tc.count {
					b.Fatalf("事件数 %d", len(got.events))
				}
			}
		})
	}
}
