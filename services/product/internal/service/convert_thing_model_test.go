package service

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// fullThingModel 覆盖全部数据类型、specs、模块、事件与服务（含空约束、long 的字符串边界值与需要转义的文本）。
const fullThingModel = `{
  "schema": "starling.tsl/v1",
  "properties": [
    {"identifier": "temperature", "name": "温度", "description": "环境温度", "accessMode": "r",
     "dataType": {"type": "double", "specs": {"min": -40, "max": 125.5, "step": 0.1, "unit": "℃"}}},
    {"identifier": "humidity", "name": "湿度", "accessMode": "rw",
     "dataType": {"type": "float", "specs": {"min": 1e-7, "max": 1E21}}},
    {"identifier": "count", "name": "计数", "accessMode": "r",
     "dataType": {"type": "int", "specs": {"min": -2147483648, "max": 2147483647, "step": 2, "unit": "次"}}},
    {"identifier": "total", "name": "累计", "accessMode": "r",
     "dataType": {"type": "long", "specs": {"min": "-9223372036854775808", "max": 9007199254740991,
       "step": "9007199254740993"}}},
    {"identifier": "power", "name": "开关", "accessMode": "rw",
     "dataType": {"type": "bool", "specs": {"trueLabel": "开", "falseLabel": "关"}}},
    {"identifier": "flag", "name": "标志", "accessMode": "rw", "dataType": {"type": "bool", "specs": {"trueLabel": "是"}}},
    {"identifier": "mode", "name": "模式", "accessMode": "rw",
     "dataType": {"type": "enum", "specs": {"items": [{"value": 0, "label": "自动"}, {"value": -1, "label": "手动"}]}}},
    {"identifier": "label", "name": "标签", "description": "含 \"引号\"、\\ 反斜杠、\n 换行与 <tag>&", "accessMode": "rw",
     "dataType": {"type": "text", "specs": {"maxLength": 64}}},
    {"identifier": "bootTime", "name": "启动时间", "accessMode": "r", "dataType": {"type": "date"}},
    {"identifier": "location", "name": "位置", "accessMode": "r",
     "dataType": {"type": "struct", "specs": {"fields": [
       {"identifier": "lng", "name": "经度", "dataType": {"type": "double"}},
       {"identifier": "lat", "name": "纬度", "dataType": {"type": "double"}}
     ]}}},
    {"identifier": "samples", "name": "采样", "accessMode": "r",
     "dataType": {"type": "array", "specs": {"maxSize": 10, "item": {"type": "int", "specs": {"min": 0}}}}},
    {"identifier": "points", "name": "点位", "accessMode": "r",
     "dataType": {"type": "array", "specs": {"maxSize": 4, "item": {"type": "struct", "specs": {"fields": [
       {"identifier": "x", "name": "X", "dataType": {"type": "float", "specs": {"step": 0.5}}}
     ]}}}}},
    {"identifier": "plain", "name": "空约束", "accessMode": "r", "dataType": {"type": "int", "specs": {}}},
    {"identifier": "ratio", "name": "空浮点约束", "accessMode": "r", "dataType": {"type": "float", "specs": {}}},
    {"identifier": "onOff", "name": "空布尔约束", "accessMode": "r", "dataType": {"type": "bool", "specs": {}}}
  ],
  "events": [
    {"identifier": "overheat", "name": "过热", "description": "温度过高", "level": "alert",
     "outputs": [{"identifier": "temp", "name": "温度", "dataType": {"type": "double"}},
                 {"identifier": "tags", "name": "标签", "dataType": {"type": "array", "specs": {
                   "item": {"type": "text", "specs": {"maxLength": 16}}, "maxSize": 3}}}]},
    {"identifier": "hello", "name": "上线", "level": "info", "outputs": []}
  ],
  "services": [
    {"identifier": "reboot", "name": "重启", "description": "延迟重启", "callType": "async",
     "inputs": [
       {"identifier": "delaySeconds", "name": "延迟", "dataType": {"type": "int", "specs": {"min": 0, "max": 60}}},
       {"identifier": "reason", "name": "原因", "dataType": {"type": "enum", "specs": {"items": [{"label": "手动", "value": 1}]}}}
     ],
     "outputs": [
       {"identifier": "accepted", "name": "已接受", "dataType": {"type": "bool", "specs": {"trueLabel": "是"}}},
       {"identifier": "detail", "name": "详情", "dataType": {"type": "struct", "specs": {"fields": [
         {"identifier": "code", "name": "代码", "dataType": {"type": "int"}}
       ]}}}
     ]},
    {"identifier": "ping", "name": "探测", "callType": "sync"}
  ],
  "modules": [
    {"identifier": "pump", "name": "水泵", "description": "主水泵",
     "properties": [{"identifier": "speed", "name": "转速", "accessMode": "r",
                     "dataType": {"type": "int", "specs": {"unit": "rpm", "max": 3000, "min": 0}}}],
     "events": [{"identifier": "dryRun", "name": "空转", "level": "error",
                 "outputs": [{"identifier": "seconds", "name": "时长", "dataType": {"type": "long"}}]}],
     "services": [{"identifier": "start", "name": "启动", "callType": "sync",
                   "outputs": [{"identifier": "ok", "name": "结果", "dataType": {"type": "bool"}}]}]},
    {"identifier": "empty", "name": "空模块"}
  ]
}`

// assertModelEqual 断言两个 tsl.Model 相同（失败时输出双方的规范文档）。
func assertModelEqual(t *testing.T, want, got *tsl.Model) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		w, _ := want.Marshal()
		g, _ := got.Marshal()
		t.Fatalf("模型不同\nwant: %s\n got: %s\nwant: %#v\n got: %#v", w, g, want, got)
	}
}

func TestThingModelRoundTrip(t *testing.T) {
	t.Parallel()
	m, err := tsl.Parse([]byte(fullThingModel))
	require.NoError(t, err)
	pb := ThingModelFromTSL(m)

	// tsl → proto → tsl 往返一致；经 proto 序列化后同样一致
	assertModelEqual(t, m, ThingModelToTSL(pb))
	raw, err := proto.Marshal(pb)
	require.NoError(t, err)
	var decoded productv1.ThingModel
	require.NoError(t, proto.Unmarshal(raw, &decoded))
	assertModelEqual(t, m, ThingModelToTSL(&decoded))

	// proto → tsl → proto 往返一致
	assert.Empty(t, cmpDiff(pb, ThingModelFromTSL(ThingModelToTSL(pb))))

	// 转换结果与「规范输出再 ParseCanonical」一致
	assertCanonical(t, ThingModelToTSL(pb))

	// 空约束（int / float / bool）与空列表转换为 nil
	props := m.Properties
	assert.Nil(t, props[len(props)-3].DataType.Int)
	assert.Nil(t, props[len(props)-2].DataType.Float)
	assert.Nil(t, props[len(props)-1].DataType.Bool)
	assert.Nil(t, m.Events[1].Outputs)
	assert.Nil(t, m.Modules[1].Properties)
}

// cmpDiff 返回两个 proto 消息的差异（相同时为空）。
func cmpDiff(want, got proto.Message) string {
	if proto.Equal(want, got) {
		return ""
	}
	return "want: " + prototext.Format(want) + "\n got: " + prototext.Format(got)
}

// assertCanonical 断言 m 与「Marshal 后再 ParseCanonical」的结果相同（0047 §2.5：转换器的输出是规范形式）。
func assertCanonical(t *testing.T, m *tsl.Model) {
	t.Helper()
	doc, err := m.Marshal()
	require.NoError(t, err)
	back, err := tsl.ParseCanonical(doc)
	require.NoError(t, err)
	assertModelEqual(t, back, m)
}

// TestThingModelToTSLEmptySpecs 覆盖 proto 中空的可选 specs 与空列表：转换为 nil，与 ParseCanonical 的结果一致。
func TestThingModelToTSLEmptySpecs(t *testing.T) {
	t.Parallel()
	dt := func(tp productv1.DataType_Type) *productv1.DataType { return &productv1.DataType{Type: tp} }
	intDT, floatDT, boolDT := dt(productv1.DataType_TYPE_INT), dt(productv1.DataType_TYPE_DOUBLE),
		dt(productv1.DataType_TYPE_BOOL)
	intDT.Specs = &productv1.DataType_IntegerSpecs{IntegerSpecs: &productv1.IntegerSpecs{}}
	floatDT.Specs = &productv1.DataType_FloatSpecs{FloatSpecs: &productv1.FloatSpecs{}}
	boolDT.Specs = &productv1.DataType_BoolSpecs{BoolSpecs: &productv1.BoolSpecs{}}
	// 进程内构造的 oneof 包装可以不含消息
	nilIntDT, nilFloatDT := dt(productv1.DataType_TYPE_INT), dt(productv1.DataType_TYPE_DOUBLE)
	nilIntDT.Specs = &productv1.DataType_IntegerSpecs{}
	nilFloatDT.Specs = &productv1.DataType_FloatSpecs{}
	prop := func(id string, d *productv1.DataType) *productv1.PropertyDefinition {
		return &productv1.PropertyDefinition{
			Identifier: id, DisplayName: id, AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY, DataType: d,
		}
	}
	pb := &productv1.ThingModel{
		Properties: []*productv1.PropertyDefinition{
			prop("a", intDT), prop("b", floatDT), prop("c", boolDT), prop("d", nilIntDT), prop("f", nilFloatDT),
		},
		Events: []*productv1.EventDefinition{{
			Identifier: "e", DisplayName: "e", Level: productv1.EventDefinition_LEVEL_INFO,
			Outputs: []*productv1.FieldDefinition{},
		}},
		Modules: []*productv1.ModuleDefinition{{Identifier: "m", DisplayName: "m", Properties: []*productv1.PropertyDefinition{}}},
	}
	m := ThingModelToTSL(pb)
	require.NoError(t, m.Validate())
	for i := range m.Properties {
		assert.Equal(t, tsl.DataType{Type: m.Properties[i].DataType.Type}, m.Properties[i].DataType, "空 specs 为 nil")
	}
	assert.Nil(t, m.Events[0].Outputs)
	assert.Nil(t, m.Modules[0].Properties)
	assertCanonical(t, m)

	assert.Equal(t, &tsl.Model{}, ThingModelToTSL(nil), "nil 为空模型")
}

func TestThingModelAuditSummary(t *testing.T) {
	t.Parallel()
	m, err := tsl.Parse([]byte(fullThingModel))
	require.NoError(t, err)
	got := ThingModelAuditSummary(m, "abc", 3)
	assert.Empty(t, cmpDiff(&productv1.ThingModelAuditSummary{
		ContentSha256: "abc", Version: 3, PropertyCount: 16, EventCount: 3, ServiceCount: 3, ModuleCount: 2,
	}, got))
}

func TestClampInt32(t *testing.T) {
	t.Parallel()
	assert.Equal(t, int32(5), clampInt32(5))
	assert.Equal(t, int32(2147483647), clampInt32(1<<40))
	assert.Equal(t, int32(-2147483648), clampInt32(-(1 << 40)))
}

// FuzzThingModelFromTSL：任意通过严格解析的文档，tsl → proto（含序列化）→ tsl 与原模型相同。
func FuzzThingModelFromTSL(f *testing.F) {
	f.Add([]byte(fullThingModel))
	f.Add([]byte(`{"schema":"starling.tsl/v1"}`))
	f.Add([]byte(`{"schema":"starling.tsl/v1","properties":[{"identifier":"a","name":"a","accessMode":"r",` +
		`"dataType":{"type":"long","specs":{"min":"-9007199254740993"}}}]}`))
	f.Fuzz(func(t *testing.T, doc []byte) {
		m, err := tsl.Parse(doc)
		if err != nil {
			return
		}
		raw, err := proto.Marshal(ThingModelFromTSL(m))
		if err != nil {
			t.Fatal(err)
		}
		var pb productv1.ThingModel
		if err := proto.Unmarshal(raw, &pb); err != nil {
			t.Fatal(err)
		}
		assertModelEqual(t, m, ThingModelToTSL(&pb))
	})
}

// FuzzThingModelToTSL：任意 proto 物模型转换后若通过 Validate，则结果是规范形式（与 Marshal 后 ParseCanonical 相同），
// 且 tsl → proto → tsl 往返一致。
func FuzzThingModelToTSL(f *testing.F) {
	m, err := tsl.Parse([]byte(fullThingModel))
	if err != nil {
		f.Fatal(err)
	}
	seed, err := proto.Marshal(ThingModelFromTSL(m))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var pb productv1.ThingModel
		if err := proto.Unmarshal(data, &pb); err != nil {
			return
		}
		m := ThingModelToTSL(&pb)
		if m.Validate() != nil {
			return
		}
		assertCanonical(t, m)
		assertModelEqual(t, m, ThingModelToTSL(ThingModelFromTSL(m)))
	})
}
